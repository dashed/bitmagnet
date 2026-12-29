//! When PostgreSQL lets go of a client that it can no longer reach.
//!
//! Until then it keeps the client's transaction, and with it the rows that the client has locked, such as
//! a job that a worker has claimed. Which setting ends that depends on how the client got lost, and on
//! what PostgreSQL is doing at the time.

use std::fmt::Write as _;
use std::ops::Range;
use std::time::{Duration, Instant};

use sqlx::postgres::{PgConnectOptions, PgConnection};
use sqlx::{AssertSqlSafe, Connection as _, Executor as _};

use super::database::Database;
use super::door::Door;
use super::enclosed::{Cut, Enclosed};
use super::{alone, runtime};

/// A setting takes 20 to 25 seconds in this test.
const WATCHED: Duration = Duration::from_secs(120);
const BETWEEN_LOOKS: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lost {
    /// All packets from it and to it vanish.
    Packets,
    /// A proxy between the two hangs. It keeps the connection, and its kernel answers for it.
    Proxy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Amid {
    /// PostgreSQL waits for the client's next statement.
    Idle,
    /// PostgreSQL sends it more than fits into the buffers on the way.
    Answer,
}

const NONE: &[(&str, &str)] = &[];
/// 10 seconds, and then three probes that take 5 seconds each.
const PROBES: &[(&str, &str)] = &[
    ("tcp_keepalives_idle", "10"),
    ("tcp_keepalives_interval", "5"),
    ("tcp_keepalives_count", "3"),
];
const IDLE_LIMIT: &[(&str, &str)] = &[("idle_in_transaction_session_timeout", "20s")];
const SEND_LIMIT: &[(&str, &str)] = &[("tcp_user_timeout", "20s")];

type Case = (
    Amid,
    &'static [(&'static str, &'static str)],
    Lost,
    Option<Range<u64>>,
);

/// After how many seconds the row is free. Nothing means: not while this test watches.
const CASES: [Case; 12] = [
    (Amid::Idle, NONE, Lost::Packets, None),
    (Amid::Idle, NONE, Lost::Proxy, None),
    (Amid::Idle, PROBES, Lost::Packets, Some(20..35)),
    // The proxy's kernel answers them.
    (Amid::Idle, PROBES, Lost::Proxy, None),
    (Amid::Idle, IDLE_LIMIT, Lost::Packets, Some(15..30)),
    (Amid::Idle, IDLE_LIMIT, Lost::Proxy, Some(15..30)),
    // Whoever sends is not idle.
    (Amid::Answer, IDLE_LIMIT, Lost::Packets, None),
    (Amid::Answer, IDLE_LIMIT, Lost::Proxy, None),
    // There are no probes while something is not acknowledged.
    (Amid::Answer, PROBES, Lost::Packets, None),
    (Amid::Answer, PROBES, Lost::Proxy, None),
    (Amid::Answer, SEND_LIMIT, Lost::Packets, Some(15..60)),
    (Amid::Answer, SEND_LIMIT, Lost::Proxy, Some(15..60)),
];

/// A client that has locked its row, and is lost.
struct Client {
    row: i32,
    _door: Option<Door>,
    _cut: Option<Cut>,
    since: Instant,
}

/// A session with its settings in place, before it takes its lock.
struct Ready {
    row: i32,
    amid: Amid,
    door: Option<Door>,
    connection: PgConnection,
}

async fn connect(options: PgConnectOptions, row: i32, case: &Case) -> Ready {
    let (amid, settings, lost, _) = case;
    let mut options = options.options(settings.iter().copied());
    let server = options.get_host().parse().expect("an address");
    let server = std::net::SocketAddr::new(server, options.get_port());
    let door = match lost {
        Lost::Packets => None,
        Lost::Proxy => Some(Door::before(server).await),
    };
    if let Some(door) = &door {
        options = options.host(&door.address.ip().to_string());
        options = options.port(door.address.port());
    }
    let connection = PgConnection::connect_with(&options)
        .await
        .unwrap_or_else(|error| panic!("connect row {row} ({amid:?}, {lost:?}): {error}"));
    Ready {
        row,
        amid: *amid,
        door,
        connection,
    }
}

async fn lose(enclosed: &Enclosed, ready: Ready) -> Client {
    let Ready {
        row,
        amid,
        door,
        mut connection,
    } = ready;
    let lock = format!("BEGIN; SELECT id FROM lost WHERE id = {row} FOR UPDATE");
    (connection.execute(sqlx::raw_sql(AssertSqlSafe(lock))).await).expect("lock the row");
    let port: i32 = sqlx::query_scalar("SELECT inet_client_port()")
        .fetch_one(&mut connection)
        .await
        .expect("the client's port");
    let port = u16::try_from(port).expect("a port");
    // It keeps its connection until the test ends.
    tokio::spawn(async move {
        if amid == Amid::Answer {
            // It begins after two seconds, so the client is lost before the first of it arrives.
            let sql = "SELECT repeat('x', 1000000) FROM pg_sleep(2), generate_series(1, 300)";
            let _ = connection.execute(sqlx::raw_sql(sql)).await;
        }
        std::future::pending::<()>().await;
    });
    // The question for the large answer is on its way by then.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let cut = match &door {
        // A proxy that hangs doesn't read either, and its buffers are full some day.
        Some(door) => {
            door.fall_silent();
            None
        }
        None => Some(enclosed.cut(port)),
    };
    Client {
        row,
        _door: door,
        _cut: cut,
        since: Instant::now(),
    }
}

/// It needs a namespace without a way out, and `sudo` in it.
#[test]
#[ignore = "requires a network namespace and BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
fn postgres_lets_go_of_a_lost_client() {
    let _alone = alone();
    let (enclosed, runtime) = (Enclosed::check(), runtime());
    let database = Database::copy(&runtime, "lost_client");
    let found = runtime.block_on(async {
        let mut watcher = (PgConnection::connect_with(&database.options()).await).expect("connect");
        let rows = "CREATE TABLE lost AS SELECT generate_series(1, 100) AS id";
        (watcher.execute(rows).await).expect("a row for each client");
        // Open every session before simulating a loss on any of them.
        let mut ready = Vec::new();
        for (row, case) in (1..).zip(&CASES) {
            ready.push(connect(database.options(), row, case).await);
        }
        // Simulate the proxy losses before cutting any client ports.
        ready.sort_by_key(|session| session.door.is_none());
        let mut clients = Vec::new();
        for session in ready {
            clients.push(lose(&enclosed, session).await);
        }
        let mut free: Vec<Option<Duration>> = vec![None; clients.len()];
        let all = clients.last().expect("a client").since + WATCHED;
        // Report in CASES order, independent of the order of losses.
        clients.sort_by_key(|client| client.row);
        assert_eq!(clients.len(), CASES.len());
        while Instant::now() < all {
            // Its own locks end with the statement.
            let rows: Vec<i32> = sqlx::query_scalar("SELECT id FROM lost FOR UPDATE SKIP LOCKED")
                .fetch_all(&mut watcher)
                .await
                .expect("the rows that nobody holds");
            assert!(
                rows.len() >= 100 - clients.len(),
                "only {} rows",
                rows.len()
            );
            for (client, free) in clients.iter().zip(&mut free) {
                if free.is_none() && rows.contains(&client.row) {
                    *free = Some(client.since.elapsed());
                }
            }
            tokio::time::sleep(BETWEEN_LOOKS).await;
        }
        free
    });
    drop(database);
    let (mut told, mut is_right) = (String::new(), true);
    for ((amid, settings, lost, expected), free) in CASES.iter().zip(found) {
        let seconds = free.map(|free| free.as_secs());
        let fits = match (expected, &seconds) {
            (None, None) => true,
            (Some(range), Some(seconds)) => range.contains(seconds),
            _ => false,
        };
        is_right &= fits;
        let free = seconds.map_or("not free".to_owned(), |after| {
            format!("free after {after} s")
        });
        let wrong = if fits { "" } else { ", which nobody expected" };
        let _ = writeln!(told, "{amid:?}, {lost:?} lost, {settings:?}: {free}{wrong}");
    }
    println!("{told}");
    assert!(is_right, "\n{told}");
}
