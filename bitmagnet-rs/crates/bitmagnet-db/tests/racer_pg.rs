//! What a read with two statements leaves behind in PostgreSQL, whatever becomes of them. Needs a real
//! server:
//!
//! ```sh
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-db --test racer_pg -- --ignored
//! ```
//!
//! Who gets a connection when, and which answer counts, is in `racer_drive.rs`.

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Mutex;
use std::time::{Duration, Instant as Real};

use bitmagnet_db::{BoundedError, Racer, Second, Statement};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, Row as _};
use tokio::time::{sleep, Instant};

const SECOND_AFTER: Duration = Duration::from_millis(100);
/// For what should happen at once, on a busy machine.
const SOON: Duration = Duration::from_secs(10);

const ANSWERS: &str = "SELECT 1 AS answer";
const FAILS: &str = "SELECT 1 / (SELECT 0) AS answer";
const TAKES_LONG: &str = "SELECT 1 AS answer FROM pg_sleep(600)";
/// PostgreSQL can end it only by closing its connection.
const IGNORES_A_CANCEL: &str = "SELECT racer_pg_ignores_a_cancel() AS answer";

/// What became of second statements. A `Racer` takes no more than a function to tell it.
static ENDS: Mutex<Vec<Second>> = Mutex::new(Vec::new());
/// The tests share `ENDS`, so they run one after the other.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Server {
    racer: Racer,
    /// Not in a transaction, as `pg_stat_activity` stands still in one.
    admin: PgConnection,
    name: String,
    _alone: tokio::sync::MutexGuard<'static, ()>,
}

impl Server {
    async fn start(connections: u32) -> Self {
        Self::with(connections, |options| options).await
    }

    /// The reads connect with the options that `change` makes of those of the test.
    async fn with(
        connections: u32,
        change: impl FnOnce(PgConnectOptions) -> PgConnectOptions,
    ) -> Self {
        static SERVERS: AtomicUsize = AtomicUsize::new(0);
        let alone = ONE_AT_A_TIME.lock().await;
        ENDS.lock().unwrap().clear();
        let options: PgConnectOptions = std::env::var("BITMAGNET_POSTGRES_DSN")
            .expect("set BITMAGNET_POSTGRES_DSN")
            .parse()
            .expect("a DSN");
        let number = SERVERS.fetch_add(1, SeqCst);
        let name = format!("racer_pg_{}_{number}", std::process::id());
        let pool = PgPoolOptions::new()
            .max_connections(connections)
            .connect_with(change(options.clone().application_name(&name)))
            .await
            .expect("connect");
        let mut admin = PgConnection::connect_with(&options).await.expect("connect");
        sqlx::raw_sql(
            "CREATE OR REPLACE FUNCTION racer_pg_ignores_a_cancel() RETURNS int LANGUAGE plpgsql AS $$
             BEGIN
                 LOOP
                     BEGIN
                         PERFORM pg_sleep(600);
                     EXCEPTION WHEN query_canceled THEN
                     END;
                 END LOOP;
             END $$",
        )
        .execute(&mut admin)
        .await
        .expect("create the function");
        let racer = Racer::new(pool, SECOND_AFTER, |end| ENDS.lock().unwrap().push(end));
        Self {
            racer,
            admin,
            name,
            _alone: alone,
        }
    }

    /// A read whose statements these are.
    async fn read(&self, limit: Duration, first: &str, second: &str) -> Result<i32, BoundedError> {
        let statement = |sql: &str| Statement {
            query: sqlx::query(AssertSqlSafe(format!("{sql} /* {} */", self.name))),
            without: &[],
        };
        let until = Instant::now() + limit;
        let answer = self
            .racer
            .fetch_all(until, statement(first), statement(second));
        let (rows, snapshot) = answer.await?;
        // As a search does, which asks for more about its rows.
        let more = snapshot.fetch_all(sqlx::query("SELECT 1")).await;
        let (_, snapshot) = more.expect("the snapshot is still there");
        snapshot.end().await?;
        Ok(rows[0].get("answer"))
    }

    /// What PostgreSQL still does for the pool.
    async fn busy(&mut self) -> Vec<(String, String)> {
        sqlx::query_as(
            "SELECT state, query FROM pg_stat_activity \
             WHERE application_name = $1 AND state <> 'idle'",
        )
        .bind(&self.name)
        .fetch_all(&mut self.admin)
        .await
        .expect("pg_stat_activity")
    }

    fn end_of_the_second(&self) -> Option<Second> {
        let mut ends = ENDS.lock().unwrap();
        assert!(ends.len() <= 1, "counted more than once: {ends:?}");
        ends.pop()
    }
}

/// With two connections, a read with a second statement needs both of them. So if one were missing
/// after the first read, the next one would have no answer.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn both_connections_come_back() {
    let mut server = Server::start(2).await;
    let long = Duration::from_secs(600);
    let short = SECOND_AFTER * 5;
    let slow_answer = "SELECT 2 AS answer FROM pg_sleep(0.5)";
    for (limit, first, second, answer, end) in [
        (long, ANSWERS, FAILS, Some(1), None),
        (long, TAKES_LONG, ANSWERS, Some(1), Some(Second::Won)),
        (long, slow_answer, TAKES_LONG, Some(2), Some(Second::Lost)),
        (long, slow_answer, FAILS, Some(2), Some(Second::Lost)),
        (long, FAILS, ANSWERS, None, None),
        (short, TAKES_LONG, FAILS, None, Some(Second::NoAnswer)),
        (short, TAKES_LONG, TAKES_LONG, None, Some(Second::NoAnswer)),
    ] {
        let case = format!("{first}, {second}");
        let since = Real::now();
        let read = server.read(limit, first, second).await;
        assert!(since.elapsed() < SOON, "{case}: {:?}", since.elapsed());
        // Whoever has rows finds nothing of the read in PostgreSQL. After an error, its connections are
        // closed, and PostgreSQL notices that within a second or so.
        while !server.busy().await.is_empty() {
            assert!(read.is_err(), "{case}: {:?}", server.busy().await);
            assert!(since.elapsed() < SOON, "{case}: {:?}", server.busy().await);
            sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(read.as_ref().ok(), answer.as_ref(), "{case}: {read:?}");
        let is_at_the_limit = matches!(read, Err(BoundedError::TimedOut));
        assert_eq!(is_at_the_limit, limit == short, "{case}: {read:?}");
        assert_eq!(server.end_of_the_second(), end, "{case}");

        let next = server.read(SOON, TAKES_LONG, ANSWERS).await;
        assert_eq!(next.ok(), Some(1), "the read after {case}");
        assert_eq!(server.end_of_the_second(), Some(Second::Won));
    }
}

/// The limit counts from the start of the read, and not anew for the second statement.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn both_statements_have_one_limit() {
    let server = Server::start(2).await;
    let limit = SECOND_AFTER * 10;
    let since = Real::now();
    let read = server.read(limit, TAKES_LONG, TAKES_LONG).await;
    let took = since.elapsed();
    assert!(matches!(read, Err(BoundedError::TimedOut)), "{read:?}");
    assert!(
        took >= limit && took < limit + SECOND_AFTER * 5,
        "took {took:?}"
    );
}

/// Then its connection is closed. PostgreSQL notices that within a second or so.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_loser_that_ignores_a_cancel_keeps_no_connection() {
    let mut server = Server::start(2).await;
    for (first, second, answer) in [
        (IGNORES_A_CANCEL, ANSWERS, 1),
        ("SELECT 2 AS answer FROM pg_sleep(0.5)", IGNORES_A_CANCEL, 2),
    ] {
        // An endless cancel can spend the deadline either before or just after the winner
        // gets its snapshot back. Check the whole read before that deadline.
        let read = tokio::time::timeout(SOON, server.read(SOON * 2, first, second))
            .await
            .expect("cancel held up the read");
        assert_eq!(read.expect("an answer"), answer);
        let next = server.read(SOON, TAKES_LONG, ANSWERS).await;
        assert_eq!(next.expect("the next answer"), 1);
        let since = Real::now();
        while !server.busy().await.is_empty() {
            assert!(since.elapsed() < SOON, "{:?}", server.busy().await);
            sleep(Duration::from_millis(20)).await;
        }
    }
}

/// PostgreSQL looks at who logged in. So a superuser who then takes a smaller role on may not cancel
/// what their own other connection does. Then that connection is closed, and the answer stays.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_cancel_that_is_refused_takes_no_answer_away() {
    let smaller = |options: PgConnectOptions| options.options([("role", "pg_monitor")]);
    let mut server = Server::with(2, smaller).await;
    let slow_answer = "SELECT 2 AS answer FROM pg_sleep(0.5)";
    for (first, second, answer, end) in [
        (TAKES_LONG, ANSWERS, 1, Second::Won),
        (slow_answer, TAKES_LONG, 2, Second::Lost),
    ] {
        let since = Real::now();
        let read = server.read(SOON, first, second).await;
        assert_eq!(read.expect("the answer"), answer);
        assert_eq!(server.end_of_the_second(), Some(end));
        while !server.busy().await.is_empty() {
            assert!(since.elapsed() < SOON, "{:?}", server.busy().await);
            sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Nobody has a second statement then, and the first one goes on alone.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_pool_of_one_connection_has_no_second_statement() {
    let mut server = Server::start(1).await;
    let first = "SELECT 2 AS answer FROM pg_sleep(0.5)";
    let read = server.read(SOON, first, ANSWERS).await;
    assert_eq!(read.expect("an answer"), 2);
    assert_eq!(server.end_of_the_second(), Some(Second::NotStarted));
    assert_eq!(server.busy().await, []);
}

/// Whoever gets the connection next would have other plans, and nobody would see why.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_setting_is_off_for_one_read_only() {
    const READ: &str = "SELECT pg_backend_pid() AS backend, \
        current_setting('enable_seqscan') AS seqscan, current_setting('enable_sort') AS sort";
    let of_each_read: [(&'static [&'static str], [&str; 2]); 3] = [
        (&["enable_seqscan", "enable_sort"], ["off", "off"]),
        (&[], ["on", "on"]),
        (&["enable_sort"], ["on", "off"]),
    ];
    // With one connection, the next read has the same one.
    let server = Server::start(1).await;
    let mut backends = Vec::new();
    for (without, wanted) in of_each_read {
        let statement = || Statement {
            query: sqlx::query(READ),
            without,
        };
        let until = Instant::now() + SOON;
        let answer = server.racer.fetch_all(until, statement(), statement());
        let (rows, snapshot) = answer.await.expect("an answer");
        snapshot.end().await.expect("the end");
        let row = &rows[0];
        let settings: [String; 2] = [row.get("seqscan"), row.get("sort")];
        assert_eq!(
            settings, wanted,
            "the settings of a read without {without:?}"
        );
        backends.push(row.get::<i32, _>("backend"));
    }
    backends.dedup();
    assert_eq!(backends.len(), 1, "the reads had several connections");
}
