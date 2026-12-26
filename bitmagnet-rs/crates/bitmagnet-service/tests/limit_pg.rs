//! What a search that nobody waits for any more leaves behind in PostgreSQL. Needs a real server:
//!
//! ```sh
//! BITMAGNET_SEARCH_TEST_DATABASE_URL=postgres://... \
//!     cargo test -p bitmagnet-service --test limit_pg -- --ignored
//! ```
//!
//! Spock's driver can't see it. It asks what a client gets, and that is the same error at the same
//! time if only the client gives up.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bitmagnet_service::{Error, PathsearchMetrics, Search, Service, Settings, TorrentQuery};
use clap::Parser as _;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection as _, PgConnection, PgPool};
use tokio::sync::Mutex;

/// One test locks a table that the other one reads.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// How long PostgreSQL may take to notice, on a busy machine.
const SOON: Duration = Duration::from_secs(10);
/// The statements of this service that begin like this and wait for the locked table.
const WAITING: &str = "SELECT count(*) FROM pg_stat_activity \
    WHERE datname = current_database() AND application_name = 'limit_pg' \
      AND state = 'active' AND wait_event_type = 'Lock' AND starts_with(query, $1)";
const ANY: &str = "";
/// The two for the page of a search.
const FIRST: &str = "SELECT torrent_contents.id AS id,";
const SECOND: &str = "WITH page AS (";

#[derive(clap::Parser)]
struct Flags {
    #[command(flatten)]
    search: Settings,
}

fn database() -> PgConnectOptions {
    std::env::var("BITMAGNET_SEARCH_TEST_DATABASE_URL")
        .expect("set BITMAGNET_SEARCH_TEST_DATABASE_URL")
        .parse()
        .expect("a URL")
}

fn start(pool: PgPool, settings: &[&str]) -> Service {
    let flags = Flags::parse_from([&["limit_pg"], settings].concat());
    let metrics = Arc::new(PathsearchMetrics::default());
    Service::start(pool, &flags.search, metrics).expect("these settings fit together")
}

async fn waiting(admin: &mut PgConnection, beginning: &str) -> i64 {
    sqlx::query_scalar(WAITING)
        .bind(beginning)
        .fetch_one(admin)
        .await
        .expect("pg_stat_activity")
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
async fn after_the_answer_no_search_still_runs() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let options = database();
    let mut admin = PgConnection::connect_with(&options).await.expect("connect");
    let mut owner = PgConnection::connect_with(&options).await.expect("connect");
    // The client of the second search leaves long before its time is over. The third one should
    // ask a path index, which is not there.
    for (limit, client_leaves, path_index) in [
        ("3s", false, false),
        ("10m", true, false),
        ("3s", false, true),
    ] {
        let pool = PgPoolOptions::new()
            .connect_with(options.clone().application_name("limit_pg"))
            .await
            .expect("connect");
        let mut settings = vec![
            "--search-time-limit",
            limit,
            "--pathsearch-route-timeout=500ms",
            "--search-second-after=50ms",
        ];
        if path_index {
            settings.extend(["--pathsearch-enabled", "--pathsearch-address=127.0.0.1:1"]);
        }
        let service = Arc::new(start(pool, &settings));

        // Nobody can read the table, so each statement waits until somebody ends it.
        let mut lock = owner.begin().await.expect("begin");
        sqlx::query("LOCK TABLE torrent_contents IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await
            .expect("lock");
        let searches = Arc::clone(&service);
        let query = TorrentQuery {
            text: Some("nebula".to_owned()),
            ..TorrentQuery::default()
        };
        let search = tokio::spawn(async move { searches.torrents(query).await });
        let since = Instant::now();
        while waiting(&mut admin, FIRST).await == 0 || waiting(&mut admin, SECOND).await == 0 {
            assert!(
                since.elapsed() < SOON,
                "a statement hasn't reached PostgreSQL"
            );
            assert!(
                !search.is_finished(),
                "the search has ended, and not both of its statements ran"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        if client_leaves {
            search.abort();
            assert!(search.await.expect_err("aborted").is_cancelled());
        } else {
            let answer = search.await.expect("no panic");
            assert!(matches!(answer, Err(Error::TimedOut)), "{answer:?}");
        }
        let since = Instant::now();
        loop {
            let left = waiting(&mut admin, ANY).await;
            if left == 0 {
                break;
            }
            let after = since.elapsed();
            assert!(after < SOON, "{left} still run {after:?} after the answer");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        lock.rollback().await.expect("give the table back");
        // Until here it goes on living, as it does in a server.
        drop(service);
    }
}

/// Counting can take long, and then a page of another search must not wait for it.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
async fn a_page_is_found_while_all_other_connections_are_busy() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let one = PgPoolOptions::new().max_connections(1);
    let pool = one.connect_with(database()).await.expect("connect");
    let service = start(pool.clone(), &[]);
    let _busy = pool.acquire().await.expect("the only one");

    let query = TorrentQuery {
        text: Some("nebula".to_owned()),
        total_count: false,
        ..TorrentQuery::default()
    };
    let answer = tokio::time::timeout(SOON, service.torrents(query)).await;
    answer.expect("in time").expect("a page");
}

/// Change both fields while the detail query is reading. A new count paired with
/// the old name is an answer that never existed, even for an instant.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
async fn the_name_and_file_count_are_from_one_snapshot() {
    use bitmagnet_model::InfoHash;
    use bitmagnet_service::catalog::Catalog;

    let _alone = ONE_AT_A_TIME.lock().await;
    let options = database();
    let mut admin = PgConnection::connect_with(&options).await.expect("connect");
    let mut owner = PgConnection::connect_with(&options).await.expect("connect");
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options.application_name("limit_pg"))
        .await
        .expect("connect");
    // This view is local to the reader. Its subquery waits only after PostgreSQL
    // has taken the snapshot for the name. The counts use the ordinary tables.
    sqlx::query(
        "CREATE TEMP VIEW metadata_sources AS SELECT 'key' AS key, 'name' AS name \
         FROM pg_advisory_xact_lock(383, 1)",
    )
    .execute(&pool)
    .await
    .expect("gate the first query");
    let hash = InfoHash::from_slice(&[0x83; 20]).expect("a hash");
    sqlx::query(
        "WITH added AS (INSERT INTO torrents \
            (info_hash, name, size, private, files_status, created_at, updated_at) \
            VALUES ($1, 'before', 1, false, 'multi', now(), now()) RETURNING info_hash) \
         INSERT INTO torrent_file_summary (info_hash, file_count) SELECT info_hash, 3 FROM added",
    )
    .bind(hash.as_slice())
    .execute(&mut admin)
    .await
    .expect("a count in the summary");
    let mut write = owner.begin().await.expect("begin");
    sqlx::query("SELECT pg_advisory_xact_lock(383, 1)")
        .execute(&mut *write)
        .await
        .expect("close the gate");
    let catalog = Catalog::new(pool, SOON);
    let reading = catalog.clone();
    let first = tokio::spawn(async move { reading.torrent(hash).await });
    let since = Instant::now();
    while waiting(&mut admin, ANY).await == 0 {
        assert!(
            !first.is_finished() && since.elapsed() < SOON,
            "no waiting read"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let changed =
        sqlx::query("UPDATE torrents SET name = 'after', files_count = 11 WHERE info_hash = $1")
            .bind(hash.as_slice())
            .execute(&mut *write)
            .await
            .expect("change both");
    assert_eq!(changed.rows_affected(), 1);
    write.commit().await.expect("open the gate");
    let before = first.await.expect("joined");
    let after = catalog.torrent(hash).await;
    let removed = sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
        .bind(hash.as_slice())
        .execute(&mut admin)
        .await
        .expect("remove the torrent");
    assert_eq!(removed.rows_affected(), 1);
    assert!(catalog.torrent(hash).await.expect("third read").is_none());
    let before = before.expect("first read").expect("present");
    let after = after.expect("second read").expect("present");
    assert_eq!(
        (after.name.as_str(), after.files_count),
        ("after", Some(11))
    );
    assert_eq!(
        (before.name.as_str(), before.files_count),
        ("before", Some(3))
    );
}
