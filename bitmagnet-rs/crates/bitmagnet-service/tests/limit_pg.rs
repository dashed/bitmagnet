//! What a search that ran out of time leaves behind in PostgreSQL. Needs a real server:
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

use bitmagnet_service::{Error, PathsearchMetrics, Service, Settings, TorrentQuery, TorrentSearch};
use clap::Parser as _;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection as _, PgConnection};

/// How long PostgreSQL may take to notice, on a busy machine.
const SOON: Duration = Duration::from_secs(10);
/// The searches of this service, which wait for the locked table.
const WAITING: &str = "SELECT count(*) FROM pg_stat_activity \
    WHERE datname = current_database() AND application_name = 'limit_pg' \
      AND state = 'active' AND wait_event_type = 'Lock'";

#[derive(clap::Parser)]
struct Flags {
    #[command(flatten)]
    search: Settings,
}

async fn waiting(admin: &mut PgConnection) -> i64 {
    sqlx::query_scalar(WAITING)
        .fetch_one(admin)
        .await
        .expect("pg_stat_activity")
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
async fn after_the_answer_no_search_still_runs() {
    let options: PgConnectOptions = std::env::var("BITMAGNET_SEARCH_TEST_DATABASE_URL")
        .expect("set BITMAGNET_SEARCH_TEST_DATABASE_URL")
        .parse()
        .expect("a URL");
    let mut admin = PgConnection::connect_with(&options).await.expect("connect");
    let mut owner = PgConnection::connect_with(&options).await.expect("connect");
    let pool = PgPoolOptions::new()
        .connect_with(options.application_name("limit_pg"))
        .await
        .expect("connect");
    let flags = Flags::parse_from([
        "limit_pg",
        "--search-time-limit=1s",
        "--pathsearch-route-timeout=500ms",
    ]);
    let service = Service::start(pool, &flags.search, Arc::new(PathsearchMetrics::default()))
        .expect("these settings fit together");

    // Nobody can read the table, so each search waits until somebody ends it.
    let mut lock = owner.begin().await.expect("begin");
    sqlx::query("LOCK TABLE torrent_contents IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("lock");
    let search = tokio::spawn(async move {
        let answer = service.search(TorrentQuery::default()).await;
        // It goes on living, as it does in a server.
        (answer, service)
    });
    let since = Instant::now();
    while waiting(&mut admin).await == 0 {
        assert!(since.elapsed() < SOON, "no search has reached PostgreSQL");
        assert!(
            !search.is_finished(),
            "the search has ended without waiting"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let (answer, _service) = search.await.expect("no panic");
    assert!(matches!(answer, Err(Error::TimedOut)), "{answer:?}");
    let since = Instant::now();
    loop {
        let left = waiting(&mut admin).await;
        if left == 0 {
            break;
        }
        let after = since.elapsed();
        assert!(after < SOON, "{left} still run {after:?} after the answer");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    lock.rollback().await.expect("give the table back");
}
