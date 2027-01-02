//! DB-gated smoke test for the public path. Ignored by default (there is no
//! live database in CI / `cargo test`); run it against a real server with:
//!
//! ```sh
//! BITMAGNET_POSTGRES_DSN=postgres://postgres@localhost/bitmagnet \
//!   cargo test -p bitmagnet-db -- --ignored
//! ```
//!
//! It exercises connect → ping → first page of `stream_torrents_with_files` →
//! blob decode, and checks that keyset pagination advances past the last hash.

mod support;

use std::pin::pin;
use std::time::Duration;

use bitmagnet_db::{
    connect, ping, stream_torrents_for_index, stream_torrents_with_files, DbConfig,
};
use sqlx::postgres::PgPoolOptions;
use support::Proxy;

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn connect_ping_and_stream() {
    let cfg = DbConfig::from_env().expect("config from env");
    let pool = connect(&cfg).await.expect("connect");
    ping(&pool).await.expect("ping");
    let provenance = support::stock_pg::verify_stock_server(&pool)
        .await
        .expect("stock PostgreSQL server");
    tracing::info!(%provenance, "verified live test PostgreSQL server");

    let page = stream_torrents_with_files(&pool, None, 5)
        .await
        .expect("stream first page");

    for row in &page {
        // A present blob must decode; an absent one yields no files.
        let files = row.files().expect("decode files blob");
        if row.files_data.is_none() {
            assert!(files.is_empty());
        }
    }

    // Keyset pagination: the next page must start strictly after the last hash.
    if let Some(last) = page.last() {
        let next = stream_torrents_with_files(&pool, Some(&last.info_hash), 5)
            .await
            .expect("stream second page");
        if let Some(first_next) = next.first() {
            assert!(first_next.info_hash > last.info_hash);
        }
    }
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn stream_for_index_decodes_and_paginates() {
    let cfg = DbConfig::from_env().expect("config from env");
    let pool = connect(&cfg).await.expect("connect");

    let page = stream_torrents_for_index(&pool, None, 5)
        .await
        .expect("stream first index page");

    for row in &page {
        // id is the composite doc_id (hex:type:source:id).
        assert!(row.id.contains(':'), "doc_id must be composite: {}", row.id);
        // A present blob must decode; an absent one yields no files.
        let files = row.files().expect("decode files blob");
        if row.files_data.is_none() {
            assert!(files.is_empty());
        }
    }

    // Keyset pagination on tc.id: the next page starts strictly after the last id.
    if let Some(last) = page.last() {
        let next = stream_torrents_for_index(&pool, Some(&last.id), 5)
            .await
            .expect("stream second index page");
        if let Some(first_next) = next.first() {
            assert!(first_next.id > last.id);
        }
    }
}

/// sqlx 0.9.0 put a connection whose `BEGIN` was cut off back in the pool with
/// the transaction open. The next plain statement then reported success, and
/// its write was lost when the connection closed.
///
/// `begin` is cut off at each answer that it waits for, one after the other.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_cut_off_begin_does_not_swallow_the_next_write() {
    tokio::time::timeout(Duration::from_secs(60), cut_off_begins())
        .await
        .expect("no step waits for ever");
}

async fn cut_off_begins() {
    const CLIENT: &str = "cut-off-begin-test";
    let cfg = DbConfig::from_env().expect("config from env");
    let observer = connect(&cfg).await.expect("connect the observer");
    sqlx::query("CREATE TABLE IF NOT EXISTS cut_off_begin_test (answers bigint)")
        .execute(&observer)
        .await
        .expect("create the scratch table");
    let (mut open_transactions, mut lost) = (0, Vec::new());
    for answers in 0_usize.. {
        let options = observer.connect_options().as_ref().clone();
        let (proxy, options) = Proxy::start(options.application_name(CLIENT)).await;
        let pool = PgPoolOptions::new()
            // The write must get the connection that the cut-off `BEGIN` used.
            .max_connections(1)
            .connect_with(options)
            .await
            .expect("connect through the proxy");
        proxy.hold_after(answers);
        let finished = {
            let mut begin = pin!(pool.begin());
            let finished = tokio::select! {
                begun = &mut begin => begun.map(|_| true).expect("begin"),
                () = proxy.holds.notified() => false,
            };
            if !finished {
                open_transactions += sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM pg_stat_activity \
                     WHERE application_name = $1 AND state = 'idle in transaction'",
                )
                .bind(CLIENT)
                .fetch_one(&observer)
                .await
                .expect("look for an open transaction");
            }
            finished
        };
        proxy.open();
        let id = i64::try_from(answers).expect("a small number");
        sqlx::query("INSERT INTO cut_off_begin_test VALUES ($1)")
            .bind(id)
            .execute(&pool)
            .await
            .expect("the write reports success");
        pool.close().await;
        let kept: i64 =
            sqlx::query_scalar("SELECT count(*) FROM cut_off_begin_test WHERE answers = $1")
                .bind(id)
                .fetch_one(&observer)
                .await
                .expect("read the write back");
        if kept == 0 {
            lost.push(answers);
        }
        if finished {
            break;
        }
    }
    sqlx::query("DROP TABLE cut_off_begin_test")
        .execute(&observer)
        .await
        .expect("drop the scratch table");
    assert_eq!(
        open_transactions, 1,
        "one cut must leave PostgreSQL's transaction open"
    );
    assert!(
        lost.is_empty(),
        "lost when cut off after these answers: {lost:?}"
    );
}
