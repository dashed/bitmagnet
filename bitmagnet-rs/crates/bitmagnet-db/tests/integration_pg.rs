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

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use bitmagnet_db::{
    connect, ping, stream_torrents_for_index, stream_torrents_with_files, DbConfig,
};

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn connect_ping_and_stream() {
    let cfg = DbConfig::from_env().expect("config from env");
    let pool = connect(&cfg).await.expect("connect");
    ping(&pool).await.expect("ping");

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
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_cut_off_begin_does_not_swallow_the_next_write() {
    let mut cfg = DbConfig::from_env().expect("config from env");
    let observer = connect(&cfg).await.expect("connect the observer");
    sqlx::query("CREATE TABLE IF NOT EXISTS cut_off_begin_test (polls integer)")
        .execute(&observer)
        .await
        .expect("create the scratch table");
    // The write must get the connection that the cut-off `BEGIN` used.
    cfg.max_connections = 1;
    let (mut cut_off, mut lost) = (0, Vec::new());
    for polls in 1..=8 {
        let pool = connect(&cfg).await.expect("connect");
        let mut finished = false;
        {
            let mut begin = pin!(pool.begin());
            for _ in 0..polls {
                if poll_fn(|cx| Poll::Ready(begin.as_mut().poll(cx)))
                    .await
                    .is_ready()
                {
                    finished = true;
                    break;
                }
                // Let the answer to this round trip arrive.
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        cut_off += usize::from(!finished);
        sqlx::query("INSERT INTO cut_off_begin_test VALUES ($1)")
            .bind(polls)
            .execute(&pool)
            .await
            .expect("the write reports success");
        pool.close().await;
        let kept: i64 =
            sqlx::query_scalar("SELECT count(*) FROM cut_off_begin_test WHERE polls = $1")
                .bind(polls)
                .fetch_one(&observer)
                .await
                .expect("read the write back");
        if kept == 0 {
            lost.push(polls);
        }
    }
    sqlx::query("DROP TABLE cut_off_begin_test")
        .execute(&observer)
        .await
        .expect("drop the scratch table");
    assert!((2..8).contains(&cut_off), "cut off {cut_off} of 8");
    assert!(lost.is_empty(), "lost after this many polls: {lost:?}");
}
