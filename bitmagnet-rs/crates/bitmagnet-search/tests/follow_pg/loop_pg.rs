//! The loop as the server runs it: `spawn_follow_loop`, its clock and its files.

use bitmagnet_search::pathsearch::watermark::current_epoch;
use tracing_subscriber::layer::SubscriberExt;

use super::fixture::*;

/// The limit on every read.
const CAP: usize = 2;

/// Index torrents `1..=torrents`, change the database, then run the loop for two
/// ticks, restart it, and compare the watermark, the hits and PostgreSQL.
async fn catches_up_after(torrents: u32, change: impl AsyncFnOnce(&sqlx::PgPool, i64)) {
    let ticks = Ticks::default();
    let _logs =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(ticks.clone()));
    tracing::callsite::rebuild_interest_cache();
    let pool = empty_database().await;
    let dir = tempfile::tempdir().expect("a directory for the index");
    let begin = current_epoch() - 600;
    for number in 1..=torrents {
        put_torrent(&pool, number, &format!("old{number}"), begin + 10).await;
        set_content_type(&pool, number, None, begin + 10).await;
    }
    set_watermark(dir.path(), begin);
    let running = start(dir.path(), CAP).await;
    let indexed = || watermark(dir.path()).is_some_and(|epoch| epoch >= begin + 10);
    assert!(within(20, indexed).await, "the first window is indexed");
    assert_eq!(found(&running.server).await.len(), torrents as usize);
    stop(running).await;

    // Everything below happens in the window that the next tick reads.
    let changed_at = begin + 100;
    set_watermark(dir.path(), begin + 50);
    change(&pool, changed_at).await;

    let mut report = Vec::new();
    for run in ["first run", "after a restart"] {
        let (complete, failed) = (ticks.complete(), ticks.failed());
        let running = start(dir.path(), CAP).await;
        let two_ticks = || ticks.complete() + ticks.failed() >= complete + failed + 2;
        assert!(within(20, two_ticks).await, "two ticks end");
        report.push(format!(
            "{run}: {} ticks complete, {} failed, watermark at change{:+}, hits {:?}",
            ticks.complete() - complete,
            ticks.failed() - failed,
            watermark(dir.path()).expect("a watermark") - changed_at,
            found(&running.server).await.values().collect::<Vec<_>>(),
        ));
        stop(running).await;
    }
    let server = bitmagnet_search::SearchServer::open(&dir.path().join("index")).expect("reopen");
    let (found, expected) = (found(&server).await, expected(&pool).await);
    let report = format!(
        "{}\nPostgreSQL: {:?}",
        report.join("\n"),
        expected.values().collect::<Vec<_>>()
    );
    println!("{report}");
    assert_eq!(
        found, expected,
        "the index is not what PostgreSQL holds\n{report}"
    );
    assert!(
        watermark(dir.path()).expect("a watermark") > changed_at,
        "the watermark is stuck before the change\n{report}"
    );
}

#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn three_deletions_at_one_time_and_a_cap_of_two() {
    catches_up_after(4, async |pool, at| {
        delete(pool, &[1, 2, 3], at).await;
        put_torrent(pool, 4, "new4", at + 1).await;
    })
    .await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn exactly_as_many_deletions_as_the_cap() {
    catches_up_after(3, async |pool, at| delete(pool, &[1, 2], at).await).await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_window_without_changes() {
    catches_up_after(1, async |_, _| {}).await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn deleted_added_again_and_deleted() {
    catches_up_after(4, async |pool, at| {
        // 1 comes back and goes again, 2 comes back and stays, 3 and 4 go.
        delete(pool, &[1, 2, 3, 4], at).await;
        for number in [1, 2] {
            put_torrent(pool, number, "again", at + 1).await;
            set_content_type(pool, number, Some("movie"), at + 1).await;
        }
        delete(pool, &[1], at + 2).await;
    })
    .await;
}

/// Go writes the classification to the sidecar itself. Without Go, only the
/// follower can bring it in, and the row may come long after the torrent.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn classified_long_after_the_torrent_was_added() {
    catches_up_after(2, async |pool, at| {
        set_content_type(pool, 1, Some("movie"), at).await;
        put_torrent(pool, 3, "new3", at - 60).await;
        set_content_type(pool, 3, Some("movie"), at).await;
    })
    .await;
}

/// The index holds only v1 hashes. A deleted v2 torrent leaves a 32-byte row.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_deleted_v2_torrent() {
    catches_up_after(2, async |pool, at| {
        sqlx::query("INSERT INTO deleted_torrents VALUES ($1, to_timestamp($2))")
            .bind(vec![7_u8; 32])
            .bind(at)
            .execute(pool)
            .await
            .expect("record a v2 deletion");
        delete(pool, &[1], at + 1).await;
    })
    .await;
}
