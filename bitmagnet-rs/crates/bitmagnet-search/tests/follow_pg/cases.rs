//! Single cases of the follower that both indexes share: the path index's own stall,
//! the documented limits, and what an operator does about them.

use std::path::Path;
use std::process::Command;

use bitmagnet_search::follow::{FollowConfig, Follower};
use bitmagnet_search::pathsearch::watermark::current_epoch;
use bitmagnet_search::pathsearch::PathSearchServer;
use bitmagnet_search::SearchServer;
use sqlx::PgPool;

use super::fixture::*;
use super::lane::*;

const BEGIN: i64 = 1_700_000_000;

/// Every read limit is two.
fn small_pages() -> FollowConfig {
    FollowConfig {
        batch_size: 2,
        key_page_size: 2,
        ..FollowConfig::default()
    }
}

/// An index of torrents `1..=4`, which were added and classified at `BEGIN`.
async fn four_torrents<I: Subject>(pool: &PgPool) -> Lane<I> {
    for number in 1..=4 {
        put_torrent(pool, number, &format!("old{number}"), BEGIN).await;
        set_content_type(pool, number, None, BEGIN).await;
    }
    let mut lane = Lane::new(pool, BEGIN - 1, small_pages());
    lane.tick(BEGIN + LAG, Trouble::None).await;
    assert!(is_equal(&lane, pool).await, "the four are indexed");
    lane
}

/// Whether a search finds what PostgreSQL has.
async fn is_equal<I: Subject>(lane: &Lane<I>, pool: &PgPool) -> bool {
    let torrents = truth(pool).await;
    lane.index().finds(&torrents).await == I::wants(&torrents)
}

/// The path server had a loop of its own, which stopped at exactly the limit.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn the_path_index_passes_as_many_deletions_as_its_limit_and_more() {
    for deletions in [vec![1, 2], vec![1, 2, 3]] {
        let pool = empty_database().await;
        let mut lane = four_torrents::<PathSearchServer>(&pool).await;
        delete(&pool, &deletions, BEGIN + 10).await;
        lane.tick(BEGIN + 20, Trouble::None).await;
        assert_eq!(lane.watermark(), BEGIN + 20 - LAG, "{deletions:?}");
        assert!(is_equal(&lane, &pool).await, "{deletions:?}");
    }
}

/// A known limit. A change that becomes visible after its window has been read stays
/// out of the index, until the torrent changes again or the watermark is set back.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_commit_later_than_the_lag_is_missed_until_a_rewind() {
    let pool = empty_database().await;
    let mut lane = four_torrents::<SearchServer>(&pool).await;
    lane.tick(BEGIN + 20, Trouble::None).await;
    delete(&pool, &[1], BEGIN + 10).await;
    lane.tick(BEGIN + 30, Trouble::None).await;
    assert!(!is_equal(&lane, &pool).await, "the deletion is missed");

    lane.stop();
    set_watermark(lane.dir.path(), BEGIN + 5);
    lane.start();
    lane.tick(BEGIN + 30, Trouble::None).await;
    assert!(is_equal(&lane, &pool).await, "the rewind applies it");
}

/// A known limit, for which only a new index helps.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_deletion_pruned_before_it_is_read_needs_a_new_index() {
    let pool = empty_database().await;
    let mut lane = four_torrents::<SearchServer>(&pool).await;
    delete(&pool, &[1], BEGIN + 10).await;
    let pruned = bitmagnet_db::prune_deleted_torrents(&pool, BEGIN + 15).await;
    assert_eq!(pruned.expect("prune"), 1);
    lane.tick(BEGIN + 20, Trouble::None).await;
    assert!(!is_equal(&lane, &pool).await, "the document stays");

    let mut rebuilt = backfilled::<SearchServer>(&pool).await;
    rebuilt.tick(current_epoch(), Trouble::None).await;
    assert!(is_equal(&rebuilt, &pool).await);
}

/// The index and the watermark that the real backfill leaves, with a follower on them.
/// It needs a directory that no server has used: a stopped one may still create a lock file,
/// because Tantivy's reader does not wait for the thread that reloads it.
async fn backfilled<I: Subject>(pool: &PgPool) -> Lane<I> {
    let dir = tempfile::tempdir().expect("a directory for the index");
    backfill::<I>(dir.path());
    Lane::open(pool, dir, small_pages())
}

fn backfill<I: Subject>(dir: &Path) {
    let status = Command::new(I::BACKFILL)
        .args(["--postgres-dsn", &database_url(), "--index-path"])
        .arg(dir.join("index"))
        .arg("--watermark-file")
        .arg(dir.join("watermark"))
        .stdout(std::process::Stdio::null())
        .status()
        .expect("run the backfill");
    assert!(status.success());
}

/// What changes while a backfill runs, or before the server starts, is not lost.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_backfill_hands_over_to_the_follower() {
    async fn hands_over<I: Subject>() {
        let pool = empty_database().await;
        four_torrents::<I>(&pool).await;
        let started_at = current_epoch();
        let mut lane = backfilled::<I>(&pool).await;
        assert!(lane.watermark() < started_at, "{}", I::NAME);

        // As if this had been committed after the scan passed torrent 1.
        delete(&pool, &[1], started_at).await;
        lane.tick(started_at + 60, Trouble::None).await;
        assert!(is_equal(&lane, &pool).await, "{}", I::NAME);

        // Over an index that has documents, a backfill claims nothing: it does not see
        // which of them belong to deleted torrents.
        let watermark = lane.watermark();
        lane.stop();
        backfill::<I>(lane.dir.path());
        assert_eq!(lane.watermark(), watermark, "{}", I::NAME);
    }
    hands_over::<SearchServer>().await;
    hands_over::<PathSearchServer>().await;
}

/// To start at the present would skip the changes since the lost time without a word.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_spoiled_watermark_stops_the_start() {
    let pool = empty_database().await;
    let mut lane = four_torrents::<SearchServer>(&pool).await;
    lane.stop();
    let file = lane.dir.path().join("watermark");
    std::fs::write(&file, "").expect("spoil the file");
    let index = <SearchServer as Subject>::open(&lane.dir.path().join("index"));
    let config = FollowConfig {
        watermark_file: file.clone(),
        ..small_pages()
    };
    assert!(Follower::new(pool, index, config).is_err());
    assert_eq!(std::fs::read_to_string(&file).expect("the file"), "");
}
