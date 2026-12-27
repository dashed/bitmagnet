//! Single cases of the follower that both indexes share: the path index's own stall,
//! the documented limits, and what an operator does about them.

use std::path::Path;
use std::process::Command;

use bitmagnet_db::DeletionsAfter;
use bitmagnet_search::follow::{FollowConfig, Follower};
use bitmagnet_search::pathsearch::watermark::current_epoch;
use bitmagnet_search::pathsearch::PathSearchServer;
use bitmagnet_search::SearchServer;
use sqlx::postgres::PgPoolOptions;
use sqlx::{Executor, PgPool};

use super::disk::{self, Commits};
use super::fixture::*;
use super::lane::*;

const BEGIN: i64 = 1_700_000_000;

/// Every read limit is two.
pub(super) fn small_pages() -> FollowConfig {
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
pub(super) async fn is_equal<I: Subject>(lane: &Lane<I>, pool: &PgPool) -> bool {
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

/// Whoever reads page by page counts on it. The time of the last update would put the torrent first.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_torrent_that_is_written_again_keeps_its_place_in_the_path_index() {
    let pool = empty_database().await;
    let mut lane = four_torrents::<PathSearchServer>(&pool).await;
    let before: Vec<_> = (1..=4).map(|number| (hash(number), BEGIN as u64)).collect();
    assert_eq!(times(lane.index()).await, before);

    put_torrent(&pool, 3, "old3", BEGIN + 10).await;
    lane.tick(BEGIN + 20, Trouble::None).await;
    assert_eq!(times(lane.index()).await, before, "after the follower");

    let rebuilt = backfilled::<PathSearchServer>(&pool).await;
    assert_eq!(times(rebuilt.index()).await, before, "after a backfill");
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

async fn prune(pool: &PgPool, upto: i64) -> u64 {
    let pruned = bitmagnet_db::prune_deleted_torrents(pool, upto).await;
    pruned.expect("prune")
}

/// Only a new index helps. The follower says so and stays where it is, also after a restart.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_deletion_pruned_before_it_is_read_needs_a_new_index() {
    async fn needs_a_new_index<I: Subject>() {
        let pool = empty_database().await;
        let mut lane = four_torrents::<I>(&pool).await;
        let before = lane.watermark();
        delete(&pool, &[1], BEGIN + 10).await;
        put_torrent(&pool, 2, "new2", BEGIN + 16).await;
        assert_eq!(prune(&pool, BEGIN + 15).await, 1);
        for _ in 0..2 {
            lane.tick(BEGIN + 20, Trouble::None).await;
            let Some(DeletionsAfter::Pruned { up_to }) = lane.deletions() else {
                panic!("{}: {:?}", I::NAME, lane.deletions());
            };
            assert!(up_to.starts_with("2023-11-1"), "{up_to}");
            assert_eq!(lane.watermark(), before, "{}", I::NAME);
            lane.start();
        }

        let mut rebuilt = backfilled::<I>(&pool).await;
        rebuilt.tick(current_epoch(), Trouble::None).await;
        assert_eq!(rebuilt.deletions(), Some(&DeletionsAfter::AllThere));
        assert!(is_equal(&rebuilt, &pool).await, "{}", I::NAME);
    }
    needs_a_new_index::<SearchServer>().await;
    needs_a_new_index::<PathSearchServer>().await;
}

/// A follower that is behind, but not further than what was pruned, has missed nothing.
/// One second decides it: a window begins after the watermark.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_prune_of_what_was_read_stops_nobody() {
    let pool = empty_database().await;
    let mut lane = four_torrents::<SearchServer>(&pool).await;
    delete(&pool, &[1], BEGIN + 10).await;
    lane.tick(BEGIN + 10 + LAG, Trouble::None).await;
    assert_eq!(lane.watermark(), BEGIN + 10);
    delete(&pool, &[2], BEGIN + 11).await;
    assert_eq!(prune(&pool, BEGIN + 10).await, 1);
    lane.tick(BEGIN + 20, Trouble::None).await;
    assert_eq!(lane.watermark(), BEGIN + 20 - LAG);
    assert!(is_equal(&lane, &pool).await);
}

/// Migration 44 gives nobody a right. A follower whose role may not read the time of the last
/// prune must not go on as if there was none, or as if nobody could tell.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn without_the_right_to_look_the_follower_stays_where_it_is() {
    let pool = empty_database().await;
    let run = |sql: &'static str| sqlx::raw_sql(sql).execute(&pool);
    run("DO $$ BEGIN IF to_regrole('reads') IS NOT NULL THEN \
         DROP OWNED BY reads; DROP ROLE reads; END IF; END $$; \
         CREATE ROLE reads; GRANT USAGE ON SCHEMA public TO reads; \
         GRANT SELECT ON ALL TABLES IN SCHEMA public TO reads; \
         REVOKE SELECT ON deleted_torrents_pruned FROM reads")
    .await
    .expect("a role that only reads");
    let reads = PgPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                connection.execute("SET ROLE reads").await?;
                Ok(())
            })
        })
        .connect(&database_url())
        .await
        .expect("connect as that role");

    put_torrent(&pool, 1, "any", BEGIN).await;
    let mut lane = Lane::<SearchServer>::new(&reads, BEGIN - 1, small_pages());
    lane.tick(BEGIN + 20, Trouble::None).await;
    assert_eq!((lane.watermark(), lane.deletions()), (BEGIN - 1, None));

    run("GRANT SELECT ON deleted_torrents_pruned TO reads")
        .await
        .expect("grant");
    lane.tick(BEGIN + 20, Trouble::None).await;
    assert_eq!(lane.watermark(), BEGIN + 20 - LAG);
    assert_eq!(lane.deletions(), Some(&DeletionsAfter::AllThere));
    assert!(is_equal(&lane, &pool).await);

    for change in [
        "INSERT INTO deleted_torrents_pruned (up_to) VALUES (now())",
        "UPDATE deleted_torrents_pruned SET up_to = now()",
        "DELETE FROM deleted_torrents_pruned",
        "TRUNCATE deleted_torrents_pruned",
        "SELECT record_pruned_deletions()",
    ] {
        let refused = reads.execute(change).await.expect_err(change);
        let code = refused.as_database_error().and_then(|error| error.code());
        assert_eq!(code.as_deref(), Some("42501"), "{change}: {refused}");
    }
    drop(lane);
    reads.close().await;
    run("DROP OWNED BY reads; DROP ROLE reads")
        .await
        .expect("drop the role");
}

/// The follower goes on as before migration 44, and says that it can't tell.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn without_the_table_the_follower_goes_on_and_cannot_tell() {
    let pool = empty_database().await;
    let mut lane = four_torrents::<SearchServer>(&pool).await;
    delete(&pool, &[1], BEGIN + 10).await;
    lane.tick(BEGIN + 20, Trouble::NoTable("deleted_torrents_pruned"))
        .await;
    assert_eq!(lane.deletions(), Some(&DeletionsAfter::Unknown));
    assert_eq!(lane.watermark(), BEGIN + 20 - LAG);
    assert!(is_equal(&lane, &pool).await);
}

/// What the triggers of migration 44 remember, whoever prunes and in whatever way. The role
/// that prunes has no right on the table that has the time.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn every_prune_that_is_committed_leaves_its_time() {
    let pool = empty_database().await;
    let run = |sql: &'static str| sqlx::raw_sql(sql).execute(&pool);
    let up_to = || async {
        let read = "SELECT extract(epoch FROM up_to)::bigint FROM deleted_torrents_pruned";
        let at: Option<i64> = sqlx::query_scalar(read)
            .fetch_optional(&pool)
            .await
            .unwrap();
        at.map(|at| at - BEGIN)
    };
    for number in 1..=6 {
        put_torrent(&pool, number, "any", BEGIN).await;
        delete(&pool, &[number], BEGIN + i64::from(number)).await;
    }
    assert_eq!(up_to().await, None);
    assert_eq!(prune(&pool, BEGIN).await, 0);
    assert_eq!(up_to().await, None, "nothing was that old");

    prune(&pool, BEGIN + 2).await;
    assert_eq!(up_to().await, Some(2));

    let mut tx = pool.begin().await.unwrap();
    let pruned = bitmagnet_db::prune_deleted_torrents(&mut *tx, BEGIN + 5).await;
    assert_eq!(pruned.unwrap(), 3);
    tx.rollback().await.unwrap();
    assert_eq!(up_to().await, Some(2), "it was rolled back");

    // An older row, and one with a hash that no index has.
    run("INSERT INTO deleted_torrents VALUES \
         (decode(repeat('07', 20), 'hex'), to_timestamp(1)), \
         (decode(repeat('07', 32), 'hex'), now()); \
         DELETE FROM deleted_torrents WHERE get_byte(info_hash, 0) = 7")
    .await
    .unwrap();
    assert_eq!(up_to().await, Some(2));

    run(
        "CREATE ROLE prunes; GRANT SELECT, DELETE ON deleted_torrents TO prunes; \
         SET ROLE prunes; \
         DELETE FROM deleted_torrents WHERE deleted_at <= to_timestamp(1700000003); \
         RESET ROLE; DROP OWNED BY prunes; DROP ROLE prunes",
    )
    .await
    .unwrap();
    assert_eq!(up_to().await, Some(3), "by a role with no other right");

    run("TRUNCATE deleted_torrents").await.unwrap();
    assert_eq!(up_to().await, Some(6));
}

/// The watermark survives, on another filesystem perhaps, and nothing before it is lost.
/// Without a sync after the commit, the same steps lose a torrent for good.
///
/// It is a new torrent, which is classified later. The last commit then replaces no document
/// in either index, so Tantivy deletes no file. After a deletion it syncs the directory.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_power_cut_takes_back_nothing_that_the_watermark_covers() {
    async fn keeps_the_torrent<I: Subject>(commits: Commits) -> bool {
        let pool = empty_database().await;
        let mut lane = four_torrents::<I>(&pool).await;
        lane.set_commits(commits);
        put_torrent(&pool, 5, "new5", BEGIN + 10).await;
        lane.tick(BEGIN + 20, Trouble::None).await;
        set_content_type(&pool, 5, Some("movie"), BEGIN + 20).await;
        lane.tick(BEGIN + 30, Trouble::None).await;
        assert!(is_equal(&lane, &pool).await, "{}", I::NAME);

        lane.cut_power(false);
        assert_eq!(lane.watermark(), BEGIN + 30 - LAG, "{}", I::NAME);
        lane.tick(BEGIN + 40, Trouble::None).await;
        is_equal(&lane, &pool).await
    }
    assert!(keeps_the_torrent::<SearchServer>(Commits::Work).await);
    assert!(keeps_the_torrent::<PathSearchServer>(Commits::Work).await);
    assert!(!keeps_the_torrent::<SearchServer>(Commits::SkipTheSync).await);
    assert!(!keeps_the_torrent::<PathSearchServer>(Commits::SkipTheSync).await);
}

/// Searches will find the commit, but it is not on disk for certain. So the watermark waits,
/// and the next tick does the work again with the same writer.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn a_failed_sync_is_a_failed_commit() {
    async fn waits<I: Subject>() {
        let pool = empty_database().await;
        let mut lane = four_torrents::<I>(&pool).await;
        let before = lane.watermark();
        put_torrent(&pool, 1, "new1", BEGIN + 10).await;
        lane.tick(BEGIN + 20, Trouble::Refresh(0, Failure::SyncFails))
            .await;
        assert_eq!(lane.watermark(), before, "{}", I::NAME);
        lane.tick(BEGIN + 20, Trouble::None).await;
        assert_eq!(lane.watermark(), BEGIN + 20 - LAG, "{}", I::NAME);
        lane.cut_power(false);
        assert!(is_equal(&lane, &pool).await, "{} lost it", I::NAME);
    }
    waits::<SearchServer>().await;
    waits::<PathSearchServer>().await;
}

/// How many ticks without trouble it takes until the watermark is at the last window's end.
async fn ticks_to_the_end<I: Subject>(lane: &mut Lane<I>, now: i64) -> Option<usize> {
    for ticks in 1..=20 {
        lane.tick(now, Trouble::None).await;
        if lane.watermark() == now - LAG {
            return Some(ticks);
        }
    }
    None
}

/// A commit that ends before its last step leaves files of deletions. The same work gets the
/// same names for them, and Tantivy writes no file twice. So these files must go, or the
/// follower would be stopped for good.
///
/// Usually they are gone when the next tick begins. A power cut can keep a file and lose that
/// Tantivy had listed it. Then each such file costs one more tick: it fails, which lists it.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn interrupted_commits_do_not_stop_the_follower() {
    /// Changes torrents 1 and 2, which are in two segments, in a commit that is interrupted.
    async fn interrupt<I: Subject>(lane: &mut Lane<I>, pool: &PgPool, now: i64, times: usize) {
        put_torrent(pool, 1, &format!("ver{now}a"), now - 1 - LAG).await;
        lane.tick(now - 1, Trouble::None).await;
        put_torrent(pool, 1, &format!("ver{now}b"), now - LAG).await;
        put_torrent(pool, 2, &format!("ver{now}b"), now - LAG).await;
        // A new writer counts from the last commit, and so will the one after it. One that has
        // already committed counts from one more, so its names would not come back.
        lane.start();
        for _ in 0..times {
            lane.tick(now, Trouble::Refresh(0, Failure::AtTheRename))
                .await;
        }
        assert_eq!(lane.watermark(), now - 1 - LAG, "{}", I::NAME);
    }

    async fn goes_on<I: Subject>() {
        let pool = empty_database().await;
        let mut lane = four_torrents::<I>(&pool).await;
        let left = |lane: &Lane<I>| disk::left_deletions(&lane.dir.path().join("index")).unwrap();

        // The disk is full for a while.
        let now = BEGIN + 20;
        interrupt(&mut lane, &pool, now, 3).await;
        assert_eq!(
            ticks_to_the_end(&mut lane, now).await,
            Some(1),
            "{}",
            I::NAME
        );

        // The process ends before it can clean up.
        let now = BEGIN + 30;
        interrupt(&mut lane, &pool, now, 1).await;
        lane.lose_power(false);
        assert_eq!(left(&lane), (2, 0), "{}", I::NAME);
        lane.start();
        assert_eq!(
            ticks_to_the_end(&mut lane, now).await,
            Some(1),
            "{}",
            I::NAME
        );

        let now = BEGIN + 40;
        interrupt(&mut lane, &pool, now, 1).await;
        lane.lose_power(true);
        assert_eq!(left(&lane), (0, 2), "{}", I::NAME);
        lane.start();
        assert_eq!(
            ticks_to_the_end(&mut lane, now).await,
            Some(3),
            "{}",
            I::NAME
        );
        assert!(is_equal(&lane, &pool).await, "{}", I::NAME);
    }
    goes_on::<PathSearchServer>().await;
    goes_on::<SearchServer>().await;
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
    let index = SearchServer::open(&lane.dir.path().join("index")).expect("open the index");
    let config = FollowConfig {
        watermark_file: file.clone(),
        ..small_pages()
    };
    assert!(Follower::new(pool, index, config).is_err());
    assert_eq!(std::fs::read_to_string(&file).expect("the file"), "");
}
