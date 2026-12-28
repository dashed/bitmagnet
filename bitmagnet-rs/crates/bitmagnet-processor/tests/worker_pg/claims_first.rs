//! The worker claims a job before it reads the job's torrents.
//!
//! A change of a torrent relies on that order: `ensure_process_torrent_jobs` adds no job if one
//! waits. `bitmagnet-lean/Bitmagnet/Queue/EnsureJob.lean` assumes the order of any worker, and
//! shows in `without_a_claim_first_a_change_is_lost` how a change gets lost without it.
//! `internal/queue/server/claims_first_integration_test.go` has the same two tests for Go.

use super::*;

const BEFORE: &str = "Synthetic Story.m4b";
const AFTER: &str = "Synthetic Story.epub";

/// One torrent, and a job for it that is due.
async fn one_job(pool: &PgPool) -> String {
    reset(pool).await;
    seed_torrent(pool, HASH_A, BEFORE, 60_000_000).await;
    enqueue(&QueueStore::new(pool.clone()), &supported_params(&[HASH_A])).await
}

pub(super) async fn lock(
    outside: &PgPool,
    table: &str,
) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut holder = outside.begin().await.expect("begin");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
    )))
    .execute(&mut *holder)
    .await
    .expect("lock the table");
    holder
}

/// Wait until somebody waits for this table.
pub(super) async fn until_one_waits_for(outside: &PgPool, table: &str) {
    for _ in 0..1_000 {
        let waits: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
               SELECT 1 FROM pg_locks JOIN pg_database ON pg_database.oid = pg_locks.database \
               WHERE datname = current_database() AND relation = $1::regclass AND NOT granted)",
        )
        .bind(table)
        .fetch_one(outside)
        .await
        .expect("read the locks");
        if waits {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the worker never asked for {table}");
}

async fn content_types(pool: &PgPool) -> Vec<Option<String>> {
    sqlx::query_scalar("SELECT content_type::text FROM torrent_contents ORDER BY id")
        .fetch_all(pool)
        .await
        .expect("read the torrent's contents")
}

#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_job_is_claimed_before_its_torrents_are_read() {
    let (pool, outside) = (connect().await, connect().await);
    let id = one_job(&pool).await;
    let holder = lock(&outside, "torrents").await;
    let worker = worker(&pool, fast_config());

    let look = async {
        until_one_waits_for(&outside, "torrents").await;
        let free = sqlx::query("SELECT id FROM queue_jobs WHERE id = $1 FOR UPDATE SKIP LOCKED")
            .bind(&id)
            .fetch_optional(&outside)
            .await
            .expect("look at the job");
        assert!(
            free.is_none(),
            "it reads the torrent of a job that it hasn't claimed"
        );
        holder.rollback().await.expect("release the torrents");
    };
    let (outcome, ()) = tokio::join!(worker.run_once(), look);

    outcome.expect("run the job");
    assert_eq!(job_row(&pool, &id).await.status, "processed");
    assert_eq!(content_types(&pool).await, [Some("audiobook".to_owned())]);
}

/// The worker is at its claim, and the torrent changes. It may have asked the database for other
/// things already, but it must not have read the torrent, or have a snapshot from then.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_change_that_commits_before_the_claim_is_read() {
    let (pool, outside) = (connect().await, connect().await);
    let id = one_job(&pool).await;
    let mut holder = lock(&outside, "queue_jobs").await;
    let worker = worker(&pool, fast_config());

    let change = async {
        until_one_waits_for(&outside, "queue_jobs").await;
        sqlx::query("UPDATE torrents SET name = $1, updated_at = clock_timestamp()")
            .bind(AFTER)
            .execute(&mut *holder)
            .await
            .expect("change the torrent");
        holder.commit().await.expect("commit the change");
    };
    let (outcome, ()) = tokio::join!(worker.run_once(), change);

    outcome.expect("run the job");
    assert_eq!(job_row(&pool, &id).await.status, "processed");
    assert_eq!(content_types(&pool).await, [Some("ebook".to_owned())]);
}
