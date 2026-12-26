//! What a transaction owes for the torrents that it has changed, and [`AfterCommit`], which asks for it.

use std::num::NonZeroUsize;
use std::time::Duration;

use bitmagnet_db::place::{Hints, Torrents};
use bitmagnet_db::{BoundedError, Changed, Commit, OpenTransaction, Write};
use bitmagnet_queue::{AfterCommit, NotCovered, QueueJobOptions};
use sqlx::types::Json;
use tokio::time::Instant;

use super::cases::{A, B};
use super::database::Database;

const C: &str = "cccccccccccccccccccccccccccccccccccccccc";

/// Two torrents a job, in a minute.
fn in_pairs() -> AfterCommit {
    AfterCommit {
        options: QueueJobOptions::default()
            .with_priority(7)
            .with_delay(Duration::from_secs(60)),
        torrents_per_job: NonZeroUsize::new(2).expect("two"),
    }
}

/// A change of these torrents.
async fn write(
    mut transaction: OpenTransaction<'_>,
    torrents: &[&str],
) -> Result<(Changed, ()), BoundedError> {
    let statement = sqlx::query(
        "INSERT INTO test_changes SELECT unnest($1::text[]) \
         RETURNING decode(torrent, 'hex') AS info_hash",
    );
    let changed = Changed::by(statement.bind(torrents), &mut transaction);
    Ok((changed.await?, ()))
}

/// Changes some torrents, and then some more.
async fn save(
    database: &Database,
    [first, then]: [&[&str]; 2],
    jobs: AfterCommit,
) -> Result<Commit<()>, NotCovered> {
    let until = Instant::now() + Duration::from_secs(30);
    let covered = Write::begin(&database.pool, until)
        .await?
        .change(Torrents, async |transaction, ()| {
            write(transaction, first).await
        })
        .await?
        .change(Hints, async |transaction, ()| {
            write(transaction, then).await
        })
        .await?
        .cover(jobs)
        .await?;
    assert!(database.jobs_in_order().await.is_empty(), "no commit yet");
    Ok(covered.commit().await)
}

impl Database {
    /// The torrents of each job, its priority, and whether it waits for most of a minute.
    async fn jobs_in_order(&self) -> Vec<(Json<Vec<String>>, i32, bool)> {
        sqlx::query_as(
            "SELECT payload->'InfoHashes', priority, \
             run_after BETWEEN now() + interval '30 seconds' AND now() + interval '60 seconds' \
             FROM queue_jobs ORDER BY run_after",
        )
        .fetch_all(&self.pool)
        .await
        .expect("read the jobs")
    }

    /// Without it, nobody can ask for a job.
    async fn drop_the_function(&self) {
        sqlx::raw_sql("DROP FUNCTION ensure_process_torrent_jobs CASCADE")
            .execute(&self.pool)
            .await
            .expect("drop the function");
    }
}

#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL naming a migrated PostgreSQL database"]
async fn the_jobs_have_each_changed_torrent_once() {
    let database = Database::copy("cover").await;
    let saved = save(&database, [&[C, A], &[B, A]], in_pairs()).await;
    assert!(matches!(saved, Ok(Commit::Done(()))), "{saved:?}");
    let hashes = |of: &[&str]| Json(of.iter().map(|&hash| hash.to_owned()).collect());
    assert_eq!(
        database.jobs_in_order().await,
        [(hashes(&[A, B]), 7, true), (hashes(&[C]), 7, true)]
    );
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL naming a migrated PostgreSQL database"]
async fn whoever_changed_nothing_asks_for_nothing() {
    let database = Database::copy("cover_nothing").await;
    database.drop_the_function().await;
    let saved = save(&database, [&[], &[]], in_pairs()).await;
    assert!(matches!(saved, Ok(Commit::Done(()))), "{saved:?}");
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL naming a migrated PostgreSQL database"]
async fn without_its_jobs_nothing_is_changed() {
    let database = Database::copy("cover_fails").await;
    let mut never = in_pairs();
    never.options.delay = Duration::MAX;
    let saved = save(&database, [&[A], &[]], never).await;
    assert!(matches!(saved, Err(NotCovered::Impossible(_))), "{saved:?}");

    database.drop_the_function().await;
    let saved = save(&database, [&[A], &[B]], in_pairs()).await;
    let failed = matches!(
        &saved,
        Err(NotCovered::Failed(BoundedError::Database(sqlx::Error::Database(error))))
            if error.code().as_deref() == Some("42883")
    );
    assert!(failed, "{saved:?}");
    assert!(database.changes().await.is_empty());
    database.drop().await;
}

/// This program and PostgreSQL have the same limit. Here PostgreSQL is always the first to notice.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL naming a migrated PostgreSQL database"]
async fn it_makes_no_difference_who_notices_the_limit() {
    let database = Database::copy("cover_limit").await;
    sqlx::raw_sql(
        "CREATE FUNCTION test_limit() RETURNS trigger LANGUAGE plpgsql AS \
         $$BEGIN RAISE EXCEPTION 'the limit' USING ERRCODE = '57014'; END$$; \
         CREATE TRIGGER test_limit BEFORE INSERT ON queue_jobs \
         FOR EACH ROW EXECUTE FUNCTION test_limit()",
    )
    .execute(&database.pool)
    .await
    .expect("end each insert");
    let saved = save(&database, [&[A], &[]], in_pairs()).await;
    let late = matches!(&saved, Err(NotCovered::Failed(BoundedError::TimedOut)));
    assert!(late, "{saved:?}");
    assert!(database.changes().await.is_empty());
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL naming a migrated PostgreSQL database"]
async fn a_statement_says_which_torrents_it_has_changed() {
    let database = Database::copy("cover_silent").await;
    let until = Instant::now() + Duration::from_secs(30);
    let silent = Write::begin(&database.pool, until)
        .await
        .expect("begin")
        .change(Torrents, async |mut transaction, ()| {
            let statement = sqlx::query("INSERT INTO test_changes VALUES ($1), ($1)").bind(A);
            let changed = Changed::by(statement, &mut transaction);
            Ok::<_, BoundedError>((changed.await?, ()))
        })
        .await;
    let error = silent.expect_err("it says nothing").to_string();
    assert!(error.contains("2 rows"), "{error}");
    assert!(database.changes().await.is_empty());
    database.drop().await;
}
