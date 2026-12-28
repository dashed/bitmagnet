//! What a transaction owes for the torrents that it has changed, and [`AfterCommit`], which asks for it.

use std::num::NonZeroUsize;
use std::time::Duration;

use bitmagnet_db::place::{Hints, Sources, Torrents};
use bitmagnet_db::{BoundedError, Changed, Commit, OpenTransaction, Write};
use bitmagnet_queue::{AfterCommit, NotCovered, QueueJobOptions};
use sqlx::types::Json;
use tokio::time::Instant;

use super::cases::{list, A, B};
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
    let before = database.jobs_in_order().await;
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
    assert_eq!(database.jobs_in_order().await, before, "no commit yet");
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
async fn an_ordinary_change_keeps_the_retry_and_covers_the_rest() {
    // The last byte distinguishes these two torrents. The pair already has work.
    const NEAR: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab";
    let database = Database::copy("cover_retry").await;
    let pair = super::caller::job(&list(&[A, NEAR]));
    super::due_now::add_failed(&database, &pair, 1).await;
    let retry = async || {
        sqlx::query_scalar::<_, String>(
            "SELECT to_jsonb(queue_jobs)::text || xmin::text FROM queue_jobs WHERE fingerprint = $1",
        )
        .bind(&pair.fingerprint)
        .fetch_one(&database.pool)
        .await
        .expect("the existing retry")
    };
    let before = retry().await;

    let saved = save(&database, [&[NEAR, A, NEAR], &[C, A]], in_pairs()).await;
    assert!(matches!(saved, Ok(Commit::Done(()))), "{saved:?}");
    assert_eq!(
        database.changes().await,
        std::collections::BTreeMap::from([
            (A.to_owned(), 2),
            (NEAR.to_owned(), 2),
            (C.to_owned(), 1)
        ])
    );
    assert_eq!(retry().await, before, "only a user restores tries");
    assert_eq!(
        database.jobs_in_order().await,
        [
            (Json(list(&[C])), 7, true),
            (Json(list(&[A, NEAR])), 10, false),
        ]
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

#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL naming a migrated PostgreSQL database"]
async fn a_late_change_owes_its_job_and_the_earlier_ones() {
    const D: &str = "dddddddddddddddddddddddddddddddddddddddd";
    let database = Database::copy("cover_late").await;
    let earlier = async || {
        Write::begin(&database.pool, Instant::now() + Duration::from_secs(30))
            .await
            .expect("begin")
            .change(Torrents, async |tx, ()| write(tx, &[C, A, C]).await)
            .await
            .expect("first change")
            .change(Hints, async |tx, ()| write(tx, &[D, D]).await)
            .await
            .expect("second change")
    };

    // The last statement writes just one row but does not name its torrent.
    let silent = earlier()
        .await
        .change(Sources, async |mut tx, ()| {
            let statement = sqlx::query("INSERT INTO test_changes VALUES ($1)").bind(B);
            Ok::<_, BoundedError>((Changed::by(statement, &mut tx).await?, ()))
        })
        .await;
    assert!(
        matches!(&silent, Err(BoundedError::Database(sqlx::Error::Protocol(why)))
            if why == "a statement has written 1 rows, and returned the torrents of 0"),
        "a single late change has to name its torrent: {silent:?}"
    );
    assert!(database.changes().await.is_empty());
    assert!(database.jobs_in_order().await.is_empty());

    // Retry all three steps. B changed last but sorts second in the affected set.
    let mut jobs = in_pairs();
    jobs.torrents_per_job = NonZeroUsize::MIN;
    let covered = earlier()
        .await
        .change(Sources, async |tx, ()| write(tx, &[B]).await)
        .await
        .expect("the final change names its torrent")
        .cover(jobs)
        .await
        .expect("cover all changes");
    assert!(database.changes().await.is_empty());
    assert!(database.jobs_in_order().await.is_empty());
    assert!(matches!(covered.commit().await, Commit::Done(())));
    assert_eq!(
        database.changes().await,
        [(A, 1), (B, 1), (C, 2), (D, 2)]
            .map(|(hash, count)| (hash.to_owned(), count))
            .into()
    );
    let rows = sqlx::query_as::<_, (Json<Vec<String>>, bool)>(
        "SELECT payload->'InfoHashes', queue = 'process_torrent' AND status = 'pending' \
         AND retries = 0 AND priority = 7 \
         AND run_after BETWEEN now() + interval '30 seconds' AND now() + interval '60 seconds' \
         FROM queue_jobs ORDER BY payload->'InfoHashes'",
    )
    .fetch_all(&database.pool)
    .await
    .expect("read all the jobs");
    let (keys, due): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    assert_eq!(
        keys,
        [A, B, C, D].map(|key| Json(list(&[key]))),
        "every affected torrent has a job"
    );
    assert!(
        due.into_iter().all(|ok| ok),
        "each changed torrent is due in a minute"
    );
    database.drop().await;
}
