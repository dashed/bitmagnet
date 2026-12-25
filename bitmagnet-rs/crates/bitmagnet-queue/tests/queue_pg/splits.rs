//! A worker that replaces its job by others, beside somebody who adds the same ones.
//!
//! Whoever adds a job waits for a transaction that has settled the same one and is
//! still open. So a worker must not wait for anybody once it has settled its own.
//! Each test stops the worker at the place where that matters, with a job that
//! somebody else has added and not committed yet.

use super::*;
use bitmagnet_queue::{ensure_jobs_after_commit, process_torrent_job, ProcessTorrentParams};

/// Three jobs in the order in which every caller asks for them, which is the one
/// of their fingerprints.
fn jobs_in_order() -> [QueueJob; 3] {
    let mut jobs = ["aa", "bb", "cc"].map(|byte| {
        let torrent = ProtocolId::from_hex(&byte.repeat(20)).expect("an info hash");
        let params = ProcessTorrentParams {
            info_hashes: torrent.into(),
            ..ProcessTorrentParams::default()
        };
        process_torrent_job(&params, QueueJobOptions::default()).expect("a job")
    });
    jobs.sort_by(|one, other| one.fingerprint.cmp(&other.fingerprint));
    jobs
}

/// The worker of `job` replaces it by `children`.
async fn split(store: &QueueStore, job: &QueueJob, children: &[&QueueJob]) -> Result<(), String> {
    let children: Vec<_> = children.iter().copied().cloned().collect();
    // The other jobs are excluded, so that each worker gets the one that is meant.
    let others: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM queue_jobs WHERE payload <> $1::jsonb AND status = 'pending'",
    )
    .bind(&job.payload)
    .fetch_all(store.pool())
    .await
    .expect("find the other jobs");
    let count = children.len();
    let verdict = JobVerdict::Split(children);
    let sole = ProcessTorrentAdmission::Sole;
    match consume_process_torrent(store, sole, &others, |_| async { verdict }).await {
        Ok(AdmittedConsumeOutcome::Split { children, .. }) if children == count => Ok(()),
        Ok(other) => Err(format!("{other:?}")),
        Err(error) => Err(error.to_string()),
    }
}

/// Until this many sessions wait for somebody's lock.
async fn until_waiting(pool: &PgPool, sessions: i64) {
    let waiting = async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0",
            )
            .fetch_one(pool)
            .await
            .expect("who waits");
            if waiting == sessions {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap_or_else(|_| panic!("{sessions} sessions never waited"));
}

/// How many active jobs there are for each of `jobs`.
async fn active(pool: &PgPool, jobs: &[QueueJob]) -> Vec<i64> {
    let mut active = Vec::new();
    for job in jobs {
        let count = sqlx::query_scalar(
            "SELECT count(*) FROM queue_jobs \
             WHERE payload = $1::jsonb AND status IN ('pending', 'retry')",
        )
        .bind(&job.payload)
        .fetch_one(pool)
        .await
        .expect("count the jobs");
        active.push(count);
    }
    active
}

/// Both also want the first job, which a third transaction has added. So both have
/// come as far as they get without each other when that one ends.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn two_jobs_that_are_split_into_each_other_both_end() {
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());
    reset(&pool).await;
    let jobs = jobs_in_order();
    let [first, one, other] = &jobs;
    store
        .ensure_jobs(&[one.clone(), other.clone()])
        .await
        .expect("add the two jobs");
    let mut third = pool.begin().await.expect("begin");
    ensure_jobs_after_commit(&mut third, std::slice::from_ref(first))
        .await
        .expect("add the first job");

    let (one_ended, other_ended, ()) = tokio::join!(
        split(&store, one, &[first, other]),
        split(&store, other, &[first, one]),
        async {
            until_waiting(&pool, 2).await;
            third.rollback().await.expect("roll back");
        }
    );

    assert_eq!([one_ended, other_ended], [Ok(()), Ok(())]);
    // Everybody's jobs are there. A copy more is right if the other one still ran.
    let active = active(&pool, &jobs).await;
    assert!(
        active.iter().all(|count| (1..=2).contains(count)),
        "{active:?}"
    );
    pool.close().await;
}

/// The other one is a crawler, which has saved a torrent and asks for its jobs.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn a_split_and_a_save_that_want_the_same_jobs_both_end() {
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());
    reset(&pool).await;
    let jobs = jobs_in_order();
    let [first, job, _] = &jobs;
    store
        .ensure_jobs(std::slice::from_ref(job))
        .await
        .expect("add the job");
    let mut save = pool.begin().await.expect("begin");
    ensure_jobs_after_commit(&mut save, std::slice::from_ref(first))
        .await
        .expect("add the first job");

    let (split, saved) = tokio::join!(split(&store, job, &[first]), async {
        until_waiting(&pool, 1).await;
        ensure_jobs_after_commit(&mut save, std::slice::from_ref(job))
            .await
            .map_err(|error| error.to_string())?;
        save.commit().await.map_err(|error| error.to_string())
    });

    assert_eq!([split, saved], [Ok(()), Ok(())]);
    // The job still ran when the save asked for it, so the save got a copy.
    assert_eq!(active(&pool, &jobs).await, [1, 1, 0]);
    pool.close().await;
}
