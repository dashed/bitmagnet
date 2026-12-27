//! Migration-backed PostgreSQL gate for the Lane Q runtime.
//!
//! This suite truncates queue, torrent and content tables. Point
//! `BITMAGNET_QUEUE_TEST_DATABASE_URL` at a fully migrated disposable
//! database named exactly `bitmagnet_queue_test` and run the tests one at a time.
//!
//! The batch tests also run Go's `reprocess` command. Export `BITMAGNET_GO_PROGRAM`
//! as an absolute path for the test executable. From the repository root run
//!
//! ```sh
//! CGO_ENABLED=0 go build -o "$BITMAGNET_GO_PROGRAM" .
//! cd bitmagnet-rs
//! cargo test -p bitmagnet-queue --test queue_pg -- --ignored --test-threads=1
//! ```

use std::collections::VecDeque;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

mod consume;

use bitmagnet_queue::worker::{work, Event, Pace, QueueWork, WorkerCounts};
use bitmagnet_queue::{
    ensure_jobs_after_commit, ensure_jobs_due_now, fingerprint, new_queue_job, process_torrent_job,
    ActiveJobInsertReceipt, AdmittedConsumeOutcome, Claim, Cleanup, ConsumeOutcome, DequeuedJob,
    JobVerdict, PreparedQueueJob, ProcessTorrentAdmission, ProcessTorrentParams, ProtocolId,
    QueueJobOptions, QueueJobStatus, QueuePgError, QueueStore, PROCESS_TORRENT,
    PROCESS_TORRENT_BATCH, PROCESS_TORRENT_SHADOW,
};
use chrono::Utc;
use consume::{consume, consume_one, consume_process_torrent};
use prometheus::Encoder as _;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection as _, PgPool, Row};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Mutex};

#[path = "queue_pg/batch_settles.rs"]
mod batch_settles;
#[path = "queue_pg/errors.rs"]
mod errors;
#[path = "queue_pg/lost_claims.rs"]
mod lost_claims;
#[path = "queue_pg/rights.rs"]
mod rights;
#[path = "rights/mod.rs"]
mod rights_of;
#[path = "queue_pg/splits.rs"]
mod splits;

const TEST_DATABASE_NAME: &str = "bitmagnet_queue_test";

async fn reset(pool: &PgPool) {
    sqlx::query(
        "TRUNCATE queue_jobs, queue_job_starts, queue_mirror_cursors, torrents, content CASCADE",
    )
    .execute(pool)
    .await
    .expect("truncate queue runtime and source tables");
}

#[allow(clippy::too_many_arguments)]
async fn seed(
    pool: &PgPool,
    id: &str,
    queue: &str,
    status: &str,
    priority: i32,
    run_after_offset: i32,
    retries: i32,
    max_retries: i32,
    payload: &str,
) {
    sqlx::query(
        "INSERT INTO queue_jobs \
         (id, fingerprint, queue, status, payload, retries, max_retries, run_after, \
          archival_duration, created_at, priority) \
         VALUES ($1, $2, $3, $4::queue_job_status, $5::jsonb, $6, $7, \
                 clock_timestamp() + make_interval(secs => $8), \
                 make_interval(secs => 604800), \
                 clock_timestamp(), $9)",
    )
    .bind(id)
    .bind(format!("fp-{id}"))
    .bind(queue)
    .bind(status)
    .bind(payload)
    .bind(retries)
    .bind(max_retries)
    .bind(run_after_offset)
    .bind(priority)
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("seed {id}: {error}"));
}

/// A `process_torrent_batch` job that is due.
async fn seed_batch(pool: &PgPool, id: &str, payload: &str) {
    seed(
        pool,
        id,
        PROCESS_TORRENT_BATCH,
        "pending",
        0,
        -1,
        0,
        2,
        payload,
    )
    .await;
}

/// The next `process_torrent_batch` job, as its worker runs it.
async fn run_batch(
    store: &QueueStore,
    now: impl FnMut() -> chrono::DateTime<Utc> + Send,
) -> Result<AdmittedConsumeOutcome, QueuePgError> {
    consume(
        store,
        Claim::Next(PROCESS_TORRENT_BATCH),
        |job| async move {
            let planned = store.plan_process_torrent_batch_with_clock(&job.payload, now);
            match planned.await {
                Ok(batch) => JobVerdict::Enqueue(batch),
                Err(error) => JobVerdict::Fail(error.to_string()),
            }
        },
    )
    .await
}

async fn make_ready(pool: &PgPool, id: &str) {
    sqlx::query(
        "UPDATE queue_jobs SET run_after = clock_timestamp() - interval '1 second' WHERE id = $1",
    )
    .bind(id)
    .execute(pool)
    .await
    .expect("make job ready");
}

async fn seed_torrent(pool: &PgPool, info_hash: &str) {
    sqlx::query(
        "INSERT INTO torrents \
         (info_hash, name, size, private, created_at, updated_at) \
         VALUES (decode($1, 'hex'), $1, 42, false, \
                 clock_timestamp() - interval '1 day', \
                 clock_timestamp() - interval '1 day')",
    )
    .bind(info_hash)
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("seed torrent {info_hash}: {error}"));
}

fn assert_insufficient_privilege(error: sqlx::Error) {
    assert_database_code(error, "42501");
}

fn assert_database_code(error: sqlx::Error, expected: &str) {
    let sqlx::Error::Database(error) = error else {
        panic!("expected a PostgreSQL database error, got {error}");
    };
    assert_eq!(error.code().as_deref(), Some(expected));
}

fn assert_queue_database_code(error: QueuePgError, expected: &str) {
    let QueuePgError::Database(error) = error else {
        panic!("expected a PostgreSQL queue error, got {error}");
    };
    assert_database_code(error, expected);
}

fn database_url() -> String {
    std::env::var("BITMAGNET_QUEUE_TEST_DATABASE_URL")
        .expect("BITMAGNET_QUEUE_TEST_DATABASE_URL must be set for ignored gate")
}

async fn connect() -> PgPool {
    let pool = PgPool::connect(&database_url())
        .await
        .expect("connect disposable PostgreSQL");
    let database_name = sqlx::query_scalar::<_, String>("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .expect("read disposable database sentinel");
    assert_eq!(
        database_name, TEST_DATABASE_NAME,
        "ignored queue gate refuses a database without its exact disposable-name sentinel"
    );
    pool
}

/// Whichever way a job is claimed, a claim behind a lock on `queue_jobs` gives
/// up after the claim transaction's 30 s: a database error, not a consumer that
/// hangs for as long as the lock is held. The jobs are untouched, and each is
/// claimed and settled once the lock is gone.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn every_kind_of_claim_gives_up_on_a_held_lock() {
    const QUEUES: [&str; 3] = ["another_queue", PROCESS_TORRENT_BATCH, PROCESS_TORRENT];
    let pool = connect().await;
    reset(&pool).await;
    let store = QueueStore::new(pool.clone());
    for queue in QUEUES {
        seed(&pool, queue, queue, "pending", 0, -1, 0, 1, "{}").await;
    }
    let claim = |queue: &'static str| {
        let store = store.clone();
        async move {
            if queue == PROCESS_TORRENT {
                let admission = ProcessTorrentAdmission::Sole;
                consume_process_torrent(&store, admission, &[], |_| async { JobVerdict::Complete })
                    .await
                    .map(|outcome| match outcome {
                        AdmittedConsumeOutcome::Settled(outcome) => outcome,
                        other => panic!("not settled: {other:?}"),
                    })
            } else {
                consume_one(&store, queue, |_| async { Ok::<(), String>(()) }).await
            }
        }
    };

    let mut lock = pool.begin().await.expect("begin lock holder");
    sqlx::query("LOCK TABLE queue_jobs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("lock queue_jobs");
    let started = std::time::Instant::now();
    let blocked = futures::future::join_all(QUEUES.map(|queue| {
        let claim = tokio::time::timeout(Duration::from_secs(40), claim(queue));
        async move { (queue, claim.await, started.elapsed()) }
    }))
    .await;
    lock.rollback().await.expect("release the lock");

    let hung: Vec<_> = blocked
        .iter()
        .filter(|(_, result, _)| result.is_err())
        .map(|(queue, ..)| *queue)
        .collect();
    assert!(hung.is_empty(), "still waiting after 40 s: {hung:?}");
    for (queue, result, waited) in blocked {
        let Ok(Err(QueuePgError::Database(error))) = result else {
            panic!("{queue}: expected a database error, got {result:?}");
        };
        assert_database_code(error, "55P03");
        assert!(waited >= Duration::from_secs(29), "{queue}: {waited:?}");
    }
    for queue in QUEUES {
        match claim(queue).await {
            Ok(ConsumeOutcome::Processed { job }) => assert_eq!(job.id, queue),
            other => panic!("{queue}: {other:?}"),
        }
    }
}

/// A deadline doesn't move, so a job that is past it fails for good, whichever
/// way it is claimed and however many retries it has left. Each poll here comes
/// when a pause after a failure would be over: a job that got another try would
/// be claimed again each time, and never end.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn an_expired_job_fails_for_good_whichever_way_it_is_claimed() {
    const PAYLOAD: &str = r#"{"ClassifierWorkflow":"default","ClassifierFlags":
        {"local_search_enabled":false,"apis_enabled":false,"tmdb_enabled":false},
        "InfoHashes":["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]}"#;
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());
    let process_torrent = |admission| Claim::ProcessTorrent {
        admission,
        excluded_ids: Vec::new(),
    };
    let claims = [
        Claim::Next("another_queue"),
        Claim::Next(PROCESS_TORRENT_BATCH),
        process_torrent(ProcessTorrentAdmission::FlagsOff),
        process_torrent(ProcessTorrentAdmission::FlagsOffOrOn),
        process_torrent(ProcessTorrentAdmission::Organic { max_priority: 0 }),
        process_torrent(ProcessTorrentAdmission::Sole),
    ];
    let expired = |retries| {
        format!("failed after {retries} retries: the job did not complete before its deadline")
    };
    for claim in claims {
        for (status, retries, deadline, want) in [
            ("pending", 0, -1, expired(0)),
            ("retry", 1, -1, expired(1)),
            ("retry", 1, 3_600, "processed after 2 retries".to_owned()),
        ] {
            reset(&pool).await;
            seed(
                &pool,
                "job",
                claim.queue(),
                status,
                0,
                -1,
                retries,
                3,
                PAYLOAD,
            )
            .await;
            sqlx::query(
                "UPDATE queue_jobs SET deadline = clock_timestamp() + make_interval(secs => $1)",
            )
            .bind(f64::from(deadline))
            .execute(&pool)
            .await
            .expect("set the deadline");
            let mut polls = Vec::new();
            for _ in 0..3 {
                let polled = consume::consume(&store, claim.clone(), |_| async {
                    assert!(deadline > 0, "the handler of an expired job ran");
                    JobVerdict::Complete
                })
                .await
                .expect("poll");
                polls.push(match polled {
                    AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => "empty".to_owned(),
                    AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job }) => {
                        format!("processed after {} retries", job.retries)
                    }
                    AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { job, error }) => {
                        format!("failed after {} retries: {error}", job.retries)
                    }
                    other => format!("{other:?}"),
                });
                make_ready(&pool, "job").await;
            }
            assert_eq!(
                polls,
                [want.as_str(), "empty", "empty"],
                "{claim:?}, {status}"
            );
            let (stored, stored_retries, error): (String, i32, Option<String>) =
                sqlx::query_as("SELECT status::text, retries, error FROM queue_jobs")
                    .fetch_one(&pool)
                    .await
                    .expect("read the job back");
            let error = error.map(|error| format!(": {error}")).unwrap_or_default();
            assert_eq!(
                format!("{stored} after {stored_retries} retries{error}"),
                want,
                "{claim:?}, {status}"
            );
        }
    }
    pool.close().await;
}

/// Nothing in the table keeps a count from being negative, or from being the
/// largest number there is. No claim can settle such a job as a try, and a claim
/// that gives up leaves the job first in the queue. So it fails for good, and the
/// next job gets its turn.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn a_job_that_cannot_be_counted_fails_for_good_and_lets_others_pass() {
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());
    let sole = Claim::ProcessTorrent {
        admission: ProcessTorrentAdmission::Sole,
        excluded_ids: Vec::new(),
    };
    for claim in [
        Claim::Next("another_queue"),
        Claim::Next(PROCESS_TORRENT_BATCH),
        sole,
    ] {
        for (status, retries, max_retries) in [
            ("pending", -1, 3),
            ("retry", -1, 3),
            ("pending", 0, -1),
            ("retry", i32::MAX, i32::MAX),
        ] {
            let row = format!("{claim:?}, {status} {retries} of {max_retries}");
            let queue = claim.queue();
            reset(&pool).await;
            seed(
                &pool,
                "bad",
                queue,
                status,
                0,
                -2,
                retries,
                max_retries,
                "{}",
            )
            .await;
            seed(&pool, "good", queue, "retry", 1, -1, 0, 3, "{}").await;
            let mut polls = Vec::new();
            for _ in 0..2 {
                let polled = consume::consume(&store, claim.clone(), |job| async move {
                    assert_eq!(job.id, "good", "the handler of the other job ran");
                    JobVerdict::Complete
                })
                .await;
                polls.push(match polled {
                    Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job })) => {
                        format!("{} processed", job.id)
                    }
                    Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { job, error })) => {
                        format!("{} failed: {error}", job.id)
                    }
                    other => format!("{other:?}"),
                });
            }
            let refused = format!("the job can't be counted: retry {retries} of {max_retries}");
            assert_eq!(
                polls,
                [
                    format!("bad failed: {refused}"),
                    "good processed".to_owned()
                ],
                "{row}"
            );
            let stored: (String, i32, Option<String>) = sqlx::query_as(
                "SELECT status::text, retries, error FROM queue_jobs WHERE id = 'bad'",
            )
            .fetch_one(&pool)
            .await
            .expect("read the job back");
            assert_eq!(
                stored,
                ("failed".to_owned(), retries, Some(refused)),
                "{row}"
            );
        }
    }
    pool.close().await;
}

/// One `process_torrent` job left over from an earlier batch, such as one that
/// waits for its retry, must not keep the other pages of the next batch out of
/// the queue. `TestABatchThatMeetsActiveJobs` has the same history in Go, and
/// `docs/dev/rust-rewrite/spec/batch_queue.spock` is the model.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn a_leftover_job_does_not_stop_the_rest_of_a_batch() {
    let pool = connect().await;
    reset(&pool).await;
    let store = QueueStore::new(pool.clone());
    let hashes: Vec<_> = (1_u8..=4).map(|value| format!("{value:040x}")).collect();
    for hash in &hashes {
        seed_torrent(&pool, hash).await;
    }
    // Two requests for every torrent: a page is one torrent, a chunk all four.
    for (batch, cutoff) in [("first", "2100-01-01"), ("second", "2100-01-02")] {
        let payload = serde_json::json!({
            "InfoHashGreaterThan": "0".repeat(40),
            "UpdatedBefore": format!("{cutoff}T00:00:00Z"),
            "ChunkSize": 4,
            "BatchSize": 1
        });
        let run_after = if batch == "first" { -1 } else { 3600 };
        seed(
            &pool,
            batch,
            PROCESS_TORRENT_BATCH,
            "pending",
            0,
            run_after,
            0,
            2,
            &payload.to_string(),
        )
        .await;
    }
    let run_batch = || run_batch(&store, Utc::now);
    let queued = || async {
        sqlx::query_scalar::<_, String>(
            "SELECT payload->'InfoHashes'->>0 FROM queue_jobs \
             WHERE queue = 'process_torrent' AND status IN ('pending', 'retry') ORDER BY 1",
        )
        .fetch_all(&pool)
        .await
        .expect("read the queued torrents")
    };

    let first = run_batch().await.expect("run the first batch");
    assert!(
        matches!(first, AdmittedConsumeOutcome::Enqueued { .. }),
        "{first:?}"
    );
    assert_eq!(queued().await, hashes);
    // Its follow-up job finds no more torrents.
    let rest = run_batch().await.expect("run the first batch's follow-up");
    assert!(
        matches!(&rest, AdmittedConsumeOutcome::Enqueued { report, .. } if report.jobs() == 0),
        "{rest:?}"
    );
    // All of them are processed, but for one that fails and waits for its retry.
    sqlx::query(
        "UPDATE queue_jobs SET status = CASE WHEN payload->'InfoHashes'->>0 = $1 \
         THEN 'retry' ELSE 'processed' END::queue_job_status \
         WHERE queue = 'process_torrent'",
    )
    .bind(&hashes[2])
    .execute(&pool)
    .await
    .expect("process three of the four");

    make_ready(&pool, "second").await;
    let second = run_batch().await.expect("run the second batch");
    assert!(
        matches!(&second, AdmittedConsumeOutcome::Enqueued { job, .. } if job.id == "second"),
        "{second:?}"
    );
    // Every torrent of the second request has a job, and the leftover is still
    // the one that waits for its retry.
    assert_eq!(queued().await, hashes);
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT payload->'InfoHashes'->>0 FROM queue_jobs \
             WHERE queue = 'process_torrent' AND status = 'retry'",
        )
        .fetch_all(&pool)
        .await
        .expect("read the leftover"),
        hashes[2..3]
    );
}

/// A batch that asks for 250 torrents per job gets three jobs, and each torrent is in one of them.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn a_batch_makes_no_job_with_more_than_100_torrents() {
    let pool = connect().await;
    reset(&pool).await;
    let hashes: Vec<_> = (1..=250).map(|value| format!("{value:040x}")).collect();
    for hash in &hashes {
        seed_torrent(&pool, hash).await;
    }
    let payload = serde_json::json!({
        "InfoHashGreaterThan": "0".repeat(40),
        "UpdatedBefore": "2100-01-01T00:00:00Z",
        "ChunkSize": 10_000,
        "BatchSize": 250
    });
    seed_batch(&pool, "batch", &payload.to_string()).await;
    let outcome = run_batch(&QueueStore::new(pool.clone()), Utc::now)
        .await
        .expect("run the batch job");
    let AdmittedConsumeOutcome::Enqueued {
        report,
        already_active,
        ..
    } = outcome
    else {
        panic!("{outcome:?}");
    };
    assert_eq!(report.child_jobs, 3);
    assert_eq!(already_active, 0);
    let payloads = sqlx::query_scalar::<_, String>(
        "SELECT payload::text FROM queue_jobs WHERE queue = 'process_torrent' \
         ORDER BY payload->'InfoHashes'->>0",
    )
    .fetch_all(&pool)
    .await
    .expect("read the jobs");
    let jobs: Vec<Vec<String>> = payloads
        .iter()
        .map(|payload| {
            let payload: serde_json::Value = serde_json::from_str(payload).expect("JSON");
            serde_json::from_value(payload["InfoHashes"].clone()).expect("a list of hashes")
        })
        .collect();
    let sizes: Vec<_> = jobs.iter().map(Vec::len).collect();
    assert_eq!(sizes, [100, 100, 50]);
    assert_eq!(jobs.concat(), hashes);
    assert!(report.done, "{report:?}");
}

#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn queue_runtime_matches_go_contract() {
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());

    // Batch-worker metric snapshots include only nonempty status groups for
    // their fixed queue. Other queues are invisible and zero-valued batch
    // statuses are not synthesized.
    reset(&pool).await;
    for (id, queue, status) in [
        ("metric-batch-pending-1", PROCESS_TORRENT_BATCH, "pending"),
        ("metric-batch-pending-2", PROCESS_TORRENT_BATCH, "pending"),
        ("metric-batch-processed", PROCESS_TORRENT_BATCH, "processed"),
        ("metric-batch-retry-1", PROCESS_TORRENT_BATCH, "retry"),
        ("metric-batch-retry-2", PROCESS_TORRENT_BATCH, "retry"),
        ("metric-batch-retry-3", PROCESS_TORRENT_BATCH, "retry"),
        ("metric-batch-failed", PROCESS_TORRENT_BATCH, "failed"),
        ("metric-other-retry", PROCESS_TORRENT, "retry"),
        ("metric-other-failed", "other-queue", "failed"),
    ] {
        seed(&pool, id, queue, status, 0, -1, 0, 2, "{}").await;
    }
    let mut status_counts = store
        .process_torrent_batch_status_counts()
        .await
        .expect("read queue status counts");
    status_counts.sort_by(|left, right| {
        (left.queue.as_str(), left.status.as_str())
            .cmp(&(right.queue.as_str(), right.status.as_str()))
    });
    assert_eq!(
        status_counts
            .iter()
            .map(|item| (item.queue.as_str(), item.status.as_str(), item.count))
            .collect::<Vec<_>>(),
        vec![
            (PROCESS_TORRENT_BATCH, "failed", 1),
            (PROCESS_TORRENT_BATCH, "pending", 2),
            (PROCESS_TORRENT_BATCH, "processed", 1),
            (PROCESS_TORRENT_BATCH, "retry", 3),
        ],
        "other queues and empty batch statuses must not appear"
    );
    let families = store
        .status_metric_families()
        .await
        .expect("build queue metric family");
    let mut metrics_text = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&families, &mut metrics_text)
        .expect("encode queue metric family");
    let metrics_text = String::from_utf8(metrics_text).expect("metric text is UTF-8");
    assert!(metrics_text.contains(
        "# HELP bitmagnet_queue_jobs_total Number of tasks enqueued; broken down by queue and status."
    ));
    assert!(metrics_text.contains("# TYPE bitmagnet_queue_jobs_total gauge"));
    assert!(metrics_text.contains(
        "bitmagnet_queue_jobs_total{queue=\"process_torrent_batch\",status=\"pending\"} 2"
    ));
    assert!(!metrics_text.contains("other-queue"));
    reset(&pool).await;
    assert!(store
        .status_metric_families()
        .await
        .expect("empty metric snapshot")
        .is_empty());

    // Strict producer insertion is a single all-or-nothing statement. It
    // preserves the constructor fingerprint across JSONB normalization and
    // preserves Go's per-job run_after plus one shared application created_at.
    reset(&pool).await;
    store
        .insert_jobs_strict(&[])
        .await
        .expect("empty producer insert");
    let materialized_at = chrono::DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
        .expect("current timestamp fits PostgreSQL precision")
        - chrono::TimeDelta::seconds(2);
    let immediate = new_queue_job(
        "producer_contract",
        &serde_json::json!({"kind": "immediate", "nested": {"value": 1}}),
        QueueJobOptions::default()
            .with_max_retries(2)
            .with_priority(-7),
    )
    .expect("construct immediate producer job");
    let delayed = new_queue_job(
        "producer_contract",
        &serde_json::json!({"kind": "delayed"}),
        QueueJobOptions::default()
            .with_max_retries(3)
            .with_priority(9)
            .with_delay(Duration::from_micros(2_500_001)),
    )
    .expect("construct delayed producer job");
    let immediate_prepared = PreparedQueueJob::materialize_at(immediate.clone(), materialized_at)
        .expect("prepare immediate producer job");
    let later_page_at = materialized_at + chrono::TimeDelta::seconds(1);
    let delayed_prepared = PreparedQueueJob::materialize_at(delayed.clone(), later_page_at)
        .expect("prepare delayed producer job");
    store
        .insert_jobs_strict(&[immediate_prepared, delayed_prepared])
        .await
        .expect("insert strict producer batch");
    let immediate_row = sqlx::query(
        "SELECT id <> '' AS has_id, fingerprint, payload::text AS payload, \
                status::text AS status, retries, max_retries, priority, \
                ran_at IS NULL AS ran_at_null, error IS NULL AS error_null, \
                deadline IS NULL AS deadline_null, \
                archival_duration = interval '7 days' AS archive_seven_days, \
                run_after <= created_at AS ready_immediately \
         FROM queue_jobs WHERE fingerprint = $1",
    )
    .bind(&immediate.fingerprint)
    .fetch_one(&pool)
    .await
    .expect("read immediate producer row");
    assert!(immediate_row.try_get::<bool, _>("has_id").expect("has id"));
    assert_eq!(
        immediate_row
            .try_get::<String, _>("fingerprint")
            .expect("stored fingerprint"),
        immediate.fingerprint
    );
    let normalized_payload = immediate_row
        .try_get::<String, _>("payload")
        .expect("normalized payload");
    assert_ne!(normalized_payload, immediate.payload);
    assert_ne!(
        fingerprint(&immediate.queue, &normalized_payload),
        immediate.fingerprint,
        "producer must not fingerprint PostgreSQL-normalized JSONB text"
    );
    assert_eq!(
        immediate_row
            .try_get::<String, _>("status")
            .expect("status"),
        "pending"
    );
    assert_eq!(immediate_row.try_get::<i32, _>("retries").unwrap(), 0);
    assert_eq!(immediate_row.try_get::<i32, _>("max_retries").unwrap(), 2);
    assert_eq!(immediate_row.try_get::<i32, _>("priority").unwrap(), -7);
    for field in [
        "ran_at_null",
        "error_null",
        "deadline_null",
        "archive_seven_days",
        "ready_immediately",
    ] {
        assert!(immediate_row.try_get::<bool, _>(field).unwrap(), "{field}");
    }
    let timing = sqlx::query(
        "SELECT count(DISTINCT created_at)::bigint AS created_at_count, \
                min(run_after) AS minimum_run_after, max(run_after) AS maximum_run_after \
         FROM queue_jobs WHERE queue = 'producer_contract'",
    )
    .fetch_one(&pool)
    .await
    .expect("read producer timestamps");
    assert_eq!(
        timing.try_get::<i64, _>("created_at_count").unwrap(),
        1,
        "one insert statement must share one created_at base"
    );
    assert_eq!(
        timing
            .try_get::<chrono::DateTime<Utc>, _>("minimum_run_after")
            .unwrap(),
        materialized_at
    );
    assert_eq!(
        timing
            .try_get::<chrono::DateTime<Utc>, _>("maximum_run_after")
            .unwrap(),
        later_page_at + chrono::TimeDelta::microseconds(2_500_001),
        "later page materialization and per-job delay must both be preserved"
    );

    // Every application-side validation runs before the insert statement.
    for invalid in {
        let mut malformed = immediate.clone();
        malformed.payload = "{".to_owned();
        let mut wrong_status = immediate.clone();
        wrong_status.status = QueueJobStatus::Processed;
        let mut wrong_archive = immediate.clone();
        wrong_archive.archival_duration = Duration::from_secs(1);
        let mut wrong_fingerprint = immediate.clone();
        wrong_fingerprint.fingerprint = "0".repeat(64);
        let mut max_retries_overflow = immediate.clone();
        max_retries_overflow.max_retries = u32::MAX;
        [
            malformed,
            wrong_status,
            wrong_archive,
            wrong_fingerprint,
            max_retries_overflow,
        ]
    } {
        let before: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM queue_jobs")
            .fetch_one(&pool)
            .await
            .expect("count before invalid producer job");
        let invalid = PreparedQueueJob::materialize_at(invalid, materialized_at)
            .expect("non-delay invalid jobs still materialize");
        assert!(store.insert_jobs_strict(&[invalid]).await.is_err());
        let after: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM queue_jobs")
            .fetch_one(&pool)
            .await
            .expect("count after invalid producer job");
        assert_eq!(after, before, "invalid input must insert no row");
    }
    let mut delay_overflow = immediate.clone();
    delay_overflow.delay = Duration::MAX;
    assert!(PreparedQueueJob::materialize_at(delay_overflow, materialized_at).is_err());

    // The active-fingerprint unique index is strict. A duplicate anywhere in
    // the statement returns 23505 and rolls back every otherwise-valid row.
    reset(&pool).await;
    let duplicate = new_queue_job(
        "producer_contract",
        &serde_json::json!({"duplicate": true}),
        QueueJobOptions::default(),
    )
    .expect("construct duplicate job");
    assert_queue_database_code(
        store
            .insert_jobs_strict(&[
                PreparedQueueJob::materialize_at(duplicate.clone(), materialized_at).unwrap(),
                PreparedQueueJob::materialize_at(duplicate.clone(), materialized_at).unwrap(),
            ])
            .await
            .expect_err("duplicate request must fail"),
        "23505",
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*)::bigint FROM queue_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    store
        .insert_jobs_strict(&[
            PreparedQueueJob::materialize_at(duplicate.clone(), materialized_at).unwrap(),
        ])
        .await
        .expect("insert active fingerprint");
    let unique = new_queue_job(
        "producer_contract",
        &serde_json::json!({"unique": true}),
        QueueJobOptions::default(),
    )
    .expect("construct unique job");
    assert_queue_database_code(
        store
            .insert_jobs_strict(&[
                PreparedQueueJob::materialize_at(unique.clone(), materialized_at).unwrap(),
                PreparedQueueJob::materialize_at(duplicate.clone(), materialized_at).unwrap(),
            ])
            .await
            .expect_err("active collision must fail whole statement"),
        "23505",
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*)::bigint FROM queue_jobs WHERE fingerprint = $1",
        )
        .bind(&unique.fingerprint)
        .fetch_one(&pool)
        .await
        .unwrap(),
        0,
        "the non-conflicting row must roll back with its batch"
    );
    sqlx::query("UPDATE queue_jobs SET status = 'retry' WHERE fingerprint = $1")
        .bind(&duplicate.fingerprint)
        .execute(&pool)
        .await
        .expect("make active row retry");
    assert_queue_database_code(
        store
            .insert_jobs_strict(&[PreparedQueueJob::materialize_at(
                duplicate.clone(),
                materialized_at,
            )
            .unwrap()])
            .await
            .expect_err("retry collision must fail"),
        "23505",
    );
    sqlx::query("UPDATE queue_jobs SET status = 'processed' WHERE fingerprint = $1")
        .bind(&duplicate.fingerprint)
        .execute(&pool)
        .await
        .expect("settle active fingerprint");
    store
        .insert_jobs_strict(&[
            PreparedQueueJob::materialize_at(duplicate.clone(), materialized_at).unwrap(),
        ])
        .await
        .expect("reuse fingerprint after processed");
    sqlx::query(
        "UPDATE queue_jobs SET status = 'failed' \
         WHERE fingerprint = $1 AND status = 'pending'",
    )
    .bind(&duplicate.fingerprint)
    .execute(&pool)
    .await
    .expect("fail second fingerprint row");
    store
        .insert_jobs_strict(&[
            PreparedQueueJob::materialize_at(duplicate.clone(), materialized_at).unwrap(),
        ])
        .await
        .expect("reuse fingerprint after failed");
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*)::bigint FROM queue_jobs WHERE fingerprint = $1",
        )
        .bind(&duplicate.fingerprint)
        .fetch_one(&pool)
        .await
        .unwrap(),
        3
    );

    // The processor retry producer accepts the production schema's active-
    // fingerprint collision and otherwise exposes a durable one-row insertion.
    // The typed receipt distinguishes those two successful outcomes without a
    // racy follow-up SELECT.
    reset(&pool).await;
    let idempotent = new_queue_job(
        PROCESS_TORRENT,
        &serde_json::json!({"InfoHashes": ["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]}),
        QueueJobOptions::default().with_max_retries(2),
    )
    .expect("construct idempotent producer job");
    let inserted_id = match store
        .insert_job_idempotent(&idempotent)
        .await
        .expect("insert first idempotent job")
    {
        ActiveJobInsertReceipt::Inserted { id } => id,
        ActiveJobInsertReceipt::ExistingActiveFingerprint => {
            panic!("first idempotent insert unexpectedly conflicted")
        }
    };
    assert!(!inserted_id.is_empty());
    let idempotent_row = sqlx::query(
        "SELECT id, fingerprint, queue, payload::text AS payload, \
                status::text AS status, retries, max_retries, priority, \
                run_after <= created_at AS ready_immediately, \
                archival_duration = make_interval(secs => 604800) AS archive_exact \
         FROM queue_jobs WHERE fingerprint = $1",
    )
    .bind(&idempotent.fingerprint)
    .fetch_one(&pool)
    .await
    .expect("read idempotent producer row");
    assert_eq!(
        idempotent_row.try_get::<String, _>("id").unwrap(),
        inserted_id
    );
    assert_eq!(
        idempotent_row.try_get::<String, _>("fingerprint").unwrap(),
        idempotent.fingerprint
    );
    assert_eq!(
        idempotent_row.try_get::<String, _>("queue").unwrap(),
        PROCESS_TORRENT
    );
    assert_eq!(
        idempotent_row.try_get::<String, _>("status").unwrap(),
        "pending"
    );
    assert_eq!(idempotent_row.try_get::<i32, _>("retries").unwrap(), 0);
    assert_eq!(idempotent_row.try_get::<i32, _>("max_retries").unwrap(), 2);
    assert_eq!(idempotent_row.try_get::<i32, _>("priority").unwrap(), 0);
    assert!(idempotent_row
        .try_get::<bool, _>("ready_immediately")
        .unwrap());
    assert!(idempotent_row.try_get::<bool, _>("archive_exact").unwrap());
    let normalized_idempotent_payload = idempotent_row
        .try_get::<String, _>("payload")
        .expect("normalized idempotent payload");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&normalized_idempotent_payload).unwrap(),
        serde_json::from_str::<serde_json::Value>(&idempotent.payload).unwrap()
    );
    assert_ne!(
        fingerprint(PROCESS_TORRENT, &normalized_idempotent_payload),
        idempotent.fingerprint,
        "the stored fingerprint must retain the raw constructor bytes"
    );
    assert_eq!(
        store.insert_job_idempotent(&idempotent).await.unwrap(),
        ActiveJobInsertReceipt::ExistingActiveFingerprint
    );
    sqlx::query("UPDATE queue_jobs SET status = 'retry' WHERE id = $1")
        .bind(&inserted_id)
        .execute(&pool)
        .await
        .expect("make idempotent row retry");
    assert_eq!(
        store.insert_job_idempotent(&idempotent).await.unwrap(),
        ActiveJobInsertReceipt::ExistingActiveFingerprint
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*)::bigint FROM queue_jobs WHERE fingerprint = $1",
        )
        .bind(&idempotent.fingerprint)
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    sqlx::query("UPDATE queue_jobs SET status = 'processed' WHERE id = $1")
        .bind(&inserted_id)
        .execute(&pool)
        .await
        .expect("settle idempotent row");
    assert!(matches!(
        store.insert_job_idempotent(&idempotent).await.unwrap(),
        ActiveJobInsertReceipt::Inserted { .. }
    ));
    sqlx::query(
        "UPDATE queue_jobs SET status = 'failed' \
         WHERE fingerprint = $1 AND status = 'pending'",
    )
    .bind(&idempotent.fingerprint)
    .execute(&pool)
    .await
    .expect("fail second idempotent row");
    assert!(matches!(
        store.insert_job_idempotent(&idempotent).await.unwrap(),
        ActiveJobInsertReceipt::Inserted { .. }
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*)::bigint FROM queue_jobs WHERE fingerprint = $1",
        )
        .bind(&idempotent.fingerprint)
        .fetch_one(&pool)
        .await
        .unwrap(),
        3
    );

    reset(&pool).await;
    let concurrent = new_queue_job(
        PROCESS_TORRENT,
        &serde_json::json!({"InfoHashes": ["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"]}),
        QueueJobOptions::default().with_max_retries(2),
    )
    .expect("construct concurrent idempotent job");
    let (left, right) = tokio::join!(
        store.insert_job_idempotent(&concurrent),
        store.insert_job_idempotent(&concurrent),
    );
    let receipts = [left.unwrap(), right.unwrap()];
    assert_eq!(
        receipts
            .iter()
            .filter(|receipt| matches!(receipt, ActiveJobInsertReceipt::Inserted { .. }))
            .count(),
        1
    );
    assert_eq!(
        receipts
            .iter()
            .filter(|receipt| {
                matches!(receipt, ActiveJobInsertReceipt::ExistingActiveFingerprint)
            })
            .count(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*)::bigint FROM queue_jobs WHERE fingerprint = $1",
        )
        .bind(&concurrent.fingerprint)
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );

    // Go's batch handler inserts children through its base DAO while the queue
    // server retains the parent row transaction. Freeze that independent
    // commit boundary: rolling back a simulated parent transaction does not
    // roll back an already committed child, and retrying collides strictly.
    reset(&pool).await;
    let parent = pool
        .begin()
        .await
        .expect("begin simulated parent transaction");
    let child = new_queue_job(
        "producer_contract",
        &serde_json::json!({"child": "commits-first"}),
        QueueJobOptions::default(),
    )
    .expect("construct independently committed child");
    let child_prepared = PreparedQueueJob::materialize_at(child.clone(), materialized_at).unwrap();
    store
        .insert_jobs_strict(&[child_prepared])
        .await
        .expect("commit child outside parent transaction");
    parent
        .rollback()
        .await
        .expect("roll back simulated parent settlement");
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*)::bigint FROM queue_jobs WHERE fingerprint = $1",
        )
        .bind(&child.fingerprint)
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert_queue_database_code(
        store
            .insert_jobs_strict(
                &[PreparedQueueJob::materialize_at(child, materialized_at).unwrap()],
            )
            .await
            .expect_err("parent retry must encounter committed child"),
        "23505",
    );

    // Callable batch orchestration timestamps each child at its page boundary,
    // timestamps the continuation last, then inserts the complete plan once.
    reset(&pool).await;
    for value in 1_u8..=5 {
        seed_torrent(&pool, &format!("{value:040x}")).await;
    }
    let batch_payload = serde_json::json!({
        "InfoHashGreaterThan": "0000000000000000000000000000000000000000",
        "UpdatedBefore": "2100-01-01T00:00:00Z",
        "ChunkSize": 3,
        "BatchSize": 2
    })
    .to_string();
    let child_one_at = materialized_at;
    let child_two_at = materialized_at + chrono::TimeDelta::seconds(1);
    let continuation_at = materialized_at + chrono::TimeDelta::seconds(2);
    let mut clock = VecDeque::from([child_one_at, child_two_at, continuation_at]);
    seed_batch(&pool, "parent", &batch_payload).await;
    let outcome = run_batch(&store, || {
        clock.pop_front().expect("one clock tick per planned job")
    })
    .await
    .expect("run the batch job");
    assert!(clock.is_empty(), "handler must consume exactly three ticks");
    let AdmittedConsumeOutcome::Enqueued {
        report: batch_report,
        already_active,
        ..
    } = outcome
    else {
        panic!("{outcome:?}");
    };
    assert_eq!(batch_report.selected, 4);
    assert_eq!(batch_report.child_jobs, 2);
    assert_eq!(already_active, 0);
    assert!(batch_report.continued);
    assert!(!batch_report.done);
    assert_eq!(
        batch_report.max_info_hash,
        ProtocolId::from_hex("0000000000000000000000000000000000000004").unwrap()
    );
    let planned = sqlx::query(
        "SELECT queue, payload::text AS payload, fingerprint, priority, run_after \
         FROM queue_jobs WHERE id <> 'parent' ORDER BY run_after",
    )
    .fetch_all(&pool)
    .await
    .expect("read planned batch jobs");
    assert_eq!(planned.len(), 3);
    let planned_times = planned
        .iter()
        .map(|row| {
            row.try_get::<chrono::DateTime<Utc>, _>("run_after")
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(planned_times, [child_one_at, child_two_at, continuation_at]);
    let planned_queues = planned
        .iter()
        .map(|row| row.try_get::<String, _>("queue").unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        planned_queues,
        [PROCESS_TORRENT, PROCESS_TORRENT, PROCESS_TORRENT_BATCH]
    );
    let planned_priorities = planned
        .iter()
        .map(|row| row.try_get::<i32, _>("priority").unwrap())
        .collect::<Vec<_>>();
    assert_eq!(planned_priorities, [10, 10, 0]);
    let planned_payloads = planned
        .iter()
        .map(|row| {
            serde_json::from_str::<serde_json::Value>(&row.try_get::<String, _>("payload").unwrap())
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        planned_payloads[0]["InfoHashes"],
        serde_json::json!([
            "0000000000000000000000000000000000000001",
            "0000000000000000000000000000000000000002"
        ])
    );
    assert_eq!(
        planned_payloads[1]["InfoHashes"],
        serde_json::json!([
            "0000000000000000000000000000000000000003",
            "0000000000000000000000000000000000000004"
        ])
    );
    assert_eq!(
        planned_payloads[2]["InfoHashGreaterThan"],
        "0000000000000000000000000000000000000004"
    );
    for (row, payload) in planned.iter().zip(&planned_payloads) {
        let queue = row.try_get::<String, _>("queue").unwrap();
        let stored_fingerprint = row.try_get::<String, _>("fingerprint").unwrap();
        let logical_job = if queue == PROCESS_TORRENT_BATCH {
            bitmagnet_queue::process_torrent_batch_job(
                &serde_json::from_value(payload.clone()).unwrap(),
                QueueJobOptions::default(),
            )
            .unwrap()
        } else {
            bitmagnet_queue::process_torrent_job(
                &serde_json::from_value(payload.clone()).unwrap(),
                QueueJobOptions::default().with_priority(10),
            )
            .unwrap()
        };
        assert_eq!(stored_fingerprint, logical_job.fingerprint);
    }
    let count_before_retry: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM queue_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    // The next chunk's job would come first otherwise.
    sqlx::query("UPDATE queue_jobs SET run_after = now() + interval '1 day' WHERE queue = $1")
        .bind(PROCESS_TORRENT_BATCH)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE queue_jobs SET status = 'pending', run_after = now() WHERE id = 'parent'")
        .execute(&pool)
        .await
        .unwrap();
    let mut retry_clock = VecDeque::from([child_one_at, child_two_at, continuation_at]);
    let outcome = run_batch(&store, || {
        retry_clock.pop_front().expect("retry clock tick")
    })
    .await
    .expect("a parent that runs again accepts the jobs it queued before");
    assert!(
        matches!(
            &outcome,
            AdmittedConsumeOutcome::Enqueued { report, already_active: 3, .. }
                if report.child_jobs == 2
        ),
        "{outcome:?}"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*)::bigint FROM queue_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        count_before_retry,
        "the jobs are queued already"
    );

    reset(&pool).await;
    let mut no_match_clock_calls = 0_u8;
    let no_match = store
        .plan_process_torrent_batch_with_clock(&batch_payload, || {
            no_match_clock_calls += 1;
            materialized_at
        })
        .await
        .expect("empty batch payload")
        .report();
    assert_eq!(no_match.selected, 0);
    assert_eq!(no_match.child_jobs, 0);
    assert!(!no_match.continued);
    assert!(no_match.done);
    assert_eq!(no_match_clock_calls, 0, "empty pages create no jobs");
    for invalid in [
        "{".to_owned(),
        serde_json::json!({
            "InfoHashGreaterThan": "0000000000000000000000000000000000000000",
            "UpdatedBefore": "2100-01-01T00:00:00Z",
            "ChunkSize": 3,
            "BatchSize": 0
        })
        .to_string(),
        serde_json::json!({
            "InfoHashGreaterThan": "0000000000000000000000000000000000000000",
            "UpdatedBefore": "2100-01-01T00:00:00Z",
            "ChunkSize": 0,
            "BatchSize": 2
        })
        .to_string(),
    ] {
        assert!(store
            .plan_process_torrent_batch_with_clock(&invalid, || materialized_at)
            .await
            .is_err());
    }

    // A minimally granted batch-consumer role can claim and settle only the
    // fixed process_torrent_batch queue through migration-30 capabilities.
    // PUBLIC has no implicit EXECUTE, and the caller transaction retains the
    // claimed row lock so a two-connection pool skips to the next batch job.
    reset(&pool).await;
    seed(
        &pool,
        "batch-boundary-live",
        PROCESS_TORRENT,
        "pending",
        -100,
        -100,
        0,
        0,
        "{}",
    )
    .await;
    seed(
        &pool,
        "batch-boundary-a",
        PROCESS_TORRENT_BATCH,
        "pending",
        0,
        -2,
        0,
        0,
        "{}",
    )
    .await;
    seed(
        &pool,
        "batch-boundary-b",
        PROCESS_TORRENT_BATCH,
        "pending",
        0,
        -1,
        0,
        0,
        "{}",
    )
    .await;
    sqlx::query(
        "DO $$ BEGIN \
         IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'bitmagnet_queue_batch_test') THEN \
           EXECUTE 'DROP OWNED BY bitmagnet_queue_batch_test'; \
           EXECUTE 'DROP ROLE bitmagnet_queue_batch_test'; \
         END IF; END $$",
    )
    .execute(&pool)
    .await
    .expect("remove prior queue batch role");
    sqlx::query(
        "CREATE ROLE bitmagnet_queue_batch_test LOGIN PASSWORD 'queue-batch-test-password' \
         NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT",
    )
    .execute(&pool)
    .await
    .expect("create queue batch role");
    sqlx::query("GRANT USAGE ON SCHEMA public TO bitmagnet_queue_batch_test")
        .execute(&pool)
        .await
        .expect("grant public schema usage to batch role");

    let capability_catalog = sqlx::query(
        "SELECT p.oid::regprocedure::text AS signature, \
                p.prosecdef, p.proconfig, \
                pg_catalog.pg_get_userbyid(p.proowner) AS owner, \
                NOT EXISTS (\
                  SELECT 1 \
                  FROM pg_catalog.aclexplode(\
                    COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))\
                  ) AS acl \
                  WHERE acl.grantee = 0 AND acl.privilege_type = 'EXECUTE'\
                ) AS public_execute_revoked \
         FROM pg_catalog.pg_proc AS p \
         WHERE p.oid = ANY(ARRAY[\
           'public.process_torrent_batch_claim_job()'::regprocedure, \
           'public.process_torrent_batch_settle_processed(text,bigint)'::regprocedure, \
           'public.process_torrent_batch_settle_retry(text,bigint,text,bigint)'::regprocedure, \
           'public.process_torrent_batch_settle_failed(text,bigint,text)'::regprocedure\
         ]) \
         ORDER BY signature",
    )
    .fetch_all(&pool)
    .await
    .expect("inspect batch capability catalog contract");
    assert_eq!(capability_catalog.len(), 4);
    for row in capability_catalog {
        let signature = row.try_get::<String, _>("signature").unwrap();
        assert!(
            row.try_get::<bool, _>("prosecdef").unwrap(),
            "{signature} must be SECURITY DEFINER"
        );
        assert_eq!(
            row.try_get::<Option<Vec<String>>, _>("proconfig").unwrap(),
            Some(vec!["search_path=pg_catalog, pg_temp".to_owned()]),
            "{signature} must pin its search_path"
        );
        assert!(
            row.try_get::<bool, _>("public_execute_revoked").unwrap(),
            "{signature} must revoke PUBLIC EXECUTE"
        );
        assert_ne!(
            row.try_get::<String, _>("owner").unwrap(),
            "bitmagnet_queue_batch_test",
            "runtime ownership transfer is not part of migration 30"
        );
    }

    let batch_options = PgConnectOptions::from_str(&database_url())
        .expect("parse PostgreSQL URL")
        .username("bitmagnet_queue_batch_test")
        .password("queue-batch-test-password");
    // Below, two jobs are claimed at once, and each needs a second connection for its note.
    let batch_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(batch_options)
        .await
        .expect("connect minimally granted queue batch role");
    let public_claim = sqlx::query("SELECT * FROM public.process_torrent_batch_claim_job()")
        .execute(&batch_pool)
        .await
        .expect_err("PUBLIC must not inherit batch claim execution");
    assert_insufficient_privilege(public_claim);
    let enqueue_catalog = sqlx::query(
        "SELECT p.prosecdef, p.proconfig, \
                pg_catalog.pg_get_userbyid(p.proowner) AS owner, \
                NOT EXISTS (\
                  SELECT 1 \
                  FROM pg_catalog.aclexplode(\
                    COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))\
                  ) AS acl \
                  WHERE acl.grantee = 0 AND acl.privilege_type = 'EXECUTE'\
                ) AS public_execute_revoked \
         FROM pg_catalog.pg_proc AS p \
         WHERE p.oid = 'public.process_torrent_batch_enqueue_plan(\
           text[],timestamp with time zone[],integer[],text,\
           timestamp with time zone,timestamp with time zone\
         )'::regprocedure",
    )
    .fetch_one(&pool)
    .await
    .expect("inspect batch enqueue capability catalog contract");
    assert!(enqueue_catalog.try_get::<bool, _>("prosecdef").unwrap());
    assert_eq!(
        enqueue_catalog
            .try_get::<Option<Vec<String>>, _>("proconfig")
            .unwrap(),
        Some(vec!["search_path=pg_catalog, pg_temp".to_owned()])
    );
    assert!(enqueue_catalog
        .try_get::<bool, _>("public_execute_revoked")
        .unwrap());
    assert_ne!(
        enqueue_catalog.try_get::<String, _>("owner").unwrap(),
        "bitmagnet_queue_batch_test",
        "runtime ownership transfer is not part of migration 32"
    );
    let public_enqueue = sqlx::query(
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[]::text[], ARRAY[]::timestamptz[], ARRAY[]::integer[], \
           NULL::text, NULL::timestamptz, clock_timestamp()\
         )",
    )
    .execute(&batch_pool)
    .await
    .expect_err("PUBLIC must not inherit batch enqueue execution");
    assert_insufficient_privilege(public_enqueue);
    let status_catalog = sqlx::query(
        "SELECT p.prosecdef, p.proconfig, \
                pg_catalog.pg_get_userbyid(p.proowner) AS owner, \
                NOT EXISTS (\
                  SELECT 1 \
                  FROM pg_catalog.aclexplode(\
                    COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))\
                  ) AS acl \
                  WHERE acl.grantee = 0 AND acl.privilege_type = 'EXECUTE'\
                ) AS public_execute_revoked \
         FROM pg_catalog.pg_proc AS p \
         WHERE p.oid = 'public.process_torrent_batch_status_counts()'::regprocedure",
    )
    .fetch_one(&pool)
    .await
    .expect("inspect batch status capability catalog contract");
    assert!(status_catalog.try_get::<bool, _>("prosecdef").unwrap());
    assert_eq!(
        status_catalog
            .try_get::<Option<Vec<String>>, _>("proconfig")
            .unwrap(),
        Some(vec!["search_path=pg_catalog, pg_temp".to_owned()])
    );
    assert!(status_catalog
        .try_get::<bool, _>("public_execute_revoked")
        .unwrap());
    assert_ne!(
        status_catalog.try_get::<String, _>("owner").unwrap(),
        "bitmagnet_queue_batch_test",
        "runtime ownership transfer is not part of migration 33"
    );
    let public_status = sqlx::query("SELECT * FROM public.process_torrent_batch_status_counts()")
        .execute(&batch_pool)
        .await
        .expect_err("PUBLIC must not inherit batch status execution");
    assert_insufficient_privilege(public_status);

    sqlx::query(
        "GRANT EXECUTE ON FUNCTION \
           public.process_torrent_batch_claim_job(), \
           public.process_torrent_batch_settle_processed(text, bigint), \
           public.process_torrent_batch_settle_retry(text, bigint, text, bigint), \
           public.process_torrent_batch_settle_failed(text, bigint, text), \
           public.process_torrent_batch_enqueue_plan(\
             text[], timestamptz[], integer[], text, timestamptz, timestamptz\
           ), \
           public.process_torrent_batch_status_counts(), \
           public.process_torrent_batch_queue_job_start(text, uuid), \
           public.process_torrent_batch_queue_job_start_undone(text, uuid), \
           public.process_torrent_batch_queue_job_start_settled(text), \
           public.process_torrent_batch_queue_job_lost_claim(text), \
           public.process_torrent_batch_queue_job_pause(text, bigint) \
         TO bitmagnet_queue_batch_test",
    )
    .execute(&pool)
    .await
    .expect("grant reviewed batch queue capabilities");
    let cross_queue_settle = sqlx::query(
        "SELECT public.process_torrent_batch_settle_failed(\
           $1::text, $2::bigint, $3::text\
         )",
    )
    .bind("batch-boundary-live")
    .bind(0_i64)
    .bind("forbidden cross-queue settlement")
    .execute(&batch_pool)
    .await
    .expect_err("batch settle capability must reject another queue");
    assert_database_code(cross_queue_settle, "P0002");
    let direct_settle =
        sqlx::query("UPDATE queue_jobs SET status = 'failed' WHERE id = 'batch-boundary-a'")
            .execute(&batch_pool)
            .await
            .expect_err("batch role must not directly settle queue rows");
    assert_insufficient_privilege(direct_settle);
    let direct_insert = sqlx::query(
        "INSERT INTO queue_jobs \
         (fingerprint, queue, payload, run_after, archival_duration, created_at) \
         VALUES ('forbidden-batch-insert', 'process_torrent', '{}'::jsonb, \
                 clock_timestamp(), make_interval(secs => 604800), clock_timestamp())",
    )
    .execute(&batch_pool)
    .await
    .expect_err("batch role must not directly insert queue rows");
    assert_insufficient_privilege(direct_insert);
    let direct_status_select = sqlx::query("SELECT status FROM queue_jobs LIMIT 1")
        .execute(&batch_pool)
        .await
        .expect_err("batch role must not directly read queue status rows");
    assert_insufficient_privilege(direct_status_select);

    reset(&pool).await;
    for (id, queue, status) in [
        ("bounded-status-pending-a", PROCESS_TORRENT_BATCH, "pending"),
        ("bounded-status-pending-b", PROCESS_TORRENT_BATCH, "pending"),
        (
            "bounded-status-processed",
            PROCESS_TORRENT_BATCH,
            "processed",
        ),
        ("bounded-status-retry-a", PROCESS_TORRENT_BATCH, "retry"),
        ("bounded-status-retry-b", PROCESS_TORRENT_BATCH, "retry"),
        ("bounded-status-failed", PROCESS_TORRENT_BATCH, "failed"),
        ("hidden-live-processed", PROCESS_TORRENT, "processed"),
        ("hidden-other-retry", "unrelated-queue", "retry"),
    ] {
        seed(&pool, id, queue, status, 0, -1, 0, 2, "{}").await;
    }
    let bounded_status_store = QueueStore::new(batch_pool.clone());
    let mut bounded_counts = bounded_status_store
        .process_torrent_batch_status_counts()
        .await
        .expect("read status through fixed batch capability");
    bounded_counts.sort_by(|left, right| left.status.as_str().cmp(right.status.as_str()));
    assert_eq!(
        bounded_counts
            .iter()
            .map(|item| (item.queue.as_str(), item.status.as_str(), item.count))
            .collect::<Vec<_>>(),
        vec![
            (PROCESS_TORRENT_BATCH, "failed", 1),
            (PROCESS_TORRENT_BATCH, "pending", 2),
            (PROCESS_TORRENT_BATCH, "processed", 1),
            (PROCESS_TORRENT_BATCH, "retry", 2),
        ],
        "minimal role must see only nonempty fixed-label batch groups"
    );

    // The enqueue capability preserves raw-text fingerprints across JSONB
    // normalization, hardcodes the two allowed queues and fixed row fields,
    // and shares one exact application created_at across all planned rows.
    reset(&pool).await;
    let raw_child_a = r#"{"z":1, "a":"child-a"}"#;
    let raw_child_b = r#"{"a":"child-b","escaped":"a\\tb"}"#;
    let raw_continuation = r#"{"BatchSize":2, "ChunkSize":3}"#;
    let enqueue_created_at = chrono::DateTime::parse_from_rfc3339("2026-08-12T08:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let enqueue_run_a = enqueue_created_at + chrono::TimeDelta::seconds(1);
    let enqueue_run_b = enqueue_created_at + chrono::TimeDelta::seconds(2);
    let enqueue_run_continuation = enqueue_created_at + chrono::TimeDelta::seconds(3);
    let inserted: i64 = sqlx::query_scalar(
        "SELECT public.process_torrent_batch_enqueue_plan(\
           $1::text[], $2::timestamptz[], $3::integer[], \
           $4::text, $5::timestamptz, $6::timestamptz\
         )",
    )
    .bind(vec![raw_child_a, raw_child_b])
    .bind(vec![enqueue_run_a, enqueue_run_b])
    .bind(vec![4_i32, 10_i32])
    .bind(raw_continuation)
    .bind(enqueue_run_continuation)
    .bind(enqueue_created_at)
    .fetch_one(&batch_pool)
    .await
    .expect("enqueue fixed batch plan capability");
    assert_eq!(inserted, 3);
    let enqueued = sqlx::query(
        "SELECT fingerprint, queue, payload::text AS payload, \
                status::text AS status, retries, max_retries, priority, \
                run_after, created_at, ran_at IS NULL AS ran_at_null, \
                error IS NULL AS error_null, deadline IS NULL AS deadline_null, \
                archival_duration = interval '7 days' AS archive_seven_days, \
                EXTRACT(day FROM archival_duration)::bigint AS archive_days, \
                EXTRACT(epoch FROM archival_duration)::bigint AS archive_seconds \
         FROM queue_jobs ORDER BY run_after",
    )
    .fetch_all(&pool)
    .await
    .expect("read capability-enqueued batch plan");
    assert_eq!(enqueued.len(), 3);
    for (index, (raw, queue, priority, run_after)) in [
        (raw_child_a, PROCESS_TORRENT, 4, enqueue_run_a),
        (raw_child_b, PROCESS_TORRENT, 10, enqueue_run_b),
        (
            raw_continuation,
            PROCESS_TORRENT_BATCH,
            0,
            enqueue_run_continuation,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let row = &enqueued[index];
        assert_eq!(row.try_get::<String, _>("queue").unwrap(), queue);
        assert_eq!(
            row.try_get::<String, _>("fingerprint").unwrap(),
            fingerprint(queue, raw),
            "fingerprint must use the raw payload text"
        );
        assert_ne!(
            row.try_get::<String, _>("payload").unwrap(),
            raw,
            "fixture must observe PostgreSQL JSONB normalization"
        );
        assert_eq!(row.try_get::<String, _>("status").unwrap(), "pending");
        assert_eq!(row.try_get::<i32, _>("retries").unwrap(), 0);
        assert_eq!(row.try_get::<i32, _>("max_retries").unwrap(), 2);
        assert_eq!(row.try_get::<i32, _>("priority").unwrap(), priority);
        assert_eq!(
            row.try_get::<chrono::DateTime<Utc>, _>("run_after")
                .unwrap(),
            run_after
        );
        assert_eq!(
            row.try_get::<chrono::DateTime<Utc>, _>("created_at")
                .unwrap(),
            enqueue_created_at
        );
        for field in [
            "ran_at_null",
            "error_null",
            "deadline_null",
            "archive_seven_days",
        ] {
            assert!(row.try_get::<bool, _>(field).unwrap(), "{field}");
        }
        assert_eq!(row.try_get::<i64, _>("archive_days").unwrap(), 0);
        assert_eq!(
            row.try_get::<i64, _>("archive_seconds").unwrap(),
            7 * 24 * 60 * 60
        );
    }

    // Empty plan is an explicit successful no-op. Malformed arrays, payloads,
    // priorities, continuation pairs, and timestamps fail closed before the
    // single INSERT can affect any row.
    reset(&pool).await;
    let empty_inserted: i64 = sqlx::query_scalar(
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[]::text[], ARRAY[]::timestamptz[], ARRAY[]::integer[], \
           NULL::text, NULL::timestamptz, clock_timestamp()\
         )",
    )
    .fetch_one(&batch_pool)
    .await
    .expect("empty batch plan is a no-op");
    assert_eq!(empty_inserted, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*)::bigint FROM queue_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    for invalid in [
        "SELECT public.process_torrent_batch_enqueue_plan(\
           NULL::text[], ARRAY[]::timestamptz[], ARRAY[]::integer[], \
           NULL, NULL, clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[['{}']]::text[], ARRAY[clock_timestamp()]::timestamptz[], \
           ARRAY[4]::integer[], NULL, NULL, clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY['{}']::text[], ARRAY[]::timestamptz[], ARRAY[4]::integer[], \
           NULL, NULL, clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[NULL]::text[], ARRAY[clock_timestamp()]::timestamptz[], \
           ARRAY[4]::integer[], NULL, NULL, clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY['[]']::text[], ARRAY[clock_timestamp()]::timestamptz[], \
           ARRAY[4]::integer[], NULL, NULL, clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY['{']::text[], ARRAY[clock_timestamp()]::timestamptz[], \
           ARRAY[4]::integer[], NULL, NULL, clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY['{}']::text[], ARRAY[clock_timestamp()]::timestamptz[], \
           ARRAY[0]::integer[], NULL, NULL, clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[]::text[], ARRAY[]::timestamptz[], ARRAY[]::integer[], \
           '{}'::text, NULL, clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[]::text[], ARRAY[]::timestamptz[], ARRAY[]::integer[], \
           '[]'::text, clock_timestamp(), clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[]::text[], ARRAY[]::timestamptz[], ARRAY[]::integer[], \
           '{}'::text, clock_timestamp(), clock_timestamp())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[]::text[], ARRAY[]::timestamptz[], ARRAY[]::integer[], \
           NULL, NULL, NULL)",
    ] {
        let error = sqlx::query(invalid)
            .execute(&batch_pool)
            .await
            .expect_err("invalid batch plan must fail closed");
        assert_database_code(error, "22023");
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*)::bigint FROM queue_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );

    // An active row, pending or retry, is skipped as it is, and its siblings
    // are inserted. Only the rows that were inserted count.
    let active_payload = r#"{"raw": "active"}"#;
    let plan = |payloads: Vec<String>| {
        let batch_pool = batch_pool.clone();
        async move {
            let rows = payloads.len();
            sqlx::query_scalar::<_, i64>(
                "SELECT public.process_torrent_batch_enqueue_plan(\
                   $1::text[], $2::timestamptz[], $3::integer[], NULL, NULL, $4::timestamptz\
                 )",
            )
            .bind(payloads)
            .bind(vec![enqueue_created_at; rows])
            .bind(vec![4_i32; rows])
            .bind(enqueue_created_at)
            .fetch_one(&batch_pool)
            .await
            .expect("enqueue a plan")
        }
    };
    assert_eq!(plan(vec![active_payload.to_owned()]).await, 1);
    for status in ["pending", "retry"] {
        sqlx::query(
            "UPDATE queue_jobs SET status = $1::queue_job_status, retries = 1, priority = 7 \
             WHERE fingerprint = $2",
        )
        .bind(status)
        .bind(fingerprint(PROCESS_TORRENT, active_payload))
        .execute(&pool)
        .await
        .expect("mark the active row");
        let sibling = format!(r#"{{"raw":"beside-{status}"}}"#);
        assert_eq!(
            plan(vec![sibling.clone(), active_payload.to_owned()]).await,
            1
        );
        let rows: Vec<(String, String, i32, i32)> = sqlx::query_as(
            "SELECT fingerprint, status::text, retries, priority FROM queue_jobs \
             WHERE fingerprint = ANY($1) ORDER BY priority",
        )
        .bind(vec![
            fingerprint(PROCESS_TORRENT, &sibling),
            fingerprint(PROCESS_TORRENT, active_payload),
        ])
        .fetch_all(&pool)
        .await
        .expect("read both rows");
        assert_eq!(
            rows,
            [
                (
                    fingerprint(PROCESS_TORRENT, &sibling),
                    "pending".to_owned(),
                    0,
                    4
                ),
                (
                    fingerprint(PROCESS_TORRENT, active_payload),
                    status.to_owned(),
                    1,
                    7
                ),
            ]
        );
    }
    sqlx::query("UPDATE queue_jobs SET status = 'processed'")
        .execute(&pool)
        .await
        .expect("settle the active row");
    assert_eq!(
        plan(vec![active_payload.to_owned()]).await,
        1,
        "a processed fingerprint may be used again"
    );

    reset(&pool).await;
    seed(
        &pool,
        "batch-boundary-live",
        PROCESS_TORRENT,
        "pending",
        -100,
        -100,
        0,
        0,
        "{}",
    )
    .await;
    seed(
        &pool,
        "batch-boundary-a",
        PROCESS_TORRENT_BATCH,
        "pending",
        0,
        -2,
        0,
        0,
        "{}",
    )
    .await;
    seed(
        &pool,
        "batch-boundary-b",
        PROCESS_TORRENT_BATCH,
        "pending",
        0,
        -1,
        0,
        0,
        "{}",
    )
    .await;

    let batch_store = QueueStore::new(batch_pool.clone());
    let (batch_claimed_tx, batch_claimed_rx) = oneshot::channel();
    let (batch_release_tx, batch_release_rx) = oneshot::channel();
    let batch_claimed_tx = Arc::new(Mutex::new(Some(batch_claimed_tx)));
    let first_batch_store = batch_store.clone();
    let first_batch = tokio::spawn(async move {
        consume_one(&first_batch_store, PROCESS_TORRENT_BATCH, move |job| {
            let batch_claimed_tx = Arc::clone(&batch_claimed_tx);
            async move {
                batch_claimed_tx
                    .lock()
                    .await
                    .take()
                    .expect("batch claim notifier")
                    .send(job.id)
                    .expect("send claimed batch id");
                batch_release_rx.await.expect("release first batch handler");
                Ok::<(), String>(())
            }
        })
        .await
    });
    assert_eq!(
        batch_claimed_rx.await.expect("first batch claim"),
        "batch-boundary-a"
    );
    let second_batch = consume_one(&batch_store, PROCESS_TORRENT_BATCH, |_| async {
        Ok::<(), String>(())
    })
    .await
    .expect("second capability-mediated batch consume");
    assert!(matches!(
        second_batch,
        ConsumeOutcome::Processed { ref job } if job.id == "batch-boundary-b"
    ));
    batch_release_tx
        .send(())
        .expect("release first batch handler");
    assert!(matches!(
        first_batch
            .await
            .expect("join first batch")
            .expect("first batch consume"),
        ConsumeOutcome::Processed { ref job } if job.id == "batch-boundary-a"
    ));
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT status::text FROM queue_jobs WHERE id = 'batch-boundary-live'",
        )
        .fetch_one(&pool)
        .await
        .expect("read isolated live queue row"),
        "pending"
    );
    let repeat_settle = sqlx::query(
        "SELECT public.process_torrent_batch_settle_processed(\
           $1::text, $2::bigint\
         )",
    )
    .bind("batch-boundary-a")
    .bind(0_i64)
    .execute(&batch_pool)
    .await
    .expect_err("terminal batch row must not settle twice");
    assert_database_code(repeat_settle, "P0002");

    reset(&pool).await;
    seed(
        &pool,
        "batch-boundary-retry",
        PROCESS_TORRENT_BATCH,
        "pending",
        0,
        -1,
        0,
        2,
        "{}",
    )
    .await;
    assert!(matches!(
        consume_one(&batch_store, PROCESS_TORRENT_BATCH, |_| async {
                Err::<(), _>("capability retry")
            })
            .await
            .expect("settle batch retry through capability"),
        ConsumeOutcome::RetryScheduled { ref job, .. }
            if job.id == "batch-boundary-retry"
    ));
    reset(&pool).await;
    seed(
        &pool,
        "batch-boundary-failed",
        PROCESS_TORRENT_BATCH,
        "pending",
        0,
        -1,
        0,
        0,
        "{}",
    )
    .await;
    assert!(matches!(
        consume_one(&batch_store, PROCESS_TORRENT_BATCH, |_| async {
                Err::<(), _>("capability failed")
            })
            .await
            .expect("settle batch failure through capability"),
        ConsumeOutcome::Failed { ref job, .. }
            if job.id == "batch-boundary-failed"
    ));
    batch_pool.close().await;
    sqlx::query("DROP OWNED BY bitmagnet_queue_batch_test")
        .execute(&pool)
        .await
        .expect("drop queue batch role grants");
    sqlx::query("DROP ROLE bitmagnet_queue_batch_test")
        .execute(&pool)
        .await
        .expect("drop queue batch role");

    // Frozen dequeue order: pending before retry, then priority and run_after.
    reset(&pool).await;
    for (id, queue, status, priority, offset) in [
        ("dead", PROCESS_TORRENT, "failed", -100, -300),
        ("done", PROCESS_TORRENT, "processed", -100, -300),
        ("future", PROCESS_TORRENT, "pending", -100, 3600),
        ("other", "process_torrent_batch", "pending", -100, -300),
        ("p-a", PROCESS_TORRENT, "pending", 0, -60),
        ("p-b", PROCESS_TORRENT, "pending", 0, -30),
        ("p-c", PROCESS_TORRENT, "pending", 5, -120),
        ("p-d", PROCESS_TORRENT, "pending", -10, -10),
        ("r-a", PROCESS_TORRENT, "retry", 0, -90),
        ("r-b", PROCESS_TORRENT, "retry", 0, -45),
        ("r-c", PROCESS_TORRENT, "retry", 3, -200),
    ] {
        seed(&pool, id, queue, status, priority, offset, 0, 3, "{}").await;
    }
    let mut order = Vec::new();
    loop {
        match consume_one(&store, PROCESS_TORRENT, |_| async { Ok::<(), String>(()) })
            .await
            .expect("consume ordered job")
        {
            ConsumeOutcome::Processed { job } => order.push(job.id),
            ConsumeOutcome::Empty => break,
            other => panic!("unexpected ordering outcome: {other:?}"),
        }
    }
    assert_eq!(order, ["p-d", "p-a", "p-b", "p-c", "r-a", "r-b", "r-c"]);

    // SKIP LOCKED: a second consumer claims the next row while the first handler
    // deliberately holds its transaction and row lock open.
    reset(&pool).await;
    seed(
        &pool,
        "lock-a",
        PROCESS_TORRENT,
        "pending",
        0,
        -2,
        0,
        0,
        "{}",
    )
    .await;
    seed(
        &pool,
        "lock-b",
        PROCESS_TORRENT,
        "pending",
        0,
        -1,
        0,
        0,
        "{}",
    )
    .await;
    let (claimed_tx, claimed_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let claimed_tx = Arc::new(Mutex::new(Some(claimed_tx)));
    let first_store = store.clone();
    let first = tokio::spawn(async move {
        consume_one(&first_store, PROCESS_TORRENT, move |job| {
            let claimed_tx = Arc::clone(&claimed_tx);
            async move {
                claimed_tx
                    .lock()
                    .await
                    .take()
                    .expect("claim notifier")
                    .send(job.id)
                    .expect("send claimed id");
                release_rx.await.expect("release first handler");
                Ok::<(), String>(())
            }
        })
        .await
    });
    assert_eq!(claimed_rx.await.expect("first claim"), "lock-a");
    let second = consume_one(&store, PROCESS_TORRENT, |_| async { Ok::<(), String>(()) })
        .await
        .expect("second concurrent consume");
    assert!(matches!(
        second,
        ConsumeOutcome::Processed { ref job } if job.id == "lock-b"
    ));
    release_tx.send(()).expect("release first");
    assert!(matches!(
        first.await.expect("join first").expect("first consume"),
        ConsumeOutcome::Processed { ref job } if job.id == "lock-a"
    ));

    // Retry accounting: pending failure uses retry count zero (exactly 16s),
    // retry claims increment before handling, and max_retries=2 gives 3 attempts.
    reset(&pool).await;
    seed(
        &pool,
        "retry",
        PROCESS_TORRENT,
        "pending",
        0,
        -1,
        0,
        2,
        "{}",
    )
    .await;
    let first_failure = consume_one(&store, PROCESS_TORRENT, |_| async { Err::<(), _>("first") })
        .await
        .expect("settle first failure");
    assert!(matches!(
        first_failure,
        ConsumeOutcome::RetryScheduled { ref job, delay }
            if job.retries == 0 && delay == Duration::from_secs(16)
    ));
    make_ready(&pool, "retry").await;
    let second_failure = consume_one(&store, PROCESS_TORRENT, |_| async {
        Err::<(), _>("second")
    })
    .await
    .expect("settle second failure");
    assert!(matches!(
        second_failure,
        ConsumeOutcome::RetryScheduled { ref job, delay }
            if job.retries == 1
                && (Duration::from_secs(17)..=Duration::from_secs(46)).contains(&delay)
    ));
    make_ready(&pool, "retry").await;
    assert!(matches!(
        consume_one(&store, PROCESS_TORRENT, |_| async { Err::<(), _>("third") })
            .await
            .expect("settle terminal failure"),
        ConsumeOutcome::Failed { ref job, ref error }
            if job.retries == 2 && error == "third"
    ));
    let stored: (String, i32, bool, String) = sqlx::query_as(
        "SELECT status::text, retries, ran_at > clock_timestamp() - interval '1 minute', error \
         FROM queue_jobs WHERE id = 'retry'",
    )
    .fetch_one(&pool)
    .await
    .expect("read the terminal failure");
    assert_eq!(stored, ("failed".to_owned(), 2, true, "third".to_owned()));

    // Go recovers handler panics; Rust must also settle them instead of
    // crash-looping forever on the same locked row.
    seed(
        &pool,
        "panic",
        PROCESS_TORRENT,
        "pending",
        0,
        -1,
        0,
        0,
        "{}",
    )
    .await;
    assert!(matches!(
        consume_one(&store, PROCESS_TORRENT, |_| async {
                panic!("poison payload");
                #[allow(unreachable_code)]
                Ok::<(), String>(())
            })
            .await
            .expect("settle panicking handler"),
        ConsumeOutcome::Failed { ref job, ref error }
            if job.id == "panic" && error.contains("poison payload")
    ));

    pool.close().await;
}

/// The database keeps the functions of migration 29, and the roles that may
/// call them. No Rust program calls them any more, so this test does: such a
/// role reaches the scratch queue and its one cursor, and nothing of the live
/// queue.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn the_shadow_role_reaches_only_the_scratch_queue() {
    let pool = connect().await;
    reset(&pool).await;
    seed(&pool, "live", PROCESS_TORRENT, "pending", 0, -1, 0, 2, "{}").await;
    sqlx::raw_sql(
        "DO $$ BEGIN \
         IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'bitmagnet_queue_shadow_test') THEN \
           EXECUTE 'DROP OWNED BY bitmagnet_queue_shadow_test'; \
           EXECUTE 'DROP ROLE bitmagnet_queue_shadow_test'; \
         END IF; END $$; \
         CREATE ROLE bitmagnet_queue_shadow_test LOGIN PASSWORD 'queue-shadow-test-password' \
           NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT; \
         GRANT USAGE ON SCHEMA public TO bitmagnet_queue_shadow_test; \
         GRANT SELECT ON queue_jobs TO bitmagnet_queue_shadow_test;",
    )
    .execute(&pool)
    .await
    .expect("create the shadow role");
    let options = PgConnectOptions::from_str(&database_url())
        .expect("parse PostgreSQL URL")
        .username("bitmagnet_queue_shadow_test")
        .password("queue-shadow-test-password");
    let shadow_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("connect as the shadow role");
    let refused = async |sql: &'static str, code: &str| {
        let error = sqlx::raw_sql(sql)
            .execute(&shadow_pool)
            .await
            .expect_err(sql);
        assert_database_code(error, code);
    };

    // PUBLIC may call none of them.
    refused("SELECT * FROM public.ingest_shadow_claim_job()", "42501").await;
    sqlx::raw_sql(
        "GRANT EXECUTE ON FUNCTION \
           public.ingest_shadow_lock_cursor(boolean, timestamptz, text), \
           public.ingest_shadow_advance_cursor(timestamptz, text), \
           public.ingest_shadow_enqueue_job(text, jsonb, bigint, bigint, bigint, integer), \
           public.ingest_shadow_claim_job(), \
           public.ingest_shadow_settle_processed(text, bigint), \
           public.ingest_shadow_settle_retry(text, bigint, text, bigint), \
           public.ingest_shadow_settle_failed(text, bigint, text) \
         TO bitmagnet_queue_shadow_test",
    )
    .execute(&pool)
    .await
    .expect("grant the functions");

    // Neither queue and no cursor can be written directly.
    for sql in [
        "INSERT INTO queue_jobs \
         (fingerprint, queue, payload, run_after, archival_duration, created_at) \
         VALUES ('forbidden', 'process_torrent', '{}'::jsonb, \
                 clock_timestamp(), interval '1 hour', clock_timestamp())",
        "INSERT INTO queue_jobs \
         (fingerprint, queue, payload, run_after, archival_duration, created_at) \
         VALUES ('forbidden', 'process_torrent_shadow', '{}'::jsonb, \
                 clock_timestamp(), interval '1 hour', clock_timestamp())",
        "UPDATE queue_jobs SET status = 'failed' WHERE id = 'live'",
        "INSERT INTO queue_mirror_cursors (source_queue, shadow_queue) \
         VALUES ('arbitrary_source', 'arbitrary_shadow')",
        "UPDATE queue_mirror_cursors SET source_job_id = 'forbidden'",
    ] {
        refused(sql, "42501").await;
    }
    // The functions take no queue, and settle no live job.
    refused(
        "SELECT public.ingest_shadow_enqueue_job(\
           'process_torrent', 'forbidden', '{}'::jsonb, 0, 0, 3600, 0)",
        "42883",
    )
    .await;
    for sql in [
        "SELECT public.ingest_shadow_settle_processed('live', 0)",
        "SELECT public.ingest_shadow_settle_retry('live', 0, 'forbidden', 0)",
        "SELECT public.ingest_shadow_settle_failed('live', 0, 'forbidden')",
    ] {
        refused(sql, "P0002").await;
    }
    refused(
        "SELECT * FROM public.ingest_shadow_lock_cursor(\
           NULL::boolean, NULL::timestamptz, NULL::text)",
        "22023",
    )
    .await;

    // With a job of its own there, the live one is still not what it claims.
    sqlx::raw_sql(
        "SELECT * FROM public.ingest_shadow_lock_cursor(true, NULL::timestamptz, NULL::text); \
         SELECT public.ingest_shadow_advance_cursor(clock_timestamp(), 'live'); \
         SELECT public.ingest_shadow_enqueue_job('scratch', '{}'::jsonb, 0, 0, 3600, 0);",
    )
    .execute(&shadow_pool)
    .await
    .expect("move the cursor and add a scratch job");
    for expected in [Some(PROCESS_TORRENT_SHADOW), None] {
        let claimed = sqlx::query("SELECT id, queue FROM public.ingest_shadow_claim_job()")
            .fetch_optional(&shadow_pool)
            .await
            .expect("claim through the function");
        assert_eq!(
            claimed.as_ref().map(|job| job.get::<String, _>("queue")),
            expected.map(str::to_owned)
        );
        if let Some(job) = claimed {
            sqlx::query("SELECT public.ingest_shadow_settle_processed($1, 0)")
                .bind(job.get::<String, _>("id"))
                .execute(&shadow_pool)
                .await
                .expect("settle through the function");
        }
    }
    assert_eq!(
        job_row(&pool, "live").await,
        ("pending".to_owned(), 0, true)
    );

    shadow_pool.close().await;
    sqlx::raw_sql(
        "DROP OWNED BY bitmagnet_queue_shadow_test; DROP ROLE bitmagnet_queue_shadow_test;",
    )
    .execute(&pool)
    .await
    .expect("drop the shadow role");
}

/// Whoever is the queue's only consumer has to take every job, or the ones it
/// leaves wait for ever. Beside Go, a worker leaves Go the jobs above its bound.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_sole_worker_takes_a_job_at_every_priority() {
    // Producers use 0, 4, 10 and 20. Nothing in the table keeps others out.
    const PRIORITIES: [i32; 9] = [i32::MIN, -1, 0, 4, 10, 19, 20, 21, i32::MAX];
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());
    for (admission, left) in [
        (ProcessTorrentAdmission::Sole, vec![]),
        (
            ProcessTorrentAdmission::Organic { max_priority: 20 },
            vec![21, i32::MAX],
        ),
    ] {
        reset(&pool).await;
        for (n, priority) in PRIORITIES.into_iter().enumerate() {
            let payload = format!(r#"{{"InfoHashes":["{n:040x}"]}}"#);
            for status in ["pending", "retry"] {
                let id = format!("{status}-{priority}");
                seed(
                    &pool,
                    &id,
                    PROCESS_TORRENT,
                    status,
                    priority,
                    -1,
                    0,
                    1,
                    &payload,
                )
                .await;
            }
        }
        loop {
            let outcome =
                consume_process_torrent(&store, admission, &[], |_| async { JobVerdict::Complete })
                    .await
                    .expect("claim");
            match outcome {
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. }) => {}
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => break,
                other => panic!("{admission:?}: {other:?}"),
            }
        }
        for status in ["pending", "retry"] {
            let waiting: Vec<i32> = sqlx::query_scalar(
                "SELECT priority FROM queue_jobs WHERE status = $1::queue_job_status ORDER BY 1",
            )
            .bind(status)
            .fetch_all(&pool)
            .await
            .expect("read what waits");
            assert_eq!(waiting, left, "{admission:?}, {status}");
        }
    }
}

/// What the loop did, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Did {
    Claimed(String),
    Ended(String),
    CleansUp,
}

/// A queue whose handler is `handle`, and which writes down what the loop does.
struct Recorded<H> {
    queue: &'static str,
    handle: H,
    did: std::sync::Mutex<Vec<Did>>,
    /// How often it was told that a claim ends.
    settles: std::sync::atomic::AtomicUsize,
}

impl<H> Recorded<H> {
    fn new(handle: H) -> Self {
        Self {
            queue: LOOP_QUEUE,
            handle,
            did: std::sync::Mutex::default(),
            settles: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn did(&self) -> Vec<Did> {
        self.did.lock().unwrap().clone()
    }

    fn note(&self, did: Did) {
        self.did.lock().unwrap().push(did);
    }
}

impl<H, Fut> QueueWork for Recorded<H>
where
    H: Fn(DequeuedJob) -> Fut + Sync,
    Fut: std::future::Future<Output = JobVerdict> + Send,
{
    fn claim(&self) -> Claim<'_> {
        Claim::Next(self.queue)
    }

    fn handle(&self, job: DequeuedJob) -> impl std::future::Future<Output = JobVerdict> + Send {
        (self.handle)(job)
    }

    fn seen(&self, event: Event<'_>) {
        match event {
            Event::Claimed(job) => self.note(Did::Claimed(job.id.clone())),
            Event::Polled(Ok(
                AdmittedConsumeOutcome::Settled(
                    ConsumeOutcome::Processed { job }
                    | ConsumeOutcome::RetryScheduled { job, .. }
                    | ConsumeOutcome::Failed { job, .. },
                )
                | AdmittedConsumeOutcome::Abstained { job, .. }
                | AdmittedConsumeOutcome::Split { job, .. },
            )) => self.note(Did::Ended(job.id.clone())),
            Event::CleansUp => self.note(Did::CleansUp),
            Event::Settles { .. } => {
                self.settles
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            _ => {}
        }
    }
}

const LOOP_QUEUE: &str = "worker_loop_test";

/// Long pauses, so that a test sees at most one.
const LOOP_PACE: Pace = Pace {
    check_interval: Duration::from_secs(60),
    check_jitter: Duration::ZERO,
    job_timeout: Duration::from_secs(30),
    stop_grace: Duration::from_secs(30),
};

/// Runs the loop until `stop`: the job that it dropped, and its metrics.
async fn run_loop<H, Fut>(
    pool: &PgPool,
    queue: &Recorded<H>,
    pace: &Pace,
    stop: impl std::future::Future<Output = ()>,
) -> (Option<String>, String)
where
    H: Fn(DequeuedJob) -> Fut + Sync,
    Fut: std::future::Future<Output = JobVerdict> + Send,
{
    let registry = prometheus::Registry::new();
    run_loop_with(pool, queue, pace, &registry, None, stop).await
}

/// The same, for a worker that cleans up too.
async fn run_cleaning_loop<H, Fut>(
    pool: &PgPool,
    queue: &Recorded<H>,
    pace: &Pace,
    stop: impl std::future::Future<Output = ()>,
) -> String
where
    H: Fn(DequeuedJob) -> Fut + Sync,
    Fut: std::future::Future<Output = JobVerdict> + Send,
{
    let registry = prometheus::Registry::new();
    let cleanup = Cleanup::register(&registry).unwrap();
    run_loop_with(pool, queue, pace, &registry, Some(&cleanup), stop)
        .await
        .1
}

async fn run_loop_with<H, Fut>(
    pool: &PgPool,
    queue: &Recorded<H>,
    pace: &Pace,
    registry: &prometheus::Registry,
    cleanup: Option<&Cleanup>,
    stop: impl std::future::Future<Output = ()>,
) -> (Option<String>, String)
where
    H: Fn(DequeuedJob) -> Fut + Sync,
    Fut: std::future::Future<Output = JobVerdict> + Send,
{
    let counts = WorkerCounts::register(registry, LOOP_QUEUE).unwrap();
    let dropped = tokio::time::timeout(
        Duration::from_secs(60),
        work(pool, queue, pace, &counts, cleanup, stop),
    )
    .await
    .expect("a stop ends the loop");
    let mut text = String::new();
    prometheus::TextEncoder::new()
        .encode_utf8(&registry.gather(), &mut text)
        .unwrap();
    (dropped, text)
}

async fn seed_loop_jobs(pool: &PgPool, ids: &[&str]) {
    reset(pool).await;
    for (priority, id) in (0..).zip(ids) {
        seed(pool, id, LOOP_QUEUE, "pending", priority, -1, 0, 2, "{}").await;
    }
}

/// A job's status and retries, and whether nobody has it locked.
async fn job_row(pool: &PgPool, id: &str) -> (String, i32, bool) {
    let row = sqlx::query("SELECT status::text AS status, retries FROM queue_jobs WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap();
    let free = sqlx::query("SELECT 1 FROM queue_jobs WHERE id = $1 FOR UPDATE SKIP LOCKED")
        .bind(id)
        .fetch_optional(pool)
        .await
        .unwrap()
        .is_some();
    (row.get("status"), row.get("retries"), free)
}

fn claimed(id: &str) -> Did {
    Did::Claimed(id.to_owned())
}

fn ended(id: &str) -> Did {
    Did::Ended(id.to_owned())
}

#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_worker_that_is_told_to_stop_before_it_polls_takes_no_job() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    let queue = Recorded::new(|_| std::future::ready(JobVerdict::Complete));
    let (dropped, _) = run_loop(&pool, &queue, &LOOP_PACE, std::future::ready(())).await;
    assert_eq!(dropped, None);
    assert_eq!(queue.did(), []);
    assert_eq!(
        job_row(&pool, "first").await,
        ("pending".to_owned(), 0, true)
    );
}

/// A job can leave others for what it did not do. Only the next claim finds them,
/// so the loop does not pause first.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_job_that_another_leaves_is_taken_without_a_pause() {
    let pool = connect().await;
    reset(&pool).await;
    // Only jobs of this queue can be left.
    seed(
        &pool,
        "first",
        PROCESS_TORRENT,
        "pending",
        0,
        -1,
        0,
        2,
        "{}",
    )
    .await;
    let takes_the_other = tokio::sync::Notify::new();
    let handle = |job: DequeuedJob| {
        let verdict = if job.id == "first" {
            let left = serde_json::json!({"left": "over"});
            let left = new_queue_job(PROCESS_TORRENT, &left, QueueJobOptions::default());
            JobVerdict::Split(vec![left.unwrap()])
        } else {
            takes_the_other.notify_one();
            JobVerdict::Complete
        };
        std::future::ready(verdict)
    };
    let queue = Recorded {
        queue: PROCESS_TORRENT,
        ..Recorded::new(handle)
    };
    let pace = Pace {
        check_interval: Duration::from_secs(3_600),
        ..LOOP_PACE
    };
    let run = run_loop(&pool, &queue, &pace, takes_the_other.notified());
    if tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .is_err()
    {
        panic!("the loop pauses first, after {:?}", queue.did());
    }
    let did = queue.did();
    assert_eq!(did[..2], [claimed("first"), ended("first")]);
    assert!(
        matches!(
            &did[2..],
            [Did::Claimed(other), Did::Ended(done)] if other == done
        ),
        "{did:?}"
    );
}

/// Also the claim of a job whose handler does not run, as its deadline has passed. Whoever watches the
/// loop would otherwise count the settle to the claim.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn the_loop_says_that_it_ends_each_claim() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["late", "good"]).await;
    sqlx::query(
        "UPDATE queue_jobs SET deadline = clock_timestamp() - interval '1 hour' WHERE id = 'late'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let runs = tokio::sync::Notify::new();
    let queue = Recorded::new(|_| {
        runs.notify_one();
        std::future::ready(JobVerdict::Complete)
    });
    run_loop(&pool, &queue, &LOOP_PACE, runs.notified()).await;
    assert_eq!(queue.did(), [ended("late"), claimed("good"), ended("good")]);
    let settles = queue.settles.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(settles, 2);
}

/// The job that runs at a stop ends, and the next one is left alone.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_stop_lets_the_job_end_and_takes_no_other() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first", "second"]).await;
    let (started, go_on) = (tokio::sync::Notify::new(), tokio::sync::Notify::new());
    let queue = Recorded::new(|_| async {
        started.notify_one();
        go_on.notified().await;
        JobVerdict::Complete
    });
    let (dropped, metrics) = run_loop(&pool, &queue, &LOOP_PACE, async {
        started.notified().await;
        // The job ends only after the stop.
        go_on.notify_one();
    })
    .await;
    assert_eq!(dropped, None);
    assert_eq!(queue.did(), [claimed("first"), ended("first")]);
    assert_eq!(job_row(&pool, "first").await.0, "processed");
    assert_eq!(job_row(&pool, "second").await.0, "pending");
    assert!(
        metrics.contains("bitmagnet_queue_worker_dropped_jobs_total{queue=\"worker_loop_test\"} 0")
    );
}

/// A job that does not end in time goes back to the queue as it was.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_job_that_outlives_the_grace_of_a_stop_is_dropped() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first", "second"]).await;
    let started = tokio::sync::Notify::new();
    let queue = Recorded::new(|_| async {
        started.notify_one();
        std::future::pending().await
    });
    let pace = Pace {
        stop_grace: Duration::from_millis(200),
        ..LOOP_PACE
    };
    let (dropped, metrics) = run_loop(&pool, &queue, &pace, started.notified()).await;
    assert_eq!(dropped.as_deref(), Some("first"));
    assert_eq!(queue.did(), [claimed("first")]);
    assert!(
        metrics.contains("bitmagnet_queue_worker_dropped_jobs_total{queue=\"worker_loop_test\"} 1")
    );
    is_given_back(&pool, "first").await;
}

/// A stop does not wait for a claim. PostgreSQL may have locked a job for it by
/// then, and the worker not know yet. The job is free again, as it was, once the
/// rollback gets through, or once the connection ends if nothing does.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_stop_during_a_claim_gives_the_job_back() {
    const JOB: &str = "claimed-unheard";
    let pool = connect().await;
    for rollback_gets_through in [true, false] {
        seed_loop_jobs(&pool, &[JOB]).await;
        let claim = UnheardClaim::of(JOB, rollback_gets_through).await;
        let queue = Recorded::new(|_| std::future::ready(JobVerdict::Complete));
        let stop = async {
            claim.answered.notified().await;
            assert!(!job_row(&pool, JOB).await.2, "the claim has the job");
        };
        let run = run_loop(&claim.pool, &queue, &LOOP_PACE, stop);
        let (dropped, _) = tokio::time::timeout(Duration::from_secs(10), run)
            .await
            .expect("the stop does not wait for the claim");
        assert_eq!(dropped, None);
        assert_eq!(queue.did(), []);
        if !rollback_gets_through {
            assert!(!job_row(&pool, JOB).await.2, "PostgreSQL knows of no stop");
            // As when the process ends.
            claim.link.abort();
        }
        is_given_back(&pool, JOB).await;
    }
}

/// A connection on which the worker never hears that it has claimed `job`, nor
/// anything after that.
struct UnheardClaim {
    pool: PgPool,
    /// PostgreSQL has locked the job, and said so.
    answered: Arc<tokio::sync::Notify>,
    link: tokio::task::JoinHandle<()>,
}

impl UnheardClaim {
    /// `still_heard` is whether PostgreSQL gets what the worker says after that.
    async fn of(job: &'static str, still_heard: bool) -> Self {
        let options = PgConnectOptions::from_str(&database_url()).unwrap();
        let server = (options.get_host().to_owned(), options.get_port());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let answered = Arc::new(tokio::sync::Notify::new());
        let says = Arc::clone(&answered);
        let link = tokio::spawn(async move {
            let (mut worker, _) = listener.accept().await.unwrap();
            let mut server = TcpStream::connect(server).await.unwrap();
            let (mut answer, mut request) = (vec![0; 1 << 16], vec![0; 1 << 16]);
            let mut claimed = false;
            loop {
                tokio::select! {
                    size = server.read(&mut answer) => {
                        let answer = &answer[..size.unwrap_or(0)];
                        if answer.is_empty() {
                            return;
                        }
                        if answer.windows(job.len()).any(|part| part == job.as_bytes()) {
                            claimed = true;
                            says.notify_one();
                        }
                        if !claimed && worker.write_all(answer).await.is_err() {
                            return;
                        }
                    }
                    size = worker.read(&mut request), if !claimed || still_heard => {
                        let request = &request[..size.unwrap_or(0)];
                        if request.is_empty() || server.write_all(request).await.is_err() {
                            return;
                        }
                    }
                }
            }
        });
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options.host("127.0.0.1").port(port))
            .await
            .unwrap();
        Self {
            pool,
            answered,
            link,
        }
    }
}

/// The rollback may still be on its way when the loop returns.
async fn is_given_back(pool: &PgPool, job: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !job_row(pool, job).await.2 {
        assert!(tokio::time::Instant::now() < deadline, "the row is locked");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(job_row(pool, job).await, ("pending".to_owned(), 0, true));
}

/// What a job committed before its timeout stays, and the job is tried again.
/// The strict producer then finds what is there already.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_job_that_takes_too_long_is_tried_again_and_its_children_stay() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    let store = QueueStore::new(pool.clone());
    let child = || {
        let child = new_queue_job(
            "producer_contract",
            &serde_json::json!({"child": "timeout-survivor"}),
            QueueJobOptions::default(),
        )
        .unwrap();
        PreparedQueueJob::materialize_at(child, Utc::now()).unwrap()
    };
    let committed = tokio::sync::Notify::new();
    let queue = Recorded::new(|_| async {
        store.insert_jobs_strict(&[child()]).await.unwrap();
        committed.notify_one();
        std::future::pending().await
    });
    let pace = Pace {
        job_timeout: Duration::from_secs(2),
        ..LOOP_PACE
    };
    let (dropped, _) = run_loop(&pool, &queue, &pace, committed.notified()).await;
    assert_eq!(dropped, None);
    assert_eq!(job_row(&pool, "first").await, ("retry".to_owned(), 0, true));
    let error: String = sqlx::query_scalar("SELECT error FROM queue_jobs WHERE id = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(error, "job exceeded its 2s timeout");
    assert_queue_database_code(
        store.insert_jobs_strict(&[child()]).await.unwrap_err(),
        "23505",
    );
}

/// The queue does not say that it remembers what it refused, so the loop waits
/// before it would take the same job again.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_refused_job_that_is_not_remembered_is_not_taken_again_at_once() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    let queue = Recorded::new(|_| std::future::ready(JobVerdict::Abstain("not mine".to_owned())));
    let (_, _) = run_loop(
        &pool,
        &queue,
        &LOOP_PACE,
        tokio::time::sleep(Duration::from_millis(700)),
    )
    .await;
    assert_eq!(queue.did(), [claimed("first"), ended("first")]);
    assert_eq!(
        job_row(&pool, "first").await,
        ("pending".to_owned(), 0, true)
    );
}

/// The clock stands still for both, as they are one transaction.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn only_a_finished_job_past_its_time_is_deleted() {
    let pool = connect().await;
    reset(&pool).await;
    let mut transaction = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, \
           run_after, ran_at, archival_duration, created_at, priority) \
         SELECT status || ' ' || age.name, status || ' ' || age.name, status, \
           status::queue_job_status, '{}', now() - interval '3 hours', \
           now() - interval '1 hour' - age.more::interval, '1 hour', \
           now() - interval '2 hours', 0 \
         FROM unnest(ARRAY['pending', 'retry', 'processed', 'failed']) AS status, \
           (VALUES ('early', '-1 microsecond'), ('due', '0'), ('overdue', '1 microsecond'), \
             ('undated', NULL)) AS age (name, more)",
    )
    .execute(&mut *transaction)
    .await
    .unwrap();
    let batch = sqlx::query("SELECT * FROM public.queue_delete_overdue_jobs()")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    assert_eq!(batch.get::<i64, _>("deleted"), 4);
    assert!(!batch.get::<bool, _>("more"));
    // Without a ran_at they count from when they were created here, two hours ago.
    assert_eq!(batch.get::<f64, _>("oldest_overdue_seconds"), 3600.0);
    let left: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM queue_jobs WHERE status IN ('processed', 'failed') ORDER BY id",
    )
    .fetch_all(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(
        left,
        [
            "failed due",
            "failed early",
            "processed due",
            "processed early"
        ]
    );
    let waiting: i64 =
        sqlx::query_scalar("SELECT count(*) FROM queue_jobs WHERE status IN ('pending', 'retry')")
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    assert_eq!(waiting, 8);
}

async fn seed_overdue_jobs(pool: &PgPool, count: i32) {
    sqlx::query(
        "INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, \
           run_after, ran_at, archival_duration, created_at, priority) \
         SELECT 'overdue-' || n, 'overdue-' || n, 'another queue', 'processed', '{}', \
           now(), now() - interval '2 hours', '1 hour', now(), 0 \
         FROM generate_series(1, $1) AS n",
    )
    .bind(count)
    .execute(pool)
    .await
    .unwrap();
}

async fn overdue_jobs(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM queue_jobs WHERE id LIKE 'overdue-%'")
        .fetch_one(pool)
        .await
        .unwrap()
}

fn metric(metrics: &str, name: &str) -> f64 {
    let line = metrics
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("{name} in {metrics}"));
    line.parse().unwrap()
}

/// The batch worker's role can delete overdue jobs with the function and in no
/// other way, and only as long as it may call it. The roles go with the transaction.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_cleanup_needs_no_right_on_the_table() {
    async fn refused(transaction: &mut sqlx::PgConnection, statement: &'static str) {
        sqlx::raw_sql("SAVEPOINT refused")
            .execute(&mut *transaction)
            .await
            .unwrap();
        let error = sqlx::query(statement)
            .execute(&mut *transaction)
            .await
            .expect_err(statement);
        let code = error.as_database_error().and_then(|error| error.code());
        assert_eq!(code.as_deref(), Some("42501"), "{statement}: {error}");
        sqlx::raw_sql("ROLLBACK TO refused")
            .execute(transaction)
            .await
            .unwrap();
    }

    const SWEEP: &str = "SELECT * FROM public.queue_delete_overdue_jobs()";
    let pool = connect().await;
    reset(&pool).await;
    seed_overdue_jobs(&pool, 3).await;
    let rights = include_str!("../../../../testdata/roles/process_torrent_batch.sql")
        .replace("{owner}", "cleanup_test_owner")
        .replace("{runtime}", "cleanup_test_worker");
    let mut transaction = pool.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(rights))
        .execute(&mut *transaction)
        .await
        .unwrap();

    sqlx::raw_sql("SET LOCAL ROLE cleanup_test_worker")
        .execute(&mut *transaction)
        .await
        .unwrap();
    refused(&mut transaction, "DELETE FROM public.queue_jobs").await;
    refused(&mut transaction, "SELECT id FROM public.queue_jobs").await;
    let batch = sqlx::query(SWEEP)
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    assert_eq!(batch.get::<i64, _>("deleted"), 3);

    sqlx::raw_sql(
        "RESET ROLE; \
         REVOKE EXECUTE ON FUNCTION public.queue_delete_overdue_jobs() FROM cleanup_test_worker; \
         SET LOCAL ROLE cleanup_test_worker",
    )
    .execute(&mut *transaction)
    .await
    .unwrap();
    refused(&mut transaction, SWEEP).await;
    transaction.rollback().await.unwrap();
}

/// A backlog of several batches does not keep the jobs waiting, nor the jobs it.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_cleanup_takes_turns_with_the_jobs() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first", "second"]).await;
    seed_overdue_jobs(&pool, 2_500).await;
    let queue = Recorded::new(|_| std::future::ready(JobVerdict::Complete));
    let metrics = run_cleaning_loop(&pool, &queue, &LOOP_PACE, async {
        while overdue_jobs(&pool).await > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Another batch, if there were one, would come at once.
        tokio::time::sleep(Duration::from_millis(300)).await;
    })
    .await;
    assert_eq!(
        queue.did(),
        [
            Did::CleansUp,
            claimed("first"),
            ended("first"),
            Did::CleansUp,
            claimed("second"),
            ended("second"),
            Did::CleansUp,
        ]
    );
    let metric = |name| metric(&metrics, name);
    assert_eq!(
        metric("bitmagnet_queue_cleanup_deleted_jobs_total"),
        2_500.0
    );
    let oldest = metric("bitmagnet_queue_cleanup_oldest_overdue_seconds");
    assert!((3600.0..3700.0).contains(&oldest), "{oldest}");
    assert!(metric("bitmagnet_queue_cleanup_last_success_timestamp_seconds") > 1.7e9);
}

/// A sweep without a job to delete has succeeded, and one that has not been
/// done has not.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn nothing_to_delete_does_not_look_like_no_cleanup() {
    let pool = connect().await;
    reset(&pool).await;
    let queue = Recorded::new(|_| std::future::ready(JobVerdict::Complete));
    let success = "bitmagnet_queue_cleanup_last_success_timestamp_seconds";
    let failures = |metrics: &str| {
        ["rolled_back", "timed_out", "unknown"].map(|outcome| {
            let name = format!("bitmagnet_queue_cleanup_failures_total{{outcome=\"{outcome}\"}}");
            metric(metrics, &name)
        })
    };

    let soon = tokio::time::sleep(Duration::from_millis(500));
    let metrics = run_cleaning_loop(&pool, &queue, &LOOP_PACE, soon).await;
    assert!(metric(&metrics, success) > 1.7e9);
    assert_eq!(failures(&metrics), [0.0, 0.0, 0.0]);

    // The table is locked for longer than a sweep may take. The next one is due
    // only after the pause, and the worker goes on with its jobs.
    seed_loop_jobs(&pool, &["first"]).await;
    seed_overdue_jobs(&pool, 1).await;
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE queue_jobs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let queue = Recorded::new(|_| std::future::ready(JobVerdict::Complete));
    let pace = Pace {
        stop_grace: Duration::from_secs(1),
        ..LOOP_PACE
    };
    let metrics = run_cleaning_loop(&pool, &queue, &pace, async {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        lock.rollback().await.unwrap();
        while job_row(&pool, "first").await.0 != "processed" {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(metric(&metrics, success), 0.0);
    assert_eq!(failures(&metrics), [0.0, 1.0, 0.0]);
    assert_eq!(overdue_jobs(&pool).await, 1);
    assert_eq!(
        queue.did(),
        [Did::CleansUp, claimed("first"), ended("first"),]
    );

    // An administrator cancels one that still had time.
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE queue_jobs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let queue = Recorded::new(|_| std::future::ready(JobVerdict::Complete));
    let metrics = run_cleaning_loop(&pool, &queue, &LOOP_PACE, async {
        let cancel = "SELECT count(*) FROM (SELECT pg_cancel_backend(pid) FROM pg_stat_activity \
                      WHERE datname = current_database() AND wait_event_type = 'Lock' \
                        AND query LIKE '%queue_delete_overdue_jobs()') AS canceled";
        while sqlx::query_scalar::<_, i64>(cancel)
            .fetch_one(&pool)
            .await
            .unwrap()
            == 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        lock.rollback().await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
    })
    .await;
    assert_eq!(metric(&metrics, success), 0.0);
    assert_eq!(failures(&metrics), [1.0, 0.0, 0.0]);
    assert_eq!(overdue_jobs(&pool).await, 1);
}
