//! Jobs of the queue, and a worker that runs them.
//!
//! The claim and the settle are the real ones. The handler is a stand-in: it
//! reads the job's torrents, and then waits until the test ends it.

use std::collections::BTreeMap;

use bitmagnet_db::PgPool;
use bitmagnet_queue::{
    process_torrent_job, ActiveJobInsertReceipt, AdmittedConsumeOutcome, ConsumeOutcome,
    JobVerdict, ProcessTorrentAdmission, ProcessTorrentParams, ProtocolId, QueueJob,
    QueueJobOptions, QueuePgError, QueueStore,
};
use sqlx::Row as _;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::consume::consume_process_torrent;
use super::database::Database;

/// The torrents that a job found, and their versions.
pub(super) type Read = BTreeMap<String, u64>;

/// A job that a worker has claimed, and whose torrents it has read.
pub(super) struct Running {
    pub(super) id: String,
    pub(super) read: Read,
    pub(super) payload: String,
    end: oneshot::Sender<JobVerdict>,
    claim: JoinHandle<Result<AdmittedConsumeOutcome, QueuePgError>>,
}

/// Someone else asks for a job for these torrents, as a reprocess or an import does.
pub(super) async fn request(database: &Database, hashes: &[String]) -> bool {
    let receipt = QueueStore::new(database.pool.clone())
        .insert_job_idempotent(&job(hashes))
        .await
        .expect("insert the job");
    matches!(receipt, ActiveJobInsertReceipt::Inserted { .. })
}

/// The job for these torrents.
pub(super) fn job(hashes: &[String]) -> QueueJob {
    let params = ProcessTorrentParams {
        info_hashes: (hashes.iter())
            .map(|hash| ProtocolId::from_hex(hash).expect("an info hash"))
            .collect(),
        ..ProcessTorrentParams::default()
    };
    process_torrent_job(&params, QueueJobOptions::default()).expect("a job")
}

/// Has a worker claim this job. `None` if the queue does not give it out.
pub(super) async fn claim(database: &Database, id: &str) -> Option<Running> {
    make_due(database, id).await;
    let (read, reads) = oneshot::channel();
    let (end, ended) = oneshot::channel();
    let pool = database.pool.clone();
    let store = QueueStore::new(pool.clone());
    let mut claim = tokio::spawn(async move {
        consume_process_torrent(
            &store,
            ProcessTorrentAdmission::Sole,
            &[],
            |job| async move {
                let torrents = read_torrents(&pool, &job.payload).await;
                let _ = read.send((job.id, torrents, job.payload));
                ended.await.expect("the test ends the job")
            },
        )
        .await
    });
    tokio::select! {
        biased;
        Ok((claimed, read, payload)) = reads => {
            assert_eq!(claimed, id, "the worker took another job");
            Some(Running { id: claimed, read, payload, end, claim })
        }
        outcome = &mut claim => match outcome.expect("the worker").expect("the claim") {
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => None,
            other => panic!("job {id} ended before it began: {other:?}"),
        },
    }
}

impl Running {
    pub(super) async fn end(self, verdict: JobVerdict) {
        assert!(self.end.send(verdict).is_ok(), "the worker has ended");
        let outcome = self.claim.await.expect("the worker").expect("the settle");
        assert!(
            matches!(
                outcome,
                AdmittedConsumeOutcome::Settled(
                    ConsumeOutcome::Processed { .. }
                        | ConsumeOutcome::RetryScheduled { .. }
                        | ConsumeOutcome::Failed { .. }
                )
            ),
            "{outcome:?}"
        );
    }

    /// Ends the worker in the middle of the job, which goes back to the queue.
    pub(super) async fn abandon(self) {
        self.claim.abort();
        let _ = self.claim.await;
    }
}

/// Makes every job due whose row is free.
pub(super) async fn make_all_due(database: &Database) {
    sqlx::query(
        "UPDATE queue_jobs SET run_after = clock_timestamp() - interval '1 second' \
         WHERE id IN (SELECT id FROM queue_jobs WHERE status IN ('pending', 'retry') \
                      AND run_after > clock_timestamp() FOR UPDATE SKIP LOCKED)",
    )
    .execute(&database.pool)
    .await
    .expect("make the jobs due");
}

/// Makes this job due, and no other. Locked jobs stay as they are.
async fn make_due(database: &Database, id: &str) {
    sqlx::query(
        "UPDATE queue_jobs SET run_after = clock_timestamp() \
         + CASE WHEN id = $1 THEN interval '-1 second' ELSE interval '1 day' END \
         WHERE id IN (SELECT id FROM queue_jobs \
                      WHERE status IN ('pending', 'retry') FOR UPDATE SKIP LOCKED)",
    )
    .bind(id)
    .execute(&database.pool)
    .await
    .expect("make one job due");
}

pub(super) async fn read_torrents(pool: &PgPool, payload: &str) -> Read {
    let params: ProcessTorrentParams = serde_json::from_str(payload).expect("a payload");
    let hashes: Vec<&[u8]> = (params.info_hashes.iter())
        .map(|id| id.as_bytes().as_slice())
        .collect();
    sqlx::query(
        "SELECT encode(info_hash, 'hex') AS info_hash, \
                (SELECT count(*) FROM test_writes w WHERE w.info_hash = t.info_hash) AS version \
         FROM torrents t WHERE info_hash = ANY($1)",
    )
    .bind(hashes)
    .fetch_all(pool)
    .await
    .expect("read the job's torrents")
    .iter()
    .map(|row| {
        let version = u64::try_from(row.get::<i64, _>("version")).expect("a count");
        (row.get("info_hash"), version)
    })
    .collect()
}
