//! What a `process_torrent_batch` job does: it reads its torrents and plans the jobs
//! for them. It adds none. The claim does that, in the transaction that settles the
//! batch job ([`JobVerdict::Enqueue`](crate::JobVerdict::Enqueue)).

use chrono::{DateTime, Utc};

use crate::message::MOST_TORRENTS_PER_JOB;
use crate::producer_pg::BatchInsert;
use crate::{
    BatchPlanError, BatchPlanner, PreparedQueueJob, ProcessTorrentBatchParams, ProtocolId,
    QueuePgError, QueueStore,
};

/// What one batch job has planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchReport {
    pub selected: u64,
    /// One job for each page.
    pub child_jobs: u64,
    /// The batch goes on with a job for its next chunk.
    pub continued: bool,
    pub max_info_hash: ProtocolId,
    pub done: bool,
}

impl BatchReport {
    /// How many jobs are planned.
    #[must_use]
    pub fn jobs(&self) -> u64 {
        self.child_jobs.saturating_add(u64::from(self.continued))
    }
}

/// The jobs that a batch job adds, all or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedBatch {
    pub(crate) insert: BatchInsert,
    report: BatchReport,
}

impl PlannedBatch {
    #[must_use]
    pub const fn report(&self) -> BatchReport {
        self.report
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BatchHandleError {
    #[error("decode process_torrent_batch payload")]
    Decode(#[source] serde_json::Error),
    #[error(transparent)]
    Plan(#[from] BatchPlanError),
    #[error(transparent)]
    Queue(#[from] QueuePgError),
}

impl QueueStore {
    /// Plan the jobs of a batch job with this payload, with the application's clock.
    pub async fn plan_process_torrent_batch(
        &self,
        payload: &str,
    ) -> Result<PlannedBatch, BatchHandleError> {
        self.plan_process_torrent_batch_with_clock(payload, Utc::now)
            .await
    }

    /// Select and plan like Go's batch handler.
    ///
    /// Each non-empty page is timestamped immediately after planning its child;
    /// a continuation is timestamped only after finalization.
    ///
    /// Once the jobs are committed, one reads each page after this request: one that
    /// waits already, or a new one. One that runs may have read it before.
    pub async fn plan_process_torrent_batch_with_clock<C>(
        &self,
        payload: &str,
        mut now: C,
    ) -> Result<PlannedBatch, BatchHandleError>
    where
        C: FnMut() -> DateTime<Utc>,
    {
        let mut message: ProcessTorrentBatchParams =
            serde_json::from_str(payload).map_err(BatchHandleError::Decode)?;
        if message.batch_size == 0 {
            return Err(QueuePgError::InvalidBatchPayload(
                "BatchSize must be constructor-normalized and positive",
            )
            .into());
        }
        if message.chunk_size == 0 {
            return Err(QueuePgError::InvalidBatchPayload(
                "ChunkSize must be constructor-normalized and positive",
            )
            .into());
        }

        // Whoever asks for larger jobs gets more jobs instead, and no torrent is left out.
        message.batch_size = message.batch_size.min(MOST_TORRENTS_PER_JOB);
        let mut planner = BatchPlanner::new(message);
        let mut materialized_at = Vec::new();
        let mut selected = 0_u64;
        while planner.should_query() {
            let page = self
                .select_process_torrent_batch_page(&planner.selection())
                .await?;
            let page_len = u64::try_from(page.len()).unwrap_or(u64::MAX);
            planner.add_page(&page)?;
            if !page.is_empty() {
                selected = selected.saturating_add(page_len);
                materialized_at.push(now());
            }
        }

        let plan = planner.finalize()?;
        if !plan.done {
            materialized_at.push(now());
        }
        if materialized_at.len() != plan.jobs.len() {
            return Err(QueuePgError::InvalidBatchPayload(
                "planner jobs and materialization timestamps diverged",
            )
            .into());
        }
        let prepared = plan
            .jobs
            .into_iter()
            .zip(materialized_at)
            .map(|(job, at)| PreparedQueueJob::materialize_at(job, at))
            .collect::<Result<Vec<_>, QueuePgError>>()?;
        let insert = BatchInsert::of(prepared)?;
        let report = BatchReport {
            selected,
            child_jobs: u64::try_from(insert.children()).unwrap_or(u64::MAX),
            continued: insert.continues(),
            max_info_hash: plan.max_info_hash,
            done: plan.done,
        };
        Ok(PlannedBatch { insert, report })
    }
}
