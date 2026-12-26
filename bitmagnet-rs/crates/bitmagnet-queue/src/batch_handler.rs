//! Callable `process_torrent_batch` orchestration without runtime registration.

use chrono::{DateTime, Utc};

use crate::message::MOST_TORRENTS_PER_JOB;
use crate::{
    BatchPlanError, BatchPlanner, PreparedQueueJob, ProcessTorrentBatchParams, ProtocolId,
    QueuePgError, QueueStore,
};

/// Observable result of one batch payload without exposing DB-assigned row IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchHandleReport {
    pub selected: u64,
    /// Planned jobs, one for each page. Some may be among `already_active`.
    pub child_jobs: u64,
    /// The batch goes on: the job for its next chunk is active.
    pub continued: bool,
    /// Planned jobs that were not inserted, because the same job was still
    /// waiting or running.
    pub already_active: u64,
    pub max_info_hash: ProtocolId,
    pub done: bool,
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
    /// Handle one batch payload using the application clock.
    pub async fn handle_process_torrent_batch_payload(
        &self,
        payload: &str,
    ) -> Result<BatchHandleReport, BatchHandleError> {
        self.handle_process_torrent_batch_payload_with_clock(payload, Utc::now)
            .await
    }

    /// Reproduce the Go batch handler's select-plan-insert boundary.
    ///
    /// Once the insert has committed, a job reads each page after this request:
    /// one that waits already, or a new one. One that runs may have read it
    /// before.
    ///
    /// Each non-empty page is timestamped immediately after planning its child;
    /// a continuation is timestamped only after finalization. All jobs are then
    /// inserted by one call through this store's independent pool.
    pub async fn handle_process_torrent_batch_payload_with_clock<C>(
        &self,
        payload: &str,
        mut now: C,
    ) -> Result<BatchHandleReport, BatchHandleError>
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
        let continued = !plan.done;
        if continued {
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
        let inserted = self.insert_process_torrent_batch_plan(&prepared).await?;

        let job_count = u64::try_from(prepared.len()).unwrap_or(u64::MAX);
        Ok(BatchHandleReport {
            selected,
            child_jobs: job_count.saturating_sub(u64::from(continued)),
            continued,
            already_active: job_count.saturating_sub(inserted),
            max_info_hash: plan.max_info_hash,
            done: plan.done,
        })
    }
}
