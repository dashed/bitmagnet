//! What a `process_torrent_batch` job does: it reads its torrents and plans the jobs
//! for them. It adds none. The claim does that, in the transaction that settles the
//! batch job ([`JobVerdict::Enqueue`](crate::JobVerdict::Enqueue)).

use bitmagnet_effects::{ExecuteError, ExitVerdict, StopReason};
use chrono::{DateTime, Utc};

use crate::batch_effects::{
    batch_plan_runtime, BatchPlanEffect, BatchPlanEffectOutput, READ_CLOCK_SPEC, SELECT_PAGE_SPEC,
};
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

fn map_effect_error(err: ExecuteError<QueuePgError>) -> BatchHandleError {
    match err {
        ExecuteError::Failed(queue_err) | ExecuteError::Uncertain(queue_err) => queue_err.into(),
        ExecuteError::Refused(_) | ExecuteError::Cancelled | ExecuteError::CleanupFailed { .. } => {
            QueuePgError::InvalidBatchPayload(
                "batch planning effect refused or cancelled by effects runtime",
            )
            .into()
        }
    }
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
    /// Every database page fetch and clock read executes through a capability-restricted,
    /// budget-bounded [`bitmagnet_effects::EffectRuntime`] holding only `CAP_DB_READ | CAP_CLOCK`.
    ///
    /// Once the jobs are committed, one reads each page after this request: one that
    /// waits already, or a new one. One that runs may have read it before.
    pub async fn plan_process_torrent_batch_with_clock<C>(
        &self,
        payload: &str,
        now: C,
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
        let mut runtime = batch_plan_runtime(self, now, message.chunk_size);
        let mut planner = BatchPlanner::new(message);
        let mut materialized_at = Vec::new();
        let mut selected = 0_u64;

        while planner.should_query() {
            let page = match runtime
                .execute_async(
                    SELECT_PAGE_SPEC,
                    &BatchPlanEffect::SelectPage(planner.selection()),
                )
                .await
            {
                Ok(BatchPlanEffectOutput::Page(page)) => page,
                Ok(BatchPlanEffectOutput::Timestamp(_)) => {
                    runtime.begin_drain(StopReason::InternalFailure);
                    let _ = runtime.finish();
                    return Err(QueuePgError::InvalidBatchPayload(
                        "unexpected timestamp output for page selection effect",
                    )
                    .into());
                }
                Err(err) => {
                    runtime.begin_drain(StopReason::InternalFailure);
                    let _ = runtime.finish();
                    return Err(map_effect_error(err));
                }
            };
            let page_len = u64::try_from(page.len()).unwrap_or(u64::MAX);
            if let Err(err) = planner.add_page(&page) {
                runtime.begin_drain(StopReason::InternalFailure);
                let _ = runtime.finish();
                return Err(err.into());
            }
            if !page.is_empty() {
                selected = selected.saturating_add(page_len);
                let at = match runtime
                    .execute_async(READ_CLOCK_SPEC, &BatchPlanEffect::ReadClock)
                    .await
                {
                    Ok(BatchPlanEffectOutput::Timestamp(at)) => at,
                    Ok(BatchPlanEffectOutput::Page(_)) => {
                        runtime.begin_drain(StopReason::InternalFailure);
                        let _ = runtime.finish();
                        return Err(QueuePgError::InvalidBatchPayload(
                            "unexpected page output for clock read effect",
                        )
                        .into());
                    }
                    Err(err) => {
                        runtime.begin_drain(StopReason::InternalFailure);
                        let _ = runtime.finish();
                        return Err(map_effect_error(err));
                    }
                };
                materialized_at.push(at);
            }
        }

        let plan = match planner.finalize() {
            Ok(plan) => plan,
            Err(err) => {
                runtime.begin_drain(StopReason::InternalFailure);
                let _ = runtime.finish();
                return Err(err.into());
            }
        };
        if !plan.done {
            let at = match runtime
                .execute_async(READ_CLOCK_SPEC, &BatchPlanEffect::ReadClock)
                .await
            {
                Ok(BatchPlanEffectOutput::Timestamp(at)) => at,
                Ok(BatchPlanEffectOutput::Page(_)) => {
                    runtime.begin_drain(StopReason::InternalFailure);
                    let _ = runtime.finish();
                    return Err(QueuePgError::InvalidBatchPayload(
                        "unexpected page output for continuation clock read effect",
                    )
                    .into());
                }
                Err(err) => {
                    runtime.begin_drain(StopReason::InternalFailure);
                    let _ = runtime.finish();
                    return Err(map_effect_error(err));
                }
            };
            materialized_at.push(at);
        }

        runtime.begin_drain(StopReason::ExternalStop);
        if runtime.finish() != ExitVerdict::Clean {
            return Err(QueuePgError::InvalidBatchPayload(
                "batch planning effects runtime did not finish cleanly",
            )
            .into());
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
