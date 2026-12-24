//! Pure `process_torrent_batch` page-to-job planning.
//!
//! PostgreSQL owns candidate selection. [`Chunk`] decides what follows from each
//! ordered page: which torrents become one job and at which priority, the chunk
//! overshoot, the keyset cursor, and whether a continuation is needed. The
//! planner here only turns these answers into jobs.

use crate::{
    process_torrent_batch_job, process_torrent_job, GoTime, JobError, ProcessTorrentBatchParams,
    ProcessTorrentParams, ProtocolId, QueueJob, QueueJobOptions,
};
use bitmagnet_batch_plan::{Chunk, Plan, Refused, Request};
use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
pub enum BatchPlanError {
    #[error(transparent)]
    Job(#[from] JobError),
    #[error("batch planner is already finalized")]
    Finalized,
    #[error("batch planner page violates the ordered keyset contract")]
    InvalidPage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchPlan {
    pub jobs: Vec<QueueJob>,
    pub max_info_hash: ProtocolId,
    pub chunk_size: u64,
    pub done: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchSelection {
    pub after_exclusive: ProtocolId,
    pub updated_before: GoTime,
    pub content_types: Vec<Option<String>>,
    pub orphans: bool,
    pub order_by: String,
    pub limit: u64,
}

pub struct BatchPlanner {
    message: ProcessTorrentBatchParams,
    chunk: Chunk,
    jobs: Vec<QueueJob>,
    finalized: bool,
}

impl BatchPlanner {
    #[must_use]
    pub fn new(message: ProcessTorrentBatchParams) -> Self {
        Self {
            chunk: Chunk::new(Request {
                after: *message.info_hash_greater_than.as_bytes(),
                page_size: message.batch_size,
                chunk_size: message.chunk_size,
                apis_disabled: message.apis_disabled(),
            }),
            message,
            jobs: Vec::new(),
            finalized: false,
        }
    }

    #[must_use]
    pub const fn max_info_hash(&self) -> ProtocolId {
        ProtocolId::from_bytes(self.chunk.after())
    }

    #[must_use]
    pub fn selection(&self) -> BatchSelection {
        BatchSelection {
            after_exclusive: self.max_info_hash(),
            updated_before: self.message.updated_before.clone(),
            content_types: self.message.content_types.clone(),
            orphans: self.message.orphans,
            order_by: "info_hash_asc".to_string(),
            limit: self.message.batch_size,
        }
    }

    #[must_use]
    pub const fn should_query(&self) -> bool {
        self.chunk.wants_a_page()
    }

    pub fn add_page(&mut self, info_hashes: &[ProtocolId]) -> Result<(), BatchPlanError> {
        if self.finalized {
            return Err(BatchPlanError::Finalized);
        }
        let page = info_hashes.iter().map(|id| *id.as_bytes()).collect();
        let answer = self
            .chunk
            .page(page)
            .map_err(|Refused| BatchPlanError::InvalidPage)?;
        if let Some(plan) = &answer.job {
            self.jobs.push(job_for(plan, &self.message)?);
        }
        self.chunk = answer.next;
        Ok(())
    }

    pub fn finalize(&mut self) -> Result<BatchPlan, BatchPlanError> {
        if self.finalized {
            return Err(BatchPlanError::Finalized);
        }
        self.finalized = true;
        let end = self.chunk.finish();
        let max_info_hash = ProtocolId::from_bytes(end.after);
        if !end.done {
            let mut continuation = self.message.clone();
            continuation.info_hash_greater_than = max_info_hash;
            self.jobs.push(process_torrent_batch_job(
                &continuation,
                QueueJobOptions::default(),
            )?);
        }
        Ok(BatchPlan {
            jobs: self.jobs.clone(),
            max_info_hash,
            chunk_size: end.selected,
            done: end.done,
        })
    }
}

/// The torrents and the priority come from the plan, and the rest from the batch.
fn job_for(plan: &Plan, batch: &ProcessTorrentBatchParams) -> Result<QueueJob, JobError> {
    let hashes = plan.hashes().iter().copied();
    process_torrent_job(
        &ProcessTorrentParams {
            classify_mode: batch.classify_mode,
            classifier_workflow: batch.classifier_workflow.clone(),
            classifier_flags: batch.classifier_flags.clone(),
            info_hashes: hashes.map(ProtocolId::from_bytes).collect(),
        },
        QueueJobOptions::default().with_priority(plan.priority()),
    )
}

#[cfg(test)]
mod tests {
    use super::{BatchPlanError, BatchPlanner};
    use crate::{ProcessTorrentBatchParams, ProtocolId};

    fn id(last: u8) -> ProtocolId {
        ProtocolId::from_hex(&format!("{last:040x}")).expect("valid fixture id")
    }

    #[test]
    fn rejects_pages_outside_the_ordered_keyset_contract() {
        for page in [
            vec![id(9), id(11)],
            vec![id(11), id(11)],
            vec![id(12), id(11)],
            vec![id(11), id(12), id(13)],
        ] {
            let mut planner = BatchPlanner::new(ProcessTorrentBatchParams {
                info_hash_greater_than: id(10),
                batch_size: 2,
                chunk_size: 10,
                ..ProcessTorrentBatchParams::default()
            });
            assert!(matches!(
                planner.add_page(&page),
                Err(BatchPlanError::InvalidPage)
            ));
        }
    }
}
