//! The jobs that a transaction owes for the torrents that it has changed.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use bitmagnet_db::{BoundedError, Cover, OpenTransaction};
use bitmagnet_model::InfoHash;

use crate::id::ProtocolId;
use crate::job::{QueueJob, QueueJobOptions};
use crate::message::{process_torrent_job, ProcessTorrentParams};
use crate::producer_pg::ensure_jobs_statement;

/// Has `process_torrent` jobs read the changed torrents after the commit, as
/// [`ensure_jobs_after_commit`](crate::ensure_jobs_after_commit) promises it.
#[derive(Debug, Clone, Copy)]
pub struct AfterCommit {
    /// The priority and the delay of a job that is new. One that waits already keeps its own.
    pub options: QueueJobOptions,
    /// How many torrents one job has at most.
    pub torrents_per_job: NonZeroUsize,
}

/// Why no job covers the torrents. Nothing of the transaction is written.
#[derive(Debug, thiserror::Error)]
pub enum NotCovered {
    /// There can't be such a job, whatever the database says.
    #[error("there can't be such a job: {0}")]
    Impossible(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The statement failed, or the time was over.
    #[error("the jobs were not asked for: {0}")]
    Failed(#[from] BoundedError),
}

/// Every changed torrent, in order, at most `limit` to a job.
fn groups(
    changed: &[InfoHash],
    limit: NonZeroUsize,
) -> impl Iterator<Item = impl Iterator<Item = ProtocolId> + '_> {
    changed.chunks(limit.get()).map(|group| {
        group
            .iter()
            .map(|torrent| ProtocolId::from_bytes(*torrent.as_bytes()))
    })
}

impl AfterCommit {
    /// The torrents are in order, and so the same ones give the same jobs.
    fn jobs(self, changed: BTreeSet<InfoHash>) -> Result<Vec<QueueJob>, NotCovered> {
        let torrents: Vec<_> = changed.into_iter().collect();
        groups(&torrents, self.torrents_per_job)
            .map(|torrents| {
                let params = ProcessTorrentParams {
                    info_hashes: torrents.collect(),
                    ..ProcessTorrentParams::default()
                };
                process_torrent_job(&params, self.options)
                    .map_err(|error| NotCovered::Impossible(error.into()))
            })
            .collect()
    }
}

impl Cover for AfterCommit {
    type Error = NotCovered;

    async fn cover(
        self,
        mut transaction: OpenTransaction<'_>,
        changed: BTreeSet<InfoHash>,
    ) -> Result<(), NotCovered> {
        let jobs = self.jobs(changed)?;
        let statement =
            ensure_jobs_statement(&jobs).map_err(|error| NotCovered::Impossible(error.into()))?;
        statement
            .execute(&mut *transaction)
            .await
            .map_err(BoundedError::in_step)?;
        Ok(())
    }
}

#[cfg(kani)]
mod proofs;
