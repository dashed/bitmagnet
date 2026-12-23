//! Classifies a torrent again if it was written while its job was running.
//!
//! The answers of a job hold for the rows that it read. If a torrent is written
//! after that, by an import or another worker, its answer is not saved
//! ([`crate::persist_writer_plan`]) or no longer holds. The torrent then goes
//! into a new job, which asks for the same as the old one. That is no failure:
//! it uses up no retry, and the other torrents of the job are not run again.
//!
//! This ends once the torrent is left alone, because only a write puts it back.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use bitmagnet_blocking::{input_versions, InputVersion};
use bitmagnet_model::InfoHash;
use bitmagnet_queue::{
    process_torrent_job, DequeuedJob, JobError, LastLook, ProcessTorrentParams, ProtocolId,
    QueueJob, QueueJobOptions, QueuePgError,
};
use futures::future::BoxFuture;
use sqlx::PgConnection;

use crate::WriterLoadedTorrent;

/// How long a torrent that was put back is left alone. Whoever is writing it is
/// done by then, so it is not put back time and again meanwhile.
pub const RERUN_PAUSE: Duration = Duration::from_secs(5);

/// The job that classifies the torrents of `again` once more, in the order of
/// `params`, or none if there are none.
///
/// # Errors
/// The payload can't be rendered.
pub fn rerun_job(
    params: &ProcessTorrentParams,
    again: &BTreeSet<InfoHash>,
    priority: i32,
) -> Result<Option<QueueJob>, JobError> {
    let info_hashes: Vec<_> = (params.info_hashes.iter().copied())
        .filter(|id| again.contains(&info_hash(id)))
        .collect();
    if info_hashes.is_empty() {
        return Ok(None);
    }
    let params = ProcessTorrentParams {
        info_hashes,
        ..params.clone()
    };
    let options = QueueJobOptions::default()
        .with_priority(priority)
        .with_delay(RERUN_PAUSE);
    process_torrent_job(&params, options).map(Some)
}

/// What one run of a job has read, and what it has put back.
///
/// The handler fills it in as it goes, so it holds when the handler panics or
/// runs out of time.
#[derive(Debug, Default)]
pub(crate) struct Rerun(Mutex<Run>);

#[derive(Debug, Default)]
struct Run {
    /// `None` until the torrents are read.
    params: Option<ProcessTorrentParams>,
    read: BTreeMap<InfoHash, InputVersion>,
    put_back: BTreeSet<InfoHash>,
    again: usize,
}

impl Rerun {
    /// The job has read `loaded`, and found none of its other torrents.
    pub(crate) fn has_read(&self, params: &ProcessTorrentParams, loaded: &[WriterLoadedTorrent]) {
        let mut run = self.0.lock().expect("rerun lock");
        run.params = Some(params.clone());
        run.read = (loaded.iter())
            .filter_map(|torrent| {
                let info_hash = torrent.loaded.info_hash.parse().ok()?;
                Some((info_hash, torrent.input_version.clone()))
            })
            .collect();
    }

    /// The job has not written these torrents, because they had changed.
    pub(crate) fn put_back(&self, torrents: &BTreeSet<InfoHash>) {
        let mut run = self.0.lock().expect("rerun lock");
        run.put_back.extend(torrents);
    }

    /// How many torrents the job has left for another one.
    pub(crate) fn again(&self) -> usize {
        self.0.lock().expect("rerun lock").again
    }
}

impl LastLook for Rerun {
    /// Every torrent of the job counts, also one that failed, one that was
    /// deleted and one that was missing. One that is gone needs nothing. One
    /// that failed may have a retry job as well: Go's, which names the workflow
    /// even if the job left it out. It is then classified twice.
    ///
    /// A job that has not read its torrents leaves nothing: there is nothing to
    /// compare, and its error says what happened.
    fn left_over<'a>(
        &'a self,
        connection: &'a mut PgConnection,
        job: &'a DequeuedJob,
    ) -> BoxFuture<'a, Result<Option<QueueJob>, QueuePgError>> {
        Box::pin(async move {
            let Some(params) = self.0.lock().expect("rerun lock").params.clone() else {
                return Ok(None);
            };
            let requested: BTreeSet<_> = params.info_hashes.iter().map(info_hash).collect();
            let requested: Vec<_> = requested.into_iter().collect();
            let current = input_versions(connection, &requested).await?;
            let mut run = self.0.lock().expect("rerun lock");
            let again: BTreeSet<_> = (current.into_iter())
                .filter(|(info_hash, now)| {
                    run.put_back.contains(info_hash)
                        || !(run.read.get(info_hash)).is_some_and(|read| read.is_same_source(now))
                })
                .map(|(info_hash, _)| info_hash)
                .collect();
            run.again = again.len();
            rerun_job(&params, &again, job.priority).map_err(|JobError::Marshal(source)| {
                QueuePgError::InvalidProducerPayload { source }
            })
        })
    }
}

fn info_hash(id: &ProtocolId) -> InfoHash {
    InfoHash::new(*id.as_bytes())
}
