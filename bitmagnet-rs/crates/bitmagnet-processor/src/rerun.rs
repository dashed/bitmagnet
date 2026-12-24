//! Classifies a torrent again if it was written while its job was running.
//!
//! The answers of a job hold for the rows that it read. If a torrent is written
//! after that, by an import or another worker, its answer is not saved
//! ([`crate::persist_writer_plan`]) or no longer holds. The torrent then goes
//! into a new job, which asks for the same as the old one. That is no failure:
//! it uses up no retry, and the other torrents of the job are not run again.
//!
//! The worker does all of this through [`JobRun`]. Only [`JobRun::next`] makes
//! one, and it looks at what the run has read when the job leaves the queue. So
//! nobody can load or persist a plan for a job and leave the look out.
//!
//! This ends once the torrent is left alone, because only a write puts it back.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bitmagnet_blocking::{input_versions, InputVersion};
use bitmagnet_model::InfoHash;
use bitmagnet_queue::{
    process_torrent_job, AdmittedConsumeOutcome, DequeuedJob, JobError, JobVerdict, LastLook,
    ProcessTorrentAdmission, ProcessTorrentParams, ProtocolId, QueueJob, QueueJobOptions,
    QueuePgError, QueueStore,
};
use futures::future::BoxFuture;
use sqlx::{PgConnection, PgPool};

use crate::writer_plan::{
    load_live_writer_plan, load_writer_plan_observed, persist_unchanged, PersistWriterPlanError,
    PersistWriterPlanReceipt, RetryPublisher, WriterPlan, WriterPlanError,
};
use crate::{BlockingManager, Materializer};

/// How long a torrent that was put back is left alone. Whoever is writing it is
/// done by then, so it is not put back time and again meanwhile.
const RERUN_PAUSE: Duration = Duration::from_secs(5);

/// The job that classifies the torrents of `again` once more, in the order of
/// `params`, or none if there are none.
pub(crate) fn rerun_job(
    params: &ProcessTorrentParams,
    again: &BTreeSet<InfoHash>,
    priority: i32,
) -> Result<Option<QueueJob>, QueuePgError> {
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
    process_torrent_job(&params, options)
        .map(Some)
        .map_err(|JobError::Marshal(source)| QueuePgError::InvalidProducerPayload { source })
}

/// One run of a job: what it has read, and what it leaves for another one.
///
/// This is kept outside the handler, so it holds when the handler panics or runs
/// out of time.
#[derive(Debug)]
pub(crate) struct JobRun(Mutex<Run>);

#[derive(Debug, Default)]
struct Run {
    /// `None` until the torrents are read.
    params: Option<ProcessTorrentParams>,
    read: BTreeMap<InfoHash, InputVersion>,
    put_back: BTreeSet<InfoHash>,
    again: usize,
}

impl JobRun {
    /// Runs `handler` on the next job, settles it, and queues a job for those of
    /// its torrents that have to be classified again.
    ///
    /// Also returns how many these are, or `None` if the job has not read any
    /// torrent, so that nobody can tell.
    pub(crate) async fn next<H, Fut>(
        store: &QueueStore,
        admission: ProcessTorrentAdmission,
        excluded_ids: &[String],
        handler: H,
    ) -> (Result<AdmittedConsumeOutcome, QueuePgError>, Option<usize>)
    where
        H: FnOnce(DequeuedJob, Arc<Self>) -> Fut,
        Fut: Future<Output = JobVerdict>,
    {
        let run = Arc::new(Self(Mutex::default()));
        let handler = |job| handler(job, Arc::clone(&run));
        let outcome = store
            .consume_admitted_process_torrent_with(admission, excluded_ids, Some(&*run), handler)
            .await;
        let run = run.0.lock().expect("run lock");
        (outcome, run.params.as_ref().map(|_| run.again))
    }

    /// Reads and classifies the torrents of `params`.
    pub(crate) async fn load(
        &self,
        pool: &PgPool,
        materializer: &Arc<Materializer>,
        params: &ProcessTorrentParams,
        admission: ProcessTorrentAdmission,
    ) -> Result<WriterPlan, WriterPlanError> {
        let has_read = |versions: &BTreeMap<_, _>| {
            let mut run = self.0.lock().expect("run lock");
            run.params = Some(params.clone());
            run.read.clone_from(versions);
        };
        if materializer.is_live() {
            load_live_writer_plan(pool, materializer, params, admission, has_read).await
        } else {
            load_writer_plan_observed(pool, materializer, params, has_read).await
        }
    }

    /// [`crate::persist_writer_plan`], except that the torrents that have changed
    /// wait for the end of the job. Until then the queue would refuse a job that
    /// is identical to this one.
    pub(crate) async fn persist<B, R>(
        &self,
        pool: &PgPool,
        plan: &WriterPlan,
        retry_publisher: &R,
        blocking_manager: &B,
    ) -> Result<PersistWriterPlanReceipt, PersistWriterPlanError>
    where
        B: BlockingManager + ?Sized,
        R: RetryPublisher + ?Sized,
    {
        let (receipt, changed) =
            persist_unchanged(pool, plan, retry_publisher, blocking_manager).await?;
        self.0.lock().expect("run lock").put_back.extend(changed);
        Ok(receipt)
    }
}

impl LastLook for JobRun {
    /// Every torrent of the job counts, also one that failed, one that was
    /// deleted and one that was missing. One that is gone needs nothing. One
    /// that failed may have a retry job as well: Go's, which names the workflow
    /// even if the job left it out. It is then classified twice.
    ///
    /// A job that has not read its torrents leaves nothing. Its error says what
    /// happened, and a job that always ends like that would be replaced for ever.
    fn left_over<'a>(
        &'a self,
        connection: &'a mut PgConnection,
        job: &'a DequeuedJob,
    ) -> BoxFuture<'a, Result<Option<QueueJob>, QueuePgError>> {
        Box::pin(async move {
            let Some(params) = self.0.lock().expect("run lock").params.clone() else {
                return Ok(None);
            };
            let requested: BTreeSet<_> = params.info_hashes.iter().map(info_hash).collect();
            let requested: Vec<_> = requested.into_iter().collect();
            let current = input_versions(connection, &requested).await?;
            let mut run = self.0.lock().expect("run lock");
            let again: BTreeSet<_> = (current.into_iter())
                .filter(|(info_hash, now)| {
                    run.put_back.contains(info_hash)
                        || !(run.read.get(info_hash)).is_some_and(|read| read.is_same_source(now))
                })
                .map(|(info_hash, _)| info_hash)
                .collect();
            run.again = again.len();
            rerun_job(&params, &again, job.priority)
        })
    }
}

fn info_hash(id: &ProtocolId) -> InfoHash {
    InfoHash::new(*id.as_bytes())
}
