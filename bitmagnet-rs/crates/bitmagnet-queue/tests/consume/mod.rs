//! One poll of the workers' loop, for a test that brings its own handler.

#![allow(dead_code, reason = "not every test uses all of it")]

use std::convert::Infallible;
use std::future::Future;
use std::sync::Mutex;
use std::time::Duration;

use bitmagnet_queue::worker::{poll_once, Pace, QueueWork, WorkerCounts};
use bitmagnet_queue::{
    AdmittedConsumeOutcome, Claim, ConsumeOutcome, DequeuedJob, JobVerdict,
    ProcessTorrentAdmission, QueuePgError, QueueStore,
};

/// Longer than any test.
const PACE: Pace = Pace {
    check_interval: Duration::from_secs(3_600),
    check_jitter: Duration::ZERO,
    job_timeout: Duration::from_secs(3_600),
    stop_grace: Duration::ZERO,
    flush_every: None,
    flush_timeout: Duration::ZERO,
};

struct Once<'a, H> {
    claim: Claim<'a>,
    handler: Mutex<Option<H>>,
}

impl<H, Fut> QueueWork for Once<'_, H>
where
    H: FnOnce(DequeuedJob) -> Fut + Send,
    Fut: Future<Output = JobVerdict> + Send,
{
    type FlushError = Infallible;

    fn claim(&self) -> Claim<'_> {
        self.claim.clone()
    }

    fn handle(&self, job: DequeuedJob) -> impl Future<Output = JobVerdict> + Send {
        let handler = self.handler.lock().expect("handler lock").take();
        handler.expect("one poll runs one job")(job)
    }
}

/// Claims one job as `claim` says, runs `handler` on it, and settles it.
pub(crate) async fn consume<H, Fut>(
    store: &QueueStore,
    claim: Claim<'_>,
    handler: H,
) -> Result<AdmittedConsumeOutcome, QueuePgError>
where
    H: FnOnce(DequeuedJob) -> Fut + Send,
    Fut: Future<Output = JobVerdict> + Send,
{
    let counts = WorkerCounts::new(claim.queue());
    let once = Once {
        claim,
        handler: Mutex::new(Some(handler)),
    };
    poll_once(store.pool(), &once, &PACE, &counts).await
}

/// [`consume`] for the next `process_torrent` job that `admission` takes.
pub(crate) async fn consume_process_torrent<H, Fut>(
    store: &QueueStore,
    admission: ProcessTorrentAdmission,
    excluded_ids: &[String],
    handler: H,
) -> Result<AdmittedConsumeOutcome, QueuePgError>
where
    H: FnOnce(DequeuedJob) -> Fut + Send,
    Fut: Future<Output = JobVerdict> + Send,
{
    let excluded_ids = excluded_ids.to_vec();
    let claim = Claim::ProcessTorrent {
        admission,
        excluded_ids,
    };
    consume(store, claim, handler).await
}

/// [`consume`] for the next job of `queue`, which ends or fails.
pub(crate) async fn consume_one<H, Fut, E>(
    store: &QueueStore,
    queue: &str,
    handler: H,
) -> Result<ConsumeOutcome, QueuePgError>
where
    H: FnOnce(DequeuedJob) -> Fut + Send,
    Fut: Future<Output = Result<(), E>> + Send,
    E: std::fmt::Display,
{
    let outcome = consume(store, Claim::Next(queue), |job| {
        let ends = handler(job);
        async {
            match ends.await {
                Ok(()) => JobVerdict::Complete,
                Err(error) => JobVerdict::Fail(error.to_string()),
            }
        }
    })
    .await?;
    match outcome {
        AdmittedConsumeOutcome::Settled(outcome) => Ok(outcome),
        other => panic!("not settled: {other:?}"),
    }
}
