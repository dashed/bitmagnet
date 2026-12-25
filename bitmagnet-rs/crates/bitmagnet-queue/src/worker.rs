//! The loop of a worker that takes jobs from `queue_jobs`, one at a time.
//!
//! [`work`] decides when to claim, wait, flush, clean up and stop. A queue decides which
//! job it takes, what a job does and what is worth a log line ([`QueueWork`]).
//! It cannot change what follows here, whatever it answers:
//!
//! - **One claim.** There is one place that claims, and it asks for the stop
//!   first. A stop drops a claim that is on its way, so no job starts after it.
//! - **A pause after nothing, and after an error.** After a poll that found
//!   nothing or failed, a settle that failed, or a refusal that the queue could
//!   not remember, the next poll waits for [`Pace::check_interval`]. No
//!   database error ends the loop.
//! - **A stop that ends.** After a stop a job has [`Pace::stop_grace`] left, for
//!   its handler and its settle, or as long as whoever stops it says
//!   ([`work_until`]). Then it is dropped, and the claim rolls back.
//! - **No flush beside a job.** A timed flush runs between jobs or during a
//!   pause. After a stop only the last flush starts.
//! - **No cleanup beside a job either**, if this worker has the [`Cleanup`] of
//!   finished jobs. A batch that is due runs before the next poll, or during a
//!   pause, so it needs neither a job nor the lack of one. The worker polls
//!   between two batches. A stop drops a batch, which PostgreSQL rolls back.
//!
//! So a stop takes at most the longer of the grace and [`Pace::flush_timeout`],
//! for a timed flush that was running, and then the last flush, which has the
//! same timeout.
//!
//! `docs/dev/rust-rewrite/spec/queue_worker.spock` is the model of this, and
//! `spock test` drives the real programs through it. The cleanup is in
//! `cleanup_owner.spock`.

use std::future::Future;
use std::pin::{pin, Pin};
use std::time::Duration;

use futures::FutureExt as _;
use prometheus::{IntCounter, Opts, Registry};
use sqlx::PgPool;
use tokio::time::Instant;

use crate::claim::{Claim, Claimed};
use crate::cleanup::{Cleanup, Sweeper};
use crate::{AdmittedConsumeOutcome, ConsumeOutcome, DequeuedJob, JobVerdict, QueuePgError};

/// What a queue supplies. [`work`] calls these one at a time, never two at once.
pub trait QueueWork: Sync {
    /// Why a flush failed; `Infallible` for a queue that has nothing to flush.
    type FlushError: std::error::Error + Send + 'static;

    /// The job to take next.
    fn claim(&self) -> Claim<'_>;

    /// Runs a claimed job and decides how it ends.
    ///
    /// The loop drops this at the job's timeout, or when a stop's grace is over.
    /// Whatever it has committed by then stays.
    fn handle(&self, job: DequeuedJob) -> impl Future<Output = JobVerdict> + Send;

    /// The error that is stored with a job that took longer than `limit`.
    fn timed_out(&self, limit: Duration) -> String {
        format!("job exceeded its {limit:?} timeout")
    }

    /// The handler abstained from `job`, which is back in the queue as it was.
    /// Unless [`Self::claim`] skips it from now on, the next poll would take the
    /// same job again.
    fn refused(&self, _job: &DequeuedJob) -> Refused {
        Refused::NotRemembered
    }

    /// Writes out what the jobs left in memory, if there is anything.
    ///
    /// It is called every [`Pace::flush_every`], and once more after a stop.
    /// It never runs beside a job. So a flush that falls due during a job waits
    /// until the job has ended, which can take the whole job timeout and the
    /// settle, and then runs before the next claim. The next one is due a period
    /// after it has ended, so flushes that were missed are not made up for.
    ///
    /// The loop drops it after [`Pace::flush_timeout`]. It must be safe to call
    /// again after that, and after an error.
    fn flush(&self, _when: Flush) -> impl Future<Output = Result<(), Self::FlushError>> + Send {
        std::future::ready(Ok(()))
    }

    /// What the loop does, for logs, metrics and health checks. Nothing that this
    /// does changes the loop. The loop itself logs and counts database errors and
    /// dropped jobs.
    fn seen(&self, _event: Event<'_, Self::FlushError>) {}
}

/// Whether the queue skips a job that it refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// The next claim skips it, so the loop polls on.
    Remembered,
    /// The next claim may take it again, so the loop pauses first.
    NotRemembered,
}

/// Why a flush runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flush {
    /// [`Pace::flush_every`] is over.
    Timed,
    /// The worker stops.
    Last,
}

/// A flush that did not end well.
#[derive(Debug, thiserror::Error)]
pub enum FlushFailure<E: std::error::Error + 'static> {
    #[error(transparent)]
    Failed(E),
    /// It took longer than [`Pace::flush_timeout`], and was dropped.
    #[error("flush timed out after {0:?}")]
    TimedOut(Duration),
}

/// A step of the loop.
#[derive(Debug)]
pub enum Event<'a, E: std::error::Error + 'static> {
    /// It polls. The pool's acquire timeout bounds the wait for a connection.
    /// Nothing bounds the claim itself, but for its lock timeout.
    Polls,
    /// It took this job, whose handler starts now.
    Claimed(&'a DequeuedJob),
    /// The poll is over, and so is its job if it took one. A job past its deadline
    /// ends without [`Self::Claimed`], as its handler does not run.
    Polled(&'a Result<AdmittedConsumeOutcome, QueuePgError>),
    /// It pauses until then.
    Pauses { until: Instant },
    /// It flushes, for [`Pace::flush_timeout`] at most.
    Flushes,
    /// It deletes a batch of finished jobs, for half of [`Pace::stop_grace`] at
    /// most, or a second if that is longer.
    CleansUp,
    /// A timed flush failed. [`Stopped`] has the error of the last one.
    TimedFlushFailed(&'a FlushFailure<E>),
}

/// For a worker that is stopped without a grace: a batch needs some time.
const SHORTEST_CLEANUP: Duration = Duration::from_secs(1);

/// How long the loop waits for each thing.
#[derive(Debug, Clone)]
pub struct Pace {
    /// The pause before the next poll, when there is a reason to pause.
    pub check_interval: Duration,
    /// Moves each pause by up to this much either way, evenly, so that the mean
    /// stays the interval. No more than the interval counts.
    pub check_jitter: Duration,
    /// How long a handler may run. The job then fails, and is tried again later.
    pub job_timeout: Duration,
    /// How long a job may go on after a stop.
    pub stop_grace: Duration,
    /// How long after the last timed flush the next one is due. `None` leaves
    /// only the flush after a stop.
    pub flush_every: Option<Duration>,
    /// How long a flush may take.
    pub flush_timeout: Duration,
}

/// What the loop counts, for one queue.
#[derive(Debug, Clone)]
pub struct WorkerCounts {
    database_errors: IntCounter,
    dropped_jobs: IntCounter,
}

impl WorkerCounts {
    /// Counters with the label `queue` that no registry has, so `/metrics` does
    /// not show them.
    ///
    /// # Panics
    ///
    /// Never: Prometheus takes these names.
    #[must_use]
    pub fn new(queue: &str) -> Self {
        let counter = |name: &str, help: &str| {
            IntCounter::with_opts(Opts::new(name, help).const_label("queue", queue))
                .expect("a valid name")
        };
        Self {
            database_errors: counter(
                "bitmagnet_queue_worker_database_errors_total",
                "Polls of a Rust queue worker that failed with a database error, in the claim or in the settle; the worker polls again after its check interval",
            ),
            dropped_jobs: counter(
                "bitmagnet_queue_worker_dropped_jobs_total",
                "Jobs that a Rust queue worker dropped because they were still running when its shutdown grace was over",
            ),
        }
    }

    /// Counters with the label `queue`, in `registry` from zero on:
    ///
    /// - `bitmagnet_queue_worker_database_errors_total`: polls that failed, in
    ///   the claim or in the settle. The worker goes on, so this and the log are
    ///   what shows an outage.
    /// - `bitmagnet_queue_worker_dropped_jobs_total`: jobs that a stop dropped
    ///   when its grace was over. The process ends soon after, so a scrape can
    ///   miss it. The log line is what stays.
    ///
    /// # Errors
    ///
    /// The registry has these for the same queue already.
    pub fn register(registry: &Registry, queue: &str) -> Result<Self, prometheus::Error> {
        let counts = Self::new(queue);
        registry.register(Box::new(counts.database_errors.clone()))?;
        registry.register(Box::new(counts.dropped_jobs.clone()))?;
        Ok(counts)
    }
}

/// How the loop ended, after a stop.
#[must_use = "the last flush may have failed"]
#[derive(Debug)]
pub struct Stopped<E: std::error::Error + 'static> {
    /// The job that was dropped when the grace was over.
    pub dropped: Option<String>,
    /// How the last flush went.
    pub flushed: Result<(), FlushFailure<E>>,
}

/// Takes jobs until `stop` resolves, as the module's documentation says. With
/// `cleanup` it also deletes the finished jobs of all queues.
pub async fn work<Q: QueueWork>(
    pool: &PgPool,
    queue: &Q,
    pace: &Pace,
    counts: &WorkerCounts,
    cleanup: Option<&Cleanup>,
    stop: impl Future<Output = ()>,
) -> Stopped<Q::FlushError> {
    let stop = async {
        stop.await;
        tokio::time::sleep(pace.stop_grace)
    };
    work_until(pool, queue, pace, counts, cleanup, stop).await
}

/// The same for a program that decides itself how long a job may go on after a
/// stop: `stop` returns what resolves when that time is up. [`Pace::stop_grace`]
/// then only limits a batch of the cleanup.
pub async fn work_until<Q: QueueWork, T: Future<Output = ()>>(
    pool: &PgPool,
    queue: &Q,
    pace: &Pace,
    counts: &WorkerCounts,
    cleanup: Option<&Cleanup>,
    stop: impl Future<Output = T>,
) -> Stopped<Q::FlushError> {
    let mut stop = Stop {
        order: pin!(stop),
        time_is_up: None,
    };
    let mut worker = Worker {
        pool,
        queue,
        pace,
        counts,
        flush_at: pace.flush_every.map(|every| Instant::now() + every),
        sweeper: cleanup.map(Sweeper::new),
        rng: fastrand::Rng::new(),
    };
    let mut dropped = None;
    while !stop.is_given() {
        worker.flush_if_due().await;
        worker.clean_up_if_due(&mut stop).await;
        match worker.turn(&mut stop).await {
            Turn::GoOn => tokio::task::yield_now().await,
            Turn::Pause => worker.pause(&mut stop).await,
            Turn::Stopped => {}
            Turn::Dropped { job_id } => dropped = Some(job_id),
        }
    }
    Stopped {
        dropped,
        flushed: worker.flush(Flush::Last).await,
    }
}

/// One poll, without the loop: takes a job if there is one, and sees it to its end.
/// For a caller that decides itself when to poll, such as a test.
///
/// # Errors
///
/// The claim or the settle failed. It is logged and counted, as in the loop.
pub async fn poll_once<Q: QueueWork>(
    pool: &PgPool,
    queue: &Q,
    pace: &Pace,
    counts: &WorkerCounts,
) -> Result<AdmittedConsumeOutcome, QueuePgError> {
    let mut never = Stop {
        order: pin!(std::future::pending::<std::future::Pending<()>>()),
        time_is_up: None,
    };
    let worker = Worker {
        pool,
        queue,
        pace,
        counts,
        flush_at: None,
        sweeper: None,
        rng: fastrand::Rng::new(),
    };
    match worker.poll(&mut never).await {
        Ok(outcome) => {
            worker.after(&outcome);
            outcome
        }
        Err(_) => unreachable!("only a stop cuts a poll short"),
    }
}

/// The order to stop. Once given it stays given, and it can be asked for again.
struct Stop<'a, S: Future> {
    order: Pin<&'a mut S>,
    /// It comes with the order.
    time_is_up: Option<Pin<Box<S::Output>>>,
}

impl<S: Future<Output: Future<Output = ()>>> Stop<'_, S> {
    async fn given(&mut self) {
        if self.time_is_up.is_none() {
            self.time_is_up = Some(Box::pin(self.order.as_mut().await));
        }
    }

    /// The loop ends when this has resolved, and nobody asks again.
    async fn time_is_up(&mut self) {
        self.given().await;
        if let Some(time_is_up) = &mut self.time_is_up {
            time_is_up.await;
        }
    }

    fn is_given(&mut self) -> bool {
        self.given().now_or_never().is_some()
    }
}

struct Worker<'a, Q> {
    pool: &'a PgPool,
    queue: &'a Q,
    pace: &'a Pace,
    counts: &'a WorkerCounts,
    /// When the next timed flush is due.
    flush_at: Option<Instant>,
    /// Only the worker that cleans up has one.
    sweeper: Option<Sweeper<'a>>,
    rng: fastrand::Rng,
}

/// What the loop does after a poll.
enum Turn {
    GoOn,
    Pause,
    /// The stop came before a job was claimed.
    Stopped,
    /// The stop's grace was over before the job was.
    Dropped {
        job_id: String,
    },
}

impl<Q: QueueWork> Worker<'_, Q> {
    /// Polls once, and decides how the loop goes on.
    async fn turn<S: Future<Output: Future<Output = ()>>>(&self, stop: &mut Stop<'_, S>) -> Turn {
        match self.poll(stop).await {
            Ok(outcome) => self.after(&outcome),
            Err(cut_short) => cut_short,
        }
    }

    /// Takes one job, if there is one and no stop, and sees it to its end. The
    /// error is how a stop cut it short.
    async fn poll<S: Future<Output: Future<Output = ()>>>(
        &self,
        stop: &mut Stop<'_, S>,
    ) -> Result<Result<AdmittedConsumeOutcome, QueuePgError>, Turn> {
        self.queue.seen(Event::Polls);
        let claim = self.queue.claim();
        let queue = claim.queue();
        let claimed = tokio::select! {
            biased;
            () = stop.given() => return Err(Turn::Stopped),
            claimed = Claimed::next(self.pool, claim) => claimed,
        };
        let outcome = match claimed {
            Ok(Some(claimed)) => {
                let job_id = claimed.job().id.clone();
                match self.finish(claimed, stop).await {
                    Some(outcome) => outcome,
                    None => return Err(self.dropped(queue, job_id)),
                }
            }
            Ok(None) => Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)),
            Err(error) => Err(error),
        };
        if let Err(error) = &outcome {
            tracing::error!(queue, %error, "error handling {queue} job");
            self.counts.database_errors.inc();
        }
        Ok(outcome)
    }

    /// What comes after a poll that ended so.
    fn after(&self, outcome: &Result<AdmittedConsumeOutcome, QueuePgError>) -> Turn {
        let turn = match outcome {
            Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)) => Turn::Pause,
            Ok(AdmittedConsumeOutcome::Abstained { job, .. }) => match self.queue.refused(job) {
                Refused::Remembered => Turn::GoOn,
                Refused::NotRemembered => Turn::Pause,
            },
            Ok(AdmittedConsumeOutcome::Settled(_) | AdmittedConsumeOutcome::Split { .. }) => {
                Turn::GoOn
            }
            Err(_) => Turn::Pause,
        };
        self.queue.seen(Event::Polled(outcome));
        turn
    }

    /// Runs and settles a claimed job. `None` if a stop's grace was over first.
    async fn finish<S: Future<Output: Future<Output = ()>>>(
        &self,
        claimed: Claimed,
        stop: &mut Stop<'_, S>,
    ) -> Option<Result<AdmittedConsumeOutcome, QueuePgError>> {
        let limit = self.pace.job_timeout;
        let mut ends = pin!(claimed.work(|job| async move {
            self.queue.seen(Event::Claimed(&job));
            tokio::time::timeout(limit, self.queue.handle(job))
                .await
                .unwrap_or_else(|_| JobVerdict::Fail(self.queue.timed_out(limit)))
        }));
        tokio::select! {
            biased;
            outcome = &mut ends => Some(outcome),
            () = stop.time_is_up() => None,
        }
    }

    fn dropped(&self, queue: &str, job_id: String) -> Turn {
        tracing::warn!(
            queue,
            job_id,
            "abandoning the in-flight {queue} job at shutdown; its claim rolls back and the row stays queued, unless its COMMIT was on its way and gets through"
        );
        self.counts.dropped_jobs.inc();
        Turn::Dropped { job_id }
    }

    /// Waits for the next poll or a stop. A flush or a cleanup that falls due does
    /// not move the poll, unless it takes longer than the rest of the pause.
    async fn pause<S: Future<Output: Future<Output = ()>>>(&mut self, stop: &mut Stop<'_, S>) {
        let until = Instant::now()
            + jittered(
                self.pace.check_interval,
                self.pace.check_jitter,
                &mut self.rng,
            );
        self.queue.seen(Event::Pauses { until });
        loop {
            tokio::select! {
                biased;
                () = stop.given() => return,
                () = tokio::time::sleep_until(until) => return,
                () = sleep_until_some(self.flush_at) => self.flush_if_due().await,
                () = sleep_until_some(self.sweeper.as_ref().map(Sweeper::due)) => {
                    self.clean_up_if_due(stop).await;
                }
            }
            self.queue.seen(Event::Pauses {
                until: until.max(Instant::now()),
            });
        }
    }

    async fn flush_if_due(&mut self) {
        let (Some(every), Some(at)) = (self.pace.flush_every, self.flush_at) else {
            return;
        };
        if Instant::now() < at {
            return;
        }
        if let Err(failure) = self.flush(Flush::Timed).await {
            self.queue.seen(Event::TimedFlushFailed(&failure));
        }
        self.flush_at = Some(Instant::now() + every);
    }

    /// Deletes one batch. A connection that never answers holds up the jobs for
    /// as long as a batch may take, and a stop not at all.
    async fn clean_up_if_due<S: Future<Output: Future<Output = ()>>>(
        &mut self,
        stop: &mut Stop<'_, S>,
    ) {
        let Some(sweeper) = &mut self.sweeper else {
            return;
        };
        if Instant::now() < sweeper.due() {
            return;
        }
        self.queue.seen(Event::CleansUp);
        // PostgreSQL notices a dropped batch only after a while. It has to be over
        // before the grace is, whoever changes that.
        let limit = (self.pace.stop_grace / 2).max(SHORTEST_CLEANUP);
        tokio::select! {
            biased;
            () = stop.given() => {}
            () = sweeper.batch(self.pool, limit) => {}
        }
    }

    async fn flush(&self, when: Flush) -> Result<(), FlushFailure<Q::FlushError>> {
        let limit = self.pace.flush_timeout;
        self.queue.seen(Event::Flushes);
        tokio::time::timeout(limit, self.queue.flush(when))
            .await
            .map_err(|_| FlushFailure::TimedOut(limit))?
            .map_err(FlushFailure::Failed)
    }
}

/// `interval`, moved by up to `jitter` either way.
fn jittered(interval: Duration, jitter: Duration, rng: &mut fastrand::Rng) -> Duration {
    let jitter = jitter.min(interval);
    if jitter.is_zero() {
        return interval;
    }
    let nanos = u64::try_from(jitter.as_nanos()).unwrap_or(u64::MAX);
    interval + Duration::from_nanos(rng.u64(0..=nanos.saturating_mul(2))) - jitter
}

/// Sleeps until `at`, or for ever without one.
async fn sleep_until_some(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Debug, thiserror::Error)]
    #[error("the flush failed")]
    struct Broken;

    /// A queue whose every poll fails, as no server listens on its address. It
    /// writes down when each step began.
    #[derive(Default)]
    struct Unreachable {
        steps: Mutex<Vec<(&'static str, Instant)>>,
        /// How long a flush takes. It then fails.
        flush_takes: Option<Duration>,
    }

    impl Unreachable {
        fn note(&self, step: &'static str) {
            self.steps.lock().unwrap().push((step, Instant::now()));
        }

        fn times(&self, step: &str) -> Vec<Instant> {
            let steps = self.steps.lock().unwrap();
            let times = steps.iter().filter(|(name, _)| *name == step);
            times.map(|(_, at)| *at).collect()
        }

        fn last(&self) -> &'static str {
            self.steps.lock().unwrap().last().expect("a step").0
        }
    }

    impl QueueWork for Unreachable {
        type FlushError = Broken;

        fn claim(&self) -> Claim<'_> {
            Claim::Next("unreachable")
        }

        async fn handle(&self, _job: DequeuedJob) -> JobVerdict {
            unreachable!("there is no job")
        }

        async fn flush(&self, when: Flush) -> Result<(), Broken> {
            self.note(match when {
                Flush::Timed => "timed flush",
                Flush::Last => "last flush",
            });
            if let Some(takes) = self.flush_takes {
                tokio::time::sleep(takes).await;
                self.note("flush ends");
                return Err(Broken);
            }
            Ok(())
        }

        fn seen(&self, event: Event<'_, Broken>) {
            match event {
                Event::Polls => self.note("poll"),
                Event::TimedFlushFailed(FlushFailure::Failed(Broken)) => self.note("failed"),
                Event::TimedFlushFailed(FlushFailure::TimedOut(_)) => self.note("timed out"),
                _ => {}
            }
        }
    }

    const PACE: Pace = Pace {
        check_interval: Duration::from_secs(60),
        check_jitter: Duration::ZERO,
        job_timeout: Duration::from_secs(1),
        stop_grace: Duration::from_secs(1),
        flush_every: None,
        flush_timeout: Duration::from_secs(5),
    };

    /// Runs the loop until `stop`; also the errors that it counted.
    async fn run(
        queue: &Unreachable,
        pace: Pace,
        stop: impl Future<Output = ()>,
    ) -> (Stopped<Broken>, u64) {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(1))
            .connect_lazy("postgres://postgres@127.0.0.1:1/unreachable")
            .expect("lazy pool");
        let counts = WorkerCounts::register(&Registry::new(), "unreachable").unwrap();
        let looped = work(&pool, queue, &pace, &counts, None, stop);
        let stopped = tokio::time::timeout(Duration::from_secs(20), looped)
            .await
            .expect("a stop ends the loop");
        (stopped, counts.database_errors.get())
    }

    async fn after(millis: u64) {
        tokio::time::sleep(Duration::from_millis(millis)).await;
    }

    /// Errors do not end the loop. Each is counted, and the next poll waits.
    #[tokio::test]
    async fn a_poll_that_fails_is_counted_and_the_next_one_waits() {
        let queue = Unreachable::default();
        let interval = Duration::from_millis(200);
        let pace = Pace {
            check_interval: interval,
            ..PACE
        };
        let (stopped, errors) = run(&queue, pace, after(900)).await;
        assert!(stopped.flushed.is_ok());
        let polls = queue.times("poll");
        assert!((2..=5).contains(&polls.len()), "{} polls", polls.len());
        for pair in polls.windows(2) {
            assert!(pair[1] - pair[0] >= interval, "{:?}", pair[1] - pair[0]);
        }
        assert_eq!(errors, polls.len() as u64);
    }

    /// Flushes run on during a pause, and neither move the poll nor spin.
    #[tokio::test]
    async fn flushes_run_during_a_pause_without_a_poll() {
        let queue = Unreachable::default();
        let pace = Pace {
            flush_every: Some(Duration::from_millis(50)),
            ..PACE
        };
        let (_, errors) = run(&queue, pace, after(600)).await;
        assert_eq!(errors, 1);
        let flushes = queue.times("timed flush").len();
        assert!((3..=12).contains(&flushes), "{flushes} flushes");
        assert_eq!(queue.times("last flush").len(), 1);
        assert_eq!(queue.last(), "last flush");
    }

    /// A stop does not cut a timed flush short, and then only the last one runs.
    #[tokio::test]
    async fn a_stop_waits_for_the_flush_that_runs() {
        let queue = Unreachable {
            flush_takes: Some(Duration::from_millis(300)),
            ..Unreachable::default()
        };
        let pace = Pace {
            flush_every: Some(Duration::from_millis(50)),
            ..PACE
        };
        let (stopped, _) = run(&queue, pace, async {
            while queue.times("timed flush").is_empty() {
                after(5).await;
            }
        })
        .await;
        assert!(matches!(stopped.flushed, Err(FlushFailure::Failed(Broken))));
        let steps = queue.steps.lock().unwrap();
        let steps: Vec<_> = steps.iter().map(|(name, _)| *name).collect();
        let [.., a, b, c, d, e] = steps[..] else {
            panic!("{steps:?}")
        };
        assert_eq!(
            [a, b, c, d, e],
            [
                "timed flush",
                "flush ends",
                "failed",
                "last flush",
                "flush ends"
            ]
        );
    }

    /// No flush lasts longer than its timeout, neither a timed one nor the last.
    #[tokio::test]
    async fn a_flush_that_takes_too_long_is_dropped() {
        let queue = Unreachable {
            flush_takes: Some(Duration::from_secs(3_600)),
            ..Unreachable::default()
        };
        let limit = Duration::from_millis(100);
        let pace = Pace {
            flush_every: Some(Duration::from_millis(50)),
            flush_timeout: limit,
            ..PACE
        };
        let (stopped, _) = run(&queue, pace, after(500)).await;
        assert!(matches!(
            stopped.flushed,
            Err(FlushFailure::TimedOut(after)) if after == limit
        ));
        assert!(!queue.times("timed out").is_empty());
        assert!(queue.times("flush ends").is_empty());
    }

    /// A pause stays within `interval ± jitter`, reaches both ends, and keeps its
    /// mean; without a jitter it is the interval.
    #[test]
    fn a_jittered_pause_is_uniform_around_the_interval() {
        let interval = Duration::from_secs(600);
        let mut rng = fastrand::Rng::with_seed(7);
        assert_eq!(jittered(interval, Duration::ZERO, &mut rng), interval);

        let jitter = Duration::from_secs(60);
        let draws: Vec<_> = (0..10_000)
            .map(|_| jittered(interval, jitter, &mut rng))
            .collect();
        let range = interval - jitter..=interval + jitter;
        assert!(draws.iter().all(|draw| range.contains(draw)));
        let (min, max) = (draws.iter().min().unwrap(), draws.iter().max().unwrap());
        assert!(*min < interval - jitter + Duration::from_secs(1), "{min:?}");
        assert!(*max > interval + jitter - Duration::from_secs(1), "{max:?}");
        let mean = draws.iter().sum::<Duration>() / 10_000;
        assert!(mean.abs_diff(interval) < Duration::from_secs(2), "{mean:?}");

        // Never negative.
        let short = Duration::from_millis(10);
        for _ in 0..1_000 {
            assert!(jittered(short, Duration::from_secs(1), &mut rng) <= short * 2);
        }
    }
}
