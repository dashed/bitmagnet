//! The loop of a worker that takes jobs from `queue_jobs`, one at a time.
//!
//! [`work`] decides when to claim, wait, clean up and stop. A queue decides which
//! job it takes, what a job does and what is worth a log line ([`QueueWork`]).
//! It cannot change what follows here, whatever it answers:
//!
//! - **One claim.** There is one place that claims, and it asks for the stop
//!   first. A stop drops a claim that is on its way, so no job starts after it.
//! - **A pause after nothing, and after an error.** After a poll that found
//!   nothing or failed, a settle that failed, or a refusal that the queue could
//!   not remember, the next poll waits for [`Pace::check_interval`]. No
//!   database error ends the loop.
//! - **A job that can't be settled holds up no other**, if the queue remembers it
//!   ([`QueueWork::refused`]). PostgreSQL has refused its settle, so it is back as
//!   it was, in front of the others. The loop goes on without it, and without a
//!   pause: with one, a few such jobs would be back before the others had a turn.
//! - **A job whose process dies holds up no other.** The next claim of the job
//!   finds the note of the one before and lets the job pause, and the loop goes on
//!   with the next one ([`started`](crate::started)).
//! - **A stop that ends.** After a stop a job has [`Pace::stop_grace`] left, for
//!   its handler and its settle, or as long as whoever stops it says
//!   ([`work_until`]). Then it is dropped, and the job is back as it was. That takes
//!   up to a second more, and a settle that has begun gets half of it.
//! - **No cleanup beside a job**, if this worker has the [`Cleanup`] of
//!   finished jobs. A batch that is due runs before the next poll, or during a
//!   pause, so it needs neither a job nor the lack of one. The worker polls
//!   between two batches. A stop drops a batch, which PostgreSQL rolls back.
//!
//! So a stop takes no longer than the grace and a second. A queue keeps nothing in memory that has
//! to be written at the end: what a job does is in its own transactions. So a process
//! that is killed loses no more than one that is stopped.
//!
//! `docs/dev/rust-rewrite/spec/queue_worker.spock` is the model of this, and
//! `spock test` drives the real programs through it. The cleanup is in
//! `cleanup_owner.spock`, and the refused settle in `refused_settles.spock`.

use std::future::Future;
use std::pin::{pin, Pin};
use std::time::Duration;

use futures::FutureExt as _;
use prometheus::{IntCounter, IntGaugeVec, Opts, Registry};
use sqlx::postgres::{PgDatabaseError, PgSeverity};
use sqlx::PgPool;
use tokio::time::Instant;

use crate::claim::{Claim, Claimed, RunVerdict, Worked};
use crate::cleanup::{batch_limit, Cleanup, Sweeper};
use crate::pg::STEP;
use crate::settlement::Settlement;
use crate::{AdmittedConsumeOutcome, ConsumeOutcome, DequeuedJob, JobVerdict, QueuePgError};

/// What a queue supplies. [`work`] calls these one at a time, never two at once.
pub trait QueueWork: Sync {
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

    /// The job with this ID is back in the queue as it was.
    /// Unless [`Self::claim`] skips it from now on, the next poll would take the
    /// same job again.
    fn refused(&self, _job_id: &str, _by: RefusedBy) -> Refused {
        Refused::NotRemembered
    }

    /// What the loop does, for logs, metrics and health checks. Nothing that this
    /// does changes the loop. The loop itself logs and counts database errors and
    /// dropped jobs.
    fn seen(&self, _event: Event<'_>) {}
}

/// Who refused a claimed job. No try is counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusedBy {
    /// Its handler abstained.
    Handler,
    /// PostgreSQL, when the job was to be settled. Its handler has run, and will run
    /// again.
    PostgreSql,
}

/// Whether the queue skips a job that was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// The next claim skips it, so the loop polls on.
    Remembered,
    /// The next claim may take it again, so the loop pauses first.
    NotRemembered,
}

/// A step of the loop.
#[derive(Debug)]
pub enum Event<'a> {
    /// It polls. Then the claim has ended, with the wait for its connection, whether
    /// PostgreSQL answers or not.
    Polls { until: Instant },
    /// It took this job, whose handler starts now.
    Claimed(&'a DequeuedJob),
    /// It ends its claim, also of a job whose handler did not run. That is over then,
    /// whether PostgreSQL answers or not.
    Settles { until: Instant },
    /// The poll is over, and so is its job if it took one. A job past its deadline
    /// ends without [`Self::Claimed`], as its handler does not run.
    Polled(&'a Result<AdmittedConsumeOutcome, QueuePgError>),
    /// It pauses until then.
    Pauses { until: Instant },
    /// It deletes a batch of finished jobs, for half of [`Pace::stop_grace`] at
    /// most, or a second if that is longer.
    CleansUp,
}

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
}

/// What the loop counts, for one queue.
#[derive(Debug, Clone)]
pub struct WorkerCounts {
    database_errors: IntCounter,
    dropped_jobs: IntCounter,
    lost_claims: IntGaugeVec,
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
        let opts = |name: &str, help: &str| Opts::new(name, help).const_label("queue", queue);
        let counter =
            |name: &str, help: &str| IntCounter::with_opts(opts(name, help)).expect("a valid name");
        Self {
            database_errors: counter(
                "bitmagnet_queue_worker_database_errors_total",
                "Polls of a Rust queue worker that failed with a database error, in the claim or in the settle; the worker polls again after its check interval",
            ),
            dropped_jobs: counter(
                "bitmagnet_queue_worker_dropped_jobs_total",
                "Jobs that a Rust queue worker dropped because they were still running when its shutdown grace was over",
            ),
            lost_claims: IntGaugeVec::new(
                opts(
                    "bitmagnet_queue_worker_job_lost_claims",
                    "How many claims of a job were lost since it was settled last, because their process died or their session with PostgreSQL did; the worker that finds out shows it until it settles the job, which pauses for ten minutes the first time and twice as long each time",
                ),
                &["job_id"],
            )
            .expect("a valid name"),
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
    /// - `bitmagnet_queue_worker_job_lost_claims{job_id}`: how many claims of this
    ///   job were lost since it was settled last. The number is from the table, since
    ///   each new process would count from one. The worker that finds out shows it,
    ///   until it settles the job. Such a job never fails by itself, so somebody has
    ///   to look at it if the number grows.
    ///
    /// # Errors
    ///
    /// The registry has these for the same queue already.
    pub fn register(registry: &Registry, queue: &str) -> Result<Self, prometheus::Error> {
        let counts = Self::new(queue);
        registry.register(Box::new(counts.database_errors.clone()))?;
        registry.register(Box::new(counts.dropped_jobs.clone()))?;
        registry.register(Box::new(counts.lost_claims.clone()))?;
        Ok(counts)
    }
}

/// Takes jobs until `stop` resolves, as the module's documentation says. With
/// `cleanup` it also deletes the finished jobs of all queues. The answer is the job
/// that was dropped when the grace was over, if one was.
pub async fn work<Q: QueueWork>(
    pool: &PgPool,
    queue: &Q,
    pace: &Pace,
    counts: &WorkerCounts,
    cleanup: Option<&Cleanup>,
    stop: impl Future<Output = ()>,
) -> Option<String> {
    #[expect(clippy::disallowed_methods, reason = "a time limit")]
    let stop = stop.map(|()| tokio::time::sleep(pace.stop_grace));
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
) -> Option<String> {
    let mut stop = Stop {
        order: pin!(stop),
        time_is_up: None,
    };
    let mut worker = Worker {
        pool,
        queue,
        pace,
        counts,
        sweeper: cleanup.map(Sweeper::new),
        rng: fastrand::Rng::new(),
    };
    let mut dropped = None;
    while !stop.is_given() {
        worker.clean_up_if_due(&mut stop).await;
        match worker.turn(&mut stop).await {
            Turn::GoOn => tokio::task::yield_now().await,
            Turn::Pause => worker.pause(&mut stop).await,
            Turn::Stopped => {}
            Turn::Dropped { job_id } => dropped = Some(job_id),
        }
    }
    dropped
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
        sweeper: None,
        rng: fastrand::Rng::new(),
    };
    match worker.poll(&mut never).await {
        Ok(polled) => {
            worker.after(&polled);
            polled.outcome
        }
        Err(_) => unreachable!("only a stop cuts a poll short"),
    }
}

/// How a poll ended.
struct Polled {
    /// The job that it claimed, if it did.
    job_id: Option<String>,
    outcome: Result<AdmittedConsumeOutcome, QueuePgError>,
}

/// What PostgreSQL answered, if it did.
fn answer(error: &QueuePgError) -> Option<&PgDatabaseError> {
    let (QueuePgError::Database(error) | QueuePgError::NotNoted(error)) = error else {
        return None;
    };
    error.as_database_error()?.try_downcast_ref()
}

/// Whether a refused settle can be the job's fault, so that another job may do better.
///
/// `FATAL` is none: the session has ended, and the claim is free. Class 53 is none
/// either: the server lacks something, such as space on its disk, and refuses any
/// job. But 53400 is about one job, which already runs as often as it may
/// (`ensure_process_torrent_jobs`).
fn is_about_the_job(answer: &PgDatabaseError) -> bool {
    let sqlstate = answer.code();
    let lacks_something = sqlstate.starts_with("53") && sqlstate != "53400";
    answer.severity() == PgSeverity::Error && !lacks_something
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
            Ok(polled) => self.after(&polled),
            Err(cut_short) => cut_short,
        }
    }

    /// Takes one job, if there is one and no stop, and sees it to its end. The
    /// error is how a stop cut it short. A job that pauses because its last claim was
    /// lost is none: another poll follows at once, and there is one job less for it.
    async fn poll<S: Future<Output: Future<Output = ()>>>(
        &self,
        stop: &mut Stop<'_, S>,
    ) -> Result<Polled, Turn> {
        let (queue, job_id, outcome) = loop {
            let until = Instant::now() + STEP;
            self.queue.seen(Event::Polls { until });
            let claim = self.queue.claim();
            let queue = claim.queue();
            let claimed = tokio::select! {
                biased;
                () = stop.given() => return Err(Turn::Stopped),
                claimed = Claimed::next(self.pool, claim, until) => claimed,
            };
            let claimed = match claimed {
                Ok(Some(claimed)) => claimed,
                Ok(None) => {
                    let empty = AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty);
                    break (queue, None, Ok(empty));
                }
                Err(error) => break (queue, None, Err(error)),
            };
            let id = claimed.job().id.clone();
            match self.finish(claimed, stop).await {
                None => return Err(self.dropped(queue, &id)),
                Some(Ok(Worked::Paused { pauses, settlement })) => {
                    self.found_lost(queue, &id, pauses, settlement);
                }
                Some(Ok(Worked::Ended(outcome))) => {
                    if !matches!(outcome, AdmittedConsumeOutcome::Abstained { .. }) {
                        // An error says that this job has no series, as most have none.
                        let _ = self.counts.lost_claims.remove_label_values(&[&id]);
                    }
                    break (queue, Some(id), Ok(outcome));
                }
                Some(Err(error)) => break (queue, Some(id), Err(error)),
            }
        };
        if let Err(error) = &outcome {
            let sqlstate = answer(error).map(PgDatabaseError::code);
            tracing::error!(queue, job_id, sqlstate, %error, "error handling {queue} job");
            self.counts.database_errors.inc();
        }
        Ok(Polled { job_id, outcome })
    }

    /// What comes after a poll that ended so.
    fn after(&self, polled: &Polled) -> Turn {
        let refused_by = match &polled.outcome {
            Ok(AdmittedConsumeOutcome::Abstained { .. }) => Some(RefusedBy::Handler),
            // Without a note no job could start, so that is about none of them.
            Ok(_) | Err(QueuePgError::NotNoted(_)) => None,
            Err(error) => {
                let refuses = answer(error).is_some_and(is_about_the_job);
                refuses.then_some(RefusedBy::PostgreSql)
            }
        };
        let turn = match (&polled.job_id, refused_by) {
            (Some(job_id), Some(by)) => match self.queue.refused(job_id, by) {
                Refused::Remembered => Turn::GoOn,
                Refused::NotRemembered => Turn::Pause,
            },
            (Some(_), None) if polled.outcome.is_ok() => Turn::GoOn,
            // Nothing to claim, or an error that says nothing about a job.
            _ => Turn::Pause,
        };
        self.queue.seen(Event::Polled(&polled.outcome));
        turn
    }

    /// Runs and settles a claimed job. `None` if a stop's grace was over first.
    async fn finish<S: Future<Output: Future<Output = ()>>>(
        &self,
        claimed: Claimed,
        stop: &mut Stop<'_, S>,
    ) -> Option<Result<Worked, QueuePgError>> {
        let limit = self.pace.job_timeout;
        let handler = |job: DequeuedJob| async move {
            self.queue.seen(Event::Claimed(&job));
            match tokio::time::timeout(limit, self.queue.handle(job)).await {
                Ok(verdict) => RunVerdict::Verdict(verdict),
                Err(_) => RunVerdict::TimedOut(self.queue.timed_out(limit)),
            }
        };
        let settles = |until| self.queue.seen(Event::Settles { until });
        claimed
            .work(self.pool, handler, settles, stop.time_is_up())
            .await
    }

    /// The claim before has ended without a settle, and nobody else says so.
    fn found_lost(&self, queue: &str, job_id: &str, pauses: u32, settlement: Settlement) {
        tracing::error!(
            queue,
            job_id,
            pauses,
            ?settlement,
            "the process that ran this {queue} job has died, or its session with PostgreSQL has ended; the job pauses, and no try is counted"
        );
        let lost_claims = self.counts.lost_claims.with_label_values(&[job_id]);
        lost_claims.set(i64::from(pauses) + 1);
    }

    fn dropped(&self, queue: &str, job_id: &str) -> Turn {
        tracing::warn!(
            queue,
            job_id,
            "abandoning the in-flight {queue} job at shutdown; its claim rolls back and the row stays queued, unless its COMMIT was on its way and gets through"
        );
        self.counts.dropped_jobs.inc();
        let job_id = job_id.to_owned();
        Turn::Dropped { job_id }
    }

    /// Waits for the next poll or a stop. A cleanup that falls due does not move the
    /// poll, unless it takes longer than the rest of the pause.
    async fn pause<S: Future<Output: Future<Output = ()>>>(&mut self, stop: &mut Stop<'_, S>) {
        let until = Instant::now()
            + jittered(
                self.pace.check_interval,
                self.pace.check_jitter,
                &mut self.rng,
            );
        self.queue.seen(Event::Pauses { until });
        loop {
            #[expect(
                clippy::disallowed_methods,
                reason = "the interval of the polls, also after a failure"
            )]
            let next_poll = tokio::time::sleep_until(until);
            tokio::select! {
                biased;
                () = stop.given() => return,
                () = next_poll => return,
                () = sleep_until_some(self.sweeper.as_ref().map(Sweeper::due)) => {
                    self.clean_up_if_due(stop).await;
                }
            }
            self.queue.seen(Event::Pauses {
                until: until.max(Instant::now()),
            });
        }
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
        let limit = batch_limit(self.pace.stop_grace);
        tokio::select! {
            biased;
            () = stop.given() => {}
            () = sweeper.batch(self.pool, limit) => {}
        }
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
#[expect(
    clippy::disallowed_methods,
    reason = "the next clean-up, when it is due"
)]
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

    /// A queue whose every poll fails, as no server listens on its address. It
    /// writes down when each poll began.
    #[derive(Default)]
    struct Unreachable {
        polls: Mutex<Vec<Instant>>,
        pauses: tokio::sync::Notify,
    }

    impl QueueWork for Unreachable {
        fn claim(&self) -> Claim<'_> {
            Claim::Next("unreachable")
        }

        async fn handle(&self, _job: DequeuedJob) -> JobVerdict {
            unreachable!("there is no job")
        }

        fn seen(&self, event: Event<'_>) {
            match event {
                Event::Polls { .. } => self.polls.lock().unwrap().push(Instant::now()),
                Event::Pauses { .. } => self.pauses.notify_one(),
                _ => {}
            }
        }
    }

    const PACE: Pace = Pace {
        check_interval: Duration::from_secs(60),
        check_jitter: Duration::ZERO,
        job_timeout: Duration::from_secs(1),
        stop_grace: Duration::from_secs(1),
    };

    /// Runs the loop until `stop`; also the errors that it counted.
    async fn run(
        queue: &Unreachable,
        pace: Pace,
        stop: impl Future<Output = ()>,
    ) -> (Option<String>, u64) {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(1))
            .connect_lazy("postgres://postgres@127.0.0.1:1/unreachable")
            .expect("lazy pool");
        let counts = WorkerCounts::register(&Registry::new(), "unreachable").unwrap();
        let looped = work(&pool, queue, &pace, &counts, None, stop);
        let dropped = tokio::time::timeout(Duration::from_secs(20), looped)
            .await
            .expect("a stop ends the loop");
        (dropped, counts.database_errors.get())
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
        let (_, errors) = run(&queue, pace, after(900)).await;
        let polls = queue.polls.lock().unwrap();
        assert!((2..=5).contains(&polls.len()), "{} polls", polls.len());
        for pair in polls.windows(2) {
            assert!(pair[1] - pair[0] >= interval, "{:?}", pair[1] - pair[0]);
        }
        assert_eq!(errors, polls.len() as u64);
    }

    /// A stop does not wait for the next poll.
    #[tokio::test]
    async fn a_stop_ends_a_pause() {
        let queue = Unreachable::default();
        let start = Instant::now();
        let (dropped, errors) = run(&queue, PACE, queue.pauses.notified()).await;
        assert!(start.elapsed() < PACE.check_interval / 2);
        assert_eq!((dropped, errors), (None, 1));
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
