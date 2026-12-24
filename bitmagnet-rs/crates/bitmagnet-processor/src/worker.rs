//! Persisting `process_torrent` queue worker.
//!
//! This is the live-queue lifecycle around the dormant writer seam: claim one
//! admitted job with Go's `FOR UPDATE SKIP LOCKED` order, compose its
//! [`crate::WriterPlan`] with [`crate::load_writer_plan`], persist it through
//! `persist_for_job`, then settle the row through Go's processed / retry /
//! failed lifecycle while still holding the claim lock. The torrents that failed
//! and those that changed meanwhile go into new jobs, which that transaction queues.
//!
//! Go's handler (`internal/processor/queue/handler.go`) runs with concurrency
//! one, a ten-minute job timeout, and the queue server's 30-second idle poll.
//! The worker keeps those defaults and Go's error text:
//!
//! - a handler error is stored as `job failed to process: <error>`;
//! - a timeout is stored as `job exceeded its <Go duration> timeout: context
//!   deadline exceeded`.
//!
//! Jobs stay serial. Within a job the [`Materializer`] may classify the
//! torrents on its own thread pool, as Go's classifier runs a batch's torrents
//! concurrently; the write-set is still folded in requested order, so the
//! plan is the same for any parallelism.
//!
//! Only payloads that explicitly request the `default` workflow with all three
//! attach flags false are ever claimed (see
//! [`bitmagnet_queue::QueueStore::consume_admitted_process_torrent`]). A claimed
//! job that the Rust kernel still cannot reproduce — for example a sourced
//! explicit hint without a live resolver, a hint value Go would write back
//! differently, or an input over the loader's bounds — is abstained
//! before any side effect, which leaves the row untouched for the Go worker.
//! So is a payload serde cannot decode: Go's decoder accepts inputs serde
//! rejects. Only transient database errors and Go-equivalent processor
//! outcomes consume one of the job's retries.
//!
//! Given a live materializer ([`Materializer::from_core_with_resolver`]), the
//! worker also claims the explicit flags-on payload (all three attach flags
//! true; [`ProcessTorrentAdmission::FlagsOffOrOn`]). With
//! [`ProcessTorrentWorkerConfig::organic_max_priority`] set it instead claims
//! organic payloads up to that priority ([`ProcessTorrentAdmission::Organic`]):
//! the DHT, importer, batch, CLI and retry shapes, whose omitted attach flags
//! the classifier resolves to the core defaults. Its composition then runs
//! on tokio's blocking pool, since classification awaits local search and
//! TMDB. A TMDB call answered with a status other than 401 fails only its
//! torrent, as in Go: the torrent goes into the retry job, or into the job's
//! error when every torrent failed, and the others keep resolving. Any other
//! resolver failure (a 401, a failed key validation, a transport error or
//! timeout, a status whose reason phrase cannot be rebuilt, an undecodable
//! body, a local search error)
//! abstains the job before any side effect; the `live` module says why for
//! each.
//!
//! Each abstention is counted with a `reason` label: `payload`, `hint`,
//! `ambiguous`, `resolver`, `conflict`, or `unsupported`. The job is excluded
//! from the worker's claims for a cool-off, and the next claim follows at once.
//! A full exclusion list forgets nothing: an abstention it cannot record makes
//! the loop sleep a check interval, as after an empty poll, so a backlog larger
//! than the list is claimed once per interval, not in a loop.
//!
//! With [`ProcessTorrentWorkerConfig::sole`] the worker is the queue's only
//! consumer ([`ProcessTorrentAdmission::Sole`]): it claims every due row up
//! to the organic bound, whatever its payload, since no one else will. It
//! still abstains only on a TMDB 401, which needs a new key. Nothing short of
//! a restart clears the client's 401 latch, so such a job stays excluded from
//! the worker's claims for the life of the process. Otherwise it
//! keeps Go's granularity, the torrent, for what it cannot process, and
//! settles `failed` at once, with Go's handler prefix and an explicit cause,
//! what no retry would change, rather than wait for a consumer that is not
//! there:
//!
//! - **Refused torrents.** If a job has torrents whose hint or associations it
//!   cannot reproduce, and others, two jobs replace it before anything is
//!   classified, one for each kind. That of the refused torrents fails at once:
//!   `unsupported process_torrent job:`, then one `<reason>: <refusal>` line per
//!   torrent (reasons `hint`, `ambiguous`). So they fail once, and the others are
//!   processed as if they had been alone.
//! - **Split.** A job the loader or composer refuses whole, for a limit or
//!   condition that a retry would meet again (conflicting content, a job
//!   budget, another loader bound, a composer invariant), is replaced by one
//!   job per distinct torrent. So is a job with a value that PostgreSQL refuses to
//!   save, as it doesn't say whose value it is. A single-torrent job fails at
//!   once instead: `unsupported process_torrent job: <error>` (reasons
//!   `conflict`, `unsupported`).
//! - **Unsupported payload.** A payload outside the organic admission
//!   ([`check_organic_payload`]), including more than 100 hashes, one that
//!   does not decode, or one whose workflow or flags the composition refuses
//!   fails at once: `unsupported process_torrent payload: <why>` (reason
//!   `payload`).
//!
//! The jobs that replace one are Go's retry jobs, with the priority of the old one.
//! They are queued in the transaction that settles it `processed`.
//!
//! Database errors, a cancelled composition, and resolver failures take Go's
//! retry path instead: the resolver failures per torrent, as answered TMDB
//! statuses do (see the `live` module). A failed TMDB key check is retried
//! after a backoff rather than latched (`bitmagnet_tmdb::KeyCheckRetry`).
//! Every error the worker stores in this mode has any `api_key` query value
//! replaced by `REDACTED`, as Go's does. Split jobs and jobs failed at once
//! are counted by reason ([`register_sole_metrics`]).
//!
//! A failed whole-torrent block fails the attempt with Go's text, `blocking
//! whole-torrent deletes failed`, which names no cause. The worker logs the
//! cause with the job's ID, the failed step, and the SQLSTATE, and counts the
//! attempt by step and SQLSTATE class, with a missing grant (`42501`) apart
//! from the rest of its class: it would otherwise show only as failed jobs.
//!
//! The binary also flushes the blocking manager's buffer on its
//! `max_flush_wait`, between jobs or while idle. A blocked hash then reaches
//! the persisted filter Go's crawler reads within that period, without
//! another blocking job or a shutdown. A failed timed flush is logged and
//! counted the same way, without a job.
//!
//! A database error while claiming or settling never stops the worker. Like
//! Go's `serverHandler`, it logs `error handling job`, waits one check
//! interval, and polls again; the claim transaction rolls back, so the row is
//! claimed again once the database recovers.
//!
//! Beside the counters, the worker exports when its last poll completed and
//! when it last settled a job, and how long each job took from its claim
//! ([`register_progress_metrics`]). Its loop also keeps a liveness check
//! ([`ProcessTorrentWorker::liveness`]): each wait arms a deadline from its own
//! bound, so the check goes stale only when the loop is stuck outside them.

use std::collections::{BTreeSet, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use bitmagnet_blocking::{BlockingFinalizeOutcome, BlockingFinalizer, BlockingStoreOp};
use bitmagnet_queue::{
    AdmittedConsumeOutcome, ConsumeOutcome, DequeuedJob, JobVerdict, ProcessTorrentAdmission,
    ProcessTorrentParams, ProtocolId, QueueJob, QueuePgError, QueueStore,
};
use futures::FutureExt;
use prometheus::{Gauge, HistogramVec, IntCounter, IntCounterVec};

use crate::liveness::{WorkerLiveness, WorkerPhase};
use crate::writer_plan::{load_live_writer_plan, persist_for_job, split_jobs, Persisted};
use crate::{
    check_organic_payload, check_payload_key_set, load_writer_plan, BlockingFailure,
    BlockingManager, LoadError, MaterializeError, Materializer, PersistWriterPlanError,
    WriterLoadError, WriterPlanError,
};

/// Why the worker left a claimed job to Go: the `reason` label of
/// `outcome="abstained"`. As the queue's only consumer, why it failed or
/// split one: the `reason` label of the sole counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AbstainReason {
    /// The payload has a key outside Go's key set, does not decode, or its
    /// workflow or flags are outside the admission.
    Payload,
    /// An explicit hint the writer cannot reproduce, or a sourced one on a
    /// worker without a live resolver.
    Hint,
    /// Associations Go picks among by row order; unhinted torrents included,
    /// so it is kept apart from `Hint`.
    Ambiguous,
    /// A content resolver failure that Go's text cannot be rebuilt for.
    Resolver,
    /// Two torrents reuse one content key with different images.
    Conflict,
    /// Any other loader or composer limit.
    Unsupported,
}

impl AbstainReason {
    const fn label(self) -> &'static str {
        match self {
            Self::Payload => "payload",
            Self::Hint => "hint",
            Self::Ambiguous => "ambiguous",
            Self::Resolver => "resolver",
            Self::Conflict => "conflict",
            Self::Unsupported => "unsupported",
        }
    }

    fn of(error: &WriterPlanError) -> Self {
        match error {
            WriterPlanError::ClassifierWorkflowUnsupported
            | WriterPlanError::AttachFlagsNotExplicitlyDisabled
            | WriterPlanError::AttachFlagsNotExplicitlyUniform
            | WriterPlanError::OrganicWorkflowUnsupported
            | WriterPlanError::OrganicFlagsUnsupported
            | WriterPlanError::Materialize(MaterializeError::UnsupportedFlag { .. }) => {
                Self::Payload
            }
            WriterPlanError::AttachHintUnsupported { .. } => Self::Hint,
            WriterPlanError::AmbiguousContentReuse { .. }
            | WriterPlanError::AmbiguousPreservedContentType { .. } => Self::Ambiguous,
            WriterPlanError::Materialize(MaterializeError::ResolverFailed(_)) => Self::Resolver,
            WriterPlanError::Load(WriterLoadError::ConflictingReusableContent { .. }) => {
                Self::Conflict
            }
            WriterPlanError::TorrentsRefused(refused) => refused
                .first()
                .map_or(Self::Unsupported, |(_, refusal)| Self::of(refusal)),
            _ => Self::Unsupported,
        }
    }

    /// The sole-failure counter's `class`: whether the payload or the job
    /// cannot be processed.
    const fn sole_class(self) -> &'static str {
        match self {
            Self::Payload => SOLE_UNSUPPORTED,
            Self::Hint | Self::Ambiguous | Self::Resolver | Self::Conflict | Self::Unsupported => {
                SOLE_DETERMINISTIC
            }
        }
    }
}

/// A claimed job the worker does not process whole.
#[derive(Debug)]
enum Refusal {
    /// Leave it to Go: the claim rolls back.
    Abstain(AbstainReason, String),
    /// As the queue's only consumer, settle it failed now with this text.
    Fail(AbstainReason, String),
    /// As the queue's only consumer, replace it with these jobs and settle it
    /// processed.
    Split(AbstainReason, Vec<QueueJob>),
}

impl Refusal {
    /// The queue's only consumer fails a payload outside what it serves.
    fn unsupported_payload(job: &DequeuedJob, error: &dyn std::fmt::Display) -> Self {
        tracing::warn!(job_id = %job.id, %error, "failing unsupported process_torrent payload");
        Self::Fail(
            AbstainReason::Payload,
            format!("{GO_HANDLER_ERROR_PREFIX}unsupported process_torrent payload: {error}"),
        )
    }
}

/// Go's `handler.JobTimeout(time.Second*60*10)` for `process_torrent`.
const DEFAULT_JOB_TIMEOUT: Duration = Duration::from_secs(600);
/// Go's `handler.New` default `CheckInterval`.
const DEFAULT_CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// How long an abstained job stays excluded from this worker's claims, beside
/// Go; as the queue's only consumer, for the life of the process.
const DEFAULT_ABSTAIN_COOLOFF: Duration = Duration::from_secs(600);
/// Upper bound on remembered abstentions. Beside Go the oldest is forgotten
/// first; the queue's only consumer forgets none.
const DEFAULT_MAX_EXCLUDED: usize = 1_024;
/// How long an in-flight job may keep running after shutdown is requested.
///
/// The deployment's 60-second `terminationGracePeriodSeconds` leaves room
/// after it for the final blocking-manager flush, which
/// [`DEFAULT_FLUSH_TIMEOUT`] bounds.
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(20);
/// How long a timed or shutdown flush of the blocking manager may run before
/// the worker abandons it; the manager keeps its buffer.
///
/// The server bounds each statement of a flush (`lock_timeout` 5 s,
/// `statement_timeout` 10 s), not the transaction: PostgreSQL 16 has no
/// `transaction_timeout`, and a flush runs about eight statements after a
/// pool acquire of up to 5 s, so it could otherwise take over a minute. This
/// allows one full acquire wait plus one statement stalled to its bound.
/// Shutdown then takes at most the job's 20-second grace or one timed flush in
/// flight, then the final flush: 35 of the deployment's 60 seconds.
const DEFAULT_FLUSH_TIMEOUT: Duration = Duration::from_secs(15);
/// What the liveness check allows beyond each wait's own bound (see
/// [`ProcessTorrentWorkerConfig::liveness_slack`]).
pub const DEFAULT_LIVENESS_SLACK: Duration = Duration::from_secs(60);
/// The job-duration histogram's buckets, in seconds. A 100-torrent job
/// without TMDB settles in tens of milliseconds, TMDB adds round trips of up
/// to seconds, and a job is cut at the 600 s timeout: one that hits it settles
/// just after, in the last bucket.
const JOB_DURATION_BUCKETS: [f64; 17] = [
    0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0, 60.0, 120.0, 300.0, 600.0,
    900.0,
];

const GO_HANDLER_ERROR_PREFIX: &str = "job failed to process: ";

/// The sole-failure `class` of a payload outside what the worker serves.
const SOLE_UNSUPPORTED: &str = "unsupported";
/// The sole-failure `class` of a job a retry would refuse again.
const SOLE_DETERMINISTIC: &str = "deterministic";

/// What a claimed job's handler noted for the poll's counters.
#[derive(Default)]
struct JobNotes {
    /// Why the job was refused, if it was.
    refused: OnceLock<AbstainReason>,
    /// How many torrents had changed and go into a new job, if there are any.
    put_back: OnceLock<usize>,
}

/// Runtime knobs for [`ProcessTorrentWorker`].
#[derive(Debug, Clone)]
pub struct ProcessTorrentWorkerConfig {
    pub check_interval: Duration,
    /// Spread each idle sleep uniformly over `check_interval ± check_jitter`,
    /// so the mean stays `check_interval`; zero, the default, is Go's fixed
    /// sleep. A producer that queues one job a minute at a fixed second, as
    /// Go's DHT crawler does, otherwise meets every poll of a whole-minute
    /// interval at the same offset, so the pod's start time decides this
    /// worker's share of those jobs. Capped at `check_interval`.
    pub check_jitter: Duration,
    pub job_timeout: Duration,
    pub abstain_cooloff: Duration,
    pub max_excluded: usize,
    pub shutdown_grace: Duration,
    /// With a live materializer, claim organic payloads up to this priority
    /// instead of the explicit flags-on ones
    /// ([`ProcessTorrentAdmission::Organic`]). Ignored without one.
    pub organic_max_priority: Option<i32>,
    /// With a live materializer, be the queue's only consumer: claim every
    /// payload at every priority, and fail a job it cannot process instead of
    /// abstaining ([`ProcessTorrentAdmission::Sole`]). Off by default. Without
    /// a live materializer it is ignored, and beside it
    /// `organic_max_priority` is.
    pub sole: bool,
    /// How long a timed or shutdown flush may run ([`DEFAULT_FLUSH_TIMEOUT`]).
    pub flush_timeout: Duration,
    /// What the liveness check allows beyond each wait's own bound: the
    /// claim, settle and rollback statements, which have no client-side
    /// bound, and scheduling. The check goes stale once a wait outlives its
    /// bound by this much: a claim past the pool's acquire timeout, a job past
    /// the job timeout, an idle sleep past its poll, or a flush past the flush
    /// timeout ([`DEFAULT_LIVENESS_SLACK`]).
    pub liveness_slack: Duration,
}

impl Default for ProcessTorrentWorkerConfig {
    fn default() -> Self {
        Self {
            check_interval: DEFAULT_CHECK_INTERVAL,
            check_jitter: Duration::ZERO,
            job_timeout: DEFAULT_JOB_TIMEOUT,
            abstain_cooloff: DEFAULT_ABSTAIN_COOLOFF,
            max_excluded: DEFAULT_MAX_EXCLUDED,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            organic_max_priority: None,
            sole: false,
            flush_timeout: DEFAULT_FLUSH_TIMEOUT,
            liveness_slack: DEFAULT_LIVENESS_SLACK,
        }
    }
}

/// One serial persisting `process_torrent` consumer; only classification
/// within a job is parallel (see [`Materializer::with_classify_parallelism`]).
pub struct ProcessTorrentWorker {
    store: QueueStore,
    materializer: Arc<Materializer>,
    blocking_manager: Arc<dyn BlockingManager>,
    config: ProcessTorrentWorkerConfig,
    excluded: Mutex<VecDeque<(String, Instant)>>,
    /// The queue's only consumer has warned that its exclusion list is full.
    excluded_full: AtomicBool,
    metrics: Option<IntCounterVec>,
    sole: Option<SoleMetrics>,
    put_back: Option<IntCounter>,
    blocking_failures: Option<IntCounterVec>,
    progress: Option<ProgressMetrics>,
    timed_flush: Option<TimedFlush>,
    liveness: Arc<WorkerLiveness>,
}

/// The worker's progress gauges and job-duration histogram: see
/// [`register_progress_metrics`].
#[derive(Clone)]
pub struct ProgressMetrics {
    last_poll: Gauge,
    last_settled: Gauge,
    job_duration: HistogramVec,
}

impl ProgressMetrics {
    /// A poll completed; `job` is its job's outcome label, claimed at
    /// `claimed`, if it had one.
    fn observe(&self, job: Option<&str>, claimed: Instant) {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0.0, |since| since.as_secs_f64());
        if let Some(outcome) = job {
            self.job_duration
                .with_label_values(&[outcome])
                .observe(claimed.elapsed().as_secs_f64());
            if outcome != ABSTAINED {
                self.last_settled.set(now);
            }
        }
        self.last_poll.set(now);
    }
}

/// A timed or shutdown flush of the blocking manager that failed or was
/// abandoned; either way the manager keeps its buffer.
#[derive(Debug, thiserror::Error)]
pub enum FlushError {
    /// The manager's flush failed.
    #[error(transparent)]
    Blocking(#[from] bitmagnet_blocking::BlockingError),
    /// The flush outlived [`ProcessTorrentWorkerConfig::flush_timeout`].
    #[error("blocking flush timed out after {}", go_duration(*.0))]
    TimedOut(Duration),
}

impl FlushError {
    fn failure(&self) -> BlockingFailure {
        match self {
            Self::Blocking(error) => BlockingFailure::of_flush(error),
            Self::TimedOut(_) => BlockingFailure {
                op: None,
                sqlstate: None,
                error: self.to_string(),
            },
        }
    }
}

/// The shutdown flush failed: its hashes stay out of the persisted filter.
/// The binary exits with this error, whose text the rollback runbook searches
/// for.
#[derive(Debug, thiserror::Error)]
#[error("flushing blocked info hashes on shutdown")]
pub struct ShutdownFlushError(#[source] pub FlushError);

/// The blocking manager's flush on a timer: see
/// [`ProcessTorrentWorker::with_timed_blocking_flush`].
struct TimedFlush {
    finalizer: Arc<dyn BlockingFinalizer>,
    every: Duration,
}

impl ProcessTorrentWorker {
    #[must_use]
    pub fn new(
        store: QueueStore,
        materializer: Materializer,
        blocking_manager: Arc<dyn BlockingManager>,
        config: ProcessTorrentWorkerConfig,
    ) -> Self {
        let liveness = Arc::new(WorkerLiveness::new(config.liveness_slack));
        Self {
            store,
            materializer: Arc::new(materializer),
            blocking_manager,
            config,
            excluded: Mutex::new(VecDeque::new()),
            excluded_full: AtomicBool::new(false),
            metrics: None,
            sole: None,
            put_back: None,
            blocking_failures: None,
            progress: None,
            timed_flush: None,
            liveness,
        }
    }

    /// The poll loop's liveness, for the binary's `/livez`. It starts armed
    /// as `starting`, so the loop must begin within the liveness slack of
    /// [`Self::new`].
    #[must_use]
    pub fn liveness(&self) -> Arc<WorkerLiveness> {
        Arc::clone(&self.liveness)
    }

    /// Flush `finalizer`, the worker's blocking manager, every `every` (the
    /// manager's `max_flush_wait`) while [`Self::run_until`] runs.
    ///
    /// A job deletes the torrents it blocks itself, but the manager adds
    /// their hashes to the persisted filter only when an operation finds the
    /// wait elapsed. This worker's only operation is a job's `block`, so
    /// without the timer a hash stays out of the filter until the next
    /// blocking job or shutdown. Meanwhile Go's crawler, which reloads the
    /// filter, can re-admit the torrent. Go's own crawler bounds that with
    /// frequent `Filter` calls. A zero period leaves it off.
    #[must_use]
    pub fn with_timed_blocking_flush(
        mut self,
        finalizer: Arc<dyn BlockingFinalizer>,
        every: Duration,
    ) -> Self {
        self.timed_flush = (!every.is_zero()).then_some(TimedFlush { finalizer, every });
        self
    }

    /// Count settled and abstained jobs by `outcome` label, and abstained ones
    /// by `reason` too.
    #[must_use]
    pub fn with_metrics(mut self, metrics: IntCounterVec) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Count what the worker splits and fails at once as the
    /// queue's only consumer (see [`register_sole_metrics`]).
    #[must_use]
    pub fn with_sole_metrics(mut self, sole: SoleMetrics) -> Self {
        self.sole = Some(sole);
        self
    }

    /// Count the torrents that a job puts back into the queue (see
    /// [`register_put_back_metric`]).
    #[must_use]
    pub fn with_put_back_metric(mut self, put_back: IntCounter) -> Self {
        self.put_back = Some(put_back);
        self
    }

    /// Count whole-torrent blocking failures by `op` and `sqlstate_class`
    /// (see [`register_blocking_failure_metrics`]).
    #[must_use]
    pub fn with_blocking_failure_metrics(mut self, blocking_failures: IntCounterVec) -> Self {
        self.blocking_failures = Some(blocking_failures);
        self
    }

    /// Record each poll's and settle's time and each job's duration (see
    /// [`register_progress_metrics`]).
    #[must_use]
    pub fn with_progress_metrics(mut self, progress: ProgressMetrics) -> Self {
        self.progress = Some(progress);
        self
    }

    /// The payloads this worker claims: flags-on, organic or every one only
    /// with a live materializer.
    #[must_use]
    pub fn admission(&self) -> ProcessTorrentAdmission {
        match (
            self.materializer.is_live(),
            self.config.organic_max_priority,
        ) {
            (false, _) => ProcessTorrentAdmission::FlagsOff,
            (true, _) if self.config.sole => ProcessTorrentAdmission::Sole,
            (true, None) => ProcessTorrentAdmission::FlagsOffOrOn,
            (true, Some(max_priority)) => ProcessTorrentAdmission::Organic { max_priority },
        }
    }

    /// Claim, run, and settle at most one admitted job.
    ///
    /// A database error is logged and counted before it is returned.
    ///
    /// The liveness check is armed `claiming` for the pool's acquire timeout,
    /// then `job` for the job timeout once a job is claimed, naming the job,
    /// whose claim is logged at info.
    pub async fn run_once(&self) -> Result<AdmittedConsumeOutcome, QueuePgError> {
        self.poll().await.0
    }

    /// [`Self::run_once`], and whether the loop sleeps before the next poll:
    /// after an empty or failed poll, or an abstention that did not fit the
    /// exclusion list.
    async fn poll(&self) -> (Result<AdmittedConsumeOutcome, QueuePgError>, bool) {
        let started = Instant::now();
        self.liveness.arm(
            WorkerPhase::Claiming,
            self.store.pool().options().get_acquire_timeout(),
        );
        let excluded = self.excluded_ids();
        let admission = self.admission();
        let notes = JobNotes::default();
        let claimed = OnceLock::new();
        let outcome = self
            .store
            .consume_admitted_process_torrent_with(admission, &excluded, |job| {
                let _ = claimed.set(Instant::now());
                self.liveness.arm_job(&job.id, self.config.job_timeout);
                tracing::info!(
                    job_id = %job.id,
                    priority = job.priority,
                    retries = job.retries,
                    "claimed process_torrent job"
                );
                self.handle(job, admission, &notes)
            })
            .await;
        let sleep = match &outcome {
            Ok(outcome) => {
                let unexcluded = self.observe(outcome, &notes);
                unexcluded
                    || matches!(
                        outcome,
                        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)
                    )
            }
            Err(error) => {
                tracing::error!(%error, "error handling process_torrent job");
                self.count("error");
                true
            }
        };
        if let Some(progress) = &self.progress {
            // A job past its deadline settles without running its handler:
            // its duration runs from the poll's start.
            progress.observe(
                outcome.as_ref().ok().and_then(job_outcome),
                claimed.get().copied().unwrap_or(started),
            );
        }
        (outcome, sleep)
    }

    /// Poll until `shutdown` resolves.
    ///
    /// The loop self-chains after a claim. When no admitted job was eligible
    /// or the attempt failed with a database error it sleeps `check_interval`,
    /// like Go's `serverHandler.start`, moved by a uniform draw within
    /// `±check_jitter` (none by default). So it does after an abstention that
    /// it could not exclude, the exclusion list being full. Errors never end
    /// the loop.
    ///
    /// A job in flight when `shutdown` resolves gets `shutdown_grace` to
    /// settle. After that it is dropped, which rolls back its claim
    /// transaction: the row keeps its status, retries, and error, so it is
    /// claimed again later. This is what Go does when its queue context is
    /// cancelled on stop; side effects already committed by the writer stay,
    /// and the next run of the job redoes them.
    ///
    /// With [`Self::with_timed_blocking_flush`], a flush falls due a period
    /// after the loop starts and after each timed flush, and runs between jobs
    /// or while idle: never beside a job, so it cannot wait on a `block` that
    /// job holds, and never cut short by `shutdown`, only by the flush timeout.
    /// One in flight at shutdown completes or times out, then this returns
    /// without claiming another job.
    ///
    /// The idle sleep arms the liveness check `idle` until its poll, and
    /// again after each flush it runs, which arms `flushing`.
    pub async fn run_until<S>(&self, shutdown: S)
    where
        S: Future<Output = ()>,
    {
        tokio::pin!(shutdown);
        let mut flush_at = self
            .timed_flush
            .as_ref()
            .map(|timed| tokio::time::Instant::now() + timed.every);
        let mut rng = fastrand::Rng::new();
        loop {
            if (&mut shutdown).now_or_never().is_some() {
                return;
            }
            // A shutdown during the flush claims nothing more.
            if self.flush_if_due(&mut flush_at).await && (&mut shutdown).now_or_never().is_some() {
                return;
            }
            let run = self.poll();
            tokio::pin!(run);
            let (_, sleep) = tokio::select! {
                biased;
                polled = &mut run => polled,
                () = &mut shutdown => return self.drain(run).await,
            };
            if sleep {
                // A timed flush due while idle runs without moving the poll.
                let poll_at = tokio::time::Instant::now()
                    + jittered(
                        self.config.check_interval,
                        self.config.check_jitter,
                        &mut rng,
                    );
                self.liveness.arm_until(WorkerPhase::Idle, Some(poll_at));
                loop {
                    tokio::select! {
                        biased;
                        () = &mut shutdown => return,
                        () = tokio::time::sleep_until(poll_at) => break,
                        () = sleep_until_some(flush_at) => {
                            self.flush_if_due(&mut flush_at).await;
                            // Back to the sleep, whose end the flush may have
                            // passed.
                            self.liveness.arm_until(
                                WorkerPhase::Idle,
                                Some(poll_at.max(tokio::time::Instant::now())),
                            );
                        }
                    }
                }
            } else {
                tokio::task::yield_now().await;
            }
        }
    }

    /// [`Self::run_until`] `shutdown`, then flush `finalizer`, the blocking
    /// manager, once within the flush timeout: Go flushes it when the
    /// application stops. A timed flush never outlives the loop, so this one
    /// never overlaps it in the worker and finds only what is still buffered.
    ///
    /// A flush that commits or finds nothing pending logs one info line
    /// saying which; a failed one logs nothing and returns the error the
    /// binary exits with. So every graceful shutdown leaves exactly one of the
    /// three, and a worker that leaves none was killed.
    ///
    /// # Errors
    ///
    /// The flush failed or timed out; the manager keeps its buffer.
    pub async fn run_then_flush<S>(
        &self,
        shutdown: S,
        finalizer: &dyn BlockingFinalizer,
    ) -> Result<BlockingFinalizeOutcome, ShutdownFlushError>
    where
        S: Future<Output = ()>,
    {
        self.run_until(shutdown).await;
        let outcome = self
            .finalize_within_timeout(finalizer)
            .await
            .map_err(ShutdownFlushError)?;
        match outcome {
            BlockingFinalizeOutcome::NothingPending => {
                tracing::info!("no buffered whole-torrent blocks to flush on shutdown");
            }
            BlockingFinalizeOutcome::Flushed { unique_hash_count } => {
                tracing::info!(
                    unique_hash_count,
                    "flushed buffered whole-torrent blocks on shutdown"
                );
            }
        }
        Ok(outcome)
    }

    /// Finalize `finalizer`, abandoning it after the flush timeout.
    ///
    /// Abandoning is safe: the manager changes its buffer and filter only
    /// after the store's `COMMIT` returns. The dropped transaction queues a
    /// `ROLLBACK`, and its connection rejoins the pool only once the server has
    /// ended the abandoned statement (within `lock_timeout` or
    /// `statement_timeout`) and rolled back, which also releases the filter's
    /// advisory lock. Against a server that never answers, the connection
    /// stays out of the pool, and the lock stays held, until the socket fails
    /// or the process exits. If the timeout lands after a `COMMIT` the server
    /// completes, the next flush adds the same hashes again, which the filter
    /// absorbs.
    ///
    /// Arms the liveness check `flushing` for the flush timeout.
    async fn finalize_within_timeout(
        &self,
        finalizer: &dyn BlockingFinalizer,
    ) -> Result<BlockingFinalizeOutcome, FlushError> {
        let limit = self.config.flush_timeout;
        self.liveness.arm(WorkerPhase::Flushing, limit);
        tokio::time::timeout(limit, finalizer.finalize())
            .await
            .map_err(|_| FlushError::TimedOut(limit))?
            .map_err(FlushError::from)
    }

    /// Let the in-flight `run` settle within `shutdown_grace`, else drop it.
    async fn drain<F>(&self, run: Pin<&mut F>)
    where
        F: Future,
    {
        // `run_once` has already logged and counted a database error.
        if tokio::time::timeout(self.config.shutdown_grace, run)
            .await
            .is_ok()
        {
            return;
        }
        tracing::warn!(
            shutdown_grace = %go_duration(self.config.shutdown_grace),
            "abandoning the in-flight process_torrent job at shutdown; its claim rolls back and the row stays queued"
        );
    }

    /// Run `job`; on a refusal, record its reason in `notes`.
    ///
    /// As the queue's only consumer, every error text it stores has its
    /// `api_key` query values redacted ([`redact_api_key`]). A panic's text
    /// is redacted under every admission: the panic is caught here, with the
    /// queue's own text, rather than by the queue, which stores what it
    /// catches as it is, and Go has no such text to keep.
    async fn handle(
        &self,
        job: DequeuedJob,
        admission: ProcessTorrentAdmission,
        notes: &JobNotes,
    ) -> JobVerdict {
        let processed = AssertUnwindSafe(self.process(&job, admission, notes)).catch_unwind();
        let verdict = match tokio::time::timeout(self.config.job_timeout, processed).await {
            Ok(Ok(Ok(verdict))) => verdict,
            Ok(Ok(Err(Refusal::Abstain(reason, text)))) => {
                let _ = notes.refused.set(reason);
                JobVerdict::Abstain(text)
            }
            Ok(Ok(Err(Refusal::Fail(reason, text)))) => {
                let _ = notes.refused.set(reason);
                JobVerdict::FailNow(text)
            }
            Ok(Ok(Err(Refusal::Split(reason, jobs)))) => {
                let _ = notes.refused.set(reason);
                JobVerdict::Split(jobs)
            }
            Ok(Err(payload)) => JobVerdict::Fail(redact_api_key(&format!(
                "job handler panicked: {}",
                panic_message(&*payload)
            ))),
            Err(_) => JobVerdict::Fail(format!(
                "job exceeded its {} timeout: context deadline exceeded",
                go_duration(self.config.job_timeout)
            )),
        };
        redacted_for(admission, verdict)
    }

    /// The job's verdict, or why and how it is refused.
    async fn process(
        &self,
        job: &DequeuedJob,
        admission: ProcessTorrentAdmission,
        notes: &JobNotes,
    ) -> Result<JobVerdict, Refusal> {
        let sole = matches!(admission, ProcessTorrentAdmission::Sole);
        // serde ignores a key it does not know, where Go may bind it, so the
        // keys are checked first, under every admission. The queue's only
        // consumer claims any payload, so it checks the whole organic
        // admission, keys included, and fails a payload outside it.
        if sole {
            if let Err(error) = check_organic_payload(&job.payload) {
                return Err(Refusal::unsupported_payload(job, &error));
            }
        } else if let Err(error) = check_payload_key_set(&job.payload) {
            tracing::info!(job_id = %job.id, %error, "abstaining from process_torrent payload outside Go's key set");
            return Err(Refusal::Abstain(
                AbstainReason::Payload,
                format!("payload: {error}"),
            ));
        }
        // Go's decoder is more lenient than serde (a `0x` hash prefix, JSON
        // null for a slice, case-insensitive keys), so a payload serde rejects
        // may be one Go processes. Leave it to Go rather than spend a retry.
        let params: ProcessTorrentParams = match serde_json::from_str(&job.payload) {
            Ok(params) => params,
            Err(error) if sole => return Err(Refusal::unsupported_payload(job, &error)),
            Err(error) => {
                tracing::info!(job_id = %job.id, %error, "abstaining from undecodable process_torrent payload");
                return Err(Refusal::Abstain(
                    AbstainReason::Payload,
                    format!("payload: {error}"),
                ));
            }
        };
        let pool = self.store.pool();
        let plan = if self.materializer.is_live() {
            load_live_writer_plan(pool, &self.materializer, &params, admission).await
        } else {
            load_writer_plan(pool, &self.materializer, &params).await
        };
        let plan = match plan {
            Ok(plan) => plan,
            Err(error) if is_transient_plan_error(&error) => return Ok(go_handler_failure(&error)),
            Err(WriterPlanError::Materialize(MaterializeError::ResolverFailed(failure))) => {
                tracing::warn!(
                    job_id = %job.id,
                    info_hash = %failure.info_hash,
                    call = failure.call,
                    error = %failure.error,
                    "abstaining from process_torrent job after a content resolver failure"
                );
                return Err(Refusal::Abstain(
                    AbstainReason::Resolver,
                    format!("content resolver: {failure}"),
                ));
            }
            Err(error) if sole => return sole_plan_failure(job, &params, &error),
            Err(error) => {
                let reason = AbstainReason::of(&error);
                tracing::info!(
                    job_id = %job.id,
                    %error,
                    reason = reason.label(),
                    detail = error.abstain_detail(),
                    "abstaining from unsupported process_torrent job"
                );
                return Err(Refusal::Abstain(reason, error.to_string()));
            }
        };
        let blocking_manager = self.blocking_manager.as_ref();
        let persisted = persist_for_job(pool, &params, job.priority, &plan, blocking_manager);
        match persisted.await {
            Ok(Persisted {
                receipt,
                put_back,
                jobs,
            }) => {
                tracing::debug!(
                    job_id = %job.id,
                    persisted = receipt.persisted,
                    retry = receipt.retry,
                    "process_torrent job persisted"
                );
                if put_back > 0 {
                    let _ = notes.put_back.set(put_back);
                }
                Ok(if jobs.is_empty() {
                    JobVerdict::Complete
                } else {
                    JobVerdict::Split(jobs)
                })
            }
            Err(PersistWriterPlanError::Persist(error)) if sole && error.is_about_the_data() => {
                let reason = AbstainReason::Unsupported;
                let error = error.to_string();
                Err(split_or_fail(
                    job,
                    &params,
                    one_by_one(&params),
                    reason,
                    "",
                    &error,
                ))
            }
            Err(error) => Ok(self.persist_failure(&job.id, &error)),
        }
    }

    /// Go's handler failure for a persist error. A blocking failure's cause,
    /// which that text leaves out, is logged and counted first.
    fn persist_failure(&self, job_id: &str, error: &PersistWriterPlanError) -> JobVerdict {
        if let PersistWriterPlanError::Persist(source) = error {
            if let Some(failure) = BlockingFailure::of(source) {
                let op = self.count_blocking_failure(&failure);
                tracing::error!(
                    job_id = %job_id,
                    op,
                    sqlstate = failure.sqlstate.as_deref(),
                    error = %failure.error,
                    "blocking whole-torrent deletes failed"
                );
            }
        }
        go_handler_failure(error)
    }

    /// Count `failure` by step and SQLSTATE class; returns its `op` label.
    fn count_blocking_failure(&self, failure: &BlockingFailure) -> &'static str {
        let op = failure.op.map_or(OTHER_LABEL, BlockingStoreOp::label);
        if let Some(blocking_failures) = &self.blocking_failures {
            blocking_failures
                .with_label_values(&[op, sqlstate_class(failure.sqlstate.as_deref())])
                .inc();
        }
        op
    }

    /// Flush the blocking manager's buffer within the flush timeout if the
    /// timed flush is due, then schedule the next one a period after it ends;
    /// whether it was due. An empty buffer is not flushed. A failure or
    /// timeout keeps the buffer, as a failed `block` does, for the next flush,
    /// and is logged and counted like a job's.
    async fn flush_if_due(&self, flush_at: &mut Option<tokio::time::Instant>) -> bool {
        let (Some(timed), Some(at)) = (&self.timed_flush, *flush_at) else {
            return false;
        };
        if tokio::time::Instant::now() < at {
            return false;
        }
        match self.finalize_within_timeout(&*timed.finalizer).await {
            Ok(BlockingFinalizeOutcome::NothingPending) => {}
            Ok(BlockingFinalizeOutcome::Flushed { unique_hash_count }) => {
                tracing::info!(
                    unique_hash_count,
                    "flushed buffered whole-torrent blocks on the flush interval"
                );
            }
            Err(error) => {
                let failure = error.failure();
                let op = self.count_blocking_failure(&failure);
                tracing::error!(
                    op,
                    sqlstate = failure.sqlstate.as_deref(),
                    error = %failure.error,
                    "blocking whole-torrent deletes failed on the flush interval"
                );
            }
        }
        *flush_at = Some(tokio::time::Instant::now() + timed.every);
        true
    }

    /// The ids this worker's next claim skips. Beside Go an exclusion expires
    /// after the cool-off, so Go can claim the row meanwhile. The queue's only
    /// consumer abstains only on a 401, which latches for the process, so its
    /// exclusions never expire.
    fn excluded_ids(&self) -> Vec<String> {
        let mut excluded = self.excluded.lock().expect("exclusion list lock");
        if !self.is_sole() {
            let now = Instant::now();
            while excluded
                .front()
                .is_some_and(|(_, at)| now.duration_since(*at) >= self.config.abstain_cooloff)
            {
                excluded.pop_front();
            }
        }
        excluded.iter().map(|(id, _)| id.clone()).collect()
    }

    /// Exclude the abstained `job` from this worker's claims, and whether it
    /// was. A full list forgets no entry: a forgotten row is the first one the
    /// next claim would take, so the claims would cycle over the backlog
    /// without end. It leaves the job unexcluded instead, and warns the first
    /// time it is full.
    fn exclude(&self, job: &DequeuedJob) -> bool {
        let mut excluded = self.excluded.lock().expect("exclusion list lock");
        let recorded = excluded.len() < self.config.max_excluded;
        if recorded {
            excluded.push_back((job.id.clone(), Instant::now()));
        }
        if excluded.len() >= self.config.max_excluded
            && !self.excluded_full.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(
                max_excluded = self.config.max_excluded,
                "process_torrent exclusion list is full; each further abstention is followed by a check interval's sleep"
            );
        }
        recorded
    }

    fn is_sole(&self) -> bool {
        matches!(self.admission(), ProcessTorrentAdmission::Sole)
    }

    /// Count and log `outcome`, and exclude an abstained job. `true` when the
    /// abstained job could not be excluded.
    fn observe(&self, outcome: &AdmittedConsumeOutcome, notes: &JobNotes) -> bool {
        let refused = notes.refused.get().copied();
        let label = match outcome {
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => return false,
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job }) => {
                self.observe_processed(job, notes);
                "processed"
            }
            // What is left of a job that was processed goes into others.
            AdmittedConsumeOutcome::Split { job, .. } if refused.is_none() => {
                self.observe_processed(job, notes);
                "processed"
            }
            AdmittedConsumeOutcome::Split { job, children } => {
                tracing::info!(
                    job_id = %job.id,
                    retries = job.retries,
                    jobs = children,
                    "process_torrent job split"
                );
                // Only a refusal as the queue's only consumer splits a job.
                if let (Some(reason), Some(sole)) = (refused, &self.sole) {
                    sole.split.with_label_values(&[reason.label()]).inc();
                }
                "processed"
            }
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { job, delay }) => {
                tracing::warn!(job_id = %job.id, retries = job.retries, ?delay, "process_torrent job failed; retry scheduled");
                "retry"
            }
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { job, error }) => {
                tracing::error!(job_id = %job.id, retries = job.retries, %error, "process_torrent job failed");
                // Only a refusal as the queue's only consumer settles failed
                // with a reason.
                if let (Some(reason), Some(sole)) = (refused, &self.sole) {
                    sole.failed
                        .with_label_values(&[reason.sole_class(), reason.label()])
                        .inc();
                }
                "failed"
            }
            AdmittedConsumeOutcome::Abstained { job, .. } => {
                let excluded = self.exclude(job);
                // Only the handler abstains, and it always records why.
                let reason = refused.unwrap_or(AbstainReason::Unsupported);
                self.count_reason("abstained", reason.label());
                return !excluded;
            }
        };
        self.count(label);
        false
    }

    /// Count and log what a processed job has left for another one. A torrent that
    /// is written all the time, and so never settles, shows here.
    fn observe_processed(&self, job: &DequeuedJob, notes: &JobNotes) {
        tracing::info!(job_id = %job.id, retries = job.retries, "process_torrent job processed");
        let Some(torrents) = notes.put_back.get().copied() else {
            return;
        };
        tracing::info!(
            job_id = %job.id,
            torrents,
            "torrents changed while their process_torrent job was running; a new job classifies them again"
        );
        if let Some(put_back) = &self.put_back {
            put_back.inc_by(u64::try_from(torrents).unwrap_or(u64::MAX));
        }
    }

    fn count(&self, outcome: &str) {
        self.count_reason(outcome, "");
    }

    fn count_reason(&self, outcome: &str, reason: &str) {
        if let Some(metrics) = &self.metrics {
            metrics.with_label_values(&[outcome, reason]).inc();
        }
    }
}

/// Register the worker's outcome counter in `registry`.
pub fn register_worker_metrics(
    registry: &prometheus::Registry,
) -> Result<IntCounterVec, prometheus::Error> {
    let counter = IntCounterVec::new(
        prometheus::Opts::new(
            "bitmagnet_process_torrent_worker_jobs_total",
            "process_torrent jobs claimed by the Rust worker, by outcome, and abstained ones by reason (payload, hint, ambiguous, resolver, conflict, unsupported); `error` counts attempts that failed with a database error",
        ),
        &["outcome", "reason"],
    )?;
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

/// Register the counter of torrents that changed while their job was running,
/// and so were put back into the queue. A torrent counts each time.
pub fn register_put_back_metric(
    registry: &prometheus::Registry,
) -> Result<IntCounter, prometheus::Error> {
    let counter = IntCounter::new(
        "bitmagnet_process_torrent_worker_put_back_torrents_total",
        "torrents that were written while a process_torrent job of the Rust worker was classifying them, and that a new job classifies again",
    )?;
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

/// The counters of what the worker, as the queue's only consumer, does with
/// what it cannot process: see [`register_sole_metrics`].
#[derive(Clone)]
pub struct SoleMetrics {
    failed: IntCounterVec,
    split: IntCounterVec,
}

/// Register the counters of what the worker does as the queue's only
/// consumer with what it cannot process, with every label set at zero:
///
/// - `bitmagnet_process_torrent_worker_sole_split_jobs_total{reason}`: jobs
///   replaced by others and settled processed. Reason `hint` or `ambiguous`:
///   one job for the torrents that the worker cannot reproduce, which fails, and
///   one for the others (the reason is that of the first such torrent).
///   `conflict` or `unsupported`: one job for each torrent.
/// - `bitmagnet_process_torrent_worker_sole_failed_jobs_total{class,reason}`:
///   jobs settled failed at once. Class `unsupported`, reason `payload`: the
///   payload is outside what the worker serves. Class `deterministic`,
///   reason `hint` or `ambiguous` (no torrent of the job can be reproduced; the
///   first one's reason), `conflict` or `unsupported` (a single-torrent job
///   refused whole): a retry would meet the same refusal.
///
/// A split job is also counted `outcome="processed"`, and a job failed at
/// once `outcome="failed"`, by [`register_worker_metrics`]'s counter.
pub fn register_sole_metrics(
    registry: &prometheus::Registry,
) -> Result<SoleMetrics, prometheus::Error> {
    let failed = IntCounterVec::new(
        prometheus::Opts::new(
            "bitmagnet_process_torrent_worker_sole_failed_jobs_total",
            "process_torrent jobs the Rust worker, as the queue's only consumer, settled failed at once rather than leave to Go, by class (unsupported = payload outside what it serves, deterministic = a refusal a retry would meet again) and reason (payload, hint, ambiguous, conflict, unsupported)",
        ),
        &["class", "reason"],
    )?;
    for reason in [
        AbstainReason::Payload,
        AbstainReason::Hint,
        AbstainReason::Ambiguous,
        AbstainReason::Conflict,
        AbstainReason::Unsupported,
    ] {
        failed.with_label_values(&[reason.sole_class(), reason.label()]);
    }
    let split = IntCounterVec::new(
        prometheus::Opts::new(
            "bitmagnet_process_torrent_worker_sole_split_jobs_total",
            "process_torrent jobs the Rust worker, as the queue's only consumer, replaced with others and settled processed: one for the torrents it cannot reproduce and one for the rest (hint, ambiguous), or one for each torrent (conflict, unsupported)",
        ),
        &["reason"],
    )?;
    for reason in [
        AbstainReason::Hint,
        AbstainReason::Ambiguous,
        AbstainReason::Conflict,
        AbstainReason::Unsupported,
    ] {
        split.with_label_values(&[reason.label()]);
    }
    for counter in [&failed, &split] {
        registry.register(Box::new(counter.clone()))?;
    }
    Ok(SoleMetrics { failed, split })
}

/// The job-duration `outcome` of an abstained job, whose claim rolls back.
const ABSTAINED: &str = "abstained";
/// Every job-duration `outcome`: the three settles, then an abstention.
const JOB_OUTCOMES: [&str; 4] = ["processed", "retry", "failed", ABSTAINED];

/// The job-duration `outcome` of a poll that claimed a job.
fn job_outcome(outcome: &AdmittedConsumeOutcome) -> Option<&'static str> {
    let [processed, retry, failed, abstained] = JOB_OUTCOMES;
    match outcome {
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => None,
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. })
        | AdmittedConsumeOutcome::Split { .. } => Some(processed),
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { .. }) => Some(retry),
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { .. }) => Some(failed),
        AdmittedConsumeOutcome::Abstained { .. } => Some(abstained),
    }
}

/// Register the worker's progress metrics in `registry`, the histogram with
/// every `outcome` at zero, so all are scraped before the first job:
///
/// - `bitmagnet_process_torrent_worker_last_poll_timestamp_seconds`: when the
///   last poll completed, whatever it found;
/// - `bitmagnet_process_torrent_worker_last_settled_job_timestamp_seconds`:
///   when a job was last settled as processed, retry or failed;
/// - `bitmagnet_process_torrent_worker_job_duration_seconds{outcome}`: each
///   claimed job's time from its claim to its settle, or to its abstention's
///   rollback ([`JOB_DURATION_BUCKETS`]).
///
/// Both gauges are Unix seconds, and 0 until their first event. A job
/// dropped at shutdown, or whose settle fails with a database error, rolls
/// back unobserved: it is claimed and observed again later.
pub fn register_progress_metrics(
    registry: &prometheus::Registry,
) -> Result<ProgressMetrics, prometheus::Error> {
    let last_poll = Gauge::new(
        "bitmagnet_process_torrent_worker_last_poll_timestamp_seconds",
        "Unix time the Rust process_torrent worker's last poll completed, whatever its outcome: a settled or abstained job, nothing to claim, or a database error; 0 before the first",
    )?;
    let last_settled = Gauge::new(
        "bitmagnet_process_torrent_worker_last_settled_job_timestamp_seconds",
        "Unix time the Rust process_torrent worker last settled a job as processed, retry or failed; 0 before the first",
    )?;
    let job_duration = HistogramVec::new(
        prometheus::HistogramOpts::new(
            "bitmagnet_process_torrent_worker_job_duration_seconds",
            "Seconds from a process_torrent job's claim by the Rust worker to its settle (processed, retry, failed) or its abstention's rollback (abstained); a job past its deadline, which never runs, from the poll's start",
        )
        .buckets(JOB_DURATION_BUCKETS.to_vec()),
        &["outcome"],
    )?;
    for outcome in JOB_OUTCOMES {
        job_duration.with_label_values(&[outcome]);
    }
    registry.register(Box::new(last_poll.clone()))?;
    registry.register(Box::new(last_settled.clone()))?;
    registry.register(Box::new(job_duration.clone()))?;
    Ok(ProgressMetrics {
        last_poll,
        last_settled,
        job_duration,
    })
}

/// The `op` and `sqlstate_class` label of a failure that names neither.
const OTHER_LABEL: &str = "other";
/// The `sqlstate_class` of a missing grant (insufficient_privilege), kept
/// apart from the rest of class `42`, which is schema drift (`42P01`,
/// `42703`, ...).
const INSUFFICIENT_PRIVILEGE: &str = "42501";
/// The SQLSTATE classes the blocking-failure counter names: connection,
/// transaction rollback, access rule, resources, and operator intervention.
/// Any other class is `other`.
const SQLSTATE_CLASSES: [&str; 5] = ["08", "40", "42", "53", "57"];
/// The `sqlstate_class` of a failure without a SQLSTATE.
const NO_SQLSTATE_LABEL: &str = "none";

fn sqlstate_class(sqlstate: Option<&str>) -> &'static str {
    match sqlstate {
        None => NO_SQLSTATE_LABEL,
        Some(INSUFFICIENT_PRIVILEGE) => INSUFFICIENT_PRIVILEGE,
        Some(sqlstate) => SQLSTATE_CLASSES
            .into_iter()
            .find(|class| sqlstate.starts_with(class))
            .unwrap_or(OTHER_LABEL),
    }
}

/// Register the worker's whole-torrent blocking-failure counter in
/// `registry`, with every label pair at zero, so it is scraped before the
/// first failure.
pub fn register_blocking_failure_metrics(
    registry: &prometheus::Registry,
) -> Result<IntCounterVec, prometheus::Error> {
    let counter = IntCounterVec::new(
        prometheus::Opts::new(
            "bitmagnet_process_torrent_worker_blocking_failures_total",
            "Whole-torrent blocking failures per failed process_torrent attempt, each failing it with `blocking whole-torrent deletes failed`, and per failed timed flush, by failed step (transaction, delete_torrents, bloom_filter, other) and SQLSTATE class (08, 40, 42501 = missing grant, 42 = rest of class 42, 53, 57, other, none)",
        ),
        &["op", "sqlstate_class"],
    )?;
    for op in BlockingStoreOp::ALL
        .map(BlockingStoreOp::label)
        .into_iter()
        .chain([OTHER_LABEL])
    {
        for class in [INSUFFICIENT_PRIVILEGE]
            .into_iter()
            .chain(SQLSTATE_CLASSES)
            .chain([OTHER_LABEL, NO_SQLSTATE_LABEL])
        {
            counter.with_label_values(&[op, class]);
        }
    }
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

/// `interval` moved by a uniform draw from `[-jitter, +jitter]`, so the mean
/// stays `interval`. A jitter above the interval is capped at it, so the
/// result is never negative.
fn jittered(interval: Duration, jitter: Duration, rng: &mut fastrand::Rng) -> Duration {
    let jitter = jitter.min(interval);
    if jitter.is_zero() {
        return interval;
    }
    let nanos = u64::try_from(jitter.as_nanos()).unwrap_or(u64::MAX);
    interval + Duration::from_nanos(rng.u64(0..=nanos.saturating_mul(2))) - jitter
}

/// Sleep until `at`, or forever without one.
async fn sleep_until_some(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

fn go_handler_failure(error: &dyn std::fmt::Display) -> JobVerdict {
    JobVerdict::Fail(format!("{GO_HANDLER_ERROR_PREFIX}{error}"))
}

/// How the queue's only consumer settles a plan error other than a database
/// error or a resolver abstention, all of which occur before any mutation.
///
/// A cancelled composition, or a classify pool that could not start, says
/// nothing about the job: it takes Go's retry path. A payload the composition
/// refuses is unsupported. Every other error is a limit or invariant the
/// loader or composer would meet again on the same rows, so a retry cannot
/// help. Then nothing is written, and the job is split:
///
/// - If the error names the torrents that cannot be reproduced, into one job for
///   these and one for the others. So they fail once, and the others have nothing
///   to do with it.
/// - Otherwise into one job per torrent (`params`' distinct hashes), since the cause
///   may be one torrent or the torrents together.
///
/// A job that this leaves whole fails now.
fn sole_plan_failure(
    job: &DequeuedJob,
    params: &ProcessTorrentParams,
    error: &WriterPlanError,
) -> Result<JobVerdict, Refusal> {
    if matches!(
        error,
        WriterPlanError::CompositionCancelled
            | WriterPlanError::Materialize(MaterializeError::ClassifyPool(_))
    ) {
        tracing::warn!(job_id = %job.id, %error, "process_torrent composition did not run");
        return Ok(go_handler_failure(error));
    }
    let reason = AbstainReason::of(error);
    if reason == AbstainReason::Payload {
        return Err(Refusal::unsupported_payload(job, error));
    }
    let detail = error.abstain_detail();
    let (groups, error) = match error {
        WriterPlanError::TorrentsRefused(refused) => {
            let is_refused = |id: &ProtocolId| refused.iter().any(|(refused, _)| refused == id);
            let (unsupported, others) = params.info_hashes.iter().copied().partition(is_refused);
            (vec![unsupported, others], refusal_lines(refused))
        }
        _ => (one_by_one(params), error.to_string()),
    };
    Err(split_or_fail(job, params, groups, reason, detail, &error))
}

/// Each torrent of the job alone, for an error that doesn't say which one it is about.
fn one_by_one(params: &ProcessTorrentParams) -> Vec<Vec<ProtocolId>> {
    let mut seen = BTreeSet::new();
    let distinct = params.info_hashes.iter().filter(|id| seen.insert(**id));
    distinct.map(|id| vec![*id]).collect()
}

/// Replaces the job by one for each of these groups. If there is only one, it fails now.
fn split_or_fail(
    job: &DequeuedJob,
    params: &ProcessTorrentParams,
    groups: Vec<Vec<ProtocolId>>,
    reason: AbstainReason,
    detail: &str,
    error: &str,
) -> Refusal {
    match split_jobs(params, job.priority, groups) {
        Ok(jobs) if jobs.len() > 1 => {
            tracing::warn!(
                job_id = %job.id,
                %error,
                reason = reason.label(),
                detail,
                jobs = jobs.len(),
                "splitting unsupported process_torrent job"
            );
            return Refusal::Split(reason, jobs);
        }
        Ok(_) => {}
        Err(split_error) => {
            tracing::warn!(job_id = %job.id, error = %split_error, "cannot split process_torrent job");
        }
    }
    tracing::warn!(
        job_id = %job.id,
        %error,
        reason = reason.label(),
        detail,
        "failing unsupported process_torrent job"
    );
    Refusal::Fail(
        reason,
        format!("{GO_HANDLER_ERROR_PREFIX}unsupported process_torrent job: {error}"),
    )
}

/// One line for each of these torrents: the reason's name, then the refusal, with the
/// hint's column if it is about one.
fn refusal_lines(refused: &[(ProtocolId, WriterPlanError)]) -> String {
    let lines = refused.iter().map(|(_, refusal)| {
        let reason = AbstainReason::of(refusal).label();
        match refusal.abstain_detail() {
            "" => format!("{reason}: {refusal}"),
            detail => format!("{reason}: {refusal} ({detail})"),
        }
    });
    lines.collect::<Vec<_>>().join("\n")
}

/// `text` with the value of each `api_key` query parameter replaced by
/// `REDACTED`, as Go's `tmdb.redactAPIKey` does: its pattern
/// `([?&]api_key=)[^&#"\s]*` replaced by `${1}REDACTED`. The Rust client
/// never renders a request URL, so this is a backstop.
pub(crate) fn redact_api_key(text: &str) -> String {
    const KEY: &str = "api_key=";
    let mut redacted = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(KEY) {
        let value = at + KEY.len();
        let after_key = &rest[value..];
        if !(rest[..at].ends_with('?') || rest[..at].ends_with('&')) {
            redacted.push_str(&rest[..value]);
            rest = after_key;
            continue;
        }
        let end = after_key
            .find(|c: char| matches!(c, '&' | '#' | '"') || c.is_ascii_whitespace())
            .unwrap_or(after_key.len());
        redacted.push_str(&rest[..value]);
        redacted.push_str("REDACTED");
        rest = &after_key[end..];
    }
    redacted.push_str(rest);
    redacted
}

/// A panic payload's text, as the queue renders it.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

/// `verdict` with the error it stores redacted ([`redact_api_key`]) for the
/// queue's only consumer; unchanged under any other admission.
fn redacted_for(admission: ProcessTorrentAdmission, verdict: JobVerdict) -> JobVerdict {
    match (admission, verdict) {
        (ProcessTorrentAdmission::Sole, JobVerdict::Fail(error)) => {
            JobVerdict::Fail(redact_api_key(&error))
        }
        (ProcessTorrentAdmission::Sole, JobVerdict::FailNow(error)) => {
            JobVerdict::FailNow(redact_api_key(&error))
        }
        (_, verdict) => verdict,
    }
}

/// Only database transport/query failures are retried as Go would retry them.
/// Every other loader or composer error is a Rust capability or invariant
/// limit, and occurs before any mutation, so the job is abstained.
fn is_transient_plan_error(error: &WriterPlanError) -> bool {
    matches!(
        error,
        WriterPlanError::Load(
            WriterLoadError::Database(_) | WriterLoadError::Load(LoadError::Database(_))
        )
    )
}

/// Render a duration like Go's `time.Duration.String`.
fn go_duration(duration: Duration) -> String {
    let nanos = duration.as_nanos();
    if nanos == 0 {
        return "0s".to_owned();
    }
    if nanos < 1_000_000_000 {
        let (unit, suffix) = match nanos {
            0..=999 => (1, "ns"),
            1_000..=999_999 => (1_000, "\u{b5}s"),
            _ => (1_000_000, "ms"),
        };
        return format!("{}{suffix}", go_fraction(nanos, unit));
    }
    let total = duration.as_secs();
    let (hours, minutes) = (total / 3_600, (total % 3_600) / 60);
    let seconds = go_fraction(nanos % 60_000_000_000, 1_000_000_000);
    if hours > 0 {
        format!("{hours}h{minutes}m{seconds}s")
    } else if minutes > 0 {
        format!("{minutes}m{seconds}s")
    } else {
        format!("{seconds}s")
    }
}

/// `value / unit` with Go's trailing-zero-free decimal fraction.
fn go_fraction(value: u128, unit: u128) -> String {
    let (whole, remainder) = (value / unit, value % unit);
    if remainder == 0 {
        return whole.to_string();
    }
    let width = unit.ilog10() as usize;
    let fraction = format!("{remainder:0width$}");
    format!("{whole}.{}", fraction.trim_end_matches('0'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_duration_matches_time_duration_string() {
        for (duration, expected) in [
            (Duration::from_secs(600), "10m0s"),
            (Duration::from_secs(30), "30s"),
            (Duration::from_secs(90), "1m30s"),
            (Duration::from_secs(3_600), "1h0m0s"),
            (Duration::from_secs(3_725), "1h2m5s"),
            (Duration::from_millis(1_500), "1.5s"),
            (Duration::from_millis(250), "250ms"),
            (Duration::from_micros(1_500), "1.5ms"),
            (Duration::from_nanos(1_500), "1.5\u{b5}s"),
            (Duration::from_nanos(1), "1ns"),
            (Duration::from_nanos(61_000_000_001), "1m1.000000001s"),
            (Duration::ZERO, "0s"),
        ] {
            assert_eq!(go_duration(duration), expected, "{duration:?}");
        }
    }

    #[test]
    fn only_database_load_errors_are_transient() {
        assert!(is_transient_plan_error(&WriterPlanError::Load(
            WriterLoadError::Database(sqlx::Error::PoolTimedOut)
        )));
        assert!(is_transient_plan_error(&WriterPlanError::Load(
            WriterLoadError::Load(LoadError::Database(sqlx::Error::PoolTimedOut))
        )));
        assert!(!is_transient_plan_error(
            &WriterPlanError::ClassifierWorkflowUnsupported
        ));
        assert!(!is_transient_plan_error(&WriterPlanError::Load(
            WriterLoadError::RequestTooLarge {
                actual: 101,
                limit: 100
            }
        )));
        assert!(!is_transient_plan_error(
            &WriterPlanError::AttachHintUnsupported {
                info_hash: "aa".repeat(20),
                detail: "languages",
            }
        ));
    }

    #[test]
    fn abstentions_are_labelled_by_their_cause() {
        let hash = "aa".repeat(20);
        for (error, reason) in [
            (
                WriterPlanError::ClassifierWorkflowUnsupported,
                AbstainReason::Payload,
            ),
            (
                WriterPlanError::AttachFlagsNotExplicitlyDisabled,
                AbstainReason::Payload,
            ),
            (
                WriterPlanError::AttachFlagsNotExplicitlyUniform,
                AbstainReason::Payload,
            ),
            (
                WriterPlanError::OrganicWorkflowUnsupported,
                AbstainReason::Payload,
            ),
            (
                WriterPlanError::OrganicFlagsUnsupported,
                AbstainReason::Payload,
            ),
            (
                WriterPlanError::Materialize(MaterializeError::UnsupportedFlag {
                    name: "tmdb_enabled".to_owned(),
                    value: serde_json::Value::from(1),
                }),
                AbstainReason::Payload,
            ),
            (
                WriterPlanError::AttachHintUnsupported {
                    info_hash: hash.clone(),
                    detail: "episodes",
                },
                AbstainReason::Hint,
            ),
            (
                WriterPlanError::AmbiguousContentReuse {
                    info_hash: hash.clone(),
                },
                AbstainReason::Ambiguous,
            ),
            (
                WriterPlanError::AmbiguousPreservedContentType {
                    info_hash: hash.clone(),
                },
                AbstainReason::Ambiguous,
            ),
            (
                WriterPlanError::Materialize(MaterializeError::ResolverFailed(
                    crate::ResolverFailure {
                        info_hash: hash.clone(),
                        call: "tmdb_search_movie",
                        error: "operation timed out".to_owned(),
                    },
                )),
                AbstainReason::Resolver,
            ),
            (
                WriterPlanError::Load(WriterLoadError::ConflictingReusableContent {
                    key: "movie:tmdb:42".to_owned(),
                }),
                AbstainReason::Conflict,
            ),
            (
                WriterPlanError::Load(WriterLoadError::RequestTooLarge {
                    actual: 101,
                    limit: 100,
                }),
                AbstainReason::Unsupported,
            ),
            (
                WriterPlanError::ReusableContentNotFullyHydrated { info_hash: hash },
                AbstainReason::Unsupported,
            ),
        ] {
            assert_eq!(AbstainReason::of(&error), reason, "{error}");
        }
        assert_eq!(
            [
                AbstainReason::Payload,
                AbstainReason::Hint,
                AbstainReason::Ambiguous,
                AbstainReason::Resolver,
                AbstainReason::Conflict,
                AbstainReason::Unsupported,
            ]
            .map(AbstainReason::label),
            [
                "payload",
                "hint",
                "ambiguous",
                "resolver",
                "conflict",
                "unsupported"
            ]
        );
    }

    struct UnusedBlocker;

    impl BlockingManager for UnusedBlocker {
        fn block<'a>(
            &'a self,
            _targets: &'a [crate::DeleteTarget],
        ) -> futures::future::BoxFuture<'a, Result<(), crate::BoxError>> {
            panic!("no job here reaches the writer")
        }
    }

    /// Every admission checks the keys before serde and before the database: no
    /// server listens on the pool's address, so a job that reached the
    /// database would fail as Go's handler does, not abstain.
    #[tokio::test]
    async fn a_payload_outside_gos_key_set_abstains_before_any_database_access() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(200))
            .connect_lazy("postgres://postgres@127.0.0.1:1/unreachable")
            .expect("lazy pool");
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool),
            Materializer::from_core().expect("compile embedded classifier"),
            Arc::new(UnusedBlocker),
            ProcessTorrentWorkerConfig::default(),
        );
        let job = |payload: String| DequeuedJob {
            id: "job".to_owned(),
            fingerprint: String::new(),
            queue: bitmagnet_queue::PROCESS_TORRENT.to_owned(),
            original_status: bitmagnet_queue::QueueJobStatus::Pending,
            payload,
            retries: 0,
            max_retries: 2,
            priority: 0,
        };
        let hash = "a1".repeat(20);
        let off = r#"{"apis_enabled":false,"local_search_enabled":false,"tmdb_enabled":false}"#;
        let explicit = format!(r#""ClassifierWorkflow":"default","ClassifierFlags":{off}"#);
        let refused = [
            (
                format!(r#"{{{explicit},"InfoHashes":["{hash}"],"classifierworkflow":"custom"}}"#),
                r#"payload: unexpected key "classifierworkflow""#,
            ),
            (
                format!(r#"{{"InfoHashes":["{hash}"],"Extra":true}}"#),
                r#"payload: unexpected key "Extra""#,
            ),
            // serde refuses this one too; the key is what is reported.
            (
                format!(r#"{{"InfoHashes":"{hash}","Extra":true}}"#),
                r#"payload: unexpected key "Extra""#,
            ),
            (
                format!(
                    r#"{{"ClassifierWorkflow":"default","ClassifierFlags":{},"InfoHashes":["{hash}"]}}"#,
                    off.replace('}', r#","delete_xxx":false}"#)
                ),
                r#"payload: classifier flag "delete_xxx" is not an attach flag"#,
            ),
            (
                format!(r#"{{"ClassifierFlags":null,"InfoHashes":["{hash}"]}}"#),
                "payload: ClassifierFlags is not an object",
            ),
        ];
        for admission in [
            ProcessTorrentAdmission::FlagsOff,
            ProcessTorrentAdmission::FlagsOffOrOn,
            ProcessTorrentAdmission::Organic { max_priority: 0 },
            ProcessTorrentAdmission::Sole,
        ] {
            for (payload, text) in &refused {
                match (
                    worker
                        .process(&job(payload.clone()), admission, &JobNotes::default())
                        .await,
                    admission,
                ) {
                    (
                        Err(Refusal::Fail(AbstainReason::Payload, failed)),
                        ProcessTorrentAdmission::Sole,
                    ) => {
                        // The queue's only consumer fails it, with the same
                        // cause.
                        let why = text.strip_prefix("payload: ").expect("payload text");
                        assert_eq!(
                            failed,
                            format!(
                                "job failed to process: unsupported process_torrent payload: {why}"
                            ),
                            "{payload}"
                        );
                    }
                    (Err(Refusal::Abstain(AbstainReason::Payload, abstained)), _) => {
                        assert!(
                            !matches!(admission, ProcessTorrentAdmission::Sole),
                            "{payload}"
                        );
                        assert_eq!(abstained, *text, "{admission:?} {payload}");
                    }
                    other => panic!("{admission:?} {payload}: {other:?}"),
                }
            }
            // The control: a payload inside the key set goes on to the database.
            let control = format!(r#"{{{explicit},"InfoHashes":["{hash}"]}}"#);
            assert!(
                matches!(
                    worker.process(&job(control), admission, &JobNotes::default()).await,
                    Ok(JobVerdict::Fail(ref error)) if error.starts_with(GO_HANDLER_ERROR_PREFIX)
                ),
                "{admission:?}"
            );
        }
    }

    /// Go's `TestRedactAPIKey` cases, plus a key the pattern must leave alone
    /// mid-word and a run of values.
    #[test]
    fn the_api_key_redaction_matches_gos_pattern() {
        for (text, redacted) in [
            (
                "https://api.themoviedb.org/3/search/movie?api_key=abc123&query=x",
                "https://api.themoviedb.org/3/search/movie?api_key=REDACTED&query=x",
            ),
            (
                "https://h/3/movie/1?append_to_response=credits&api_key=abc123",
                "https://h/3/movie/1?append_to_response=credits&api_key=REDACTED",
            ),
            (
                "https://h/3/x?api_key=a%26b%22c&query=x",
                "https://h/3/x?api_key=REDACTED&query=x",
            ),
            (
                "https://h/3/x?api_key=&query=x",
                "https://h/3/x?api_key=REDACTED&query=x",
            ),
            (
                "https://h/3/x?api_key=abc123#top",
                "https://h/3/x?api_key=REDACTED#top",
            ),
            (
                r#"Get "http://h/3/x?api_key=abc123&query=x": dial tcp: connection refused, Attempt 2"#,
                r#"Get "http://h/3/x?api_key=REDACTED&query=x": dial tcp: connection refused, Attempt 2"#,
            ),
            (
                "a?api_key=k1 b?api_key=k2",
                "a?api_key=REDACTED b?api_key=REDACTED",
            ),
            (
                "https://h/3/x?my_api_key=k1&api_keys=k2&xapi_key=k3",
                "https://h/3/x?my_api_key=k1&api_keys=k2&xapi_key=k3",
            ),
            ("?api_key=k1\tx", "?api_key=REDACTED\tx"),
            ("&api_key=k1?api_key=k2", "&api_key=REDACTED"),
            ("api_key=k1 ?API_KEY=k2", "api_key=k1 ?API_KEY=k2"),
            ("no key at all", "no key at all"),
        ] {
            assert_eq!(redact_api_key(text), redacted, "{text}");
        }
    }

    /// Only the queue's only consumer redacts, and only the errors it stores.
    #[test]
    fn only_a_sole_worker_redacts_its_stored_errors() {
        let text = "job failed to process: Get \"http://h/3/x?api_key=k1\": timeout";
        let redacted = "job failed to process: Get \"http://h/3/x?api_key=REDACTED\": timeout";
        let sole = ProcessTorrentAdmission::Sole;
        for (admission, verdict, expected) in [
            (
                sole,
                JobVerdict::Fail(text.to_owned()),
                JobVerdict::Fail(redacted.to_owned()),
            ),
            (
                sole,
                JobVerdict::FailNow(text.to_owned()),
                JobVerdict::FailNow(redacted.to_owned()),
            ),
            (
                sole,
                JobVerdict::Abstain(text.to_owned()),
                JobVerdict::Abstain(text.to_owned()),
            ),
            (sole, JobVerdict::Complete, JobVerdict::Complete),
            (
                ProcessTorrentAdmission::Organic { max_priority: 0 },
                JobVerdict::Fail(text.to_owned()),
                JobVerdict::Fail(text.to_owned()),
            ),
            (
                ProcessTorrentAdmission::FlagsOffOrOn,
                JobVerdict::Fail(text.to_owned()),
                JobVerdict::Fail(text.to_owned()),
            ),
            (
                ProcessTorrentAdmission::FlagsOff,
                JobVerdict::Fail(text.to_owned()),
                JobVerdict::Fail(text.to_owned()),
            ),
        ] {
            assert_eq!(redacted_for(admission, verdict), expected, "{admission:?}");
        }
    }

    /// As the queue's only consumer, a plan error that says nothing about the
    /// job takes Go's retry path; a refused payload fails as unsupported, and
    /// every other limit fails a single-torrent job now with its own text and
    /// splits a job for more torrents into one job per torrent.
    #[test]
    fn a_sole_worker_fails_or_splits_a_deterministic_plan_error() {
        let job = DequeuedJob {
            id: "job".to_owned(),
            fingerprint: String::new(),
            queue: bitmagnet_queue::PROCESS_TORRENT.to_owned(),
            original_status: bitmagnet_queue::QueueJobStatus::Pending,
            payload: String::new(),
            retries: 0,
            max_retries: 2,
            priority: 0,
        };
        let hash = "a1".repeat(20);
        let other = "b2".repeat(20);
        let params = |hashes: &[&str]| ProcessTorrentParams {
            classify_mode: 1,
            info_hashes: hashes
                .iter()
                .map(|hash| bitmagnet_queue::ProtocolId::from_hex(hash).expect("fixture hash"))
                .collect(),
            ..ProcessTorrentParams::default()
        };
        let one = params(&[&hash]);
        // Duplicates of one torrent are still one torrent.
        let same = params(&[&hash, &hash]);
        let two = params(&[&other, &hash, &other]);
        let retried = [
            WriterPlanError::CompositionCancelled,
            WriterPlanError::Materialize(MaterializeError::ClassifyPool(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(1)
                    .spawn_handler(|_| Err(std::io::Error::other("no threads")))
                    .build()
                    .expect_err("a pool without threads"),
            )),
        ];
        for error in retried {
            let text = format!("{GO_HANDLER_ERROR_PREFIX}{error}");
            for params in [&one, &two] {
                match sole_plan_failure(&job, params, &error) {
                    Ok(JobVerdict::Fail(failed)) => assert_eq!(failed, text),
                    other => panic!("{error}: {other:?}"),
                }
            }
        }
        let payload = "job failed to process: unsupported process_torrent payload: ";
        let deterministic = "job failed to process: unsupported process_torrent job: ";
        let failed = [
            (
                WriterPlanError::OrganicWorkflowUnsupported,
                AbstainReason::Payload,
                payload,
            ),
            (
                WriterPlanError::OrganicFlagsUnsupported,
                AbstainReason::Payload,
                payload,
            ),
            (
                WriterPlanError::Materialize(MaterializeError::UnsupportedFlag {
                    name: "tmdb_enabled".to_owned(),
                    value: serde_json::Value::Null,
                }),
                AbstainReason::Payload,
                payload,
            ),
            (
                WriterPlanError::AttachHintUnsupported {
                    info_hash: hash.clone(),
                    detail: "fixture",
                },
                AbstainReason::Hint,
                deterministic,
            ),
            (
                WriterPlanError::AmbiguousContentReuse {
                    info_hash: hash.clone(),
                },
                AbstainReason::Ambiguous,
                deterministic,
            ),
            (
                WriterPlanError::AmbiguousPreservedContentType {
                    info_hash: hash.clone(),
                },
                AbstainReason::Ambiguous,
                deterministic,
            ),
            (
                WriterPlanError::Load(WriterLoadError::ConflictingReusableContent {
                    key: "movie:tmdb:1".to_owned(),
                }),
                AbstainReason::Conflict,
                deterministic,
            ),
            (
                WriterPlanError::Load(WriterLoadError::RequestTooLarge {
                    actual: 101,
                    limit: 100,
                }),
                AbstainReason::Unsupported,
                deterministic,
            ),
            (
                WriterPlanError::Load(WriterLoadError::Load(LoadError::JobBudgetExceeded {
                    resource: "files",
                    actual: 300_001,
                    limit: 300_000,
                })),
                AbstainReason::Unsupported,
                deterministic,
            ),
            (
                WriterPlanError::LiveCompositionOnRuntimeThread,
                AbstainReason::Unsupported,
                deterministic,
            ),
            (
                WriterPlanError::FailureLedgerMismatch,
                AbstainReason::Unsupported,
                deterministic,
            ),
        ];
        let alone = params(&[&other, &hash]).info_hashes;
        let alone = alone.into_iter().map(|id| vec![id]);
        let split = split_jobs(&two, job.priority, alone).expect("split jobs");
        assert_eq!(
            split
                .iter()
                .map(|job| job.payload.as_str())
                .collect::<Vec<_>>(),
            [
                format!(
                    r#"{{"ClassifyMode":1,"ClassifierWorkflow":"default","InfoHashes":["{other}"]}}"#
                ),
                format!(
                    r#"{{"ClassifyMode":1,"ClassifierWorkflow":"default","InfoHashes":["{hash}"]}}"#
                ),
            ]
        );
        for (error, reason, prefix) in failed {
            let text = format!("{prefix}{error}");
            for (params, many) in [(&one, false), (&same, false), (&two, true)] {
                match (sole_plan_failure(&job, params, &error), many) {
                    // A payload fails, however many torrents it names.
                    (Err(Refusal::Fail(refused, failed)), _) if prefix == payload => {
                        assert_eq!((refused, failed), (reason, text.clone()));
                    }
                    (Err(Refusal::Fail(refused, failed)), false) => {
                        assert_eq!((refused, failed), (reason, text.clone()));
                    }
                    (Err(Refusal::Split(refused, jobs)), true) => {
                        assert_eq!((refused, &jobs), (reason, &split), "{error}");
                    }
                    other => panic!("{error} {params:?}: {other:?}"),
                }
            }
        }
    }

    /// The torrents that cannot be reproduced fail in one job, which names each. If the
    /// job has others, these go into a job of their own. The first refusal's reason counts.
    #[test]
    fn a_sole_worker_splits_off_the_torrents_it_refuses() {
        let [hash, other, third] = ["a", "b", "c"].map(|digit| digit.repeat(40));
        let ids = |hashes: &[&String]| {
            (hashes.iter())
                .map(|hash| bitmagnet_queue::ProtocolId::from_hex(hash).unwrap())
                .collect::<Vec<_>>()
        };
        let params = |hashes: &[&String]| ProcessTorrentParams {
            info_hashes: ids(hashes),
            ..ProcessTorrentParams::default()
        };
        let job = DequeuedJob {
            id: "job".to_owned(),
            fingerprint: String::new(),
            queue: bitmagnet_queue::PROCESS_TORRENT.to_owned(),
            original_status: bitmagnet_queue::QueueJobStatus::Pending,
            payload: String::new(),
            retries: 0,
            max_retries: 2,
            priority: 10,
        };
        let reuse = || WriterPlanError::AmbiguousContentReuse {
            info_hash: other.clone(),
        };
        let hint = || WriterPlanError::AttachHintUnsupported {
            info_hash: hash.clone(),
            detail: "episodes",
        };
        let error = WriterPlanError::TorrentsRefused(vec![
            (ids(&[&other])[0], reuse()),
            (ids(&[&hash])[0], hint()),
        ]);

        let all = params(&[&other, &hash, &other]);
        let Err(Refusal::Fail(reason, text)) = sole_plan_failure(&job, &all, &error) else {
            panic!("no other torrent is left");
        };
        assert_eq!(reason, AbstainReason::Ambiguous);
        assert_eq!(
            text,
            format!(
                "job failed to process: unsupported process_torrent job: ambiguous: {}\n\
                 hint: {} (episodes)",
                reuse(),
                hint()
            )
        );

        let some = params(&[&other, &third, &hash]);
        let Err(Refusal::Split(reason, jobs)) = sole_plan_failure(&job, &some, &error) else {
            panic!("one torrent is not refused");
        };
        assert_eq!(reason, AbstainReason::Ambiguous);
        let asked = jobs.iter().map(|job| {
            let params: ProcessTorrentParams = serde_json::from_str(&job.payload).unwrap();
            (params.info_hashes, job.priority)
        });
        assert_eq!(
            asked.collect::<Vec<_>>(),
            [(ids(&[&other, &hash]), 10), (ids(&[&third]), 10)]
        );
    }

    /// The sole counters start every label set at zero, and a payload is the
    /// only `unsupported` class.
    #[test]
    fn sole_outcomes_are_counted_by_reason() {
        let registry = prometheus::Registry::new();
        let sole = register_sole_metrics(&registry).expect("register");
        let exposition = prometheus::TextEncoder::new()
            .encode_to_string(&registry.gather())
            .unwrap();
        let series: Vec<_> = exposition
            .lines()
            .filter(|line| !line.starts_with('#'))
            .collect();
        assert_eq!(
            series,
            [
                r#"bitmagnet_process_torrent_worker_sole_failed_jobs_total{class="deterministic",reason="ambiguous"} 0"#,
                r#"bitmagnet_process_torrent_worker_sole_failed_jobs_total{class="deterministic",reason="conflict"} 0"#,
                r#"bitmagnet_process_torrent_worker_sole_failed_jobs_total{class="deterministic",reason="hint"} 0"#,
                r#"bitmagnet_process_torrent_worker_sole_failed_jobs_total{class="deterministic",reason="unsupported"} 0"#,
                r#"bitmagnet_process_torrent_worker_sole_failed_jobs_total{class="unsupported",reason="payload"} 0"#,
                r#"bitmagnet_process_torrent_worker_sole_split_jobs_total{reason="ambiguous"} 0"#,
                r#"bitmagnet_process_torrent_worker_sole_split_jobs_total{reason="conflict"} 0"#,
                r#"bitmagnet_process_torrent_worker_sole_split_jobs_total{reason="hint"} 0"#,
                r#"bitmagnet_process_torrent_worker_sole_split_jobs_total{reason="unsupported"} 0"#,
            ],
            "{exposition}"
        );
        assert_eq!(AbstainReason::Resolver.sole_class(), SOLE_DETERMINISTIC);
        sole.failed
            .with_label_values(&["unsupported", "payload"])
            .inc();
        assert_eq!(
            sole.failed
                .with_label_values(&["unsupported", "payload"])
                .get(),
            1
        );
    }

    /// A split is counted `processed`, and by its refusal's reason: a
    /// conflict, which no single snapshot produces, as well as an
    /// unsupported job.
    #[tokio::test]
    async fn a_split_is_counted_by_its_reason() {
        let registry = prometheus::Registry::new();
        let jobs = register_worker_metrics(&registry).unwrap();
        let sole = register_sole_metrics(&registry).unwrap();
        let worker = unreachable_worker(
            Duration::from_millis(1),
            ProcessTorrentWorkerConfig::default(),
        )
        .with_metrics(jobs.clone())
        .with_sole_metrics(sole.clone());
        let job = DequeuedJob {
            id: "job".to_owned(),
            fingerprint: String::new(),
            queue: bitmagnet_queue::PROCESS_TORRENT.to_owned(),
            original_status: bitmagnet_queue::QueueJobStatus::Pending,
            payload: String::new(),
            retries: 0,
            max_retries: 2,
            priority: 0,
        };
        for reason in [
            AbstainReason::Conflict,
            AbstainReason::Unsupported,
            AbstainReason::Conflict,
        ] {
            let notes = JobNotes::default();
            let _ = notes.refused.set(reason);
            let split = AdmittedConsumeOutcome::Split {
                job: job.clone(),
                children: 2,
            };
            assert!(!worker.observe(&split, &notes));
        }
        assert_eq!(sole.split.with_label_values(&["conflict"]).get(), 2);
        assert_eq!(sole.split.with_label_values(&["unsupported"]).get(), 1);
        assert_eq!(jobs.with_label_values(&["processed", ""]).get(), 3);
    }

    #[test]
    fn handler_failures_carry_go_prefix() {
        assert_eq!(
            go_handler_failure(&"missing 2 info hashes"),
            JobVerdict::Fail("job failed to process: missing 2 info hashes".to_owned())
        );
    }

    #[test]
    fn sqlstates_count_by_named_class() {
        for (sqlstate, class) in [
            (Some("08006"), "08"),
            (Some("40001"), "40"),
            (Some("42501"), "42501"),
            (Some("42P01"), "42"),
            (Some("42703"), "42"),
            (Some("53100"), "53"),
            (Some("57014"), "57"),
            (Some("23505"), "other"),
            (None, "none"),
        ] {
            assert_eq!(sqlstate_class(sqlstate), class, "{sqlstate:?}");
        }
    }

    /// A writer the log capture below appends to.
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("capture lock")
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Without PostgreSQL, a store failure with no SQLSTATE: logged and
    /// counted as `other`/`none` under Go's job text. Another persist error
    /// keeps its own text and logs nothing here. `worker_pg` covers the
    /// PostgreSQL store's permission failures.
    #[tokio::test]
    async fn a_blocking_failure_is_logged_and_counted_under_gos_job_text() {
        let registry = prometheus::Registry::new();
        let failures = register_blocking_failure_metrics(&registry).unwrap();
        let exposition = prometheus::TextEncoder::new()
            .encode_to_string(&registry.gather())
            .unwrap();
        let series = |text: &str| {
            text.lines()
                .filter(|line| {
                    line.starts_with("bitmagnet_process_torrent_worker_blocking_failures_total{")
                })
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        assert_eq!(series(&exposition).len(), 4 * 8, "{exposition}");
        assert!(series(&exposition).iter().all(|line| line.ends_with(" 0")));

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://postgres@127.0.0.1:1/unreachable")
            .expect("lazy pool");
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool),
            Materializer::from_core().expect("compile embedded classifier"),
            Arc::new(UnusedBlocker),
            ProcessTorrentWorkerConfig::default(),
        )
        .with_blocking_failure_metrics(failures.clone());
        let blocking = PersistWriterPlanError::Persist(crate::PersistError::Blocking(Box::new(
            bitmagnet_blocking::BlockingError::Store(Box::new(std::io::Error::other(
                "store unavailable",
            ))),
        )));
        let database = PersistWriterPlanError::Persist(crate::PersistError::Database(
            sqlx::Error::PoolTimedOut,
        ));

        let buffer = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&buffer);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || Capture(Arc::clone(&sink)))
            .finish();
        let (blocked, failed) = tracing::subscriber::with_default(subscriber, || {
            // A callsite's interest cached before this subscriber existed, on
            // another test's thread, would hide its lines.
            tracing::callsite::rebuild_interest_cache();
            (
                worker.persist_failure("job-1", &blocking),
                worker.persist_failure("job-2", &database),
            )
        });

        assert_eq!(
            blocked,
            JobVerdict::Fail("job failed to process: blocking whole-torrent deletes failed".into())
        );
        assert_eq!(
            failed,
            JobVerdict::Fail(format!(
                "job failed to process: {}",
                sqlx::Error::PoolTimedOut
            ))
        );
        let text = String::from_utf8(buffer.lock().expect("capture lock").clone()).unwrap();
        assert_eq!(
            text.lines().map(str::trim_start).collect::<Vec<_>>(),
            [
                "ERROR bitmagnet_processor::worker: blocking whole-torrent deletes failed \
                 job_id=job-1 op=\"other\" error=atomic blocking-store commit failed: \
                 store unavailable"
            ]
        );
        let exposition = prometheus::TextEncoder::new()
            .encode_to_string(&registry.gather())
            .unwrap();
        assert_eq!(
            series(&exposition)
                .into_iter()
                .filter(|line| !line.ends_with(" 0"))
                .collect::<Vec<_>>(),
            ["bitmagnet_process_torrent_worker_blocking_failures_total\
                 {op=\"other\",sqlstate_class=\"none\"} 1"]
        );
    }

    /// A finalizer that returns scripted outcomes, then `NothingPending`. With
    /// `hold`, its first call waits for `release` after signalling `entered`.
    #[derive(Default)]
    struct ScriptedFinalizer {
        outcomes:
            Mutex<VecDeque<Result<BlockingFinalizeOutcome, bitmagnet_blocking::BlockingError>>>,
        calls: std::sync::atomic::AtomicUsize,
        hold: bool,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    impl ScriptedFinalizer {
        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl BlockingFinalizer for ScriptedFinalizer {
        async fn finalize(
            &self,
        ) -> Result<BlockingFinalizeOutcome, bitmagnet_blocking::BlockingError> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // On a stopped clock a loop that never sleeps would never end.
            assert!(call < 1_000, "the loop spins");
            if self.hold && call == 0 {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.outcomes
                .lock()
                .expect("outcomes lock")
                .pop_front()
                .unwrap_or(Ok(BlockingFinalizeOutcome::NothingPending))
        }
    }

    /// A worker whose every poll fails at once: no server listens on the
    /// pool's address, so it idles a full `check_interval` after each.
    fn idle_worker(check_interval: Duration) -> ProcessTorrentWorker {
        idle_worker_with(ProcessTorrentWorkerConfig {
            check_interval,
            ..ProcessTorrentWorkerConfig::default()
        })
    }

    fn idle_worker_with(config: ProcessTorrentWorkerConfig) -> ProcessTorrentWorker {
        unreachable_worker(Duration::from_millis(20), config)
    }

    /// A worker whose every poll fails once `acquire_timeout` runs out.
    fn unreachable_worker(
        acquire_timeout: Duration,
        config: ProcessTorrentWorkerConfig,
    ) -> ProcessTorrentWorker {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(acquire_timeout)
            .connect_lazy("postgres://postgres@127.0.0.1:1/unreachable")
            .expect("lazy pool");
        ProcessTorrentWorker::new(
            QueueStore::new(pool),
            Materializer::from_core().expect("compile embedded classifier"),
            Arc::new(UnusedBlocker),
            config,
        )
    }

    /// An error and its sources, outermost first, as `anyhow` prints them.
    fn error_chain(error: &(dyn std::error::Error + 'static)) -> Vec<String> {
        std::iter::successors(Some(error), |error| error.source())
            .map(ToString::to_string)
            .collect()
    }

    /// Every graceful shutdown leaves exactly one sign of how its flush
    /// ended: the flushed-hashes line, the nothing-pending line, or the error
    /// the binary exits with, including when the flush times out.
    #[tokio::test]
    async fn the_shutdown_flush_leaves_exactly_one_outcome() {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&buffer);
        let _logs = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .without_time()
                .with_writer(move || Capture(Arc::clone(&sink)))
                .finish(),
        );
        // A callsite's interest cached before this subscriber existed, on
        // another test's thread, would hide its lines.
        tracing::callsite::rebuild_interest_cache();
        let worker = idle_worker_with(ProcessTorrentWorkerConfig {
            check_interval: Duration::from_secs(3_600),
            flush_timeout: Duration::from_millis(50),
            ..ProcessTorrentWorkerConfig::default()
        });
        let shutdown = |finalizer: ScriptedFinalizer| {
            let worker = &worker;
            async move {
                let started = tokio::time::Instant::now();
                let result = tokio::time::timeout(
                    Duration::from_secs(5),
                    worker.run_then_flush(std::future::ready(()), &finalizer),
                )
                .await
                .expect("the shutdown flush ends");
                assert_eq!(finalizer.calls(), 1);
                (result, started.elapsed())
            }
        };
        let lines = || {
            String::from_utf8(buffer.lock().expect("capture lock").clone())
                .unwrap()
                .lines()
                .map(str::trim_start)
                .filter(|line| line.contains("on shutdown"))
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };

        let (flushed, _) = shutdown(ScriptedFinalizer {
            outcomes: Mutex::new(VecDeque::from([Ok(BlockingFinalizeOutcome::Flushed {
                unique_hash_count: 3,
            })])),
            ..ScriptedFinalizer::default()
        })
        .await;
        assert_eq!(
            flushed.unwrap(),
            BlockingFinalizeOutcome::Flushed {
                unique_hash_count: 3
            }
        );
        let (empty, _) = shutdown(ScriptedFinalizer::default()).await;
        assert_eq!(empty.unwrap(), BlockingFinalizeOutcome::NothingPending);
        assert_eq!(
            lines(),
            [
                "INFO bitmagnet_processor::worker: flushed buffered whole-torrent blocks \
                 on shutdown unique_hash_count=3",
                "INFO bitmagnet_processor::worker: no buffered whole-torrent blocks to \
                 flush on shutdown",
            ]
        );

        let (failed, _) = shutdown(ScriptedFinalizer {
            outcomes: Mutex::new(VecDeque::from([Err(
                bitmagnet_blocking::BlockingError::Store(Box::new(std::io::Error::other(
                    "store unavailable",
                ))),
            )])),
            ..ScriptedFinalizer::default()
        })
        .await;
        assert_eq!(
            error_chain(&failed.unwrap_err()),
            [
                "flushing blocked info hashes on shutdown",
                "atomic blocking-store commit failed",
                "store unavailable",
            ]
        );
        // A flush that never returns is abandoned at the flush timeout.
        let (stalled, waited) = shutdown(ScriptedFinalizer {
            hold: true,
            ..ScriptedFinalizer::default()
        })
        .await;
        assert_eq!(
            error_chain(&stalled.unwrap_err()),
            [
                "flushing blocked info hashes on shutdown",
                "blocking flush timed out after 50ms",
            ]
        );
        assert!(
            (Duration::from_millis(50)..Duration::from_secs(1)).contains(&waited),
            "{waited:?}"
        );
        assert_eq!(
            lines().len(),
            2,
            "a failed shutdown flush logs no info line"
        );
    }

    /// A timed flush that outlives the flush timeout is abandoned, logged and
    /// counted without a job or a SQLSTATE, and retried the next period.
    #[tokio::test]
    async fn a_timed_flush_past_the_flush_timeout_is_abandoned_counted_and_retried() {
        let registry = prometheus::Registry::new();
        let failures = register_blocking_failure_metrics(&registry).unwrap();
        let finalizer = Arc::new(ScriptedFinalizer {
            hold: true,
            ..ScriptedFinalizer::default()
        });
        let worker = idle_worker_with(ProcessTorrentWorkerConfig {
            check_interval: Duration::from_secs(3_600),
            flush_timeout: Duration::from_millis(50),
            ..ProcessTorrentWorkerConfig::default()
        })
        .with_blocking_failure_metrics(failures.clone())
        .with_timed_blocking_flush(finalizer.clone(), Duration::from_millis(20));

        tokio::time::timeout(
            Duration::from_secs(5),
            worker.run_until(async {
                while finalizer.calls() < 2 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }),
        )
        .await
        .expect("the abandoned flush is retried");
        let exposition = prometheus::TextEncoder::new()
            .encode_to_string(&registry.gather())
            .unwrap();
        assert_eq!(
            exposition
                .lines()
                .filter(|line| line
                    .starts_with("bitmagnet_process_torrent_worker_blocking_failures_total{"))
                .filter(|line| !line.ends_with(" 0"))
                .collect::<Vec<_>>(),
            ["bitmagnet_process_torrent_worker_blocking_failures_total\
                 {op=\"other\",sqlstate_class=\"none\"} 1"]
        );
        assert_eq!(
            FlushError::TimedOut(Duration::from_millis(50))
                .failure()
                .error,
            "blocking flush timed out after 50ms"
        );
    }

    /// While idle the timed flush runs every period without an extra poll; a
    /// failure is logged and counted without a job, and the next period
    /// retries; a flush is logged with its hash count; an empty one is silent.
    #[tokio::test]
    async fn the_timed_flush_runs_while_idle_logs_counts_and_retries() {
        let registry = prometheus::Registry::new();
        let jobs = register_worker_metrics(&registry).unwrap();
        let failures = register_blocking_failure_metrics(&registry).unwrap();
        let finalizer = Arc::new(ScriptedFinalizer {
            outcomes: Mutex::new(VecDeque::from([
                Err(bitmagnet_blocking::BlockingError::Store(Box::new(
                    std::io::Error::other("store unavailable"),
                ))),
                Ok(BlockingFinalizeOutcome::Flushed {
                    unique_hash_count: 2,
                }),
            ])),
            ..ScriptedFinalizer::default()
        });
        let worker = idle_worker(Duration::from_secs(3_600))
            .with_metrics(jobs.clone())
            .with_blocking_failure_metrics(failures)
            .with_timed_blocking_flush(finalizer.clone(), Duration::from_millis(40));
        assert!(idle_worker(Duration::from_secs(1))
            .with_timed_blocking_flush(finalizer.clone(), Duration::ZERO)
            .timed_flush
            .is_none());

        let buffer = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&buffer);
        let _logs = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .without_time()
                .with_writer(move || Capture(Arc::clone(&sink)))
                .finish(),
        );
        // A callsite's interest cached before this subscriber existed, on
        // another test's thread, would hide its lines.
        tracing::callsite::rebuild_interest_cache();
        tokio::time::timeout(
            Duration::from_secs(5),
            worker.run_until(async {
                while finalizer.calls() < 4 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }),
        )
        .await
        .expect("four timed flushes");

        assert_eq!(
            jobs.with_label_values(&["error", ""]).get(),
            1,
            "one poll: the flushes did not move it"
        );
        let text = String::from_utf8(buffer.lock().expect("capture lock").clone()).unwrap();
        let flush_lines = text
            .lines()
            .map(str::trim_start)
            .filter(|line| line.contains("flush interval"))
            .collect::<Vec<_>>();
        assert_eq!(
            flush_lines,
            [
                "ERROR bitmagnet_processor::worker: blocking whole-torrent deletes failed \
                 on the flush interval op=\"other\" error=atomic blocking-store commit \
                 failed: store unavailable",
                "INFO bitmagnet_processor::worker: flushed buffered whole-torrent blocks \
                 on the flush interval unique_hash_count=2",
            ]
        );
        let exposition = prometheus::TextEncoder::new()
            .encode_to_string(&registry.gather())
            .unwrap();
        assert_eq!(
            exposition
                .lines()
                .filter(|line| line
                    .starts_with("bitmagnet_process_torrent_worker_blocking_failures_total{"))
                .filter(|line| !line.ends_with(" 0"))
                .collect::<Vec<_>>(),
            ["bitmagnet_process_torrent_worker_blocking_failures_total\
                 {op=\"other\",sqlstate_class=\"none\"} 1"]
        );
    }

    /// With a period shorter than the check interval, as in production (300 s
    /// against the canary's 600 s), the flushes neither delay nor add polls,
    /// and each re-arms the timer rather than spinning.
    #[tokio::test(start_paused = true)]
    async fn a_short_period_neither_moves_the_poll_nor_spins() {
        let registry = prometheus::Registry::new();
        let jobs = register_worker_metrics(&registry).unwrap();
        let finalizer = Arc::new(ScriptedFinalizer::default());
        let worker = idle_worker(Duration::from_millis(200))
            .with_metrics(jobs.clone())
            .with_timed_blocking_flush(finalizer.clone(), Duration::from_millis(30));

        tokio::time::timeout(
            Duration::from_secs(5),
            worker.run_until(tokio::time::sleep(Duration::from_secs(1))),
        )
        .await
        .expect("the loop stops at shutdown");

        // The clock only moves when the loop waits, so the numbers are exact. A
        // poll takes 20 ms to fail and the next one comes 200 ms later: at 0,
        // 220, 440, 660 and 880 ms.
        let polls = jobs.with_label_values(&["error", ""]).get();
        assert_eq!(polls, 5);
        // One flush per 30 ms period, and one that waits for a poll is late.
        let flushes = finalizer.calls();
        assert!((30..=33).contains(&flushes), "{flushes} flushes");
    }

    /// The idle sleep stays within `check_interval ± check_jitter`, reaches
    /// both ends, and keeps its mean; zero jitter is the exact interval.
    #[test]
    fn the_jittered_idle_sleep_is_uniform_around_the_interval() {
        let interval = Duration::from_secs(600);
        let mut rng = fastrand::Rng::with_seed(7);
        for _ in 0..100 {
            assert_eq!(jittered(interval, Duration::ZERO, &mut rng), interval);
        }

        let jitter = Duration::from_secs(60);
        let draws = (0..10_000)
            .map(|_| jittered(interval, jitter, &mut rng))
            .collect::<Vec<_>>();
        let range = interval - jitter..=interval + jitter;
        assert!(draws.iter().all(|draw| range.contains(draw)));
        let (min, max) = (draws.iter().min().unwrap(), draws.iter().max().unwrap());
        assert!(*min < interval - jitter + Duration::from_secs(1), "{min:?}");
        assert!(*max > interval + jitter - Duration::from_secs(1), "{max:?}");
        let mean = draws.iter().sum::<Duration>() / 10_000;
        assert!(mean.abs_diff(interval) < Duration::from_secs(2), "{mean:?}");

        // A jitter above the interval is capped, so the sleep is never negative.
        let short = Duration::from_millis(10);
        for _ in 0..1_000 {
            assert!(jittered(short, Duration::from_secs(1), &mut rng) <= short * 2);
        }
    }

    /// With jitter, some idle polls follow the last sooner than the check
    /// interval, which the fixed sleep never allows.
    #[tokio::test]
    async fn a_jittered_idle_poll_can_come_before_the_check_interval() {
        let registry = prometheus::Registry::new();
        let jobs = register_worker_metrics(&registry).unwrap();
        let interval = Duration::from_millis(100);
        // A 1 ms acquire timeout keeps each failed poll short beside the gaps.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(1))
            .connect_lazy("postgres://postgres@127.0.0.1:1/unreachable")
            .expect("lazy pool");
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool),
            Materializer::from_core().expect("compile embedded classifier"),
            Arc::new(UnusedBlocker),
            ProcessTorrentWorkerConfig {
                check_interval: interval,
                check_jitter: Duration::from_millis(95),
                ..ProcessTorrentWorkerConfig::default()
            },
        )
        .with_metrics(jobs.clone());

        // Each failed poll is counted once; sample the count every millisecond.
        let mut polls = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(10),
            worker.run_until(async {
                let mut seen = 0;
                while polls.len() < 21 {
                    let count = jobs.with_label_values(&["error", ""]).get();
                    if count > seen {
                        seen = count;
                        polls.push(tokio::time::Instant::now());
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }),
        )
        .await
        .expect("21 polls");
        // A fixed sleep puts every gap at 100 ms or more. Jittered, each is
        // uniform over about 5-195 ms, so 20 gaps all at 95 ms or more are a
        // chance of about one in 250,000.
        let gaps = polls
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .collect::<Vec<_>>();
        assert!(
            gaps.iter()
                .any(|gap| *gap < interval - Duration::from_millis(5)),
            "{gaps:?}"
        );
    }

    /// A failed poll is followed by the check interval's sleep, as an empty
    /// one is, not by another poll at once.
    #[tokio::test(start_paused = true)]
    async fn a_failed_poll_sleeps_the_check_interval() {
        let registry = prometheus::Registry::new();
        let jobs = register_worker_metrics(&registry).unwrap();
        let worker = unreachable_worker(
            Duration::from_millis(1),
            ProcessTorrentWorkerConfig {
                check_interval: Duration::from_millis(200),
                ..ProcessTorrentWorkerConfig::default()
            },
        )
        .with_metrics(jobs.clone());
        worker
            .run_until(tokio::time::sleep(Duration::from_millis(500)))
            .await;
        // Polls at 0, 201 and 402 ms.
        let errors = jobs.with_label_values(&["error", ""]).get();
        assert_eq!(errors, 3);
    }

    /// Shutdown does not cut a timed flush short or start another: the loop
    /// returns once the flush in flight completes, after exactly one call.
    #[tokio::test]
    async fn a_timed_flush_in_flight_at_shutdown_completes_once() {
        let finalizer = Arc::new(ScriptedFinalizer {
            hold: true,
            ..ScriptedFinalizer::default()
        });
        let worker = idle_worker(Duration::from_secs(3_600))
            .with_timed_blocking_flush(finalizer.clone(), Duration::from_millis(20));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let run = worker.run_until(async {
            let _ = stopped.await;
        });
        tokio::pin!(run);

        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = &mut run => panic!("the loop returned before shutdown"),
                () = finalizer.entered.notified() => {}
            }
        })
        .await
        .expect("a timed flush starts");
        stop.send(()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut run)
                .await
                .is_err(),
            "shutdown waits for the flush in flight"
        );
        finalizer.release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), &mut run)
            .await
            .expect("the loop returns once the flush completes");
        assert_eq!(finalizer.calls(), 1);
    }

    /// The progress metrics start at zero, with every job outcome's histogram
    /// series present and its buckets reaching past the job timeout. Each
    /// claimed job maps to its outcome, and an empty poll to none.
    #[test]
    fn the_progress_metrics_start_at_zero_with_every_outcome() {
        let registry = prometheus::Registry::new();
        register_progress_metrics(&registry).unwrap();
        let exposition = prometheus::TextEncoder::new()
            .encode_to_string(&registry.gather())
            .unwrap();
        let lines = exposition.lines().collect::<Vec<_>>();
        for gauge in [
            "bitmagnet_process_torrent_worker_last_poll_timestamp_seconds 0",
            "bitmagnet_process_torrent_worker_last_settled_job_timestamp_seconds 0",
        ] {
            assert!(lines.contains(&gauge), "{exposition}");
        }
        for outcome in ["processed", "retry", "failed", "abstained"] {
            let count = format!(
                "bitmagnet_process_torrent_worker_job_duration_seconds_count{{outcome=\"{outcome}\"}} 0"
            );
            assert!(lines.contains(&count.as_str()), "{exposition}");
            let bounds = lines
                .iter()
                .filter(|line| {
                    line.starts_with(
                        "bitmagnet_process_torrent_worker_job_duration_seconds_bucket{",
                    ) && line.contains(&format!("outcome=\"{outcome}\""))
                })
                .map(|line| {
                    assert!(line.ends_with("} 0"), "{line}");
                    line.split("le=\"")
                        .nth(1)
                        .unwrap()
                        .split('"')
                        .next()
                        .unwrap()
                })
                .collect::<Vec<_>>();
            assert_eq!(
                bounds,
                [
                    "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "20",
                    "30", "60", "120", "300", "600", "900", "+Inf"
                ],
                "{outcome}"
            );
        }

        let job = DequeuedJob {
            id: "job".to_owned(),
            fingerprint: String::new(),
            queue: bitmagnet_queue::PROCESS_TORRENT.to_owned(),
            original_status: bitmagnet_queue::QueueJobStatus::Pending,
            payload: String::new(),
            retries: 0,
            max_retries: 2,
            priority: 0,
        };
        for (outcome, label) in [
            (ConsumeOutcome::Empty, None),
            (
                ConsumeOutcome::Processed { job: job.clone() },
                Some("processed"),
            ),
            (
                ConsumeOutcome::RetryScheduled {
                    job: job.clone(),
                    delay: Duration::from_secs(16),
                },
                Some("retry"),
            ),
            (
                ConsumeOutcome::Failed {
                    job: job.clone(),
                    error: "boom".to_owned(),
                },
                Some("failed"),
            ),
        ] {
            assert_eq!(
                job_outcome(&AdmittedConsumeOutcome::Settled(outcome)),
                label
            );
        }
        assert_eq!(
            job_outcome(&AdmittedConsumeOutcome::Abstained {
                job,
                reason: "hint".to_owned(),
            }),
            Some("abstained")
        );
    }

    fn unix_now() -> f64 {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64()
    }

    /// Every poll stamps the last-poll gauge, failed ones included; with no
    /// job claimed, nothing is settled or timed.
    #[tokio::test]
    async fn an_idle_loop_stamps_every_poll_and_times_no_job() {
        let registry = prometheus::Registry::new();
        let jobs = register_worker_metrics(&registry).unwrap();
        let progress = register_progress_metrics(&registry).unwrap();
        let worker = idle_worker(Duration::from_millis(30))
            .with_metrics(jobs.clone())
            .with_progress_metrics(progress.clone());

        let before = unix_now();
        let polls = jobs.with_label_values(&["error", ""]);
        let mut stamps = Vec::new();
        // However long three polls take: a busy machine is slow.
        let three_polls = async {
            let mut seen = 0;
            while stamps.len() < 3 {
                if polls.get() > seen {
                    seen = polls.get();
                    stamps.push(progress.last_poll.get());
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), worker.run_until(three_polls))
            .await
            .expect("the loop polls three times, and stops at shutdown");

        // Each poll stamps, not only the first.
        assert!(before <= stamps[0], "{before} {stamps:?}");
        assert!(stamps.is_sorted_by(|one, next| one < next), "{stamps:?}");
        assert!(stamps[2] <= unix_now(), "{stamps:?}");
        assert_eq!(progress.last_settled.get(), 0.0);
        for outcome in JOB_OUTCOMES {
            assert_eq!(
                progress
                    .job_duration
                    .with_label_values(&[outcome])
                    .get_sample_count(),
                0,
                "{outcome}"
            );
        }
    }

    /// Run `worker`'s loop for `span` while another task checks its liveness
    /// every 5 ms; every check, in order.
    async fn liveness_while_running(
        worker: &ProcessTorrentWorker,
        span: Duration,
    ) -> Vec<Result<String, String>> {
        let liveness = worker.liveness();
        let sampler = tokio::spawn(async move {
            let mut checks = Vec::new();
            let end = tokio::time::Instant::now() + span;
            while tokio::time::Instant::now() < end {
                checks.push(liveness.check());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            checks
        });
        tokio::time::timeout(
            span + Duration::from_secs(5),
            worker.run_until(tokio::time::sleep(span)),
        )
        .await
        .expect("the loop stops at shutdown");
        sampler.await.expect("the sampler ends")
    }

    fn stale_checks(checks: &[Result<String, String>]) -> Vec<&str> {
        checks
            .iter()
            .filter_map(|check| check.as_ref().err().map(String::as_str))
            .collect()
    }

    fn saw(checks: &[Result<String, String>], prefix: &str) -> bool {
        checks
            .iter()
            .any(|check| check.as_ref().is_ok_and(|text| text.starts_with(prefix)))
    }

    /// The loop stays live through each wait that keeps to its own bound: a
    /// claim that waits out the pool's acquire timeout, an idle sleep much
    /// longer than the slack, and timed flushes during it, each further apart
    /// than its timeout plus the slack.
    #[tokio::test(start_paused = true)]
    async fn the_loop_stays_live_through_slow_claims_long_sleeps_and_flushes() {
        let slack = Duration::from_millis(150);
        // Each failed poll waits out a 600 ms acquire timeout: four times the
        // slack, so only the claim's own bound covers it.
        let slow_claims = unreachable_worker(
            Duration::from_millis(600),
            ProcessTorrentWorkerConfig {
                check_interval: Duration::from_millis(50),
                liveness_slack: slack,
                ..ProcessTorrentWorkerConfig::default()
            },
        );
        let checks = liveness_while_running(&slow_claims, Duration::from_millis(1_500)).await;
        assert!(stale_checks(&checks).is_empty(), "{checks:?}");
        assert!(saw(&checks, "ok: claiming"), "{checks:?}");

        // One poll, then an idle sleep of 1 s, over six times the slack.
        let sleeper = unreachable_worker(
            Duration::from_millis(1),
            ProcessTorrentWorkerConfig {
                check_interval: Duration::from_secs(1),
                liveness_slack: slack,
                ..ProcessTorrentWorkerConfig::default()
            },
        );
        let checks = liveness_while_running(&sleeper, Duration::from_millis(1_500)).await;
        assert!(stale_checks(&checks).is_empty(), "{checks:?}");
        assert!(saw(&checks, "ok: idle"), "{checks:?}");

        // Flushes 300 ms apart during that sleep: each flush's own deadline
        // (20 ms plus the slack) lapses long before the next one.
        let finalizer = Arc::new(ScriptedFinalizer::default());
        let flusher = unreachable_worker(
            Duration::from_millis(1),
            ProcessTorrentWorkerConfig {
                check_interval: Duration::from_secs(1),
                flush_timeout: Duration::from_millis(20),
                liveness_slack: slack,
                ..ProcessTorrentWorkerConfig::default()
            },
        )
        .with_timed_blocking_flush(finalizer.clone(), Duration::from_millis(300));
        let checks = liveness_while_running(&flusher, Duration::from_millis(1_500)).await;
        assert!(finalizer.calls() >= 3, "{} flushes", finalizer.calls());
        assert!(stale_checks(&checks).is_empty(), "{checks:?}");
        assert!(saw(&checks, "ok: idle"), "{checks:?}");
    }

    /// A timed flush still waiting within its flush timeout keeps the loop
    /// live, however long that is beside the slack and the idle sleep.
    #[tokio::test(start_paused = true)]
    async fn a_flush_within_its_timeout_stays_live() {
        let finalizer = Arc::new(ScriptedFinalizer {
            hold: true,
            ..ScriptedFinalizer::default()
        });
        let worker = unreachable_worker(
            Duration::from_millis(1),
            ProcessTorrentWorkerConfig {
                check_interval: Duration::from_millis(200),
                flush_timeout: Duration::from_secs(5),
                liveness_slack: Duration::from_millis(100),
                ..ProcessTorrentWorkerConfig::default()
            },
        )
        .with_timed_blocking_flush(finalizer.clone(), Duration::from_millis(50));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let sampler = {
            let liveness = worker.liveness();
            let finalizer = Arc::clone(&finalizer);
            tokio::spawn(async move {
                finalizer.entered.notified().await;
                // 600 ms held: past the idle poll plus the slack (300 ms).
                let mut held = Vec::new();
                for _ in 0..120 {
                    held.push(liveness.check());
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                finalizer.release.notify_one();
                tokio::time::sleep(Duration::from_millis(50)).await;
                let after = liveness.check();
                stop.send(()).unwrap();
                (held, after)
            })
        };
        tokio::time::timeout(
            Duration::from_secs(5),
            worker.run_until(async {
                let _ = stopped.await;
            }),
        )
        .await
        .expect("the loop stops once the flush is released");
        let (held, after) = sampler.await.unwrap();
        assert!(
            held.iter().all(|check| check
                .as_ref()
                .is_ok_and(|text| text.starts_with("ok: flushing"))),
            "{held:?}"
        );
        assert!(after.is_ok(), "{after:?}");
    }

    /// A finalizer whose first call keeps its thread until `release`, where no
    /// timeout can cut it short.
    struct ThreadBlockingFinalizer {
        blocked: tokio::sync::Notify,
        release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    #[async_trait::async_trait]
    impl BlockingFinalizer for ThreadBlockingFinalizer {
        async fn finalize(
            &self,
        ) -> Result<BlockingFinalizeOutcome, bitmagnet_blocking::BlockingError> {
            let first = self.release.lock().expect("release lock").take();
            if let Some(release) = first {
                self.blocked.notify_one();
                let _ = release.recv();
            }
            Ok(BlockingFinalizeOutcome::NothingPending)
        }
    }

    /// The first check that is `wanted`, however long a busy machine takes.
    async fn first_check(
        liveness: &WorkerLiveness,
        wanted: impl Fn(&Result<String, String>) -> bool,
    ) -> Result<String, String> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let check = liveness.check();
            if wanted(&check) {
                return check;
            }
            assert!(Instant::now() < deadline, "after 30 s still {check:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// A wait that outlives its own bound by the slack turns the check stale,
    /// naming the phase, and the check is live again once the loop moves on.
    /// Here a flush blocks its thread until the check has turned stale.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wait_past_its_bound_is_stale_until_the_loop_moves_on() {
        let (release, released) = std::sync::mpsc::channel();
        let finalizer = Arc::new(ThreadBlockingFinalizer {
            blocked: tokio::sync::Notify::new(),
            release: Mutex::new(Some(released)),
        });
        let worker = unreachable_worker(
            Duration::from_millis(1),
            ProcessTorrentWorkerConfig {
                check_interval: Duration::from_secs(3_600),
                flush_timeout: Duration::from_millis(50),
                liveness_slack: Duration::from_millis(100),
                ..ProcessTorrentWorkerConfig::default()
            },
        )
        .with_timed_blocking_flush(finalizer.clone(), Duration::from_millis(50));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        // The loop runs on this thread; the sampler on the runtime's workers.
        let sampler = {
            let liveness = worker.liveness();
            tokio::spawn(async move {
                finalizer.blocked.notified().await;
                let stale = first_check(&liveness, Result::is_err).await;
                release.send(()).unwrap();
                let idle = |check: &Result<String, String>| {
                    check
                        .as_ref()
                        .is_ok_and(|text| text.starts_with("ok: idle"))
                };
                let _ = first_check(&liveness, idle).await;
                stop.send(()).unwrap();
                stale
            })
        };
        worker
            .run_until(async {
                let _ = stopped.await;
            })
            .await;

        let stale = sampler.await.unwrap();
        assert!(
            stale
                .as_ref()
                .is_err_and(|text| text.starts_with("stale: flushing, progress overdue by ")),
            "{stale:?}"
        );
    }
}
