//! Persisting `process_torrent` queue worker.
//!
//! This is the live-queue lifecycle around the dormant writer seam: claim one
//! admitted job with Go's `FOR UPDATE SKIP LOCKED` order, compose its
//! [`crate::WriterPlan`] with [`crate::load_writer_plan`], persist it through
//! `persist_for_job`, then settle the row through Go's processed / retry /
//! failed lifecycle while still holding the claim lock. The torrents that failed
//! and those that changed meanwhile go into new jobs, which that transaction queues.
//!
//! When to claim, wait and stop is not decided here but by the loop of
//! all queue workers, [`bitmagnet_queue::worker::work`]. This module says what
//! the worker claims, what a job does, and what is logged and counted.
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
//! [`ProcessTorrentAdmission::FlagsOff`]). A claimed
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
//! consumer ([`ProcessTorrentAdmission::Sole`]): it claims every due row,
//! whatever its payload and priority, since no one else will. It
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
//! Split jobs and jobs failed at once are counted by reason
//! ([`register_sole_metrics`]).
//!
//! A torrent is deleted in the transaction that also blocks its hash and writes
//! the rest of the job. If that fails, the attempt fails with Go's text, `blocking
//! whole-torrent deletes failed`, which names no cause. The worker logs the cause
//! with the job's ID and the SQLSTATE, and counts the attempt with the reason
//! `deletion`. If the filter of blocked torrents only stays locked, that is no
//! failure of the job: the worker abstains, and takes it again after the cool-off.
//!
//! A job can run again after it has deleted its torrents. A torrent that is
//! missing and blocked is therefore done, not missing.
//!
//! Beside the counters, the worker exports when its last poll completed and
//! when it last settled a job, and how long each job took from its claim
//! ([`register_progress_metrics`]). Its loop also keeps a liveness check
//! ([`ProcessTorrentWorker::liveness`]): each wait arms a deadline from its own
//! bound, so the check goes stale only when the loop is stuck outside them.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime};

use bitmagnet_blocking::{blocked, BlockError, BlockStep};
use bitmagnet_db::Reader;
use bitmagnet_job_plan::{Consumer, Plan, Refusal, Stop, Verdict, Why};
use bitmagnet_queue::worker::{
    poll_once, work, Event, Pace, QueueWork, Refused, RefusedBy, WorkerCounts,
};
use bitmagnet_queue::{
    verdict_of, Abilities, AdmittedConsumeOutcome, Claim, ConsumeOutcome, DequeuedJob, JobVerdict,
    ProcessTorrentAdmission, ProcessTorrentParams, ProtocolId, QueuePgError, QueueStore,
    PROCESS_TORRENT,
};
use prometheus::{Gauge, HistogramVec, IntCounter, IntCounterVec};
use tokio::time::Instant;

use crate::liveness::{WorkerLiveness, WorkerPhase};
use crate::persist::blocking_cause;
use crate::writer_plan::{job_of, job_plan, load_live_writer_plan, persist_for_job};
use crate::{
    check_organic_payload, check_payload_key_set, load_writer_plan, LoadError, MaterializeError,
    Materializer, PersistError, WriterFailures, WriterLoadError, WriterPlan, WriterPlanError,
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
    /// The filter of blocked torrents, or a torrent to delete, stays locked.
    Filter,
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
            Self::Filter => "filter",
        }
    }

    /// Whether the process that abstains could never do better. A job is left alone
    /// for as long as the process runs then, and only for the cool-off otherwise.
    const fn lasts(self, consumer: Consumer) -> bool {
        match self {
            // The queue's only consumer abstains only when TMDB has refused its key,
            // and it has no other. Beside Go, any failure of a resolver ends here.
            Self::Resolver => matches!(consumer, Consumer::Sole),
            Self::Payload
            | Self::Hint
            | Self::Ambiguous
            | Self::Conflict
            | Self::Unsupported
            | Self::Filter => false,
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
            Self::Hint
            | Self::Ambiguous
            | Self::Resolver
            | Self::Conflict
            | Self::Unsupported
            | Self::Filter => SOLE_DETERMINISTIC,
        }
    }
}

/// Pure classification of why [`Stopped::by_plan_error`] refused, deferred, or retried a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlanStop {
    Transient,
    NotNow(AbstainReason),
    RefusedPayload(AbstainReason),
    RefusedTorrents(AbstainReason),
    RefusedUnnamed(AbstainReason),
}

/// Pure decision rule for [`Stopped::by_plan_error`]: maps plan-error categories and the
/// queue consumer role to how the worker stops the job.
const fn plan_stop(
    is_transient: bool,
    is_resolver: bool,
    is_cancelled_or_pool: bool,
    is_torrents_refused: bool,
    reason: AbstainReason,
    consumer: Consumer,
) -> PlanStop {
    if is_transient {
        return PlanStop::Transient;
    }
    if is_resolver {
        return PlanStop::NotNow(reason);
    }
    if is_cancelled_or_pool && matches!(consumer, Consumer::Sole) {
        return PlanStop::Transient;
    }
    if matches!(reason, AbstainReason::Payload) && matches!(consumer, Consumer::Sole) {
        return PlanStop::RefusedPayload(reason);
    }
    if is_torrents_refused {
        return PlanStop::RefusedTorrents(reason);
    }
    PlanStop::RefusedUnnamed(reason)
}

/// Pure decision rule for how [`Stopped::by_commit`] maps an unknown commit outcome to a
/// [`bitmagnet_job_plan::Stop`].
const fn commit_stop() -> Stop {
    Stop::Unknown
}

/// Pure classification of why persisting or blocking a job stopped without committing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PersistStop {
    /// It may work next time.
    Transient,
    /// Nobody knows whether the write or deletion committed.
    UnknownCommit,
    /// The blocked-torrent filter or deletion target stays locked.
    NotNow(AbstainReason),
    /// PostgreSQL refused data in the job; only a sole consumer splits or fails it.
    RefusedUnnamed(AbstainReason),
}

/// Pure decision rule for how [`ProcessTorrentWorker::write`] and
/// [`ProcessTorrentWorker::deletion_failure`] classify a persistence or blocking error.
const fn persist_stop(
    is_blocking: bool,
    is_blocking_locked: bool,
    is_commit: bool,
    is_about_the_data: bool,
    consumer: Consumer,
) -> PersistStop {
    if is_blocking {
        if is_blocking_locked {
            return PersistStop::NotNow(AbstainReason::Filter);
        }
        if is_commit {
            return PersistStop::UnknownCommit;
        }
        return PersistStop::Transient;
    }
    if is_about_the_data && matches!(consumer, Consumer::Sole) {
        return PersistStop::RefusedUnnamed(AbstainReason::Unsupported);
    }
    if is_commit {
        return PersistStop::UnknownCommit;
    }
    PersistStop::Transient
}

/// Why nothing is written for a job.
struct Stopped {
    stop: Stop,
    /// What the counters call it, if the job is refused or left.
    reason: Option<AbstainReason>,
    /// More about it for the log, such as a hint's column.
    detail: &'static str,
    /// The error that the job gets, if it gets one.
    text: String,
}

impl Stopped {
    /// It may work next time.
    fn for_now(error: &dyn std::fmt::Display) -> Self {
        Self {
            stop: Stop::Transient,
            reason: None,
            detail: "",
            text: format!("{GO_HANDLER_ERROR_PREFIX}{error}"),
        }
    }

    /// The commit failed, and nobody knows whether everything is written.
    fn by_commit(error: &dyn std::fmt::Display) -> Self {
        Self {
            stop: commit_stop(),
            ..Self::for_now(error)
        }
    }

    /// No other job can be done either, so the job has nothing to do with it.
    const fn not_now(reason: AbstainReason, text: String) -> Self {
        Self {
            stop: Stop::NotNow,
            reason: Some(reason),
            detail: "",
            text,
        }
    }

    /// The payload is outside what the worker serves.
    fn by_payload(error: &dyn std::fmt::Display, consumer: Consumer) -> Self {
        Self {
            stop: Stop::Refused(Refusal::Payload),
            reason: Some(AbstainReason::Payload),
            detail: "",
            text: match consumer {
                Consumer::Sole => {
                    format!("{GO_HANDLER_ERROR_PREFIX}unsupported process_torrent payload: {error}")
                }
                Consumer::Shared => format!("payload: {error}"),
            },
        }
    }

    /// It would fail again each time, whatever the payload.
    fn by_limit(
        refusal: Refusal,
        reason: AbstainReason,
        error: &dyn std::fmt::Display,
        consumer: Consumer,
    ) -> Self {
        Self {
            stop: Stop::Refused(refusal),
            reason: Some(reason),
            detail: "",
            text: match consumer {
                Consumer::Sole => {
                    format!("{GO_HANDLER_ERROR_PREFIX}unsupported process_torrent job: {error}")
                }
                Consumer::Shared => error.to_string(),
            },
        }
    }

    /// The torrents could not be read or classified, all of which is before any mutation.
    ///
    /// A cancelled composition, or a classify pool that could not start, says nothing
    /// about the job. Beside Go it is left to Go all the same. Every other error, but
    /// for the database's and the resolver's, is a limit or invariant that the loader
    /// or composer would meet again on the same rows.
    fn by_plan_error(error: &WriterPlanError, consumer: Consumer) -> Self {
        let is_transient = is_transient_plan_error(error);
        let is_resolver = matches!(
            error,
            WriterPlanError::Materialize(MaterializeError::ResolverFailed(_))
        );
        let is_cancelled_or_pool = matches!(
            error,
            WriterPlanError::CompositionCancelled
                | WriterPlanError::Materialize(MaterializeError::ClassifyPool(_))
        );
        let is_torrents_refused = matches!(error, WriterPlanError::TorrentsRefused(_));
        let reason = AbstainReason::of(error);
        let stopped = match plan_stop(
            is_transient,
            is_resolver,
            is_cancelled_or_pool,
            is_torrents_refused,
            reason,
            consumer,
        ) {
            PlanStop::Transient => {
                if is_transient {
                    return Self::for_now(error);
                }
                Self::for_now(error)
            }
            PlanStop::NotNow(reason) => match error {
                WriterPlanError::Materialize(MaterializeError::ResolverFailed(failure)) => {
                    Self::not_now(reason, format!("content resolver: {failure}"))
                }
                _ => Self::not_now(reason, error.to_string()),
            },
            PlanStop::RefusedPayload(_) => Self::by_payload(error, consumer),
            PlanStop::RefusedTorrents(reason) => match error {
                WriterPlanError::TorrentsRefused(refused) => {
                    let torrents = refused.iter().map(|(torrent, _)| *torrent.as_bytes());
                    let refusal = Refusal::Torrents(torrents.collect());
                    Self::by_limit(refusal, reason, &refusal_lines(refused), consumer)
                }
                _ => Self::by_limit(Refusal::Unnamed, reason, error, consumer),
            },
            PlanStop::RefusedUnnamed(reason) => {
                Self::by_limit(Refusal::Unnamed, reason, error, consumer)
            }
        };
        Self {
            detail: error.abstain_detail(),
            ..stopped
        }
    }

    /// How the job ends then, and which others follow. The queue settles all of it at once.
    fn verdict(
        self,
        job: &DequeuedJob,
        params: &ProcessTorrentParams,
        consumer: Consumer,
        notes: &JobNotes,
    ) -> JobVerdict {
        let is_refused = matches!(self.stop, Stop::Refused(_));
        let ended = job_plan(params, job.priority).stopped(self.stop, consumer);
        if let Some(reason) = self.reason {
            let _ = notes.refused.set(reason);
            let (ends, jobs) = match ended.verdict() {
                Verdict::Done(children) => ("split", children.len()),
                Verdict::Again => ("again", 0),
                Verdict::Leave => ("left", 0),
                Verdict::Failed => ("failed", 0),
            };
            macro_rules! tell {
                ($level:ident) => {
                    tracing::$level!(
                        job_id = %job.id,
                        error = %self.text,
                        reason = reason.label(),
                        detail = self.detail,
                        ends,
                        jobs,
                        "process_torrent job refused"
                    )
                };
            }
            // Beside Go this is what happens to each job that is for Go.
            if is_refused && ends == "left" {
                tell!(info);
            } else {
                tell!(warn);
            }
        }
        verdict_of(&ended, self.text, job_of)
    }
}

/// Go's `handler.JobTimeout(time.Second*60*10)` for `process_torrent`.
const DEFAULT_JOB_TIMEOUT: Duration = Duration::from_secs(600);
/// Go's `handler.New` default `CheckInterval`.
const DEFAULT_CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// How long a job that went back as it was stays excluded from this worker's claims,
/// unless its reason [lasts](AbstainReason::lasts).
const DEFAULT_ABSTAIN_COOLOFF: Duration = Duration::from_secs(600);
/// Upper bound on the jobs that are excluded.
const DEFAULT_MAX_EXCLUDED: usize = 1_024;
/// How long the database has to say which torrents are blocked.
const LONGEST_QUESTION: Duration = Duration::from_secs(60);
/// How long an in-flight job may keep running after shutdown is requested.
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(20);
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

/// The `reason` of `outcome="error"` if PostgreSQL refused to settle the job.
const SETTLE_REFUSED: &str = "settle_refused";

/// The sole-failure `class` of a payload outside what the worker serves.
const SOLE_UNSUPPORTED: &str = "unsupported";
/// The sole-failure `class` of a job a retry would refuse again.
const SOLE_DETERMINISTIC: &str = "deterministic";

/// What is noted during a poll, for its counters.
struct JobNotes {
    polled: Instant,
    /// When the job was claimed, if its handler ran.
    claimed: OnceLock<Instant>,
    /// Why the handler refused the job, if it did.
    refused: OnceLock<AbstainReason>,
    /// PostgreSQL refused to settle the job.
    settle_refused: OnceLock<()>,
    /// How many torrents go into a new job, if there are any.
    put_back: OnceLock<PutBack>,
    /// The job's torrents could not be deleted, or their hashes not be blocked.
    deletion_failed: OnceLock<()>,
}

/// The torrents that go into a new job because they were not written.
#[derive(Clone, Copy)]
struct PutBack {
    torrents: usize,
    /// Those that were to be deleted, and of which only a source was being written.
    scraped: usize,
}

impl JobNotes {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            polled: Instant::now(),
            claimed: OnceLock::new(),
            refused: OnceLock::new(),
            settle_refused: OnceLock::new(),
            put_back: OnceLock::new(),
            deletion_failed: OnceLock::new(),
        })
    }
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
    /// What the liveness check allows beyond each wait's own bound, for
    /// scheduling. The check goes stale once a wait outlives its bound by this
    /// much: a claim or a settle past its 45 s, a job past the job timeout, or
    /// an idle sleep past its poll
    /// ([`DEFAULT_LIVENESS_SLACK`]).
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
            liveness_slack: DEFAULT_LIVENESS_SLACK,
        }
    }
}

/// One serial persisting `process_torrent` consumer; only classification
/// within a job is parallel (see [`Materializer::with_classify_parallelism`]).
pub struct ProcessTorrentWorker {
    store: QueueStore,
    materializer: Arc<Materializer>,
    config: ProcessTorrentWorkerConfig,
    excluded: Mutex<Vec<Exclusion>>,
    /// The queue's only consumer has warned that its exclusion list is full.
    excluded_full: AtomicBool,
    metrics: Option<IntCounterVec>,
    sole: Option<SoleMetrics>,
    put_back: Option<IntCounterVec>,
    already_blocked: Option<IntCounter>,
    blocking_failures: Option<IntCounterVec>,
    progress: Option<ProgressMetrics>,
    counts: WorkerCounts,
    liveness: Arc<WorkerLiveness>,
}

/// A job that this worker does not claim.
struct Exclusion {
    job_id: String,
    /// `None` for as long as the process runs.
    until: Option<Instant>,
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
    /// A poll completed; `job` is its job's outcome label, if it had one, and
    /// ran since `claimed`.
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

impl ProcessTorrentWorker {
    #[must_use]
    pub fn new(
        store: QueueStore,
        materializer: Materializer,
        config: ProcessTorrentWorkerConfig,
    ) -> Self {
        let liveness = Arc::new(WorkerLiveness::new(config.liveness_slack));
        Self {
            store,
            materializer: Arc::new(materializer),
            config,
            excluded: Mutex::default(),
            excluded_full: AtomicBool::new(false),
            metrics: None,
            sole: None,
            put_back: None,
            already_blocked: None,
            blocking_failures: None,
            progress: None,
            counts: WorkerCounts::new(PROCESS_TORRENT),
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

    /// Count database errors and dropped jobs in `counts`, which the program
    /// registered.
    #[must_use]
    pub fn with_queue_counts(mut self, counts: WorkerCounts) -> Self {
        self.counts = counts;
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
    pub fn with_put_back_metric(mut self, put_back: IntCounterVec) -> Self {
        self.put_back = Some(put_back);
        self
    }

    /// Count the missing torrents that were blocked (see
    /// [`register_already_blocked_metric`]).
    #[must_use]
    pub fn with_already_blocked_metric(mut self, already_blocked: IntCounter) -> Self {
        self.already_blocked = Some(already_blocked);
        self
    }

    /// Count the deletions that failed, by `op` and `sqlstate_class` (see
    /// [`register_blocking_failure_metrics`]).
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
        ProcessTorrentAdmission::of(Abilities {
            live: self.materializer.is_live(),
            sole: self.config.sole,
            organic_max_priority: self.config.organic_max_priority,
        })
    }

    /// Claim, run, and settle at most one admitted job, without the loop.
    ///
    /// A database error is logged and counted before it is returned.
    pub async fn run_once(&self) -> Result<AdmittedConsumeOutcome, QueuePgError> {
        poll_once(self.store.pool(), &self.polls(), &self.pace(), &self.counts).await
    }

    /// Take jobs until `shutdown` resolves, as [`work`] says.
    ///
    /// Side effects that a dropped job has already committed stay, and its next
    /// run redoes them, as when Go cancels its queue context on a stop.
    pub async fn run_until<S>(&self, shutdown: S)
    where
        S: Future<Output = ()>,
    {
        let (polls, pace) = (self.polls(), self.pace());
        work(
            self.store.pool(),
            &polls,
            &pace,
            &self.counts,
            None,
            shutdown,
        )
        .await;
    }

    fn polls(&self) -> Polls<'_> {
        Polls {
            worker: self,
            admission: self.admission(),
            notes: Mutex::new(JobNotes::new()),
        }
    }

    fn pace(&self) -> Pace {
        let config = &self.config;
        Pace {
            check_interval: config.check_interval,
            check_jitter: config.check_jitter,
            job_timeout: config.job_timeout,
            stop_grace: config.shutdown_grace,
        }
    }

    /// How the job ends. If it is refused, `notes` get the reason.
    async fn process(
        &self,
        job: &DequeuedJob,
        admission: ProcessTorrentAdmission,
        notes: &JobNotes,
    ) -> JobVerdict {
        let consumer = admission.consumer();
        let params = match read_payload(&job.payload, consumer) {
            Ok(params) => params,
            // Nobody can say which torrents it names.
            Err(error) => {
                let nothing = ProcessTorrentParams::default();
                return Stopped::by_payload(&error, consumer)
                    .verdict(job, &nothing, consumer, notes);
            }
        };
        match self.write(job, &params, admission, notes).await {
            Ok((ended, failures)) => {
                let text = format!("{GO_HANDLER_ERROR_PREFIX}{failures}");
                verdict_of(&ended, text, job_of)
            }
            Err(stopped) => stopped.verdict(job, &params, consumer, notes),
        }
    }

    /// Classifies the torrents of the job and writes what became of them. Returns how the
    /// job ends, and the errors of those that failed. Or nothing is written.
    async fn write<'a>(
        &self,
        job: &DequeuedJob,
        params: &'a ProcessTorrentParams,
        admission: ProcessTorrentAdmission,
        notes: &JobNotes,
    ) -> Result<(Plan<&'a ProcessTorrentParams>, WriterFailures), Stopped> {
        let consumer = admission.consumer();
        let pool = self.store.pool();
        let asked = job_plan(params, job.priority);
        let plan = if self.materializer.is_live() {
            load_live_writer_plan(pool, &self.materializer, params, admission).await
        } else {
            load_writer_plan(pool, &self.materializer, params).await
        };
        let mut plan = plan.map_err(|error| Stopped::by_plan_error(&error, consumer))?;
        if let Err(error) = self.finish_blocked(job, &mut plan).await {
            let (cause, sqlstate) = blocking_cause(&error);
            let op = self.count_blocking_failure(&error, sqlstate.as_deref());
            tracing::error!(
                job_id = %job.id,
                op,
                sqlstate = sqlstate.as_deref(),
                error = %cause,
                "asking whether the missing torrents of a process_torrent job are blocked failed"
            );
            return Err(Stopped::for_now(&cause));
        }
        let (ended, scraped) = match persist_for_job(pool, asked, &plan).await {
            Ok(written) => written,
            Err(PersistError::Blocking(error)) => {
                return Err(self.deletion_failure(&job.id, &error, notes));
            }
            Err(error) => {
                let is_commit = matches!(error, PersistError::Commit(_));
                return Err(
                    match persist_stop(false, false, is_commit, error.is_about_the_data(), consumer)
                    {
                        PersistStop::RefusedUnnamed(reason) => {
                            Stopped::by_limit(Refusal::Unnamed, reason, &error, consumer)
                        }
                        PersistStop::UnknownCommit => Stopped::by_commit(&error),
                        PersistStop::NotNow(reason) => Stopped::not_now(reason, error.to_string()),
                        PersistStop::Transient => Stopped::for_now(&error),
                    },
                );
            }
        };
        if let Verdict::Done(children) = ended.verdict() {
            for child in children.iter().filter(|child| child.why() == Why::Changed) {
                let torrents = child.torrents().len();
                let _ = notes.put_back.set(PutBack { torrents, scraped });
            }
        }
        Ok((ended, plan.failures().clone()))
    }

    /// Takes the job's missing torrents for done that are blocked. This job, or
    /// another one, has deleted them, and nobody is to bring them back.
    ///
    /// The filter can take a hash for blocked that is not, so this is logged. It is
    /// harmless: the torrent is missing in any case. It can also forget one. Then the
    /// torrent counts as missing.
    async fn finish_blocked(
        &self,
        job: &DequeuedJob,
        plan: &mut WriterPlan,
    ) -> Result<(), BlockError> {
        let missing = plan.missing();
        if missing.is_empty() {
            return Ok(());
        }
        // Without an answer the job is tried again: nobody knows then whether its torrents are done.
        let until = tokio::time::Instant::now() + LONGEST_QUESTION;
        let done = blocked(Reader::until(self.store.pool(), until), &missing).await?;
        if done.is_empty() {
            return Ok(());
        }
        tracing::info!(
            job_id = %job.id,
            torrents = done.len(),
            "torrents of a process_torrent job are missing because they were deleted and blocked"
        );
        if let Some(already_blocked) = &self.already_blocked {
            already_blocked.inc_by(u64::try_from(done.len()).unwrap_or(u64::MAX));
        }
        plan.are_done(&done);
        Ok(())
    }

    /// Nothing was deleted, blocked or written, or nobody knows whether it was. Go's text
    /// leaves out the cause.
    fn deletion_failure(&self, job_id: &str, error: &BlockError, notes: &JobNotes) -> Stopped {
        let (cause, sqlstate) = blocking_cause(error);
        let op = self.count_blocking_failure(error, sqlstate.as_deref());
        let decision = persist_stop(
            true,
            matches!(error, BlockError::Locked { .. }),
            matches!(error, BlockError::Commit(_)),
            false,
            Consumer::Sole,
        );
        if let PersistStop::NotNow(reason) = decision {
            return Stopped::not_now(reason, cause);
        }
        tracing::error!(
            job_id = %job_id,
            op,
            sqlstate = sqlstate.as_deref(),
            error = %cause,
            "blocking whole-torrent deletes failed"
        );
        let _ = notes.deletion_failed.set(());
        let text = format!("blocking whole-torrent deletes failed: {cause}");
        match decision {
            PersistStop::UnknownCommit => Stopped::by_commit(&text),
            PersistStop::Transient | PersistStop::RefusedUnnamed(_) | PersistStop::NotNow(_) => {
                Stopped::for_now(&text)
            }
        }
    }

    /// Count `error` by its step and SQLSTATE class. Returns its `op` label.
    fn count_blocking_failure(&self, error: &BlockError, sqlstate: Option<&str>) -> &'static str {
        let op = error.step().label();
        if let Some(blocking_failures) = &self.blocking_failures {
            blocking_failures
                .with_label_values(&[op, sqlstate_class(sqlstate)])
                .inc();
        }
        op
    }

    /// The ids this worker's next claim skips.
    fn excluded_ids(&self) -> Vec<String> {
        let mut excluded = self.excluded.lock().expect("exclusion list lock");
        let now = Instant::now();
        excluded.retain(|exclusion| exclusion.until.is_none_or(|until| now < until));
        (excluded.iter())
            .map(|exclusion| exclusion.job_id.clone())
            .collect()
    }

    /// Exclude a job that went back as it was from this worker's claims, and whether
    /// it was. A full list forgets no entry: a forgotten row is the first one the
    /// next claim would take, so the claims would cycle over the backlog
    /// without end. It leaves the job unexcluded instead, and warns the first
    /// time it is full.
    fn exclude(&self, job_id: &str, for_good: bool) -> bool {
        let mut excluded = self.excluded.lock().expect("exclusion list lock");
        let recorded = excluded.len() < self.config.max_excluded;
        if recorded {
            excluded.push(Exclusion {
                job_id: job_id.to_owned(),
                until: (!for_good).then(|| Instant::now() + self.config.abstain_cooloff),
            });
        }
        if excluded.len() >= self.config.max_excluded
            && !self.excluded_full.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(
                max_excluded = self.config.max_excluded,
                "process_torrent exclusion list is full; each further abstention or refused settle is followed by a check interval's sleep"
            );
        }
        recorded
    }

    /// Count and log how a poll ended.
    fn observe(&self, outcome: &Result<AdmittedConsumeOutcome, QueuePgError>, notes: &JobNotes) {
        match outcome {
            Ok(outcome) => self.observe_job(outcome, notes),
            // The loop has logged it.
            Err(_) => {
                let refused = notes.settle_refused.get();
                let reason = refused.map_or("", |()| SETTLE_REFUSED);
                self.count("error", reason);
            }
        }
        if let Some(progress) = &self.progress {
            // A job past its deadline settles without running its handler:
            // its duration runs from the poll's start.
            progress.observe(
                outcome.as_ref().ok().and_then(job_outcome),
                notes.claimed.get().copied().unwrap_or(notes.polled),
            );
        }
    }

    fn observe_job(&self, outcome: &AdmittedConsumeOutcome, notes: &JobNotes) {
        let refused = notes.refused.get().copied();
        let label = match outcome {
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => return,
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job })
            // Only a batch job ends like this.
            | AdmittedConsumeOutcome::Enqueued { job, .. } => {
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
            AdmittedConsumeOutcome::Abstained { .. } => {
                // Only the handler abstains, and it always records why.
                let reason = refused.unwrap_or(AbstainReason::Unsupported);
                return self.count("abstained", reason.label());
            }
        };
        let reason = notes.deletion_failed.get().map_or("", |()| DELETION);
        self.count(label, reason);
    }

    /// Count and log what a processed job has left for another one. A torrent that
    /// is written all the time, and so never settles, shows here.
    fn observe_processed(&self, job: &DequeuedJob, notes: &JobNotes) {
        tracing::info!(job_id = %job.id, retries = job.retries, "process_torrent job processed");
        let Some(PutBack { torrents, scraped }) = notes.put_back.get().copied() else {
            return;
        };
        tracing::info!(
            job_id = %job.id,
            torrents,
            scraped,
            "torrents changed while their process_torrent job was running; a new job classifies them again"
        );
        if let Some(put_back) = &self.put_back {
            for (reason, torrents) in [(CHANGED, torrents - scraped), (SCRAPED, scraped)] {
                let torrents = u64::try_from(torrents).unwrap_or(u64::MAX);
                put_back.with_label_values(&[reason]).inc_by(torrents);
            }
        }
    }

    fn count(&self, outcome: &str, reason: &str) {
        if let Some(metrics) = &self.metrics {
            metrics.with_label_values(&[outcome, reason]).inc();
        }
    }
}

/// What the loop asks of the worker, for one run of the loop.
struct Polls<'a> {
    worker: &'a ProcessTorrentWorker,
    admission: ProcessTorrentAdmission,
    /// The notes of the poll that runs now, or of the last one.
    notes: Mutex<Arc<JobNotes>>,
}

impl Polls<'_> {
    fn notes(&self) -> Arc<JobNotes> {
        Arc::clone(&self.notes.lock().expect("notes lock"))
    }
}

impl QueueWork for Polls<'_> {
    fn claim(&self) -> Claim<'_> {
        Claim::ProcessTorrent {
            admission: self.admission,
            excluded_ids: self.worker.excluded_ids(),
        }
    }

    async fn handle(&self, job: DequeuedJob) -> JobVerdict {
        let notes = self.notes();
        self.worker.process(&job, self.admission, &notes).await
    }

    fn timed_out(&self, limit: Duration) -> String {
        format!(
            "job exceeded its {} timeout: context deadline exceeded",
            go_duration(limit)
        )
    }

    fn refused(&self, job_id: &str, by: RefusedBy) -> Refused {
        let notes = self.notes();
        let for_good = match by {
            RefusedBy::Handler => {
                // It has just noted why, for this job and no other.
                let reason = notes.refused.get().copied();
                let reason = reason.unwrap_or(AbstainReason::Unsupported);
                reason.lasts(self.admission.consumer())
            }
            RefusedBy::PostgreSql => {
                let _ = notes.settle_refused.set(());
                // Nobody else would do the job.
                false
            }
        };
        if self.worker.exclude(job_id, for_good) {
            Refused::Remembered
        } else {
            Refused::NotRemembered
        }
    }

    fn seen(&self, event: Event<'_>) {
        let ProcessTorrentWorker {
            liveness, config, ..
        } = self.worker;
        match event {
            Event::Polls { until } => {
                *self.notes.lock().expect("notes lock") = JobNotes::new();
                liveness.arm_until(WorkerPhase::Claiming, Some(until));
            }
            Event::Claimed(job) => {
                let _ = self.notes().claimed.set(Instant::now());
                liveness.arm_job(&job.id, config.job_timeout);
                tracing::info!(
                    job_id = %job.id,
                    priority = job.priority,
                    retries = job.retries,
                    "claimed process_torrent job"
                );
            }
            Event::Settles { until } => liveness.arm_until(WorkerPhase::Settling, Some(until)),
            Event::Polled(outcome) => self.worker.observe(outcome, &self.notes()),
            Event::Pauses { until } => liveness.arm_until(WorkerPhase::Idle, Some(until)),
            // This worker does not delete the finished jobs.
            Event::CleansUp => {}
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
            "process_torrent jobs claimed by the Rust worker, by outcome, and abstained ones by reason (payload, hint, ambiguous, resolver, conflict, unsupported, filter = the filter of blocked torrents stays locked); a retry or a failure has the reason `deletion` if torrents could not be deleted and blocked; `error` counts attempts that failed with a database error, with the reason `settle_refused` if PostgreSQL refused to settle the job, which is then left alone for a while",
        ),
        &["outcome", "reason"],
    )?;
    // An alert on an increase would miss the first error of a series that is new.
    for reason in ["", SETTLE_REFUSED] {
        counter.with_label_values(&["error", reason]);
    }
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

/// The `reason` of a torrent that was put back because it was written, or was being
/// written.
const CHANGED: &str = "changed";
/// The `reason` of one that was to be deleted while somebody was writing one of its
/// sources, as the crawler does for each scrape.
const SCRAPED: &str = "scraped";

/// Register the counter of torrents that were put back into the queue, by `reason`: they
/// changed while their job was running, or were scraped when it was about to delete them.
/// A torrent counts each time.
pub fn register_put_back_metric(
    registry: &prometheus::Registry,
) -> Result<IntCounterVec, prometheus::Error> {
    let counter = IntCounterVec::new(
        prometheus::Opts::new(
            "bitmagnet_process_torrent_worker_put_back_torrents_total",
            "torrents that somebody was writing while a process_torrent job of the Rust worker had them, and that a new job classifies again",
        ),
        &["reason"],
    )?;
    for reason in [CHANGED, SCRAPED] {
        counter.with_label_values(&[reason]);
    }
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

/// Register the counter of missing torrents that the worker took for done.
pub fn register_already_blocked_metric(
    registry: &prometheus::Registry,
) -> Result<IntCounter, prometheus::Error> {
    let counter = IntCounter::new(
        "bitmagnet_process_torrent_worker_already_blocked_torrents_total",
        "torrents of process_torrent jobs that were missing because they had been deleted and blocked, for example by an earlier attempt of the job",
    )?;
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

/// The `sqlstate_class` values of the blocking-failure counter. The first that a
/// SQLSTATE begins with is its class. A missing grant (`42501`) is kept apart from the
/// rest of class `42`, which is schema drift (`42P01`, `42703`, ...). After a lock that
/// was not free in time (`55P03`) the job is only put back. The others are connection,
/// transaction rollback, resources, and operator intervention.
const SQLSTATE_CLASSES: [&str; 7] = ["42501", "55P03", "08", "40", "42", "53", "57"];
/// The `sqlstate_class` of any other SQLSTATE.
const OTHER_LABEL: &str = "other";
/// The `sqlstate_class` of a failure without a SQLSTATE.
const NO_SQLSTATE_LABEL: &str = "none";

fn sqlstate_class(sqlstate: Option<&str>) -> &'static str {
    sqlstate.map_or(NO_SQLSTATE_LABEL, |sqlstate| {
        SQLSTATE_CLASSES
            .into_iter()
            .find(|class| sqlstate.starts_with(class))
            .unwrap_or(OTHER_LABEL)
    })
}

/// Register the counter of deletions that failed in `registry`, with every label
/// pair at zero, so that the first failure is an increase.
pub fn register_blocking_failure_metrics(
    registry: &prometheus::Registry,
) -> Result<IntCounterVec, prometheus::Error> {
    let counter = IntCounterVec::new(
        prometheus::Opts::new(
            "bitmagnet_process_torrent_worker_blocking_failures_total",
            "attempts of process_torrent jobs that could not delete a torrent and block its hash, or not ask whether it is blocked, by failed step (transaction, delete_torrents, bloom_filter) and SQLSTATE class (08, 40, 42501 = missing grant, 42 = rest of class 42, 53, 55P03 = a lock that stays taken, so the job is only put back, 57, other, none)",
        ),
        &["op", "sqlstate_class"],
    )?;
    for op in BlockStep::ALL {
        for class in SQLSTATE_CLASSES
            .into_iter()
            .chain([OTHER_LABEL, NO_SQLSTATE_LABEL])
        {
            counter.with_label_values(&[op.label(), class]);
        }
    }
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

/// The `reason` of an attempt that failed because it could not delete its torrents
/// and block their hashes.
const DELETION: &str = "deletion";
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
        | AdmittedConsumeOutcome::Split { .. }
        | AdmittedConsumeOutcome::Enqueued { .. } => Some(processed),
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

/// The payload, if the worker serves it, or why it does not.
///
/// serde ignores a key it does not know, where Go may bind it, so the keys are checked
/// first, under every admission. The queue's only consumer claims any payload, so it
/// checks the whole organic admission, keys included.
///
/// Go's decoder is more lenient than serde (a `0x` hash prefix, JSON null for a slice,
/// case-insensitive keys), so a payload serde rejects may be one Go processes.
fn read_payload(payload: &str, consumer: Consumer) -> Result<ProcessTorrentParams, String> {
    match consumer {
        Consumer::Sole => check_organic_payload(payload).map_err(|error| error.to_string())?,
        Consumer::Shared => check_payload_key_set(payload).map_err(|error| error.to_string())?,
    }
    serde_json::from_str(payload).map_err(|error| error.to_string())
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
                let notes = JobNotes::new();
                let claimed = job(payload.clone());
                let verdict = worker.process(&claimed, admission, &notes).await;
                assert_eq!(notes.refused.get(), Some(&AbstainReason::Payload));
                match (verdict, admission) {
                    (JobVerdict::FailNow(failed), ProcessTorrentAdmission::Sole) => {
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
                    (JobVerdict::Abstain(abstained), _) => {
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
                    worker.process(&job(control), admission, &JobNotes::new()).await,
                    JobVerdict::Fail(ref error) if error.starts_with(GO_HANDLER_ERROR_PREFIX)
                ),
                "{admission:?}"
            );
        }
    }

    fn sole_refusal(
        job: &DequeuedJob,
        params: &ProcessTorrentParams,
        error: &WriterPlanError,
    ) -> (Option<AbstainReason>, JobVerdict) {
        let notes = JobNotes::new();
        let stopped = Stopped::by_plan_error(error, Consumer::Sole);
        let verdict = stopped.verdict(job, params, Consumer::Sole, &notes);
        (notes.refused.get().copied(), verdict)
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
                assert_eq!(
                    sole_refusal(&job, params, &error),
                    (None, JobVerdict::Fail(text.clone()))
                );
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
        let unnamed = &failed[3].0;
        let (_, JobVerdict::Split(split)) = sole_refusal(&job, &two, unnamed) else {
            panic!("two torrents, and nobody knows which one it is");
        };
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
                // A payload fails, however many torrents it names.
                let expected = if many && prefix != payload {
                    JobVerdict::Split(split.clone())
                } else {
                    JobVerdict::FailNow(text.clone())
                };
                let ended = sole_refusal(&job, params, &error);
                assert_eq!(ended, (Some(reason), expected), "{error} {params:?}");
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
                .collect::<bitmagnet_queue::JobTorrents>()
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
        let (Some(reason), JobVerdict::FailNow(text)) = sole_refusal(&job, &all, &error) else {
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
        let (Some(reason), JobVerdict::Split(jobs)) = sole_refusal(&job, &some, &error) else {
            panic!("one torrent is not refused");
        };
        assert_eq!(reason, AbstainReason::Ambiguous);
        let asked = jobs.iter().map(|job| {
            let payload: serde_json::Value = serde_json::from_str(&job.payload).unwrap();
            (payload["InfoHashes"].clone(), job.priority)
        });
        assert_eq!(
            asked.collect::<Vec<_>>(),
            [
                (serde_json::json!([other, hash]), 10),
                (serde_json::json!([third]), 10)
            ]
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

    #[test]
    fn the_errors_are_shown_before_there_is_one() {
        let registry = prometheus::Registry::new();
        register_worker_metrics(&registry).unwrap();
        let exposition = prometheus::TextEncoder::new()
            .encode_to_string(&registry.gather())
            .unwrap();
        for reason in ["", "settle_refused"] {
            let series = format!(
                "bitmagnet_process_torrent_worker_jobs_total{{outcome=\"error\",reason=\"{reason}\"}} 0\n"
            );
            assert!(exposition.contains(&series), "no {series}in {exposition}");
        }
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
        let job = a_job("job");
        for reason in [
            AbstainReason::Conflict,
            AbstainReason::Unsupported,
            AbstainReason::Conflict,
        ] {
            let notes = JobNotes::new();
            let _ = notes.refused.set(reason);
            let split = AdmittedConsumeOutcome::Split {
                job: job.clone(),
                children: 2,
            };
            worker.observe_job(&split, &notes);
        }
        assert_eq!(sole.split.with_label_values(&["conflict"]).get(), 2);
        assert_eq!(sole.split.with_label_values(&["unsupported"]).get(), 1);
        assert_eq!(jobs.with_label_values(&["processed", ""]).get(), 3);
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

    fn a_job(id: &str) -> DequeuedJob {
        DequeuedJob {
            id: id.to_owned(),
            fingerprint: String::new(),
            queue: bitmagnet_queue::PROCESS_TORRENT.to_owned(),
            original_status: bitmagnet_queue::QueueJobStatus::Pending,
            payload: String::new(),
            retries: 0,
            max_retries: 2,
            priority: 0,
        }
    }

    #[test]
    fn sqlstates_count_by_named_class() {
        for (sqlstate, class) in [
            (Some("08006"), "08"),
            (Some("40001"), "40"),
            (Some("42501"), "42501"),
            (Some("42P01"), "42"),
            (Some("42703"), "42"),
            (Some("55P03"), "55P03"),
            (Some("55006"), "other"),
            (Some("53100"), "53"),
            (Some("57014"), "57"),
            (Some("23505"), "other"),
            (None, "none"),
        ] {
            assert_eq!(sqlstate_class(sqlstate), class, "{sqlstate:?}");
        }
    }

    /// A filter that stays locked is no failure of the job. Any other cause is, with
    /// Go's text, and shows in the counter. Neither deletes the torrents, so both count
    /// as deletions that failed. `worker_pg` has the causes that only
    /// PostgreSQL gives.
    #[tokio::test]
    async fn only_a_locked_filter_does_not_fail_the_job() {
        let registry = prometheus::Registry::new();
        let jobs = register_worker_metrics(&registry).unwrap();
        let failures = register_blocking_failure_metrics(&registry).unwrap();
        let worker = idle_worker(Duration::from_secs(1))
            .with_metrics(jobs.clone())
            .with_blocking_failure_metrics(failures.clone());
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&buffer);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || Capture(Arc::clone(&sink)))
            .finish();
        let notes = JobNotes::new();
        let (locked, broken) = tracing::subscriber::with_default(subscriber, || {
            // A callsite's interest cached before this subscriber existed, on
            // another test's thread, would hide its lines.
            tracing::callsite::rebuild_interest_cache();
            let locked = BlockError::Locked {
                step: BlockStep::BloomFilter,
                source: sqlx::Error::PoolTimedOut,
            };
            let nothing = ProcessTorrentParams::default();
            let ends = |job: &str, stopped: Stopped| {
                stopped.verdict(&a_job(job), &nothing, Consumer::Sole, &notes)
            };
            let locked = ends("job-1", worker.deletion_failure("job-1", &locked, &notes));
            assert!(notes.deletion_failed.get().is_none());
            let broken = BlockError::Filter {
                step: "read",
                source: sqlx::Error::PoolClosed,
            };
            (
                locked,
                ends("job-2", worker.deletion_failure("job-2", &broken, &notes)),
            )
        });

        assert!(matches!(locked, JobVerdict::Abstain(_)), "{locked:?}");
        assert_eq!(notes.refused.get(), Some(&AbstainReason::Filter));
        let cause = format!(
            "failed to read the filter of blocked torrents: {}",
            sqlx::Error::PoolClosed
        );
        let text = "blocking whole-torrent deletes failed";
        let failure = format!("job failed to process: {text}: {cause}");
        assert_eq!(broken, JobVerdict::Fail(failure.clone()));
        let log = String::from_utf8(buffer.lock().expect("capture lock").clone()).unwrap();
        let lines: Vec<_> = log.lines().map(str::trim_start).collect();
        assert_eq!(lines.len(), 2, "{log}");
        assert!(lines[0].starts_with("WARN ") && lines[0].contains("job_id=job-1"));
        let line = format!("{text} job_id=job-2 op=\"bloom_filter\" error={cause}");
        assert!(
            lines[1].starts_with("ERROR ") && lines[1].ends_with(&line),
            "{log}"
        );
        assert_eq!(
            failures.with_label_values(&["bloom_filter", "none"]).get(),
            2
        );

        let outcome = AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed {
            job: a_job("job-2"),
            error: failure,
        });
        worker.observe_job(&outcome, &notes);
        assert_eq!(jobs.with_label_values(&["failed", "deletion"]).get(), 1);
    }

    /// The queue's only consumer leaves a job alone for good if TMDB has refused its
    /// key. A locked filter is free again some time, and then the job is taken again.
    #[tokio::test]
    async fn a_job_is_left_alone_for_as_long_as_its_reason_lasts() {
        let excluded_after_the_cooloff = |sole: bool| {
            let mut worker = idle_worker_with(ProcessTorrentWorkerConfig {
                abstain_cooloff: Duration::ZERO,
                sole,
                ..ProcessTorrentWorkerConfig::default()
            });
            let live = Materializer::from_core_with_resolver(
                Arc::new(bitmagnet_classifier::NullContentResolver),
                tokio::runtime::Handle::current(),
            );
            worker.materializer = Arc::new(live.expect("a live materializer"));
            let consumer = worker.polls().admission.consumer();
            assert_eq!(consumer == Consumer::Sole, sole);
            for (job, reason) in [
                ("refused key", AbstainReason::Resolver),
                ("locked filter", AbstainReason::Filter),
            ] {
                assert!(worker.exclude(job, reason.lasts(consumer)));
            }
            worker.excluded_ids()
        };
        assert_eq!(excluded_after_the_cooloff(true), ["refused key"]);
        assert!(excluded_after_the_cooloff(false).is_empty());

        let worker = idle_worker(Duration::from_secs(1));
        assert!(worker.exclude(
            "locked filter",
            AbstainReason::Filter.lasts(Consumer::Shared)
        ));
        assert_eq!(worker.excluded_ids(), ["locked filter"]);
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
            config,
        )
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
    /// claim that waits out the pool's acquire timeout, and an idle sleep much
    /// longer than the slack.
    #[tokio::test(start_paused = true)]
    async fn the_loop_stays_live_through_slow_claims_and_long_sleeps() {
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
    }

    /// A claim and a settle can each take their whole time, also if no handler runs
    /// between them because the job's deadline has passed.
    #[tokio::test(start_paused = true)]
    async fn the_claim_and_the_settle_each_have_their_own_time() {
        let worker = unreachable_worker(
            Duration::from_secs(5),
            ProcessTorrentWorkerConfig::default(),
        );
        let (polls, liveness) = (worker.polls(), worker.liveness());
        let within = Duration::from_secs(45);
        let most = within + DEFAULT_LIVENESS_SLACK;
        for (event, phase) in [
            (
                Event::Polls {
                    until: Instant::now() + within,
                },
                "claiming",
            ),
            (
                Event::Settles {
                    until: Instant::now() + within + most,
                },
                "settling",
            ),
        ] {
            polls.seen(event);
            tokio::time::advance(most).await;
            let check = liveness.check();
            assert!(
                check
                    .as_ref()
                    .is_ok_and(|text| text.starts_with(&format!("ok: {phase}"))),
                "{check:?}"
            );
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(liveness.check().is_err(), "nothing has moved for too long");
    }

    /// A server that takes connections and never says a word. The loop goes on by itself
    /// once there is an answer, so a restart would not help, and the check stays live.
    ///
    /// The counters show it. An alert can ask for three failed attempts in five minutes,
    /// and that nothing else becomes of any.
    #[tokio::test(start_paused = true)]
    async fn a_database_that_is_silent_for_an_hour_shows_in_the_errors_only() {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = server.local_addr().unwrap();
        tokio::spawn(async move {
            let mut taken = Vec::new();
            while let Ok(connection) = server.accept().await {
                taken.push(connection);
            }
        });
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy(&format!("postgres://postgres@{address}/silent"))
            .expect("lazy pool");
        let registry = prometheus::Registry::new();
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool),
            Materializer::from_core().expect("compile embedded classifier"),
            ProcessTorrentWorkerConfig::default(),
        )
        .with_queue_counts(WorkerCounts::register(&registry, PROCESS_TORRENT).unwrap())
        .with_metrics(register_worker_metrics(&registry).unwrap());
        let counted = |name: &str, only: &[&str]| -> f64 {
            let families = registry.gather();
            let family = families.iter().find(|family| family.name() == name);
            let counts = family.expect(name).get_metric().iter();
            let wanted = counts.filter(|count| {
                let mut labels = count.get_label().iter();
                only.is_empty() || labels.any(|label| only == [label.name(), label.value()])
            });
            wanted.map(|count| count.get_counter().value()).sum()
        };

        let liveness = worker.liveness();
        let watches = async {
            let mut errors = Vec::new();
            for _ in 0..12 {
                for _ in 0..300 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let check = liveness.check();
                    assert!(check.is_ok(), "{check:?}");
                }
                let attempts = "bitmagnet_process_torrent_worker_jobs_total";
                let failed = counted(attempts, &["outcome", "error"]);
                assert_eq!(
                    counted(attempts, &[]),
                    failed,
                    "an attempt that did not fail"
                );
                let all = counted("bitmagnet_queue_worker_database_errors_total", &[]);
                assert_eq!(all, failed);
                errors.push(failed);
            }
            errors
        };
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (errors, ()) = tokio::join!(
            async {
                let errors = watches.await;
                stop.send(()).unwrap();
                errors
            },
            worker.run_until(async { stopped.await.unwrap() })
        );
        for (before, after) in errors.iter().zip(&errors[1..]) {
            assert!(after - before >= 3.0, "{errors:?}");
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
    /// Here something blocks the loop's thread in its idle sleep, until the check has
    /// turned stale.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wait_past_its_bound_is_stale_until_the_loop_moves_on() {
        let worker = unreachable_worker(
            Duration::from_millis(1),
            ProcessTorrentWorkerConfig {
                check_interval: Duration::from_millis(200),
                liveness_slack: Duration::from_millis(100),
                ..ProcessTorrentWorkerConfig::default()
            },
        );
        let is_idle = |check: &Result<String, String>| {
            check
                .as_ref()
                .is_ok_and(|text| text.starts_with("ok: idle"))
        };
        let (block, blocked) = tokio::sync::oneshot::channel::<()>();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        // The loop runs on this thread; the sampler on the runtime's workers.
        let sampler = {
            let liveness = worker.liveness();
            tokio::spawn(async move {
                blocked.await.unwrap();
                let stale = first_check(&liveness, Result::is_err).await;
                release.send(()).unwrap();
                let _ = first_check(&liveness, is_idle).await;
                stop.send(()).unwrap();
                stale
            })
        };
        let liveness = worker.liveness();
        worker
            .run_until(async {
                let _ = first_check(&liveness, is_idle).await;
                block.send(()).unwrap();
                // Keeps the loop's thread, and not only this future.
                let _ = released.recv();
                let _ = stopped.await;
            })
            .await;

        let stale = sampler.await.unwrap();
        assert!(
            stale
                .as_ref()
                .is_err_and(|text| text.starts_with("stale: idle, progress overdue by ")),
            "{stale:?}"
        );
    }
}

#[cfg(kani)]
mod proofs {
    use super::{commit_stop, persist_stop, plan_stop, AbstainReason, PersistStop, PlanStop};
    use bitmagnet_job_plan::{Consumer, Job, Plan, Refusal, Stop, Verdict};

    fn any_consumer() -> Consumer {
        if kani::any() {
            Consumer::Sole
        } else {
            Consumer::Shared
        }
    }

    fn any_reason() -> AbstainReason {
        match kani::any::<u8>() {
            0 => AbstainReason::Payload,
            1 => AbstainReason::Hint,
            2 => AbstainReason::Ambiguous,
            3 => AbstainReason::Resolver,
            4 => AbstainReason::Conflict,
            5 => AbstainReason::Unsupported,
            _ => AbstainReason::Filter,
        }
    }

    /// Empty slice keeps CBMC heap-free while exercising the real `Job::new` + `Job::stopped`
    /// verdict transitions; non-empty jobs of every size (with duplicates and splits) are proven
    /// unboundedly in `bitmagnet-proofs/JobPlan` (`Promises.lean` and `Refinement.lean`).
    fn assert_stopped_verdict(consumer: Consumer, plan: &Plan<u8>) {
        assert_eq!(
            *plan.options(),
            42,
            "stopped plan must preserve parent options"
        );
        assert!(
            !matches!(plan.verdict(), Verdict::Done(_)),
            "a stopped non-splittable job must never mark work Done"
        );
        if matches!(plan.verdict(), Verdict::Failed) {
            assert!(
                matches!(consumer, Consumer::Sole),
                "only a sole consumer may fail a stopped job for good"
            );
        }
    }

    #[kani::proof]
    fn plan_stop_never_refuses_transient_or_sole_cancellation() {
        let is_transient: bool = kani::any();
        let is_resolver: bool = kani::any();
        let is_cancelled_or_pool: bool = kani::any();
        let is_torrents_refused: bool = kani::any();
        let reason = any_reason();
        let consumer = any_consumer();

        let decision = plan_stop(
            is_transient,
            is_resolver,
            is_cancelled_or_pool,
            is_torrents_refused,
            reason,
            consumer,
        );

        if is_transient {
            assert!(
                matches!(decision, PlanStop::Transient),
                "transient plan errors must always retry, never refuse or abstain"
            );
        } else if is_resolver {
            assert!(
                matches!(decision, PlanStop::NotNow(_)),
                "resolver failures must abstain as NotNow"
            );
        } else if is_cancelled_or_pool && matches!(consumer, Consumer::Sole) {
            assert!(
                matches!(decision, PlanStop::Transient),
                "sole worker cancellation or classify pool failure must retry, never refuse"
            );
        } else if matches!(reason, AbstainReason::Payload) && matches!(consumer, Consumer::Sole) {
            assert!(
                matches!(decision, PlanStop::RefusedPayload(AbstainReason::Payload)),
                "sole worker payload refusal must map to RefusedPayload"
            );
        } else if is_torrents_refused {
            assert!(
                matches!(decision, PlanStop::RefusedTorrents(_)),
                "per-torrent refusals must preserve RefusedTorrents instead of collapsing"
            );
        } else {
            assert!(
                matches!(decision, PlanStop::RefusedUnnamed(_)),
                "non-transient whole-job limits must map to RefusedUnnamed"
            );
        }

        kani::cover!(matches!(decision, PlanStop::Transient));
        kani::cover!(matches!(decision, PlanStop::NotNow(_)));
        kani::cover!(matches!(decision, PlanStop::RefusedPayload(_)));
        kani::cover!(matches!(decision, PlanStop::RefusedTorrents(_)));
        kani::cover!(matches!(decision, PlanStop::RefusedUnnamed(_)));
    }

    #[kani::proof]
    fn abstain_reason_lasts_only_for_sole_resolver() {
        let reason = any_reason();
        let consumer = any_consumer();
        let lasts = reason.lasts(consumer);

        assert!(
            lasts == (reason == AbstainReason::Resolver && consumer == Consumer::Sole),
            "only a sole worker's resolver failure may permanently exclude a job"
        );

        kani::cover!(lasts);
        kani::cover!(!lasts && consumer == Consumer::Sole);
        kani::cover!(!lasts && consumer == Consumer::Shared);
    }

    #[kani::proof]
    #[kani::unwind(3)]
    fn unknown_commit_and_worker_stops_never_lose_torrents() {
        let consumer = any_consumer();
        let is_transient: bool = kani::any();
        let is_resolver: bool = kani::any();
        let is_cancelled_or_pool: bool = kani::any();
        let is_torrents_refused: bool = kani::any();
        let reason = any_reason();

        // Unknown commit must always produce Stop::Unknown so bitmagnet-job-plan retries every torrent.
        let commit = commit_stop();
        assert!(
            matches!(commit, Stop::Unknown),
            "an unknown commit outcome must always retry the job"
        );
        let commit_plan = Job::new(&[], 7, 42u8).stopped(commit, consumer);
        assert!(
            matches!(commit_plan.verdict(), Verdict::Again),
            "an unknown commit must produce Verdict::Again"
        );
        assert_stopped_verdict(consumer, &commit_plan);

        let decision = plan_stop(
            is_transient,
            is_resolver,
            is_cancelled_or_pool,
            is_torrents_refused,
            reason,
            consumer,
        );

        // No transient error or sole cancellation may ever refuse a job, and a shared worker
        // never permanently excludes any abstained job.
        if is_transient
            || (!is_resolver && is_cancelled_or_pool && matches!(consumer, Consumer::Sole))
        {
            assert!(
                matches!(decision, PlanStop::Transient),
                "transient errors and sole cancellations must never refuse a job"
            );
        }
        if matches!(consumer, Consumer::Shared) {
            assert!(
                !reason.lasts(consumer),
                "a shared worker must never permanently exclude an abstained job"
            );
        }
        if matches!(decision, PlanStop::RefusedPayload(_)) {
            assert!(
                matches!(consumer, Consumer::Sole) && reason == AbstainReason::Payload,
                "RefusedPayload is only produced for a sole worker payload refusal"
            );
        }

        let stop = match decision {
            PlanStop::Transient => Stop::Transient,
            PlanStop::NotNow(_) => Stop::NotNow,
            PlanStop::RefusedPayload(_) => Stop::Refused(Refusal::Payload),
            PlanStop::RefusedTorrents(_) | PlanStop::RefusedUnnamed(_) => {
                Stop::Refused(Refusal::Unnamed)
            }
        };
        let plan = Job::new(&[], 7, 42u8).stopped(stop, consumer);
        assert_stopped_verdict(consumer, &plan);

        kani::cover!(matches!(decision, PlanStop::Transient));
        kani::cover!(matches!(decision, PlanStop::NotNow(_)));
        kani::cover!(matches!(decision, PlanStop::RefusedPayload(_)));
        kani::cover!(matches!(
            decision,
            PlanStop::RefusedTorrents(_) | PlanStop::RefusedUnnamed(_)
        ));
    }

    #[kani::proof]
    #[kani::unwind(3)]
    fn persist_stop_preserves_unknown_commits_and_never_loses_torrents() {
        let is_blocking: bool = kani::any();
        let is_blocking_locked: bool = kani::any();
        let is_commit: bool = kani::any();
        let is_about_the_data: bool = kani::any();
        let consumer = any_consumer();

        let decision = persist_stop(
            is_blocking,
            is_blocking_locked,
            is_commit,
            is_about_the_data,
            consumer,
        );

        if is_blocking {
            if is_blocking_locked {
                assert!(
                    matches!(decision, PersistStop::NotNow(AbstainReason::Filter)),
                    "a locked bloom filter must abstain as NotNow(Filter)"
                );
            } else if is_commit {
                assert!(
                    matches!(decision, PersistStop::UnknownCommit),
                    "a blocking commit error must map to UnknownCommit"
                );
            } else {
                assert!(
                    matches!(decision, PersistStop::Transient),
                    "other blocking errors must retry as Transient"
                );
            }
        } else if is_about_the_data && matches!(consumer, Consumer::Sole) {
            assert!(
                matches!(
                    decision,
                    PersistStop::RefusedUnnamed(AbstainReason::Unsupported)
                ),
                "sole worker data errors must refuse as RefusedUnnamed(Unsupported)"
            );
        } else if is_commit {
            assert!(
                matches!(decision, PersistStop::UnknownCommit),
                "a non-data commit error must map to UnknownCommit"
            );
        } else {
            assert!(
                matches!(decision, PersistStop::Transient),
                "other persistence errors must retry as Transient"
            );
        }

        let stop = match decision {
            PersistStop::Transient => Stop::Transient,
            PersistStop::UnknownCommit => commit_stop(),
            PersistStop::NotNow(_) => Stop::NotNow,
            PersistStop::RefusedUnnamed(_) => Stop::Refused(Refusal::Unnamed),
        };
        let plan = Job::new(&[], 7, 42u8).stopped(stop, consumer);
        assert_stopped_verdict(consumer, &plan);
        if matches!(decision, PersistStop::UnknownCommit) {
            assert!(
                matches!(plan.verdict(), Verdict::Again),
                "UnknownCommit must always retry the entire parent job"
            );
        }

        kani::cover!(matches!(decision, PersistStop::Transient));
        kani::cover!(matches!(decision, PersistStop::UnknownCommit));
        kani::cover!(matches!(
            decision,
            PersistStop::NotNow(AbstainReason::Filter)
        ));
        kani::cover!(matches!(
            decision,
            PersistStop::RefusedUnnamed(AbstainReason::Unsupported)
        ));
        kani::cover!(matches!(plan.verdict(), Verdict::Again));
        kani::cover!(matches!(plan.verdict(), Verdict::Leave));
        kani::cover!(matches!(plan.verdict(), Verdict::Failed));
    }
}
