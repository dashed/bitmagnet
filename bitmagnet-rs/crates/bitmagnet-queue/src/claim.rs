//! The claim-and-settle transaction, shared by every consumer of `queue_jobs`.
//!
//! Go's `serverHandler.handleJob` (`internal/queue/server/server.go`) claims a
//! row with `FOR UPDATE SKIP LOCKED`, keeps the row lock while the handler runs
//! on other connections, and settles the row in the same transaction. This is
//! the only place that does so in Rust. A consumer chooses what to claim
//! ([`Claim`]) and what its handler's answer means; it cannot change the rest.
//!
//! What becomes of the job is decided in [`settlement`](crate::settlement),
//! from what the claim has read and what the handler said. This module reads,
//! runs and writes.
//!
//! The order of the steps is in the types. [`Claimed`] owns the open
//! transaction in [`Held`], whose only way out is [`Held::end`]. That takes it
//! by value, with a settlement, and a settlement takes a run of the handler or
//! a job that must not run:
//!
//! - a job that was not claimed, or whose handler has not run, cannot be
//!   settled;
//! - a job cannot be settled twice, or settled after it was given back;
//! - dropping a claimed job rolls back, so the row keeps its status, retries
//!   and error, and another consumer can claim it;
//! - a handler does not run before the note about it is committed
//!   ([`Started`]). So the next claim can tell a job whose process has died, and
//!   lets it pause.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::time::Duration;

use bitmagnet_db::{place, BoundedError, Write};
use futures::FutureExt;
use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::{PgPool, Postgres, Row};
use tokio::time::Instant;

use self::held::Held;
use crate::admission::{ClaimKind, ClaimSql};
use crate::backoff::Jitter;
use crate::batch_handler::PlannedBatch;
use crate::error_text::ErrorText;
use crate::pg::{panic_message, parse_status, ConsumeOutcome, DequeuedJob, STEP};
use crate::settlement::{Attempt, Begun, HandlerOutcome, Refused, Said, Seen, Settlement, Waiting};
use crate::started::{self, lost_claim, Started, LAST};
use crate::{
    AdmittedConsumeOutcome, BatchReport, JobVerdict, ProcessTorrentAdmission, QueueJob,
    QueuePgError, PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};

mod held {
    use bitmagnet_db::{place, Commit, OpenTransaction, RestingWrite};
    use tokio::time::Instant;

    use super::{ClaimEnd, Instead, Plan, SettleSql};
    use crate::backoff::Jitter;
    use crate::batch_handler::PlannedBatch;
    use crate::error_text::ErrorText;
    use crate::pg::{DequeuedJob, STEP};
    use crate::producer_pg::ensure_jobs_beside_claim;
    use crate::settlement::{HandlerOutcome, Settlement};
    use crate::started::{forget, Note};
    use crate::QueuePgError;

    /// The transaction of a claim. Only a note can be made from its job.
    /// All changes on this connection happen in [`Held::end`].
    pub(super) struct Held {
        claim: RestingWrite<place::Claim>,
        settle: &'static SettleSql,
        id: String,
        fingerprint: String,
    }

    impl Held {
        pub(super) fn new(
            claim: RestingWrite<place::Claim>,
            settle: &'static SettleSql,
            job: &DequeuedJob,
        ) -> Self {
            Self {
                claim,
                settle,
                id: job.id.clone(),
                fingerprint: job.fingerprint.clone(),
            }
        }

        pub(super) fn note(&self) -> Note {
            Note::new(&self.id, self.settle.notes)
        }

        /// Add the jobs of a batch, and say how many are new. They are there once the
        /// claim ends. If PostgreSQL refuses them, this says why, and the claim can
        /// go on as if nobody had asked.
        async fn add(
            tx: &mut OpenTransaction<'_>,
            batch: &PlannedBatch,
        ) -> Result<Result<u64, String>, QueuePgError> {
            let mut savepoint = tx.begin().await?;
            match batch.insert.add(&mut savepoint).await {
                Ok(added) => {
                    savepoint.commit().await?;
                    Ok(Ok(added))
                }
                Err(refused) => match savepoint.rollback().await {
                    Ok(()) => Ok(Err(refused.to_string())),
                    // The connection is gone, and the claim with it.
                    Err(_) => Err(refused),
                },
            }
        }

        /// Do what the handler's answer calls for, forget the start and settle
        /// the job in the same commit. Only then give out what has been added.
        ///
        /// The settlement comes last, because others can wait for it. Whoever adds
        /// a job waits for a transaction that has settled the same one and is still
        /// open. If that one asked for jobs afterwards, the two could wait for each
        /// other. So the compiler enforces `Jobs` before `Settled`.
        ///
        /// A job that stays as it is goes back in one commit with `note`, the one of
        /// this claim. So nobody can find the row free and the note still there.
        pub(super) async fn end(
            self,
            settles: impl FnOnce(Instant),
            plan: Plan,
            note: Option<&Note>,
        ) -> ClaimEnd<(Settlement, (ErrorText, Instead)), QueuePgError> {
            let until = Instant::now() + STEP;
            settles(until);
            let claim = match self.claim.go_on(until).await {
                Ok(claim) => claim,
                Err(error) => return ClaimEnd::Failed(error.into()),
            };
            let Self {
                settle,
                id,
                fingerprint,
                ..
            } = self;
            let with_jobs = claim
                .step(place::Jobs, async move |mut tx, ()| {
                    let (settlement, error, instead) = match plan {
                        Plan::Ready(settlement, error, instead) => (settlement, error, instead),
                        Plan::Enqueue(attempt, batch) => {
                            let (outcome, text, instead) = match Self::add(&mut tx, &batch).await? {
                                Ok(added) => {
                                    let report = batch.report();
                                    (
                                        HandlerOutcome::BatchEnqueued,
                                        String::new(),
                                        Instead::Batch { report, added },
                                    )
                                }
                                Err(refused) => {
                                    tracing::error!(error = %refused, "PostgreSQL refused the jobs of a batch job");
                                    (HandlerOutcome::BatchRefused, refused, Instead::Nothing)
                                }
                            };
                            (
                                attempt.settle_outcome(outcome, Jitter::draw()),
                                ErrorText::new(&text),
                                instead,
                            )
                        }
                    };
                    // The jobs of a batch are there already.
                    let children = match &instead {
                        Instead::Split(jobs) => jobs.as_slice(),
                        Instead::Batch { .. } | Instead::Nothing => &[],
                    };
                    if !children.is_empty() {
                        tx.execute(ensure_jobs_beside_claim(children, &fingerprint)?).await?;
                    }
                    Ok::<_, QueuePgError>((settlement, error, instead))
                })
                .await;
            let with_jobs = match with_jobs {
                Ok(with_jobs) => with_jobs,
                Err(error) => return ClaimEnd::Failed(error),
            };
            let done = with_jobs
                .step(
                    place::Settled,
                    async move |mut tx, (settlement, error, instead)| {
                        if matches!(settlement, Settlement::Unchanged) {
                            if let Some(note) = note {
                                tx.execute(note.undo()).await?;
                            }
                            return Ok::<_, QueuePgError>((settlement, (error, instead)));
                        }
                        let id = id.as_str();
                        let statement = match settlement {
                            Settlement::Processed { retries } => {
                                sqlx::query(settle.processed).bind(id).bind(retries)
                            }
                            Settlement::Retry {
                                retries,
                                wait_seconds,
                            } => sqlx::query(settle.retry)
                                .bind(id)
                                .bind(retries)
                                .bind(error.as_str())
                                .bind(i64::try_from(wait_seconds).unwrap_or(i64::MAX)),
                            Settlement::Failed { retries } => sqlx::query(settle.failed)
                                .bind(id)
                                .bind(retries)
                                .bind(error.as_str()),
                            Settlement::Pause { seconds } => sqlx::query(settle.notes.pause)
                                .bind(id)
                                .bind(i64::from(seconds)),
                            Settlement::Unchanged => unreachable!("returned above"),
                        };
                        // A pause keeps how often there was one.
                        if !matches!(settlement, Settlement::Pause { .. }) {
                            tx.execute(forget(settle.notes, id)).await?;
                        }
                        tx.execute(statement).await?;
                        Ok((settlement, (error, instead)))
                    },
                )
                .await;
            let done = match done {
                Ok(done) => done,
                Err(error) => return ClaimEnd::Failed(error),
            };
            match done.commit().await {
                Commit::Done(settled) => ClaimEnd::Committed(settled),
                Commit::RolledBack(error) => ClaimEnd::Failed(error.into()),
                Commit::Unknown(error) => ClaimEnd::CommitUnknown(error.into()),
            }
        }
    }
}

pub(crate) const DEADLINE_ERROR: &str = "the job did not complete before its deadline";

/// A claim or settle that waits on a lock, such as `queue_jobs` held `ACCESS
/// EXCLUSIVE`, fails as a database error after this instead of waiting for as
/// long as the lock is held.
const LOCK: Duration = Duration::from_secs(30);

/// Builds every `FOR UPDATE SKIP LOCKED` claim statement on `queue_jobs` with
/// Go's exact select list, claim order, and row lock.
macro_rules! claim_select_sql {
    ($filter:expr) => {
        concat!(
            "SELECT id, fingerprint, queue, status::text AS status, payload::text AS payload, \
             retries::bigint AS retries, max_retries::bigint AS max_retries, priority, \
             deadline IS NOT NULL AND deadline < clock_timestamp() AS deadline_exceeded \
             FROM queue_jobs \
             WHERE ",
            $filter,
            " ORDER BY (status = 'retry'), priority, run_after \
             FOR UPDATE SKIP LOCKED \
             LIMIT 1",
        )
    };
}

/// Go's claim: the next due job of one queue.
const NEXT_CLAIM_SQL: &str = claim_select_sql!(
    "queue = $1 AND status IN ('pending','retry') AND run_after <= clock_timestamp()"
);

/// Go's claim with the fixed supported-subset admission predicate.
///
/// The queue name is hardcoded rather than bound so this statement can never be
/// pointed at another queue's payload shape. `$1` is the exclusion list.
///
/// Admission is one jsonb containment rather than four `->` comparisons, with
/// the top-level key allow-list nested under it in a `CASE`. That accepts
/// exactly the payloads whose `ClassifierWorkflow` is the string `default`,
/// whose `ClassifierFlags` object holds the three flags as JSON `false`, and
/// which carry no other top-level key. Written as separate `AND`ed payload
/// comparisons, the planner multiplies their default selectivities to about
/// zero rows and then prefers a sequential scan that detoasts and sorts every
/// pending payload on each claim (28 ms with 1,224 pending jobs).
///
/// The `queue`, `status`, and admission conjuncts are, verbatim, the predicate
/// of migration 00035's partial `queue_jobs_admitted_process_torrent_claim_idx`,
/// keyed in this `ORDER BY`. The planner uses a partial index only when it can
/// prove the query implies the index predicate, so the two must change
/// together. Organic payloads are never in that index, so a claim reads only
/// admitted rows however large the organic backlog is. On Go's
/// `queue_jobs_claim_idx` it would step over every organic row ahead of the
/// first admitted one, and read the whole backlog when none is admitted.
///
/// Public only so the migration-backed plan test can `EXPLAIN` it.
pub const ADMITTED_PROCESS_TORRENT_CLAIM_SQL: &str = claim_select_sql!(
    "queue = 'process_torrent' AND status IN ('pending','retry') \
     AND run_after <= clock_timestamp() \
     AND CASE WHEN payload @> '{\"ClassifierWorkflow\":\"default\",\"ClassifierFlags\":\
{\"local_search_enabled\":false,\"apis_enabled\":false,\"tmdb_enabled\":false}}'::jsonb \
     THEN payload - 'ClassifyMode' - 'ClassifierWorkflow' - 'ClassifierFlags' \
     - 'InfoHashes' = '{}'::jsonb \
     ELSE false END \
     AND id <> ALL($1::text[])"
);

/// [`ADMITTED_PROCESS_TORRENT_CLAIM_SQL`], also admitting the explicit flags-on
/// payload: `ClassifierWorkflow` the string `default` and the three attach flags
/// all JSON `true`.
///
/// The two containments are `OR`ed inside the `CASE` condition, so the top-level
/// key allow-list still applies to both and stays nested, for the selectivity
/// reason above. One claim over both shapes keeps Go's claim order across them.
///
/// The `queue`, `status`, and admission conjuncts are, verbatim, the predicate
/// of migration 00036's partial
/// `queue_jobs_admitted_flags_on_process_torrent_claim_idx`, keyed in this
/// `ORDER BY`; the two must change together. Used only by a worker started with
/// the flags-on switch, which requires that migration.
///
/// Public only so the migration-backed plan test can `EXPLAIN` it.
pub const ADMITTED_FLAGS_ON_PROCESS_TORRENT_CLAIM_SQL: &str = claim_select_sql!(
    "queue = 'process_torrent' AND status IN ('pending','retry') \
     AND run_after <= clock_timestamp() \
     AND CASE WHEN payload @> '{\"ClassifierWorkflow\":\"default\",\"ClassifierFlags\":\
{\"local_search_enabled\":false,\"apis_enabled\":false,\"tmdb_enabled\":false}}'::jsonb \
     OR payload @> '{\"ClassifierWorkflow\":\"default\",\"ClassifierFlags\":\
{\"local_search_enabled\":true,\"apis_enabled\":true,\"tmdb_enabled\":true}}'::jsonb \
     THEN payload - 'ClassifyMode' - 'ClassifierWorkflow' - 'ClassifierFlags' \
     - 'InfoHashes' = '{}'::jsonb \
     ELSE false END \
     AND id <> ALL($1::text[])"
);

/// The organic admission predicate over a `payload` column: Go's
/// `MessageParams` exactly as its producers write it, with a workflow that
/// resolves to `default` and only the three attach flags.
///
/// - **Keys.** Only `MessageParams`' four exact names. Go's decoder also binds
///   case-insensitive matches (`classifierFlags`), which serde ignores.
/// - **ClassifierWorkflow:** absent, `""` or `"default"`.
/// - **ClassifyMode:** absent, `0` or `1`. It is compared as jsonb text,
///   not with jsonb's numeric equality, which would also admit `1.0`, a
///   value neither Go's `int` nor serde's `i32` decodes.
/// - **InfoHashes:** an array of 1 to 100 (the loader's bound) lowercase
///   40-digit hex strings, a strict subset of what both decoders accept.
/// - **ClassifierFlags:** absent, or an object holding only
///   `local_search_enabled`, `apis_enabled` and `tmdb_enabled`, each a JSON
///   boolean. An absent flag takes the core default, `true`.
/// - **Nulls.** A JSON `null` anywhere is rejected; no producer writes one,
///   since `message.go` uses `omitempty`.
///
/// It is a `CASE`, not `AND`ed conditions. The `WHEN`s run in order, so
/// `jsonb -` (an error on a scalar) and the array functions only see the
/// type a previous `WHEN` established; PostgreSQL may reorder `AND`ed quals.
/// And an absent key makes its `WHEN` NULL, which is not taken, where a
/// negated `AND` operand would make the whole predicate NULL. `-` binds more
/// tightly than `->`, so `->` operands of `-` are parenthesized.
macro_rules! organic_payload_predicate {
    () => {
        "CASE \
WHEN jsonb_typeof(payload) <> 'object' THEN false \
WHEN payload - 'ClassifyMode' - 'ClassifierWorkflow' - 'ClassifierFlags' - 'InfoHashes' \
<> '{}'::jsonb THEN false \
WHEN payload->'ClassifierWorkflow' NOT IN ('\"\"'::jsonb, '\"default\"'::jsonb) THEN false \
WHEN (payload->'ClassifyMode')::text NOT IN ('0', '1') THEN false \
WHEN jsonb_typeof(payload->'InfoHashes') IS DISTINCT FROM 'array' THEN false \
WHEN jsonb_array_length(payload->'InfoHashes') NOT BETWEEN 1 AND 100 THEN false \
WHEN EXISTS (SELECT 1 FROM jsonb_array_elements(payload->'InfoHashes') AS h(value) \
WHERE jsonb_typeof(h.value) <> 'string' OR (h.value #>> '{}') !~ '^[0-9a-f]{40}$') THEN false \
WHEN jsonb_typeof(payload->'ClassifierFlags') <> 'object' THEN false \
WHEN (payload->'ClassifierFlags') - 'local_search_enabled' - 'apis_enabled' - 'tmdb_enabled' \
<> '{}'::jsonb THEN false \
WHEN EXISTS (SELECT 1 FROM jsonb_each(payload->'ClassifierFlags') AS f(key, value) \
WHERE jsonb_typeof(f.value) <> 'boolean') THEN false \
ELSE true END"
    };
}

/// The organic admission predicate as a value, so a test can evaluate it over
/// a table's `payload` column.
pub const ORGANIC_PAYLOAD_PREDICATE: &str = organic_payload_predicate!();

/// Go's claim over organic payloads ([`ORGANIC_PAYLOAD_PREDICATE`]) with
/// `priority <= $2`. `$1` is the exclusion list.
///
/// The select list, `ORDER BY` and locking are those of
/// [`ADMITTED_PROCESS_TORRENT_CLAIM_SQL`]. There is no partial index:
/// PostgreSQL allows no subquery in an index predicate. The claim runs on
/// Go's `queue_jobs_claim_idx`, whose key order is the `ORDER BY`. The bound
/// is checked on its index tuples, so a higher-priority backlog is stepped
/// over without a heap fetch; the payload predicate reads the heap only for
/// rows within the bound.
///
/// Public only so the migration-backed plan test can `EXPLAIN` it.
pub const ORGANIC_PROCESS_TORRENT_CLAIM_SQL: &str = claim_select_sql!(concat!(
    "queue = 'process_torrent' AND status IN ('pending','retry') \
     AND run_after <= clock_timestamp() \
     AND priority <= $2 \
     AND ",
    organic_payload_predicate!(),
    " AND id <> ALL($1::text[])"
));

/// Go's own claim, whatever the payload and the priority. `$1` is the
/// exclusion list.
///
/// It is [`ORGANIC_PROCESS_TORRENT_CLAIM_SQL`] without the payload predicate
/// and the priority bound, so it runs on `queue_jobs_claim_idx` the same way
/// and never reads a payload to choose a row.
///
/// Public only so the migration-backed plan test can `EXPLAIN` it.
pub const SOLE_PROCESS_TORRENT_CLAIM_SQL: &str = claim_select_sql!(
    "queue = 'process_torrent' AND status IN ('pending','retry') \
     AND run_after <= clock_timestamp() \
     AND id <> ALL($1::text[])"
);

/// The statements that settle a claimed job.
///
/// All of them take the job's ID and its retry count as `$1` and `$2`. The two
/// for a failure take the error as `$3`, and `retry` the delay in seconds as
/// `$4`.
struct SettleSql {
    notes: &'static started::Statements,
    processed: &'static str,
    retry: &'static str,
    failed: &'static str,
}

const SETTLE_TABLE: SettleSql = SettleSql {
    notes: &started::TABLE,
    processed: "\
UPDATE queue_jobs SET status = 'processed', retries = $2, \
ran_at = clock_timestamp() WHERE id = $1",
    retry: "\
UPDATE queue_jobs \
SET status = 'retry', retries = $2, ran_at = clock_timestamp(), \
    error = $3, \
    run_after = clock_timestamp() + make_interval(secs => $4) \
WHERE id = $1",
    failed: "\
UPDATE queue_jobs SET status = 'failed', retries = $2, \
ran_at = clock_timestamp(), error = $3 WHERE id = $1",
};

const SETTLE_PROCESS_TORRENT: SettleSql = SettleSql {
    notes: &started::TORRENTS,
    ..SETTLE_TABLE
};

/// For `process_torrent_batch`. Its runtime role has no `UPDATE` on
/// `queue_jobs`, only these functions (migration 00030).
const SETTLE_PROCESS_TORRENT_BATCH: SettleSql = SettleSql {
    notes: &started::BATCH,
    processed: "SELECT public.process_torrent_batch_settle_processed($1::text, $2::bigint)",
    retry: "SELECT public.process_torrent_batch_settle_retry(\
              $1::text, $2::bigint, $3::text, $4::bigint)",
    failed: "SELECT public.process_torrent_batch_settle_failed(\
              $1::text, $2::bigint, $3::text)",
};

/// Which job a consumer takes next.
#[derive(Debug, Clone)]
pub enum Claim<'a> {
    /// The next due job of this queue.
    ///
    /// For a custom queue, the consumer needs read and update rights on
    /// `queue_jobs`, read and write rights on `queue_job_starts`, and
    /// `EXECUTE` on `queue_job_note_queue` and the five `queue_job_*_for`
    /// functions of migration 46. These run with the caller's rights.
    Next(&'a str),
    /// The next due `process_torrent` job that `admission` takes and that is
    /// not one of `excluded_ids`.
    ProcessTorrent {
        admission: ProcessTorrentAdmission,
        excluded_ids: Vec<String>,
    },
}

impl<'a> Claim<'a> {
    /// The queue that the job comes from.
    #[must_use]
    pub const fn queue(&self) -> &'a str {
        match self {
            Self::Next(queue) => queue,
            Self::ProcessTorrent { .. } => PROCESS_TORRENT,
        }
    }

    /// The claim statement, and the statements that settle what it claims.
    /// Every difference between the queues is in this function.
    fn statements(self) -> (Query<'static, Postgres, PgArguments>, &'static SettleSql) {
        match self {
            Self::Next(PROCESS_TORRENT_BATCH) => (
                sqlx::query("SELECT * FROM public.process_torrent_batch_claim_job()"),
                &SETTLE_PROCESS_TORRENT_BATCH,
            ),
            Self::Next(PROCESS_TORRENT) => (
                sqlx::query(NEXT_CLAIM_SQL).bind(PROCESS_TORRENT),
                &SETTLE_PROCESS_TORRENT,
            ),
            Self::Next(queue) => (
                sqlx::query(NEXT_CLAIM_SQL).bind(queue.to_owned()),
                &SETTLE_TABLE,
            ),
            Self::ProcessTorrent {
                admission,
                excluded_ids,
            } => {
                let claim = match admission.claim() {
                    ClaimSql::OfAnyPriority(kind) => {
                        sqlx::query(process_torrent_claim_sql(kind)).bind(excluded_ids)
                    }
                    ClaimSql::UpTo(kind, last) => sqlx::query(process_torrent_claim_sql(kind))
                        .bind(excluded_ids)
                        .bind(last),
                };
                (claim, &SETTLE_PROCESS_TORRENT)
            }
        }
    }
}

const fn process_torrent_claim_sql(kind: ClaimKind) -> &'static str {
    match kind {
        ClaimKind::FlagsOff => ADMITTED_PROCESS_TORRENT_CLAIM_SQL,
        ClaimKind::FlagsOffOrOn => ADMITTED_FLAGS_ON_PROCESS_TORRENT_CLAIM_SQL,
        ClaimKind::Organic => ORGANIC_PROCESS_TORRENT_CLAIM_SQL,
        ClaimKind::Sole => SOLE_PROCESS_TORRENT_CLAIM_SQL,
    }
}

/// What happened when [`Held::end`] tried to finish a claim transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
enum ClaimEnd<T, E> {
    /// PostgreSQL confirmed `COMMIT`.
    Committed(T),
    /// Failed or timed out before `COMMIT`, or PostgreSQL confirmed rollback.
    Failed(E),
    /// `COMMIT` was sent, but no reply arrived (lost commit reply).
    CommitUnknown(E),
    /// Shutdown grace or timeout cut `held.end` short before it answered.
    Cancelled,
}

/// Which path of [`Claimed::work`] reached `held.end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
enum WorkPhase<E> {
    /// The job ended before its handler ran (`Begun::Ends`); no start note was written.
    RefusedBeforeRun,
    /// The job paused because its previous claim was lost (`Begun::Pauses`); no start note was written.
    PausedBeforeRun { pauses: u32, settlement: Settlement },
    /// The start note or handler was cut short before returning a verdict; a start note may exist.
    /// `Some(error)` when noting the start failed, `None` when shutdown cut it short.
    CutShort(Option<E>),
    /// The handler ran after committing its start note and produced a verdict.
    HandlerRan,
}

/// The concrete outcome category of a committed settlement, directly mapped to
/// [`AdmittedConsumeOutcome`] by [`into_worked`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
enum SettledOutcome<T> {
    Processed(T),
    RetryScheduled { wait_seconds: u64 },
    Failed(T),
    Abstained(T),
}

impl<T> SettledOutcome<T> {
    /// Retry count reported to the caller for a committed settlement: an abstained job
    /// preserves the row's stored retry count, while settled outcomes report the active count.
    const fn reported_retries(&self, active_retries: u32, stored_retries: u32) -> u32 {
        match self {
            Self::Processed(_) | Self::RetryScheduled { .. } | Self::Failed(_) => active_retries,
            Self::Abstained(_) => stored_retries,
        }
    }
}

/// The exact report [`Claimed::work`] returns to its caller (`None`, `Some(Err)`, or `Some(Ok(Worked))`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
enum ClaimReport<T, E> {
    /// Shutdown cut the poll short (`Claimed::work` returns `None`).
    Dropped,
    /// The poll failed, timed out, or lost its `COMMIT` reply (`Claimed::work` returns `Some(Err(error))`).
    Error(E),
    /// A lost-claim pause committed (`Claimed::work` returns `Some(Ok(Worked::Paused { .. }))`).
    Paused { pauses: u32, settlement: Settlement },
    /// A refusal or handler settlement committed (`Claimed::work` returns `Some(Ok(Worked::Ended(..)))`).
    Ended(SettledOutcome<T>),
}

/// Post-`held.end` disposition of [`Claimed::work`]. Both fields are directly executed by
/// [`Claimed::work`] — neither is advisory or ignored. Connection disposal itself is owned by
/// `bitmagnet-db` (`Resting` / `BoundedTransaction` / `Connection`) because `Claimed::work`
/// consumes `Held` by value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClaimWorkOutcome<T, E> {
    /// Whether [`Claimed::work`] must take back the start note on another connection.
    take_back_note: bool,
    /// The exact value [`Claimed::work`] returns to its caller.
    report: ClaimReport<T, E>,
}

/// Maps a committed [`Settlement`] to its reported outcome category.
fn settled_outcome<T>(settlement: Settlement, payload: T) -> SettledOutcome<T> {
    match settlement {
        Settlement::Processed { .. } => SettledOutcome::Processed(payload),
        Settlement::Retry { wait_seconds, .. } => SettledOutcome::RetryScheduled { wait_seconds },
        Settlement::Failed { .. } => SettledOutcome::Failed(payload),
        // A handler that has run lets no job pause.
        Settlement::Unchanged | Settlement::Pause { .. } => SettledOutcome::Abstained(payload),
    }
}

/// Single authoritative post-`held.end` decision for [`Claimed::work`].
///
/// Every path through [`Claimed::work`] calls this function, executes `take_back_note`, and turns
/// `report` directly into `Option<Result<Worked, QueuePgError>>` via [`into_worked`].
fn resolve_claim_work<T: Default, E>(
    phase: WorkPhase<E>,
    end: ClaimEnd<(Settlement, T), E>,
) -> ClaimWorkOutcome<T, E> {
    match phase {
        WorkPhase::RefusedBeforeRun => ClaimWorkOutcome {
            take_back_note: false,
            report: match end {
                ClaimEnd::Committed((settlement, payload)) => {
                    ClaimReport::Ended(settled_outcome(settlement, payload))
                }
                ClaimEnd::Failed(error) | ClaimEnd::CommitUnknown(error) => {
                    ClaimReport::Error(error)
                }
                ClaimEnd::Cancelled => ClaimReport::Dropped,
            },
        },
        WorkPhase::PausedBeforeRun { pauses, settlement } => ClaimWorkOutcome {
            take_back_note: false,
            report: match end {
                ClaimEnd::Committed(_) => ClaimReport::Paused { pauses, settlement },
                ClaimEnd::Failed(error) | ClaimEnd::CommitUnknown(error) => {
                    ClaimReport::Error(error)
                }
                ClaimEnd::Cancelled => ClaimReport::Dropped,
            },
        },
        WorkPhase::CutShort(error) => ClaimWorkOutcome {
            take_back_note: !matches!(end, ClaimEnd::Committed(_)),
            report: match error {
                Some(error) => ClaimReport::Error(error),
                None => ClaimReport::Dropped,
            },
        },
        WorkPhase::HandlerRan => match end {
            ClaimEnd::Committed((settlement, payload)) => ClaimWorkOutcome {
                take_back_note: false,
                report: ClaimReport::Ended(settled_outcome(settlement, payload)),
            },
            ClaimEnd::Failed(error) | ClaimEnd::CommitUnknown(error) => ClaimWorkOutcome {
                take_back_note: true,
                report: ClaimReport::Error(error),
            },
            ClaimEnd::Cancelled => ClaimWorkOutcome {
                take_back_note: true,
                report: ClaimReport::Dropped,
            },
        },
    }
}

/// Turns the proven [`ClaimReport`] directly into [`Claimed::work`]'s return value.
fn into_worked(
    report: ClaimReport<(ErrorText, Instead), QueuePgError>,
    mut job: DequeuedJob,
    stored_retries: u32,
) -> Option<Result<Worked, QueuePgError>> {
    match report {
        ClaimReport::Dropped => None,
        ClaimReport::Error(error) => Some(Err(error)),
        ClaimReport::Paused { pauses, settlement } => {
            Some(Ok(Worked::Paused { pauses, settlement }))
        }
        ClaimReport::Ended(settled) => {
            job.retries = settled.reported_retries(job.retries, stored_retries);
            Some(Ok(Worked::Ended(match settled {
                SettledOutcome::Processed((_, instead)) => match instead {
                    Instead::Split(jobs) => AdmittedConsumeOutcome::Split {
                        job,
                        children: jobs.len(),
                    },
                    Instead::Batch { report, added } => AdmittedConsumeOutcome::Enqueued {
                        job,
                        report,
                        already_active: report.jobs().saturating_sub(added),
                    },
                    Instead::Nothing => {
                        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job })
                    }
                },
                SettledOutcome::RetryScheduled { wait_seconds } => {
                    let delay = Duration::from_secs(wait_seconds);
                    AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { job, delay })
                }
                SettledOutcome::Failed((error, _)) => {
                    let error = error.into();
                    AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { job, error })
                }
                SettledOutcome::Abstained((error, _)) => AdmittedConsumeOutcome::Abstained {
                    job,
                    reason: error.into(),
                },
            })))
        }
    }
}

/// A job that is claimed and whose handler has not run yet.
#[must_use = "dropping a claimed job gives it back to the queue"]
pub(crate) struct Claimed {
    held: Held,
    job: DequeuedJob,
    seen: Seen,
}

enum ClaimStepError {
    Empty,
    Failed(QueuePgError),
}

impl From<BoundedError> for ClaimStepError {
    fn from(error: BoundedError) -> Self {
        Self::Failed(error.into())
    }
}

impl From<sqlx::Error> for ClaimStepError {
    fn from(error: sqlx::Error) -> Self {
        Self::Failed(error.into())
    }
}

impl Claimed {
    /// Claim the next job, if there is one.
    pub(crate) async fn next(
        pool: &PgPool,
        claim: Claim<'_>,
        until: Instant,
    ) -> Result<Option<Self>, QueuePgError> {
        let (claim, settle) = claim.statements();
        let claimed = Write::begin(pool, until)
            .await?
            .with_limits(STEP, LOCK)
            .await?
            .step(place::Claim, async move |mut tx, ()| {
                let Some(row) = claim.fetch_optional(&mut *tx).await? else {
                    return Err(ClaimStepError::Empty);
                };
                let id: String = row.try_get("id")?;
                let lost = lost_claim(settle.notes, &mut tx, &id).await?;
                read(&row, id, lost).map_err(ClaimStepError::Failed)
            })
            .await;
        let claimed = match claimed {
            Ok(claimed) => claimed,
            Err(ClaimStepError::Empty) => return Ok(None),
            Err(ClaimStepError::Failed(error)) => return Err(error),
        };
        let ((job, seen), claim) = claimed.rest().await?;
        Ok(Some(Self {
            held: Held::new(claim, settle, &job),
            job,
            seen,
        }))
    }

    pub(crate) const fn job(&self) -> &DequeuedJob {
        &self.job
    }

    /// Run `handler` on the job if it may run, and do with the job what follows
    /// from its answer. `None` if `time_is_up` came first. Then the handler is
    /// dropped, and the job is back as it was, unless its COMMIT was on its way. A
    /// settle that has begun by then gets a little longer ([`LAST`]).
    ///
    /// `pool` gives the connection for the note that the handler runs.
    pub(crate) async fn work<H, Fut>(
        self,
        pool: &PgPool,
        handler: H,
        settles: impl FnOnce(Instant),
        time_is_up: impl Future<Output = ()>,
    ) -> Option<Result<Worked, QueuePgError>>
    where
        H: FnOnce(DequeuedJob) -> Fut,
        Fut: Future<Output: Into<RunVerdict>>,
    {
        let Self {
            held,
            mut job,
            seen,
        } = self;
        let stored_retries = job.retries;
        let mut time_is_up = pin!(time_is_up);
        let (phase, end, note) = match seen.begin() {
            Begun::Runs(attempt) => {
                let note = held.note();
                job.retries = attempt.retries();
                let answer = async {
                    let started = note.commit(pool).await?;
                    Ok::<_, QueuePgError>(answer_of(&started, handler, job.clone()).await)
                };
                match before(&mut time_is_up, answer).await {
                    Some(Ok(verdict)) => {
                        let ended = held.end(settles, Plan::answer(attempt, verdict), Some(&note));
                        let end = before(late(time_is_up), ended)
                            .await
                            .unwrap_or(ClaimEnd::Cancelled);
                        (WorkPhase::HandlerRan, end, Some(note))
                    }
                    // The job is given back, and the note with it.
                    cut_short => {
                        let settlement = attempt.settle(Said::Leave, Jitter::draw());
                        let no_error = ErrorText::new("");
                        let plan = Plan::Ready(settlement, no_error, Instead::Nothing);
                        let ended = held.end(settles, plan, Some(&note));
                        let end = tokio::time::timeout(LAST, ended)
                            .await
                            .unwrap_or(ClaimEnd::Cancelled);
                        let error = cut_short.and_then(Result::err);
                        (WorkPhase::CutShort(error), end, Some(note))
                    }
                }
            }
            Begun::Ends { why, settlement } => {
                let error = match why {
                    Refused::Expired => DEADLINE_ERROR.to_owned(),
                    Refused::Miscounted => format!(
                        "the job can't be counted: retry {} of {}",
                        seen.retries, seen.max_retries
                    ),
                };
                let error = ErrorText::new(&error);
                let plan = Plan::Ready(settlement, error, Instead::Nothing);
                let end = before(late(time_is_up), held.end(settles, plan, None))
                    .await
                    .unwrap_or(ClaimEnd::Cancelled);
                (WorkPhase::RefusedBeforeRun, end, None)
            }
            Begun::Pauses { pauses, settlement } => {
                let no_error = ErrorText::new("");
                let plan = Plan::Ready(settlement, no_error, Instead::Nothing);
                let ended = held.end(settles, plan, None);
                let end = before(late(time_is_up), ended)
                    .await
                    .unwrap_or(ClaimEnd::Cancelled);
                (WorkPhase::PausedBeforeRun { pauses, settlement }, end, None)
            }
        };

        let ClaimWorkOutcome {
            take_back_note,
            report,
        } = resolve_claim_work(phase, end);
        if let (true, Some(note)) = (take_back_note, note) {
            // The process lives, so this claim is not lost.
            note.take_back(pool).await;
        }
        into_worked(report, job, stored_retries)
    }
}

/// What a job's handler call produced before panic unwinding is folded in.
pub(crate) enum RunVerdict {
    Verdict(JobVerdict),
    TimedOut(String),
}

impl From<JobVerdict> for RunVerdict {
    fn from(verdict: JobVerdict) -> Self {
        Self::Verdict(verdict)
    }
}

/// What [`answer_of`] produced after catching any handler panic.
enum Handled {
    Verdict(JobVerdict),
    TimedOut(String),
    Panicked(String),
}

/// The jobs that go on when a job is done.
#[derive(Default)]
enum Instead {
    #[default]
    Nothing,
    Split(Vec<QueueJob>),
    Batch {
        report: BatchReport,
        added: u64,
    },
}

/// A batch can be settled only after its jobs have been offered to PostgreSQL.
enum Plan {
    Ready(Settlement, ErrorText, Instead),
    Enqueue(Attempt, PlannedBatch),
}

impl Plan {
    fn answer(attempt: Attempt, verdict: Handled) -> Self {
        let (outcome, text, instead) = match verdict {
            Handled::Verdict(JobVerdict::Complete) => {
                (HandlerOutcome::Complete, String::new(), Instead::Nothing)
            }
            Handled::Verdict(JobVerdict::Split(jobs)) => {
                (HandlerOutcome::Split, String::new(), Instead::Split(jobs))
            }
            Handled::Verdict(JobVerdict::Enqueue(batch)) => return Self::Enqueue(attempt, batch),
            Handled::Verdict(JobVerdict::Fail(error)) => {
                (HandlerOutcome::Fail, error, Instead::Nothing)
            }
            Handled::Verdict(JobVerdict::FailNow(error)) => {
                (HandlerOutcome::FailNow, error, Instead::Nothing)
            }
            Handled::Verdict(JobVerdict::Abstain(reason)) => {
                (HandlerOutcome::Abstain, reason, Instead::Nothing)
            }
            Handled::TimedOut(error) => (HandlerOutcome::TimedOut, error, Instead::Nothing),
            Handled::Panicked(error) => (HandlerOutcome::Panicked, error, Instead::Nothing),
        };
        Self::Ready(
            attempt.settle_outcome(outcome, Jitter::draw()),
            ErrorText::new(&text),
            instead,
        )
    }
}

/// What a claim has read of its job.
fn read(row: &PgRow, id: String, lost: Option<u32>) -> Result<(DequeuedJob, Seen), QueuePgError> {
    let status: String = row.try_get("status")?;
    let original_status = parse_status(&status)?;
    let Some(waiting) = Waiting::of(original_status) else {
        return Err(QueuePgError::InvalidStatus(status));
    };
    let seen = Seen {
        status: waiting,
        retries: row.try_get("retries")?,
        max_retries: row.try_get("max_retries")?,
        expired: row.try_get("deadline_exceeded")?,
        lost,
    };
    let job = DequeuedJob {
        id,
        fingerprint: row.try_get("fingerprint")?,
        queue: row.try_get("queue")?,
        original_status,
        payload: row.try_get("payload")?,
        // A job whose counts are none doesn't run, so nobody works with a zero from here.
        retries: u32::try_from(seen.retries).unwrap_or_default(),
        max_retries: u32::try_from(seen.max_retries).unwrap_or_default(),
        priority: row.try_get("priority")?,
    };
    Ok((job, seen))
}

/// How the work on a claimed job ended.
pub(crate) enum Worked {
    Ended(AdmittedConsumeOutcome),
    /// The claim before was lost. The handler has not run, and the job is as it was,
    /// but for its pause. It had paused so often before.
    Paused {
        pauses: u32,
        settlement: Settlement,
    },
}

/// When a settle has to be over, too.
#[expect(clippy::disallowed_methods, reason = "a time limit")]
async fn late(time_is_up: impl Future<Output = ()>) {
    time_is_up.await;
    tokio::time::sleep(LAST).await;
}

/// What `work` answers, or `None` if the time is up first. After that nobody may ask
/// `time_is_up` again. An answer that is there already counts.
async fn before<T>(
    time_is_up: impl Future<Output = ()>,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        answer = work => Some(answer),
        () = time_is_up => None,
    }
}

/// What the handler decides. It runs only once the note about it is committed. A panic
/// fails the job as well: the handler may already have caused side effects.
async fn answer_of<H, Fut>(_noted: &Started<'_>, handler: H, job: DequeuedJob) -> Handled
where
    H: FnOnce(DequeuedJob) -> Fut,
    Fut: Future<Output: Into<RunVerdict>>,
{
    let answer = match std::panic::catch_unwind(AssertUnwindSafe(|| handler(job))) {
        Ok(future) => AssertUnwindSafe(future).catch_unwind().await,
        Err(payload) => Err(payload),
    };
    match answer {
        Ok(verdict) => match verdict.into() {
            RunVerdict::Verdict(verdict) => Handled::Verdict(verdict),
            RunVerdict::TimedOut(error) => Handled::TimedOut(error),
        },
        Err(payload) => {
            Handled::Panicked(format!("job handler panicked: {}", panic_message(&payload)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QueueJobStatus;

    /// The explicit claims repeat migrations 00035 and 00036's index
    /// predicates, and the organic admission must never move them.
    #[test]
    fn the_explicit_claims_are_pinned_byte_for_byte() {
        assert_eq!(
            ADMITTED_PROCESS_TORRENT_CLAIM_SQL,
            r#"SELECT id, fingerprint, queue, status::text AS status, payload::text AS payload, retries::bigint AS retries, max_retries::bigint AS max_retries, priority, deadline IS NOT NULL AND deadline < clock_timestamp() AS deadline_exceeded FROM queue_jobs WHERE queue = 'process_torrent' AND status IN ('pending','retry') AND run_after <= clock_timestamp() AND CASE WHEN payload @> '{"ClassifierWorkflow":"default","ClassifierFlags":{"local_search_enabled":false,"apis_enabled":false,"tmdb_enabled":false}}'::jsonb THEN payload - 'ClassifyMode' - 'ClassifierWorkflow' - 'ClassifierFlags' - 'InfoHashes' = '{}'::jsonb ELSE false END AND id <> ALL($1::text[]) ORDER BY (status = 'retry'), priority, run_after FOR UPDATE SKIP LOCKED LIMIT 1"#
        );
        assert_eq!(
            ADMITTED_FLAGS_ON_PROCESS_TORRENT_CLAIM_SQL,
            r#"SELECT id, fingerprint, queue, status::text AS status, payload::text AS payload, retries::bigint AS retries, max_retries::bigint AS max_retries, priority, deadline IS NOT NULL AND deadline < clock_timestamp() AS deadline_exceeded FROM queue_jobs WHERE queue = 'process_torrent' AND status IN ('pending','retry') AND run_after <= clock_timestamp() AND CASE WHEN payload @> '{"ClassifierWorkflow":"default","ClassifierFlags":{"local_search_enabled":false,"apis_enabled":false,"tmdb_enabled":false}}'::jsonb OR payload @> '{"ClassifierWorkflow":"default","ClassifierFlags":{"local_search_enabled":true,"apis_enabled":true,"tmdb_enabled":true}}'::jsonb THEN payload - 'ClassifyMode' - 'ClassifierWorkflow' - 'ClassifierFlags' - 'InfoHashes' = '{}'::jsonb ELSE false END AND id <> ALL($1::text[]) ORDER BY (status = 'retry'), priority, run_after FOR UPDATE SKIP LOCKED LIMIT 1"#
        );
    }

    #[test]
    fn the_organic_claim_keeps_the_admitted_select_list_order_and_locking() {
        let (head, _) = ADMITTED_PROCESS_TORRENT_CLAIM_SQL
            .split_once(" AND CASE ")
            .expect("the admitted claim's admission conjunct");
        let (_, tail) = ADMITTED_PROCESS_TORRENT_CLAIM_SQL
            .split_once(" AND id <> ALL(")
            .expect("the admitted claim's exclusion conjunct");
        assert_eq!(
            ORGANIC_PROCESS_TORRENT_CLAIM_SQL,
            format!(
                "{head} AND priority <= $2 AND {ORGANIC_PAYLOAD_PREDICATE} AND id <> ALL({tail}"
            )
        );
    }

    /// The sole claim is the organic one without its payload predicate and
    /// its bound: the same select list, exclusion, order and locking.
    #[test]
    fn the_sole_claim_is_the_organic_claim_without_its_predicate_and_bound() {
        assert_eq!(
            SOLE_PROCESS_TORRENT_CLAIM_SQL,
            ORGANIC_PROCESS_TORRENT_CLAIM_SQL
                .replacen(&format!(" AND {ORGANIC_PAYLOAD_PREDICATE}"), "", 1)
                .replacen(" AND priority <= $2", "", 1)
        );
        assert!(!SOLE_PROCESS_TORRENT_CLAIM_SQL.contains("payload @>"));
        assert!(!SOLE_PROCESS_TORRENT_CLAIM_SQL.contains("CASE"));
    }

    #[test]
    fn each_admission_binds_priority_iff_its_sql_has_a_priority_bound() {
        use ProcessTorrentAdmission as Admission;
        for admission in [
            Admission::FlagsOff,
            Admission::FlagsOffOrOn,
            Admission::Organic { max_priority: 4 },
            Admission::Sole,
        ] {
            let (sql, is_bound) = match admission.claim() {
                ClaimSql::OfAnyPriority(kind) => (process_torrent_claim_sql(kind), false),
                ClaimSql::UpTo(kind, _) => (process_torrent_claim_sql(kind), true),
            };
            assert_eq!(sql.contains("$2"), is_bound, "{admission:?}");
            assert_eq!(sql.contains("priority <= $2"), is_bound, "{admission:?}");
        }
    }
    #[test]
    fn claim_work_reporting_path_distinguishes_committed_from_timeout_cancel_and_lost_commit_reply()
    {
        let sample_job = |retries| DequeuedJob {
            id: "job-1".to_owned(),
            fingerprint: "fp-1".to_owned(),
            queue: PROCESS_TORRENT.to_owned(),
            original_status: QueueJobStatus::Retry,
            payload: "{}".to_owned(),
            retries,
            max_retries: 3,
            priority: 1,
        };
        let timeout_err =
            || QueuePgError::Database(sqlx::Error::Io(std::io::ErrorKind::TimedOut.into()));

        // 1. Normal committed success: Processed, Retry, Failed, Abstained (restores stored_retries).
        let committed = resolve_claim_work(
            WorkPhase::HandlerRan,
            ClaimEnd::<_, QueuePgError>::Committed((
                Settlement::Processed { retries: 2 },
                (ErrorText::default(), Instead::Nothing),
            )),
        );
        assert!(!committed.take_back_note);
        assert!(matches!(
            into_worked(committed.report, sample_job(2), 1),
            Some(Ok(Worked::Ended(AdmittedConsumeOutcome::Settled(
                ConsumeOutcome::Processed { job }
            )))) if job.retries == 2
        ));

        let retried = resolve_claim_work(
            WorkPhase::HandlerRan,
            ClaimEnd::<_, QueuePgError>::Committed((
                Settlement::Retry {
                    retries: 2,
                    wait_seconds: 30,
                },
                (ErrorText::new("temporary"), Instead::Nothing),
            )),
        );
        assert!(!retried.take_back_note);
        assert!(matches!(
            into_worked(retried.report, sample_job(2), 1),
            Some(Ok(Worked::Ended(AdmittedConsumeOutcome::Settled(
                ConsumeOutcome::RetryScheduled { delay, .. }
            )))) if delay == Duration::from_secs(30)
        ));

        let abstained = resolve_claim_work(
            WorkPhase::HandlerRan,
            ClaimEnd::<_, QueuePgError>::Committed((
                Settlement::Unchanged,
                (ErrorText::new("not mine"), Instead::Nothing),
            )),
        );
        assert!(!abstained.take_back_note);
        assert!(matches!(
            into_worked(abstained.report, sample_job(2), 1),
            Some(Ok(Worked::Ended(AdmittedConsumeOutcome::Abstained { job, reason })))
                if job.retries == 1 && reason == "not mine"
        ));

        // 2. Timeout / failure before commit: takes back start note and reports error, never completion.
        let timed_out = resolve_claim_work(
            WorkPhase::HandlerRan,
            ClaimEnd::<(Settlement, (ErrorText, Instead)), _>::Failed(timeout_err()),
        );
        assert!(
            timed_out.take_back_note,
            "timeout must take back the start note"
        );
        assert!(
            matches!(
                into_worked(timed_out.report, sample_job(2), 1),
                Some(Err(QueuePgError::Database(_)))
            ),
            "timeout must never report completion"
        );

        // 3. Cancellation (shutdown cut settle or handler short): never reports completion.
        let cancelled = resolve_claim_work(
            WorkPhase::HandlerRan,
            ClaimEnd::<(Settlement, (ErrorText, Instead)), QueuePgError>::Cancelled,
        );
        assert!(
            cancelled.take_back_note,
            "cancelled settle must take back the start note"
        );
        assert!(
            into_worked(cancelled.report, sample_job(2), 1).is_none(),
            "cancelled settle must drop the poll and never report completion"
        );

        let cut_short_undone = resolve_claim_work(
            WorkPhase::CutShort(None),
            ClaimEnd::<_, QueuePgError>::Committed((
                Settlement::Unchanged,
                (ErrorText::default(), Instead::Nothing),
            )),
        );
        assert!(
            !cut_short_undone.take_back_note,
            "committed undo clears the start note"
        );
        assert!(
            into_worked(cut_short_undone.report, sample_job(2), 1).is_none(),
            "cut-short claim must never report completion"
        );

        // 4. Lost commit reply (CommitUnknown): takes back start note and returns Err, never completion.
        let unknown = resolve_claim_work(
            WorkPhase::HandlerRan,
            ClaimEnd::<(Settlement, (ErrorText, Instead)), _>::CommitUnknown(timeout_err()),
        );
        assert!(
            unknown.take_back_note,
            "lost commit reply must take back the start note"
        );
        assert!(
            matches!(
                into_worked(unknown.report, sample_job(2), 1),
                Some(Err(QueuePgError::Database(_)))
            ),
            "lost commit reply must never report completion"
        );

        // RefusedBeforeRun and PausedBeforeRun have no start note and also never announce completion on CommitUnknown.
        let refused_unknown = resolve_claim_work(
            WorkPhase::RefusedBeforeRun,
            ClaimEnd::<(Settlement, (ErrorText, Instead)), _>::CommitUnknown(timeout_err()),
        );
        assert!(!refused_unknown.take_back_note);
        assert!(matches!(
            into_worked(refused_unknown.report, sample_job(1), 1),
            Some(Err(QueuePgError::Database(_)))
        ));

        let paused_unknown = resolve_claim_work(
            WorkPhase::PausedBeforeRun {
                pauses: 1,
                settlement: Settlement::Pause { seconds: 600 },
            },
            ClaimEnd::<(Settlement, (ErrorText, Instead)), _>::CommitUnknown(timeout_err()),
        );
        assert!(!paused_unknown.take_back_note);
        assert!(matches!(
            into_worked(paused_unknown.report, sample_job(1), 1),
            Some(Err(QueuePgError::Database(_)))
        ));
    }

    #[test]
    fn plan_answer_maps_every_handler_outcome_and_waiting_rejects_settled_statuses() {
        assert_eq!(Waiting::of(QueueJobStatus::Pending), Some(Waiting::Pending));
        assert_eq!(Waiting::of(QueueJobStatus::Retry), Some(Waiting::Retry));
        assert_eq!(Waiting::of(QueueJobStatus::Processed), None);
        assert_eq!(Waiting::of(QueueJobStatus::Failed), None);

        let make_attempt = |status, retries, max_retries| {
            let Begun::Runs(attempt) = (Seen {
                status,
                retries,
                max_retries,
                expired: false,
                lost: None,
            })
            .begin() else {
                panic!("expected runnable attempt");
            };
            attempt
        };

        // Complete -> Processed
        assert!(matches!(
            Plan::answer(
                make_attempt(Waiting::Pending, 0, 2),
                Handled::Verdict(JobVerdict::Complete)
            ),
            Plan::Ready(Settlement::Processed { retries: 0 }, _, Instead::Nothing)
        ));

        // Split -> Processed with split children
        let child = crate::new_queue_job(
            PROCESS_TORRENT,
            &serde_json::json!({}),
            crate::QueueJobOptions::default(),
        )
        .expect("child job");
        assert!(matches!(
            Plan::answer(
                make_attempt(Waiting::Retry, 0, 2),
                Handled::Verdict(JobVerdict::Split(vec![child]))
            ),
            Plan::Ready(Settlement::Processed { retries: 1 }, _, Instead::Split(children))
                if children.len() == 1
        ));

        // Timeout -> Retry when eligible, Failed when exhausted
        assert!(matches!(
            Plan::answer(
                make_attempt(Waiting::Pending, 0, 2),
                Handled::TimedOut("timed out".to_owned())
            ),
            Plan::Ready(Settlement::Retry { retries: 0, wait_seconds }, error, Instead::Nothing)
                if wait_seconds >= 16 && error.as_str() == "timed out"
        ));
        assert!(matches!(
            Plan::answer(
                make_attempt(Waiting::Retry, 1, 2),
                Handled::TimedOut("timed out".to_owned())
            ),
            Plan::Ready(Settlement::Failed { retries: 2 }, error, Instead::Nothing)
                if error.as_str() == "timed out"
        ));

        // Panic -> Retry when eligible, Failed when exhausted
        assert!(matches!(
            Plan::answer(
                make_attempt(Waiting::Pending, 0, 2),
                Handled::Panicked("boom".to_owned())
            ),
            Plan::Ready(Settlement::Retry { retries: 0, .. }, error, Instead::Nothing)
                if error.as_str() == "boom"
        ));
        assert!(matches!(
            Plan::answer(
                make_attempt(Waiting::Pending, 0, 0),
                Handled::Panicked("boom".to_owned())
            ),
            Plan::Ready(Settlement::Failed { retries: 0 }, error, Instead::Nothing)
                if error.as_str() == "boom"
        ));

        // FailNow -> Failed immediately even with retries remaining
        assert!(matches!(
            Plan::answer(
                make_attempt(Waiting::Pending, 0, 5),
                Handled::Verdict(JobVerdict::FailNow("bad payload".to_owned()))
            ),
            Plan::Ready(Settlement::Failed { retries: 0 }, error, Instead::Nothing)
                if error.as_str() == "bad payload"
        ));

        // Abstain -> Unchanged (never charges a retry)
        assert!(matches!(
            Plan::answer(
                make_attempt(Waiting::Retry, 1, 5),
                Handled::Verdict(JobVerdict::Abstain("not mine".to_owned()))
            ),
            Plan::Ready(Settlement::Unchanged, error, Instead::Nothing)
                if error.as_str() == "not mine"
        ));
    }
}

#[cfg(kani)]
mod proofs {
    use super::{resolve_claim_work, ClaimEnd, ClaimReport, SettledOutcome, Settlement, WorkPhase};

    #[kani::proof]
    fn unconfirmed_or_cut_short_claim_takes_back_note_and_never_reports_settled() {
        let phase: WorkPhase<u8> = kani::any();
        let end: ClaimEnd<(Settlement, ()), u8> = kani::any();

        let outcome = resolve_claim_work(phase, end);

        let has_note = matches!(phase, WorkPhase::HandlerRan | WorkPhase::CutShort(_));
        let committed = matches!(end, ClaimEnd::Committed(_));
        assert!(
            outcome.take_back_note == (has_note && !committed),
            "the start note must be taken back iff a note existed and held.end did not commit"
        );

        match (phase, end) {
            (WorkPhase::CutShort(Some(err)), _) => {
                assert!(
                    outcome.report == ClaimReport::Error(err),
                    "a cut-short claim with a start-note error must report that error and never settled"
                );
            }
            (WorkPhase::CutShort(None), _) => {
                assert!(
                    outcome.report == ClaimReport::Dropped,
                    "a shutdown-cut-short claim must report dropped and never settled"
                );
            }
            (_, ClaimEnd::Failed(err) | ClaimEnd::CommitUnknown(err)) => {
                assert!(
                    outcome.report == ClaimReport::Error(err),
                    "a failed, timed-out, or commit-unknown claim end must report an error and never settled"
                );
            }
            (_, ClaimEnd::Cancelled) => {
                assert!(
                    outcome.report == ClaimReport::Dropped,
                    "a cancelled claim end must report dropped and never settled"
                );
            }
            (
                WorkPhase::HandlerRan
                | WorkPhase::RefusedBeforeRun
                | WorkPhase::PausedBeforeRun { .. },
                ClaimEnd::Committed(_),
            ) => {}
        }

        kani::cover!(
            matches!(phase, WorkPhase::HandlerRan) && matches!(end, ClaimEnd::CommitUnknown(_)),
            "lost commit reply after handler ran"
        );
        kani::cover!(
            matches!(phase, WorkPhase::HandlerRan) && matches!(end, ClaimEnd::Failed(_)),
            "failed or timed-out settle after handler ran"
        );
        kani::cover!(
            matches!(phase, WorkPhase::HandlerRan) && matches!(end, ClaimEnd::Cancelled),
            "cancelled settle after handler ran"
        );
        kani::cover!(
            matches!(phase, WorkPhase::CutShort(Some(_))) && matches!(end, ClaimEnd::Failed(_)),
            "cut-short start-note failure with failed rollback"
        );
        kani::cover!(
            matches!(phase, WorkPhase::CutShort(None)) && matches!(end, ClaimEnd::Committed(_)),
            "shutdown cut-short with committed note undo"
        );
        kani::cover!(
            matches!(phase, WorkPhase::RefusedBeforeRun)
                && matches!(end, ClaimEnd::CommitUnknown(_)),
            "lost commit reply on pre-run refusal"
        );
    }

    #[kani::proof]
    fn committed_claim_reports_exact_settlement_outcome_only_after_commit() {
        let phase: WorkPhase<u8> = kani::any();
        let end: ClaimEnd<(Settlement, ()), u8> = kani::any();

        let outcome = resolve_claim_work(phase, end);

        let is_processed = matches!(
            outcome.report,
            ClaimReport::Ended(SettledOutcome::Processed(()))
        );
        assert!(
            is_processed
                == (matches!(phase, WorkPhase::HandlerRan | WorkPhase::RefusedBeforeRun)
                    && matches!(end, ClaimEnd::Committed((Settlement::Processed { .. }, ())))),
            "the worker may report processed iff held.end committed a Processed settlement on an active claim"
        );

        if let ClaimEnd::Committed((settlement, ())) = end {
            assert!(
                !outcome.take_back_note,
                "a committed claim end must never take back the start note"
            );
            match phase {
                WorkPhase::HandlerRan | WorkPhase::RefusedBeforeRun => {
                    let expected = match settlement {
                        Settlement::Processed { .. } => SettledOutcome::Processed(()),
                        Settlement::Retry { wait_seconds, .. } => {
                            SettledOutcome::RetryScheduled { wait_seconds }
                        }
                        Settlement::Failed { .. } => SettledOutcome::Failed(()),
                        Settlement::Unchanged | Settlement::Pause { .. } => {
                            SettledOutcome::Abstained(())
                        }
                    };
                    assert!(
                        outcome.report == ClaimReport::Ended(expected),
                        "a committed settlement must report the exact matching outcome variant"
                    );
                }
                WorkPhase::PausedBeforeRun {
                    pauses,
                    settlement: pause_settlement,
                } => {
                    assert!(
                        outcome.report
                            == ClaimReport::Paused {
                                pauses,
                                settlement: pause_settlement,
                            },
                        "a committed lost-claim pause must report Paused"
                    );
                }
                WorkPhase::CutShort(_) => {
                    assert!(
                        !matches!(
                            outcome.report,
                            ClaimReport::Ended(_) | ClaimReport::Paused { .. }
                        ),
                        "a cut-short claim must never report settled or paused"
                    );
                }
            }
        }

        kani::cover!(
            matches!(phase, WorkPhase::HandlerRan)
                && matches!(
                    outcome.report,
                    ClaimReport::Ended(SettledOutcome::Processed(()))
                ),
            "committed Processed"
        );
        kani::cover!(
            matches!(phase, WorkPhase::HandlerRan)
                && matches!(
                    outcome.report,
                    ClaimReport::Ended(SettledOutcome::RetryScheduled { .. })
                ),
            "committed RetryScheduled"
        );
        kani::cover!(
            matches!(phase, WorkPhase::HandlerRan)
                && matches!(
                    outcome.report,
                    ClaimReport::Ended(SettledOutcome::Failed(()))
                ),
            "committed Failed"
        );
        kani::cover!(
            matches!(phase, WorkPhase::HandlerRan)
                && matches!(
                    outcome.report,
                    ClaimReport::Ended(SettledOutcome::Abstained(()))
                ),
            "committed Abstained"
        );
        kani::cover!(
            matches!(outcome.report, ClaimReport::Paused { .. }),
            "committed Paused"
        );
        kani::cover!(
            matches!(phase, WorkPhase::RefusedBeforeRun)
                && matches!(
                    outcome.report,
                    ClaimReport::Ended(SettledOutcome::Failed(()))
                ),
            "committed pre-run refusal"
        );
    }

    #[kani::proof]
    fn abstained_settlement_preserves_stored_retries_and_settled_reports_run_retries() {
        let settled: SettledOutcome<()> = kani::any();
        let active_retries: u32 = kani::any();
        let stored_retries: u32 = kani::any();

        let reported = settled.reported_retries(active_retries, stored_retries);

        match settled {
            SettledOutcome::Abstained(()) => {
                assert_eq!(
                    reported, stored_retries,
                    "an abstained job must report its unchanged stored retry count"
                );
            }
            SettledOutcome::Processed(())
            | SettledOutcome::RetryScheduled { .. }
            | SettledOutcome::Failed(()) => {
                assert_eq!(
                    reported, active_retries,
                    "a settled job must report its active retry count"
                );
            }
        }

        kani::cover!(
            matches!(settled, SettledOutcome::Abstained(())) && active_retries != stored_retries,
            "abstained restores stored retries"
        );
        kani::cover!(
            matches!(settled, SettledOutcome::Processed(())),
            "processed keeps active retries"
        );
        kani::cover!(
            matches!(settled, SettledOutcome::RetryScheduled { .. }),
            "retry keeps active retries"
        );
        kani::cover!(
            matches!(settled, SettledOutcome::Failed(())),
            "failed keeps active retries"
        );
    }
}
