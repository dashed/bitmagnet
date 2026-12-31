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

use bitmagnet_db::BoundedTransaction;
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
use crate::settlement::{Attempt, Begun, Refused, Said, Seen, Settlement, Waiting};
use crate::started::{self, lost_claim, Started, LAST};
use crate::{
    AdmittedConsumeOutcome, BatchReport, JobVerdict, ProcessTorrentAdmission, QueueJob,
    QueueJobStatus, QueuePgError, PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};

mod held {
    use bitmagnet_db::{OpenTransaction, Resting};
    use tokio::time::Instant;

    use super::{Instead, Plan, SettleSql};
    use crate::backoff::Jitter;
    use crate::batch_handler::PlannedBatch;
    use crate::error_text::ErrorText;
    use crate::pg::{DequeuedJob, STEP};
    use crate::producer_pg::ensure_jobs_beside_claim;
    use crate::settlement::{Said, Settlement};
    use crate::started::{forget, Note};
    use crate::QueuePgError;

    /// The transaction of a claim. Only a note can be made from its job.
    /// All changes on this connection happen in [`Held::end`].
    pub(super) struct Held {
        claim: Resting,
        settle: &'static SettleSql,
        id: String,
        fingerprint: String,
    }

    impl Held {
        pub(super) fn new(claim: Resting, settle: &'static SettleSql, job: &DequeuedJob) -> Self {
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
        /// other. So a statement after the settlement must not wait for anybody.
        ///
        /// A job that stays as it is goes back in one commit with `note`, the one of
        /// this claim. So nobody can find the row free and the note still there.
        pub(super) async fn end(
            self,
            settles: impl FnOnce(Instant),
            plan: Plan,
            note: Option<&Note>,
        ) -> Result<(Settlement, ErrorText, Instead), QueuePgError> {
            let until = Instant::now() + STEP;
            settles(until);
            let mut claim = self.claim.go_on(until).await?;
            if matches!(plan, Plan::Ready(Settlement::Unchanged, ..)) {
                if let Some(note) = note {
                    claim = claim.execute(note.undo()).await?;
                }
            }
            let done = claim.work(move |mut tx| Box::pin(async move {
                let (settlement, error, instead) = match plan {
                    Plan::Ready(settlement, error, instead) => (settlement, error, instead),
                    Plan::Enqueue(attempt, batch) => {
                        let (said, text, instead) = match Self::add(&mut tx, &batch).await? {
                            Ok(added) => {
                                let report = batch.report();
                                (Said::Done, String::new(), Instead::Batch { report, added })
                            }
                            Err(refused) => {
                                tracing::error!(error = %refused, "PostgreSQL refused the jobs of a batch job");
                                (Said::Again, refused, Instead::Nothing)
                            }
                        };
                        (attempt.settle(said, Jitter::draw()), ErrorText::new(&text), instead)
                    }
                };
                let id = self.id.as_str();
                let statement = match settlement {
                    Settlement::Processed { retries } => {
                        sqlx::query(self.settle.processed).bind(id).bind(retries)
                    }
                    Settlement::Retry { retries, wait_seconds } => sqlx::query(self.settle.retry)
                        .bind(id)
                        .bind(retries)
                        .bind(error.as_str())
                        .bind(i64::try_from(wait_seconds).unwrap_or(i64::MAX)),
                    Settlement::Failed { retries } => sqlx::query(self.settle.failed)
                        .bind(id)
                        .bind(retries)
                        .bind(error.as_str()),
                    Settlement::Pause { seconds } => sqlx::query(self.settle.notes.pause)
                        .bind(id)
                        .bind(i64::from(seconds)),
                    Settlement::Unchanged => return Ok::<_, QueuePgError>((settlement, error, instead)),
                };
                // The jobs of a batch are there already.
                let children = match &instead {
                    Instead::Split(jobs) => jobs.as_slice(),
                    Instead::Batch { .. } | Instead::Nothing => &[],
                };
                if !children.is_empty() {
                    tx.execute(ensure_jobs_beside_claim(children, &self.fingerprint)?).await?;
                }
                // A pause keeps how often there was one.
                if !matches!(settlement, Settlement::Pause { .. }) {
                    tx.execute(forget(self.settle.notes, id)).await?;
                }
                tx.execute(statement).await?;
                Ok((settlement, error, instead))
            })).await?;
            Ok(done.commit().await?)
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

/// Pure post-poll disposition for [`Claimed::work`]: whether the start note must be taken
/// back, whether the worker may report the job settled, and whether the claim connection is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WorkDisposition {
    take_back_note: bool,
    says_done: bool,
    keeps_connection: bool,
}

/// Pure decision rule for [`Claimed::work`]: whenever `held.end` fails, times out, or is
/// cancelled, the start note is taken back, the worker never reports the job settled, and the
/// claim connection is never kept.
const fn claim_work_disposition(
    answer_ok: bool,
    end_succeeded: bool,
    is_terminal_settlement: bool,
) -> WorkDisposition {
    WorkDisposition {
        take_back_note: !end_succeeded,
        says_done: answer_ok && end_succeeded && is_terminal_settlement,
        keeps_connection: false,
    }
}

/// Whether `Claimed::work` must take back the start note after `held.end`.
const fn should_take_back_note(answer_ok: bool, end_succeeded: bool) -> bool {
    claim_work_disposition(answer_ok, end_succeeded, false).take_back_note
}

/// A job that is claimed and whose handler has not run yet.
#[must_use = "dropping a claimed job gives it back to the queue"]
pub(crate) struct Claimed {
    held: Held,
    job: DequeuedJob,
    seen: Seen,
}

impl Claimed {
    /// Claim the next job, if there is one.
    pub(crate) async fn next(
        pool: &PgPool,
        claim: Claim<'_>,
        until: Instant,
    ) -> Result<Option<Self>, QueuePgError> {
        let (claim, settle) = claim.statements();
        let claimed = BoundedTransaction::begin(pool, until)
            .await?
            .with_limits(STEP, LOCK)
            .await?
            .work(move |mut tx| {
                Box::pin(async move {
                    let Some(row) = claim.fetch_optional(&mut *tx).await? else {
                        return Ok::<_, QueuePgError>(None);
                    };
                    let id: String = row.try_get("id")?;
                    let lost = lost_claim(settle.notes, &mut tx, &id).await?;
                    read(&row, id, lost).map(Some)
                })
            })
            .await?
            .check(|claimed| claimed.ok_or(()))
            .await;
        let Ok(claimed) = claimed else {
            return Ok(None);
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
        Fut: Future<Output = JobVerdict>,
    {
        let Self {
            held,
            mut job,
            seen,
        } = self;
        let mut time_is_up = pin!(time_is_up);
        let attempt = match seen.begin() {
            Begun::Runs(attempt) => attempt,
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
                let ended = before(late(time_is_up), held.end(settles, plan, None)).await?;
                return Some(ended.map(|(_, error, _)| {
                    Worked::settled(ConsumeOutcome::Failed {
                        job,
                        error: error.into(),
                    })
                }));
            }
            Begun::Pauses { pauses, settlement } => {
                let no_error = ErrorText::new("");
                let plan = Plan::Ready(settlement, no_error, Instead::Nothing);
                let ended = held.end(settles, plan, None);
                let ended = before(late(time_is_up), ended).await?;
                return Some(ended.map(|_| Worked::Paused { pauses, settlement }));
            }
        };

        let note = held.note();
        let stored_retries = job.retries;
        job.retries = attempt.retries();
        let answer = async {
            let started = note.commit(pool).await?;
            Ok::<_, QueuePgError>(answer_of(&started, handler, job.clone()).await)
        };
        let verdict = match before(&mut time_is_up, answer).await {
            Some(Ok(verdict)) => verdict,
            // The job is given back, and the note with it.
            cut_short => {
                let settlement = attempt.settle(Said::Leave, Jitter::draw());
                let no_error = ErrorText::new("");
                let plan = Plan::Ready(settlement, no_error, Instead::Nothing);
                let ended = held.end(settles, plan, Some(&note));
                if should_take_back_note(
                    false,
                    matches!(tokio::time::timeout(LAST, ended).await, Ok(Ok(_))),
                ) {
                    note.take_back(pool).await;
                }
                return cut_short.and_then(Result::err).map(Err);
            }
        };
        let ended = held.end(settles, Plan::answer(attempt, verdict), Some(&note));
        let ended = before(late(time_is_up), ended).await;
        if should_take_back_note(true, matches!(ended, Some(Ok(_)))) {
            // The process lives, so this claim is not lost.
            note.take_back(pool).await;
        }
        let (settlement, error, instead) = match ended? {
            Ok(ended) => ended,
            Err(error) => return Some(Err(error)),
        };
        Some(Ok(Worked::Ended(match settlement {
            Settlement::Processed { .. } => match instead {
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
            Settlement::Retry { wait_seconds, .. } => {
                let delay = Duration::from_secs(wait_seconds);
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { job, delay })
            }
            Settlement::Failed { .. } => {
                let error = error.into();
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { job, error })
            }
            // A handler that has run lets no job pause.
            Settlement::Unchanged | Settlement::Pause { .. } => {
                // As it is in the table.
                job.retries = stored_retries;
                AdmittedConsumeOutcome::Abstained {
                    job,
                    reason: error.into(),
                }
            }
        })))
    }
}

/// The jobs that go on when a job is done.
enum Instead {
    Nothing,
    Split(Vec<QueueJob>),
    Batch { report: BatchReport, added: u64 },
}

/// A batch can be settled only after its jobs have been offered to PostgreSQL.
enum Plan {
    Ready(Settlement, ErrorText, Instead),
    Enqueue(Attempt, PlannedBatch),
}

impl Plan {
    fn answer(attempt: Attempt, verdict: JobVerdict) -> Self {
        let (said, text, instead) = match verdict {
            JobVerdict::Complete => (Said::Done, String::new(), Instead::Nothing),
            JobVerdict::Split(jobs) => (Said::Done, String::new(), Instead::Split(jobs)),
            JobVerdict::Enqueue(batch) => return Self::Enqueue(attempt, batch),
            JobVerdict::Fail(error) => (Said::Again, error, Instead::Nothing),
            JobVerdict::FailNow(error) => (Said::Never, error, Instead::Nothing),
            JobVerdict::Abstain(reason) => (Said::Leave, reason, Instead::Nothing),
        };
        Self::Ready(
            attempt.settle(said, Jitter::draw()),
            ErrorText::new(&text),
            instead,
        )
    }
}

/// What a claim has read of its job.
fn read(row: &PgRow, id: String, lost: Option<u32>) -> Result<(DequeuedJob, Seen), QueuePgError> {
    let status: String = row.try_get("status")?;
    let original_status = parse_status(&status)?;
    let seen = Seen {
        status: match original_status {
            QueueJobStatus::Pending => Waiting::Pending,
            QueueJobStatus::Retry => Waiting::Retry,
            QueueJobStatus::Processed | QueueJobStatus::Failed => {
                return Err(QueuePgError::InvalidStatus(status));
            }
        },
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

impl Worked {
    const fn settled(outcome: ConsumeOutcome) -> Self {
        Self::Ended(AdmittedConsumeOutcome::Settled(outcome))
    }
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
async fn answer_of<H, Fut>(_noted: &Started<'_>, handler: H, job: DequeuedJob) -> JobVerdict
where
    H: FnOnce(DequeuedJob) -> Fut,
    Fut: Future<Output = JobVerdict>,
{
    let answer = match std::panic::catch_unwind(AssertUnwindSafe(|| handler(job))) {
        Ok(future) => AssertUnwindSafe(future).catch_unwind().await,
        Err(payload) => Err(payload),
    };
    answer.unwrap_or_else(|payload| {
        JobVerdict::Fail(format!("job handler panicked: {}", panic_message(&payload)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
}

#[cfg(kani)]
mod proofs {
    use super::{claim_work_disposition, should_take_back_note};

    #[kani::proof]
    fn failed_or_silent_claim_end_always_takes_back_note_and_never_says_done() {
        let answer_ok: bool = kani::any();
        let end_succeeded: bool = kani::any();
        let is_terminal_settlement: bool = kani::any();

        let disposition = claim_work_disposition(answer_ok, end_succeeded, is_terminal_settlement);

        assert!(
            should_take_back_note(answer_ok, end_succeeded) == !end_succeeded,
            "the start note must be taken back iff held.end did not succeed"
        );
        if !end_succeeded {
            assert!(
                disposition.take_back_note,
                "a silent, timed-out, or failed claim end must take back the start note"
            );
            assert!(
                !disposition.says_done,
                "a silent, timed-out, or failed claim end must never say the job is done"
            );
        }

        kani::cover!(!end_succeeded && answer_ok);
        kani::cover!(!end_succeeded && !answer_ok);
        kani::cover!(end_succeeded && disposition.says_done);
    }

    #[kani::proof]
    fn claim_work_never_keeps_connection_and_only_says_done_after_committed_settlement() {
        let answer_ok: bool = kani::any();
        let end_succeeded: bool = kani::any();
        let is_terminal_settlement: bool = kani::any();

        let disposition = claim_work_disposition(answer_ok, end_succeeded, is_terminal_settlement);

        assert!(
            !disposition.keeps_connection,
            "a finished poll must never keep the claim connection"
        );
        assert!(
            disposition.says_done == (answer_ok && end_succeeded && is_terminal_settlement),
            "the worker says done iff the handler ran, held.end committed, and the settlement is terminal"
        );

        kani::cover!(disposition.says_done);
        kani::cover!(!disposition.says_done && end_succeeded);
        kani::cover!(!disposition.says_done && !end_succeeded);
    }
}
