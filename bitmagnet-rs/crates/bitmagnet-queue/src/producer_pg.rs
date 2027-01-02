//! Strict PostgreSQL insertion for constructed queue jobs.

use bitmagnet_db::place::Jobs;
use bitmagnet_db::{Commit, CommitError, Savepoint, Write};
use chrono::{DateTime, TimeDelta, Utc};
use sqlx::postgres::types::PgInterval;
use sqlx::postgres::PgArguments;
use sqlx::query::Query;
use sqlx::{Postgres, QueryBuilder, Transaction};
use tokio::time::Instant;

use crate::pg::STEP;
use crate::{
    fingerprint, QueueJob, QueueJobStatus, QueuePgError, QueueStore, DEFAULT_ARCHIVAL_DURATION,
    PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};

/// Result of inserting one job through the active-fingerprint deduplication
/// contract used by Go's `ON CONFLICT DO NOTHING` producer path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActiveJobInsertReceipt {
    /// PostgreSQL inserted a new pending row and assigned this ID.
    Inserted { id: String },
    /// The partial unique index observed the fingerprint in pending or retry.
    ///
    /// This records the statement's conflict outcome, not a durable assertion
    /// that the competing row is still active after the statement returns.
    ExistingActiveFingerprint,
}

/// A logical queue job whose application-clock eligibility timestamp has been
/// materialized. Batch callers prepare each child when its source page is
/// planned, preserving Go's page-by-page `RunAfter` ordering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedQueueJob {
    job: QueueJob,
    run_after: DateTime<Utc>,
}

impl PreparedQueueJob {
    /// Materialize the Go constructor-time `run_after` value, including the
    /// logical job's configured delay.
    pub fn materialize_at(
        job: QueueJob,
        materialized_at: DateTime<Utc>,
    ) -> Result<Self, QueuePgError> {
        let run_after = materialize_run_after(materialized_at, job.delay)?;
        Ok(Self { job, run_after })
    }
}

/// Pure validation/projection error for producer checks that need no I/O or
/// heap allocation. Converted into [`QueuePgError`] at the query boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProducerCheckError {
    StatusNotPending,
    ArchivalNotSevenDays,
    DueNowHasDelay,
    BatchMaxRetries,
    BatchChildPriority,
    BatchContinuation,
    BatchUnsupportedQueue,
    BatchAddedCount,
    Integer {
        field: &'static str,
        value: u64,
    },
    DurationOverflow {
        field: &'static str,
        duration: std::time::Duration,
    },
    SlotOverflow {
        field: &'static str,
        microseconds: u128,
    },
    DurationPrecision {
        field: &'static str,
        submicro_nanoseconds: u32,
    },
}

impl From<ProducerCheckError> for QueuePgError {
    fn from(error: ProducerCheckError) -> Self {
        match error {
            ProducerCheckError::StatusNotPending => {
                Self::InvalidProducerJob("status must be pending")
            }
            ProducerCheckError::ArchivalNotSevenDays => {
                Self::InvalidProducerJob("archival_duration must be seven days")
            }
            ProducerCheckError::DueNowHasDelay => {
                Self::InvalidProducerJob("a job that is due now has no delay")
            }
            ProducerCheckError::BatchMaxRetries => {
                Self::InvalidProducerJob("batch plan max_retries must be two")
            }
            ProducerCheckError::BatchChildPriority => {
                Self::InvalidProducerJob("batch child priority must be four or ten")
            }
            ProducerCheckError::BatchContinuation => Self::InvalidProducerJob(
                "batch continuation must be the final job with priority zero",
            ),
            ProducerCheckError::BatchUnsupportedQueue => {
                Self::InvalidProducerJob("batch plan contains an unsupported queue")
            }
            ProducerCheckError::BatchAddedCount => {
                Self::InvalidProducerJob("batch capability inserted an unexpected row count")
            }
            ProducerCheckError::Integer { field, value } => {
                Self::InvalidProducerInteger { field, value }
            }
            ProducerCheckError::DurationOverflow { field, duration } => {
                Self::InvalidProducerDuration {
                    field,
                    microseconds: duration.as_micros(),
                }
            }
            ProducerCheckError::SlotOverflow {
                field,
                microseconds,
            } => Self::InvalidProducerDuration {
                field,
                microseconds,
            },
            ProducerCheckError::DurationPrecision {
                field,
                submicro_nanoseconds,
            } => Self::InvalidProducerDurationPrecision {
                field,
                submicro_nanoseconds,
            },
        }
    }
}

fn materialize_run_after(
    materialized_at: DateTime<Utc>,
    delay: std::time::Duration,
) -> Result<DateTime<Utc>, ProducerCheckError> {
    let delta =
        chrono::TimeDelta::from_std(delay).map_err(|_| ProducerCheckError::DurationOverflow {
            field: "delay",
            duration: delay,
        })?;
    materialized_at
        .checked_add_signed(delta)
        .ok_or(ProducerCheckError::DurationOverflow {
            field: "delay",
            duration: delay,
        })
}

/// Compute the ordered microsecond offset `delay_micros + place` for slot
/// `place` in a batch passed to `ensure_process_torrent_jobs`.
///
/// PostgreSQL stores timestamps at microsecond resolution, so adding `place`
/// microseconds preserves the caller's slice order for jobs with equal delay
/// and fails closed on overflow instead of panicking.
fn slot_offset_micros(place: usize, delay_micros: i64) -> Result<i64, ProducerCheckError> {
    if delay_micros < 0 {
        return Err(ProducerCheckError::SlotOverflow {
            field: "delay",
            microseconds: 0,
        });
    }
    let offset_us = i64::try_from(place).map_err(|_| ProducerCheckError::SlotOverflow {
        field: "delay",
        microseconds: u128::try_from(place).unwrap_or(u128::MAX),
    })?;
    delay_micros
        .checked_add(offset_us)
        .ok_or(ProducerCheckError::SlotOverflow {
            field: "delay",
            microseconds: (delay_micros as u128) + (offset_us as u128),
        })
}

fn materialize_slot_run_after(
    base: DateTime<Utc>,
    place: usize,
    delay_micros: i64,
) -> Result<DateTime<Utc>, ProducerCheckError> {
    let total_us = slot_offset_micros(place, delay_micros)?;
    base.checked_add_signed(TimeDelta::microseconds(total_us))
        .ok_or(ProducerCheckError::SlotOverflow {
            field: "delay",
            microseconds: total_us as u128,
        })
}

fn project_max_retries(max_retries: u32) -> Result<i32, ProducerCheckError> {
    i32::try_from(max_retries).map_err(|_| ProducerCheckError::Integer {
        field: "max_retries",
        value: u64::from(max_retries),
    })
}

fn validate_pending_and_archival(
    status: QueueJobStatus,
    archival_duration: std::time::Duration,
) -> Result<(), ProducerCheckError> {
    if status != QueueJobStatus::Pending {
        return Err(ProducerCheckError::StatusNotPending);
    }
    if archival_duration != DEFAULT_ARCHIVAL_DURATION {
        return Err(ProducerCheckError::ArchivalNotSevenDays);
    }
    Ok(())
}

/// PostgreSQL-representable values derived from a borrowed [`QueueJob`].
///
/// This preparation is transaction-neutral: it does not own or access a pool,
/// choose a timestamp, execute SQL, or impose queue-specific classifier
/// semantics. Callers can therefore validate a complete application plan
/// before beginning their own transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PgQueueJobValues<'a> {
    /// The validated logical job. Its payload and text fields remain borrowed.
    pub job: &'a QueueJob,
    /// `max_retries` checked for PostgreSQL's signed `integer` type.
    pub max_retries: i32,
    /// The relative eligibility delay checked for PostgreSQL `interval`.
    pub delay: PgInterval,
    /// The exact seven-day retention default projected to PostgreSQL `interval`.
    pub archival_duration: PgInterval,
}

/// Validate and project a logical queue job into PostgreSQL-representable
/// values without starting a transaction or materializing timestamps.
///
/// Validation covers JSON syntax, recursively decoded JSON strings and object
/// keys containing NUL, PostgreSQL text NUL safety, the constructor invariants
/// for pending status/fingerprint/seven-day archival duration, and signed
/// PostgreSQL bounds for retry and relative-delay values. The archival value is
/// not independently variable: the seven-day invariant is checked before that
/// fixed default is projected to an interval.
///
/// # Errors
///
/// Returns [`QueuePgError`] when any logical value cannot be represented by the
/// generic PostgreSQL insertion contract.
pub(crate) fn prepare_pg_queue_job_values(
    job: &QueueJob,
) -> Result<PgQueueJobValues<'_>, QueuePgError> {
    let payload = validate_common_job(job)?;
    if job.queue.contains('\0') {
        return Err(QueuePgError::InvalidProducerJob(
            "queue contains a NUL byte",
        ));
    }
    if job.fingerprint.contains('\0') {
        return Err(QueuePgError::InvalidProducerJob(
            "fingerprint contains a NUL byte",
        ));
    }
    if json_contains_nul(&payload) {
        return Err(QueuePgError::InvalidProducerJob(
            "payload JSON contains a decoded NUL string",
        ));
    }

    let max_retries = project_max_retries(job.max_retries)?;
    let delay = duration_interval("delay", job.delay)?;
    let archival_duration = duration_interval("archival_duration", job.archival_duration)?;

    Ok(PgQueueJobValues {
        job,
        max_retries,
        delay,
        archival_duration,
    })
}

struct PreparedJob<'a> {
    job: &'a PreparedQueueJob,
    max_retries: i32,
    archival_duration: PgInterval,
}

fn prepare_materialized_jobs(
    jobs: &[PreparedQueueJob],
) -> Result<Vec<PreparedJob<'_>>, QueuePgError> {
    jobs.iter()
        .map(|prepared| {
            let job = &prepared.job;
            validate_common_job(job)?;
            let max_retries = project_max_retries(job.max_retries)?;
            let archival_duration =
                duration_interval("archival_duration", DEFAULT_ARCHIVAL_DURATION)?;
            Ok(PreparedJob {
                job: prepared,
                max_retries,
                archival_duration,
            })
        })
        .collect()
}

fn committed<T>(commit: Commit<T>) -> Result<T, QueuePgError> {
    match commit {
        Commit::Done(value) => Ok(value),
        Commit::RolledBack(error) => Err(CommitError::RolledBack(error).into()),
        Commit::Unknown(error) => Err(CommitError::Unknown(error).into()),
    }
}

impl QueueStore {
    /// Insert one constructed job, accepting only an active-fingerprint conflict.
    ///
    /// The one-statement auto-commit boundary matches Go's retry publication:
    /// the job becomes durable before the processor opens its persistence
    /// transaction. The explicit partial-index arbiter ensures unrelated unique
    /// constraints and trigger failures remain errors instead of being mistaken
    /// for successful deduplication.
    pub async fn insert_job_idempotent(
        &self,
        job: &QueueJob,
    ) -> Result<ActiveJobInsertReceipt, QueuePgError> {
        let job = job.clone();
        let commit = Write::begin(self.pool(), Instant::now() + STEP)
            .await?
            .step(Jobs, async move |mut tx, ()| {
                insert_job_idempotent_with_executor(&mut *tx, &job).await
            })
            .await?
            .commit()
            .await;
        committed(commit)
    }

    /// [`ensure_jobs_after_commit`] in a transaction of its own, for changes that
    /// are committed already.
    ///
    /// # Errors
    ///
    /// Those of [`ensure_jobs_after_commit`]. If the commit fails, the jobs may be
    /// there or not. To call this again does no harm.
    pub async fn ensure_jobs(&self, jobs: &[QueueJob]) -> Result<(), QueuePgError> {
        let statement = ensure_jobs_statement(jobs)?;
        let commit = Write::begin(self.pool(), Instant::now() + STEP)
            .await?
            .step(Jobs, async move |mut tx, ()| tx.execute(statement).await)
            .await?
            .commit()
            .await;
        committed(commit)
    }

    /// Insert constructed jobs in one atomic statement without conflict suppression.
    ///
    /// PostgreSQL assigns the UUID. One application-clock `created_at` value is
    /// shared by the entire insert, while each caller-materialized `run_after`
    /// remains exact. This mirrors GORM's slice-create timestamp behavior.
    /// Active-fingerprint conflicts are returned unchanged (normally SQLSTATE
    /// `23505`), so any conflict rolls back the complete statement.
    pub async fn insert_jobs_strict(&self, jobs: &[PreparedQueueJob]) -> Result<(), QueuePgError> {
        if jobs.is_empty() {
            return Ok(());
        }
        let jobs = jobs.to_vec();
        let commit = Write::begin(self.pool(), Instant::now() + STEP)
            .await?
            .step(Jobs, async move |mut tx, ()| {
                insert_jobs_strict_with_executor(&mut *tx, &jobs).await
            })
            .await?
            .commit()
            .await;
        committed(commit)
    }
}

/// The jobs of one `process_torrent_batch` job, checked, as migration 32's function
/// takes them: one for each page, and perhaps one for the next chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BatchInsert {
    child_payloads: Vec<String>,
    child_run_afters: Vec<DateTime<Utc>>,
    child_priorities: Vec<i32>,
    continuation: Option<(String, DateTime<Utc>)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BatchQueue {
    ProcessTorrent,
    ProcessTorrentBatch,
    Other,
}

impl BatchQueue {
    fn from_name(queue: &str) -> Self {
        match queue {
            PROCESS_TORRENT => Self::ProcessTorrent,
            PROCESS_TORRENT_BATCH => Self::ProcessTorrentBatch,
            _ => Self::Other,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BatchJobRole {
    Child,
    Continuation,
}

fn classify_batch_job(
    queue: BatchQueue,
    priority: i32,
    max_retries: u32,
    is_last: bool,
) -> Result<BatchJobRole, ProducerCheckError> {
    if max_retries != 2 {
        return Err(ProducerCheckError::BatchMaxRetries);
    }
    match queue {
        BatchQueue::ProcessTorrent if matches!(priority, 4 | 10) => Ok(BatchJobRole::Child),
        BatchQueue::ProcessTorrentBatch if is_last && priority == 0 => {
            Ok(BatchJobRole::Continuation)
        }
        BatchQueue::ProcessTorrent => Err(ProducerCheckError::BatchChildPriority),
        BatchQueue::ProcessTorrentBatch => Err(ProducerCheckError::BatchContinuation),
        BatchQueue::Other => Err(ProducerCheckError::BatchUnsupportedQueue),
    }
}

fn checked_batch_added(
    added: i64,
    children: usize,
    continues: bool,
) -> Result<u64, ProducerCheckError> {
    let planned = children.checked_add(usize::from(continues));
    match (u64::try_from(added), planned) {
        (Ok(added), Some(planned)) if usize::try_from(added).is_ok_and(|n| n <= planned) => {
            Ok(added)
        }
        _ => Err(ProducerCheckError::BatchAddedCount),
    }
}

impl BatchInsert {
    pub(crate) fn of(jobs: Vec<PreparedQueueJob>) -> Result<Self, QueuePgError> {
        let mut insert = Self {
            child_payloads: Vec::new(),
            child_run_afters: Vec::new(),
            child_priorities: Vec::new(),
            continuation: None,
        };
        let count = jobs.len();
        for (index, PreparedQueueJob { job, run_after }) in jobs.into_iter().enumerate() {
            let payload = validate_common_job(&job)?;
            if !payload.is_object() {
                return Err(QueuePgError::InvalidProducerJob(
                    "batch plan payload must be a JSON object",
                ));
            }
            let is_last = index + 1 == count;
            match classify_batch_job(
                BatchQueue::from_name(job.queue.as_str()),
                job.priority,
                job.max_retries,
                is_last,
            )? {
                BatchJobRole::Child => {
                    insert.child_payloads.push(job.payload);
                    insert.child_run_afters.push(run_after);
                    insert.child_priorities.push(job.priority);
                }
                BatchJobRole::Continuation => {
                    insert.continuation = Some((job.payload, run_after));
                }
            }
        }
        Ok(insert)
    }

    pub(crate) const fn children(&self) -> usize {
        self.child_payloads.len()
    }

    pub(crate) const fn continues(&self) -> bool {
        self.continuation.is_some()
    }

    /// Adds a job for each page that has none waiting, also if one runs, and the
    /// one for the next chunk unless it is active. Returns how many it has added.
    pub(crate) async fn add(&self, claim: &mut Savepoint<'_>) -> Result<u64, QueuePgError> {
        let (continuation_payload, continuation_run_after) = self
            .continuation
            .as_ref()
            .map(|(payload, run_after)| (payload.as_str(), *run_after))
            .unzip();
        let added: i64 = sqlx::query_scalar(
            "SELECT public.process_torrent_batch_enqueue_plan(\
               $1::text[], $2::timestamptz[], $3::integer[], \
               $4::text, $5::timestamptz, $6::timestamptz\
             )",
        )
        .bind(&self.child_payloads)
        .bind(&self.child_run_afters)
        .bind(&self.child_priorities)
        .bind(continuation_payload)
        .bind(continuation_run_after)
        .bind(Utc::now())
        .fetch_one(&mut ***claim)
        .await?;
        Ok(checked_batch_added(
            added,
            self.children(),
            self.continues(),
        )?)
    }
}

/// Insert constructed jobs through a caller-owned transaction or pool without
/// conflict suppression.
///
/// This is the transaction-aware form of [`QueueStore::insert_jobs_strict`].
/// It lets higher-level operations compose a purge and enqueue atomically
/// without duplicating the queue validation or insert projection.
pub async fn insert_jobs_strict_with_executor<'e, E>(
    executor: E,
    jobs: &[PreparedQueueJob],
) -> Result<(), QueuePgError>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    if jobs.is_empty() {
        return Ok(());
    }

    // Validate every application value before PostgreSQL sees any row.
    let prepared = prepare_materialized_jobs(jobs)?;

    let created_at = Utc::now();
    let mut query = QueryBuilder::<Postgres>::new(
        "INSERT INTO queue_jobs (fingerprint, queue, status, payload, retries, \
         max_retries, run_after, ran_at, error, deadline, archival_duration, \
         created_at, priority) ",
    );
    query.push_values(&prepared, |mut row, prepared| {
        row.push_bind(&prepared.job.job.fingerprint)
            .push_bind(&prepared.job.job.queue)
            .push("'pending'::queue_job_status")
            .push_bind(&prepared.job.job.payload)
            .push_unseparated("::jsonb")
            .push("0")
            .push_bind(prepared.max_retries)
            .push_bind(prepared.job.run_after)
            .push("NULL")
            .push("NULL")
            .push("NULL")
            .push_bind(prepared.archival_duration)
            .push_bind(created_at)
            .push_bind(prepared.job.job.priority);
    });

    query.build().execute(executor).await?;
    Ok(())
}

/// Insert one constructed job through a caller-owned transaction or pool,
/// accepting only an active-fingerprint conflict.
///
/// This is the transaction-aware form of [`QueueStore::insert_job_idempotent`],
/// with the same statement. Inside a transaction the insert commits or rolls
/// back with the caller's other statements.
pub async fn insert_job_idempotent_with_executor<'e, E>(
    executor: E,
    job: &QueueJob,
) -> Result<ActiveJobInsertReceipt, QueuePgError>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let prepared = PreparedQueueJob::materialize_at(job.clone(), Utc::now())?;
    let values = prepare_pg_queue_job_values(&prepared.job)?;
    let created_at = Utc::now();
    let inserted_id = sqlx::query_scalar::<_, String>(
        "INSERT INTO queue_jobs (fingerprint, queue, status, payload, retries, \
         max_retries, run_after, ran_at, error, deadline, archival_duration, \
         created_at, priority) \
         VALUES ($1, $2, 'pending'::queue_job_status, $3::jsonb, 0, $4, $5, \
                 NULL, NULL, NULL, $6, $7, $8) \
         ON CONFLICT (fingerprint) WHERE status IN ('pending', 'retry') \
         DO NOTHING \
         RETURNING id",
    )
    .bind(&values.job.fingerprint)
    .bind(&values.job.queue)
    .bind(&values.job.payload)
    .bind(values.max_retries)
    .bind(prepared.run_after)
    .bind(values.archival_duration)
    .bind(created_at)
    .bind(values.job.priority)
    .fetch_optional(executor)
    .await?;

    Ok(match inserted_id {
        Some(id) => ActiveJobInsertReceipt::Inserted { id },
        None => ActiveJobInsertReceipt::ExistingActiveFingerprint,
    })
}

/// Each of `jobs`, which are `process_torrent` jobs, reads its torrents after
/// `transaction` has committed.
///
/// Whoever changes a torrent calls this in the same transaction. The queue takes
/// no second active job with the same fingerprint, and that there is one is not
/// enough: it may be running, and have read the torrents before this transaction.
/// So for each job
///
/// - if the queue takes it, that is the one
/// - if one waits, this locks its row until the transaction ends. No worker can
///   claim it before, so it reads what the transaction has written. Of several,
///   this takes the one that is due first
/// - if one runs, this adds a copy: the same job under a fingerprint of its own
///
/// The rule is in PostgreSQL, in `ensure_process_torrent_jobs` of migration 45, so
/// that Go and other functions in the database follow it too.
///
/// It does not wait for a job that runs. So two jobs for one torrent can run at
/// once. Any worker may run them, as long as it keeps the row of its job locked
/// until it has ended, as Go's does.
///
/// A job that waits keeps its own delay, priority and retries. So this promises
/// that a job reads the change, not when: one that has failed waits for its next
/// try, which can be hours away. [`ensure_jobs_due_now`] promises more.
///
/// New jobs with the same delay and priority are due in the order of `jobs`. That
/// matters if one writes what the next one reads, such as the film that both name.
///
/// # The transaction
///
/// - It must not have claimed one of these jobs itself. A transaction does not
///   notice its own lock, so the job would count as one that waits. Nobody can do
///   this by accident: a handler has no access to the transaction of its claim,
///   and [`JobVerdict::Split`](crate::JobVerdict::Split) names the claimed job. A
///   job that is claimed on another connection counts as running.
/// - An insert waits for a transaction that has added the same job and is still
///   open. Therefore this takes the jobs in a fixed order. A caller that needs
///   several passes them all at once.
/// - It should be `READ COMMITTED`. With a stricter level, PostgreSQL ends it with
///   a serialization failure if one of the jobs has changed since its snapshot.
/// - Its role needs `SELECT`, `INSERT`, and `UPDATE` on at least one column of
///   `queue_jobs`. The last is for the lock.
///
/// # Errors
///
/// An invalid job, before the first statement. Or a database error, and then the
/// caller must roll back. Two of them come from the function itself: `53400` says
/// that a job runs 100 times at once, which is the limit, and `QJ001` that
/// something drops the insert without an error, such as a trigger.
pub async fn ensure_jobs_after_commit(
    transaction: &mut Transaction<'_, Postgres>,
    jobs: &[QueueJob],
) -> Result<(), QueuePgError> {
    ensure_jobs_statement(jobs)?
        .execute(&mut **transaction)
        .await?;
    Ok(())
}

/// Which `ensure_process_torrent_jobs` contract a Rust caller invokes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnsureMode {
    /// Normal producer: preserves ordinary retry timing (`due_now = false`) and names no claim.
    AfterCommit,
    /// Worker split beside an active claim: preserves retry timing and passes `claimed_fingerprint`.
    BesideClaim,
    /// User-requested immediate run: refuses nonzero delays and enables `due_now`.
    DueNow,
}

const ENSURE_AFTER_COMMIT_SQL: &str = "SELECT public.ensure_process_torrent_jobs(\
           $1::text[], $2::timestamptz[], $3::integer[], $4::integer[], $5::timestamptz\
         )";

const ENSURE_BESIDE_CLAIM_SQL: &str = "SELECT public.ensure_process_torrent_jobs(\
           $1::text[], $2::timestamptz[], $3::integer[], $4::integer[], $5::timestamptz, \
           claimed_fingerprint => $6::text\
         )";

const ENSURE_DUE_NOW_SQL: &str = "SELECT public.ensure_process_torrent_jobs(\
           $1::text[], $2::timestamptz[], $3::integer[], $4::integer[], $5::timestamptz, \
           due_now => true\
         )";

impl EnsureMode {
    const fn sql(self) -> &'static str {
        match self {
            Self::AfterCommit => ENSURE_AFTER_COMMIT_SQL,
            Self::BesideClaim => ENSURE_BESIDE_CLAIM_SQL,
            Self::DueNow => ENSURE_DUE_NOW_SQL,
        }
    }
}

fn reject_due_now_delays(jobs: &[QueueJob]) -> Result<(), ProducerCheckError> {
    if jobs.iter().any(|job| !job.delay.is_zero()) {
        return Err(ProducerCheckError::DueNowHasDelay);
    }
    Ok(())
}

/// The one statement of [`ensure_jobs_after_commit`], for a transaction of another
/// type, such as one with a time limit. All that is said there holds here too.
///
/// The jobs are due from the time of this call.
///
/// # Errors
///
/// An invalid job.
pub fn ensure_jobs_statement(
    jobs: &[QueueJob],
) -> Result<Query<'_, Postgres, PgArguments>, QueuePgError> {
    statement(jobs, EnsureMode::AfterCommit)
}

/// The statement of [`ensure_jobs_after_commit`] for a transaction that has claimed
/// the job with this fingerprint, and settles it afterwards. That job counts as one
/// that runs, so a new one that is the same gets a copy. Needs migration 45.
///
/// Only the claim itself calls it, because it knows which job it holds.
pub(crate) fn ensure_jobs_beside_claim<'q>(
    jobs: &'q [QueueJob],
    claimed_fingerprint: &'q str,
) -> Result<Query<'q, Postgres, PgArguments>, QueuePgError> {
    let statement = statement(jobs, EnsureMode::BesideClaim)?;
    Ok(statement.bind(claimed_fingerprint))
}

/// The statement of [`ensure_jobs_after_commit`] for somebody who waits for the
/// result, such as a user who asks for a new classification: each job is also due
/// once the transaction that runs it has committed.
///
/// A job that waits becomes what a new one would be: pending, with all its tries,
/// due now and with the priority of the one in `jobs`. It keeps an earlier time and
/// a priority that comes first. If another transaction holds the job that waits,
/// this adds a copy, since that one may leave it as it is.
///
/// Due is not started: jobs that come first are still in front of it, and a worker
/// has to be free. A job that runs is left alone, and gets a copy.
///
/// Only for what a person asks for. New tries are right because somebody wants to
/// know the result now. A program that asked for them with each change would keep a
/// job that always fails from ever ending.
///
/// # The transaction
///
/// What [`ensure_jobs_after_commit`] says, and
///
/// - Whoever asks for the same job meanwhile waits until this transaction ends,
///   also through [`ensure_jobs_after_commit`]. So keep it short.
/// - Its role needs `UPDATE` on `status`, `retries`, `run_after` and `priority` of
///   `queue_jobs`.
///
/// # Errors
///
/// Those of [`ensure_jobs_after_commit`]. A job with a delay is an invalid one.
pub fn ensure_jobs_due_now(
    jobs: &[QueueJob],
) -> Result<Query<'_, Postgres, PgArguments>, QueuePgError> {
    reject_due_now_delays(jobs)?;
    statement(jobs, EnsureMode::DueNow)
}

fn statement<'q>(
    jobs: &'q [QueueJob],
    mode: EnsureMode,
) -> Result<Query<'q, Postgres, PgArguments>, QueuePgError> {
    let now = Utc::now();
    let mut payloads = Vec::with_capacity(jobs.len());
    let mut run_afters = Vec::with_capacity(jobs.len());
    let mut priorities = Vec::with_capacity(jobs.len());
    let mut max_retries = Vec::with_capacity(jobs.len());
    for (place, job) in jobs.iter().enumerate() {
        if job.queue != PROCESS_TORRENT {
            return Err(QueuePgError::InvalidProducerJob(
                "queue must be process_torrent",
            ));
        }
        let values = prepare_pg_queue_job_values(job)?;
        payloads.push(job.payload.as_str());
        run_afters.push(materialize_slot_run_after(
            now,
            place,
            values.delay.microseconds,
        )?);
        priorities.push(job.priority);
        max_retries.push(values.max_retries);
    }
    Ok(sqlx::query(mode.sql())
        .bind(payloads)
        .bind(run_afters)
        .bind(priorities)
        .bind(max_retries)
        .bind(now))
}

/// The statement that adds `job` with the ID `id`, unless there is one with that ID. It returns the
/// ID if it has added the job.
///
/// So somebody who does not know whether an earlier try was committed can try again. That holds as
/// long as the job's row is there, also after it has ended.
///
/// # Errors
///
/// An invalid job.
pub fn insert_job_once<'a>(
    id: &'a str,
    job: &'a QueueJob,
) -> Result<Query<'a, Postgres, PgArguments>, QueuePgError> {
    let values = prepare_pg_queue_job_values(job)?;
    let now = Utc::now();
    let run_after = PreparedQueueJob::materialize_at(job.clone(), now)?.run_after;
    Ok(sqlx::query(
        "INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, max_retries, run_after, \
           archival_duration, created_at, priority) \
         VALUES ($1, $2, $3, 'pending', $4::jsonb, $5, $6, $7, $8, $9) \
         ON CONFLICT (id) DO NOTHING RETURNING id",
    )
    .bind(id)
    .bind(&job.fingerprint)
    .bind(&job.queue)
    .bind(&job.payload)
    .bind(values.max_retries)
    .bind(run_after)
    .bind(values.archival_duration)
    .bind(now)
    .bind(job.priority))
}

fn validate_common_job(job: &QueueJob) -> Result<serde_json::Value, QueuePgError> {
    let payload = parse_payload(job)?;
    validate_pending_and_archival(job.status, job.archival_duration)?;
    if fingerprint(&job.queue, &job.payload) != job.fingerprint {
        return Err(QueuePgError::InvalidProducerJob(
            "fingerprint does not match queue and payload bytes",
        ));
    }
    Ok(payload)
}

fn parse_payload(job: &QueueJob) -> Result<serde_json::Value, QueuePgError> {
    serde_json::from_str::<serde_json::Value>(&job.payload)
        .map_err(|source| QueuePgError::InvalidProducerPayload { source })
}

fn json_contains_nul(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::String(value) => value.contains('\0'),
        serde_json::Value::Array(values) => values.iter().any(json_contains_nul),
        serde_json::Value::Object(values) => values
            .iter()
            .any(|(key, value)| key.contains('\0') || json_contains_nul(value)),
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            false
        }
    }
}

const MAX_INTERVAL_SECS: u64 = (i64::MAX as u64) / 1_000_000;
const MAX_INTERVAL_TAIL_MICROS: u32 = ((i64::MAX as u64) % 1_000_000) as u32;

/// Go's worker reads the whole row to claim a job, and can't read an interval with days or months. It
/// would fail at that job each time, and not get to those behind it. So all of it is in microseconds.
fn duration_interval(
    field: &'static str,
    duration: std::time::Duration,
) -> Result<PgInterval, ProducerCheckError> {
    let subsec_nanos = duration.subsec_nanos();
    let submicro_nanoseconds = subsec_nanos % 1_000;
    if submicro_nanoseconds != 0 {
        return Err(ProducerCheckError::DurationPrecision {
            field,
            submicro_nanoseconds,
        });
    }
    let secs = duration.as_secs();
    let subsec_micros = subsec_nanos / 1_000;
    if secs > MAX_INTERVAL_SECS
        || (secs == MAX_INTERVAL_SECS && subsec_micros > MAX_INTERVAL_TAIL_MICROS)
    {
        return Err(ProducerCheckError::DurationOverflow { field, duration });
    }
    let microseconds = (secs * 1_000_000 + u64::from(subsec_micros)) as i64;
    Ok(PgInterval {
        months: 0,
        days: 0,
        microseconds,
    })
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::time::Duration;

    use chrono::{TimeZone, Utc};

    use super::*;

    fn valid_job() -> QueueJob {
        let queue = "process_torrent".to_owned();
        let payload = r#"{"infoHash":"00112233445566778899aabbccddeeff00112233"}"#.to_owned();
        QueueJob {
            fingerprint: fingerprint(&queue, &payload),
            queue,
            status: QueueJobStatus::Pending,
            payload,
            max_retries: 2,
            priority: 10,
            archival_duration: DEFAULT_ARCHIVAL_DURATION,
            delay: Duration::from_secs(60),
        }
    }

    fn assert_send_sync<T: Send + Sync>() {}

    fn assert_send_future<F: Future + Send>(future: F) {
        drop(future);
    }

    #[test]
    fn valid_job_projects_exact_borrowed_and_postgres_values() {
        assert_send_sync::<PgQueueJobValues<'static>>();

        let job = valid_job();
        let values = prepare_pg_queue_job_values(&job).unwrap();
        assert!(std::ptr::eq(values.job, &job));
        assert_eq!(values.max_retries, 2);
        assert_eq!(
            values.delay,
            PgInterval {
                months: 0,
                days: 0,
                microseconds: 60_000_000,
            }
        );
        assert_eq!(
            values.archival_duration,
            PgInterval {
                months: 0,
                days: 0,
                microseconds: 604_800_000_000,
            }
        );
        assert_eq!(values.job.priority, 10);
        assert_eq!(values.job.payload, job.payload);
    }

    #[test]
    fn an_interval_never_has_days_or_months() {
        const DAY: u64 = 86_400;
        for seconds in [0, 1, DAY, 7 * DAY, 31 * DAY, 400 * DAY] {
            let duration = Duration::from_secs(seconds);
            let interval = duration_interval("archival_duration", duration).unwrap();
            assert_eq!((interval.months, interval.days), (0, 0));
            assert_eq!(
                u64::try_from(interval.microseconds),
                Ok(seconds * 1_000_000)
            );
        }
    }

    #[test]
    fn invalid_json_and_recursively_decoded_nul_strings_are_rejected() {
        let mut invalid = valid_job();
        invalid.payload = "{".to_owned();
        invalid.fingerprint = fingerprint(&invalid.queue, &invalid.payload);
        assert!(matches!(
            prepare_pg_queue_job_values(&invalid),
            Err(QueuePgError::InvalidProducerPayload { .. })
        ));

        for payload in [
            r#"{"nested":[{"value":"\u0000"}]}"#,
            r#"{"nested":{"key\u0000":"value"}}"#,
        ] {
            let mut nul = valid_job();
            nul.payload = payload.to_owned();
            nul.fingerprint = fingerprint(&nul.queue, &nul.payload);
            assert!(matches!(
                prepare_pg_queue_job_values(&nul),
                Err(QueuePgError::InvalidProducerJob(
                    "payload JSON contains a decoded NUL string"
                ))
            ));
        }
    }

    #[test]
    fn postgres_text_nul_is_rejected_without_bypassing_common_fingerprint_precedence() {
        let mut queue_nul = valid_job();
        queue_nul.queue.push('\0');
        queue_nul.fingerprint = fingerprint(&queue_nul.queue, &queue_nul.payload);
        assert!(matches!(
            prepare_pg_queue_job_values(&queue_nul),
            Err(QueuePgError::InvalidProducerJob(
                "queue contains a NUL byte"
            ))
        ));

        let mut fingerprint_nul = valid_job();
        fingerprint_nul.fingerprint.push('\0');
        assert!(matches!(
            prepare_pg_queue_job_values(&fingerprint_nul),
            Err(QueuePgError::InvalidProducerJob(
                "fingerprint does not match queue and payload bytes"
            ))
        ));
    }

    #[test]
    fn pending_fingerprint_and_default_archival_invariants_are_exact() {
        let mut status = valid_job();
        status.status = QueueJobStatus::Retry;
        assert!(matches!(
            prepare_pg_queue_job_values(&status),
            Err(QueuePgError::InvalidProducerJob("status must be pending"))
        ));

        let mut fingerprint_mismatch = valid_job();
        fingerprint_mismatch.fingerprint = "0".repeat(64);
        assert!(matches!(
            prepare_pg_queue_job_values(&fingerprint_mismatch),
            Err(QueuePgError::InvalidProducerJob(
                "fingerprint does not match queue and payload bytes"
            ))
        ));

        let mut archival = valid_job();
        archival.archival_duration += Duration::from_micros(1);
        assert!(matches!(
            prepare_pg_queue_job_values(&archival),
            Err(QueuePgError::InvalidProducerJob(
                "archival_duration must be seven days"
            ))
        ));
    }

    #[test]
    fn signed_retry_and_duration_bounds_are_checked() {
        let mut retries = valid_job();
        retries.max_retries = u32::try_from(i32::MAX).unwrap() + 1;
        assert!(matches!(
            prepare_pg_queue_job_values(&retries),
            Err(QueuePgError::InvalidProducerInteger {
                field: "max_retries",
                value: 2_147_483_648,
            })
        ));

        let mut delay = valid_job();
        let overflowing_microseconds = u64::try_from(i64::MAX).unwrap() + 1;
        delay.delay = Duration::from_micros(overflowing_microseconds);
        assert!(matches!(
            prepare_pg_queue_job_values(&delay),
            Err(QueuePgError::InvalidProducerDuration {
                field: "delay",
                microseconds,
            }) if microseconds == u128::from(overflowing_microseconds)
        ));

        let mut archival = valid_job();
        archival.archival_duration = Duration::from_micros(overflowing_microseconds);
        assert!(matches!(
            prepare_pg_queue_job_values(&archival),
            Err(QueuePgError::InvalidProducerJob(
                "archival_duration must be seven days"
            ))
        ));
    }

    #[test]
    fn submicrosecond_duration_precision_is_rejected_without_truncation() {
        let mut delay = valid_job();
        delay.delay = Duration::from_nanos(1);
        assert!(matches!(
            prepare_pg_queue_job_values(&delay),
            Err(QueuePgError::InvalidProducerDurationPrecision {
                field: "delay",
                submicro_nanoseconds: 1,
            })
        ));

        let mut delay = valid_job();
        delay.delay = Duration::from_nanos(999);
        assert!(matches!(
            prepare_pg_queue_job_values(&delay),
            Err(QueuePgError::InvalidProducerDurationPrecision {
                field: "delay",
                submicro_nanoseconds: 999,
            })
        ));

        let mut exact = valid_job();
        exact.delay = Duration::from_micros(1);
        let values = prepare_pg_queue_job_values(&exact).unwrap();
        assert_eq!(
            values.delay,
            PgInterval {
                months: 0,
                days: 0,
                microseconds: 1,
            }
        );
    }

    #[tokio::test]
    async fn strict_insert_preparation_preserves_absolute_materialized_timestamp() {
        let materialized_at = Utc.with_ymd_and_hms(2026, 8, 25, 12, 0, 0).unwrap();
        let job = valid_job();
        let expected_run_after = materialized_at + chrono::TimeDelta::seconds(60);
        let materialized = PreparedQueueJob::materialize_at(job, materialized_at).unwrap();
        let rows = [materialized];
        let prepared = prepare_materialized_jobs(&rows).unwrap();

        assert_eq!(prepared.len(), 1);
        assert_eq!(prepared[0].job.run_after, expected_run_after);
        assert_eq!(prepared[0].max_retries, 2);
        assert_eq!(prepared[0].archival_duration.microseconds, 604_800_000_000);

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://postgres:postgres@127.0.0.1/bitmagnet")
            .unwrap();
        assert_send_future(QueueStore::new(pool).insert_jobs_strict(&rows));
    }

    #[test]
    fn materialized_insert_preserves_archive_fingerprint_and_integer_error_precedence() {
        let run_after = Utc.with_ymd_and_hms(2026, 8, 25, 12, 1, 0).unwrap();
        let mut archive_first = valid_job();
        archive_first.archival_duration += Duration::from_micros(1);
        archive_first.fingerprint = "mismatch".to_owned();
        archive_first.max_retries = u32::MAX;
        let rows = [PreparedQueueJob {
            job: archive_first,
            run_after,
        }];
        assert!(matches!(
            prepare_materialized_jobs(&rows),
            Err(QueuePgError::InvalidProducerJob(
                "archival_duration must be seven days"
            ))
        ));

        let mut fingerprint_before_integer = valid_job();
        fingerprint_before_integer.fingerprint = "mismatch".to_owned();
        fingerprint_before_integer.max_retries = u32::MAX;
        let rows = [PreparedQueueJob {
            job: fingerprint_before_integer,
            run_after,
        }];
        assert!(matches!(
            prepare_materialized_jobs(&rows),
            Err(QueuePgError::InvalidProducerJob(
                "fingerprint does not match queue and payload bytes"
            ))
        ));
    }

    #[test]
    fn materialized_insert_does_not_project_the_logical_relative_delay() {
        let overflowing_microseconds = u64::try_from(i64::MAX).unwrap() + 1;
        let mut job = valid_job();
        job.delay = Duration::from_micros(overflowing_microseconds);
        let run_after = Utc.with_ymd_and_hms(2026, 8, 25, 12, 2, 0).unwrap();
        let rows = [PreparedQueueJob { job, run_after }];

        let prepared = prepare_materialized_jobs(&rows).unwrap();
        assert_eq!(prepared.len(), 1);
        assert_eq!(prepared[0].job.run_after, run_after);
        assert_eq!(
            prepared[0].job.job.delay,
            Duration::from_micros(overflowing_microseconds)
        );
    }

    #[test]
    fn ensure_mode_sql_and_due_now_delay_contract_are_exact() {
        assert_eq!(EnsureMode::AfterCommit.sql(), ENSURE_AFTER_COMMIT_SQL);
        assert_eq!(EnsureMode::BesideClaim.sql(), ENSURE_BESIDE_CLAIM_SQL);
        assert_eq!(EnsureMode::DueNow.sql(), ENSURE_DUE_NOW_SQL);
        assert!(!EnsureMode::AfterCommit.sql().contains("due_now"));
        assert!(!EnsureMode::AfterCommit
            .sql()
            .contains("claimed_fingerprint"));
        assert!(EnsureMode::BesideClaim
            .sql()
            .contains("claimed_fingerprint"));
        assert!(!EnsureMode::BesideClaim.sql().contains("due_now"));
        assert!(EnsureMode::DueNow.sql().contains("due_now"));
        assert!(!EnsureMode::DueNow.sql().contains("claimed_fingerprint"));

        let mut immediate = valid_job();
        immediate.delay = Duration::ZERO;
        assert!(reject_due_now_delays(&[]).is_ok());
        assert!(reject_due_now_delays(&[immediate.clone()]).is_ok());
        assert!(matches!(
            reject_due_now_delays(&[immediate, valid_job()]),
            Err(ProducerCheckError::DueNowHasDelay)
        ));
    }

    #[test]
    fn slot_run_after_orders_equal_delays_and_fails_closed_on_overflow() {
        let base = Utc.with_ymd_and_hms(2026, 8, 25, 12, 0, 0).unwrap();
        let delay_micros = 30_000_000;
        let first = materialize_slot_run_after(base, 0, delay_micros).unwrap();
        let second = materialize_slot_run_after(base, 1, delay_micros).unwrap();
        assert_eq!(second - first, TimeDelta::microseconds(1));
        assert_eq!(first - base, TimeDelta::seconds(30));

        assert!(matches!(
            materialize_slot_run_after(DateTime::<Utc>::MAX_UTC, 1, 0),
            Err(ProducerCheckError::SlotOverflow { field: "delay", .. })
        ));
    }

    #[test]
    fn batch_job_classification_and_added_count_bounds_are_exact() {
        assert_eq!(
            classify_batch_job(BatchQueue::from_name(PROCESS_TORRENT), 4, 2, false).unwrap(),
            BatchJobRole::Child
        );
        assert_eq!(
            classify_batch_job(BatchQueue::from_name(PROCESS_TORRENT), 10, 2, true).unwrap(),
            BatchJobRole::Child
        );
        assert_eq!(
            classify_batch_job(BatchQueue::from_name(PROCESS_TORRENT_BATCH), 0, 2, true).unwrap(),
            BatchJobRole::Continuation
        );
        assert!(
            classify_batch_job(BatchQueue::from_name(PROCESS_TORRENT_BATCH), 0, 2, false).is_err()
        );
        assert!(classify_batch_job(BatchQueue::from_name(PROCESS_TORRENT), 0, 2, false).is_err());
        assert!(classify_batch_job(BatchQueue::from_name(PROCESS_TORRENT), 4, 3, false).is_err());
        assert!(classify_batch_job(BatchQueue::from_name("other"), 4, 2, false).is_err());

        assert_eq!(checked_batch_added(0, 2, false).unwrap(), 0);
        assert_eq!(checked_batch_added(3, 2, true).unwrap(), 3);
        assert!(checked_batch_added(-1, 2, true).is_err());
        assert!(checked_batch_added(4, 2, true).is_err());
        assert!(checked_batch_added(0, usize::MAX, true).is_err());
    }
}

#[cfg(kani)]
mod proofs;
