//! The claim-and-settle transaction, shared by every consumer of `queue_jobs`.
//!
//! Go's `serverHandler.handleJob` (`internal/queue/server/server.go`) claims a
//! row with `FOR UPDATE SKIP LOCKED`, keeps the row lock while the handler runs
//! on other connections, and settles the row in the same transaction. This is
//! the only place that does so in Rust. A consumer chooses what to claim
//! ([`Claim`]) and what its handler's answer means; it cannot change the rest.
//!
//! The order of the steps is in the types. [`Claimed`] owns the open
//! transaction, [`Claimed::run`] turns it into [`Ran`], and each way to end a
//! job takes [`Ran`] by value:
//!
//! - a job that was not claimed, or whose handler has not run, cannot be
//!   settled;
//! - a job cannot be settled twice, or settled after it was released;
//! - dropping either value rolls back, so the row keeps its status, retries and
//!   error, and another consumer can claim it.
//!
//! However a job leaves the queue, its [`LastLook`] says whether something is
//! left to be done, in the same transaction.

use std::fmt;
use std::future::Future;
use std::panic::AssertUnwindSafe;

use futures::future::BoxFuture;
use futures::FutureExt;
use sqlx::postgres::PgArguments;
use sqlx::query::Query;
use sqlx::{Connection as _, PgConnection, PgPool, Postgres, Row, Transaction};

use crate::backoff::calculate_backoff;
use crate::pg::{panic_message, parse_status, to_u32, ConsumeOutcome, DequeuedJob};
use crate::producer_pg::insert_job_idempotent_with_executor;
use crate::{
    ActiveJobInsertReceipt, ProcessTorrentAdmission, QueueJob, QueueJobStatus, QueuePgError,
    PROCESS_TORRENT_BATCH, PROCESS_TORRENT_SHADOW,
};

pub(crate) const DEADLINE_ERROR: &str = "the job did not complete before its deadline";
/// What comes before the error for which nothing could take a job's place.
const SUCCESSORS_ERROR: &str = "the jobs that take its place could not be queued: ";

/// Each statement of the claim transaction has to see what was committed before
/// it: see [`LastLook`].
const BEGIN_CLAIM_SQL: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

/// Ends each statement that follows the mark after 30 s, as a database error. The
/// job's own timeout is over by then.
const SUCCESSORS_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout = '30s'";

/// The first statement of every claim transaction. A claim or settle that
/// waits on a lock, such as `queue_jobs` held `ACCESS EXCLUSIVE`, then fails as
/// a database error after 30 s instead of waiting for as long as the lock is
/// held. `LOCAL` ends it with the transaction, so it never reaches the
/// handler's statements on other connections, nor this connection's next user.
const CLAIM_LOCK_TIMEOUT_SQL: &str = "SET LOCAL lock_timeout = '30s'";

/// Go's claim: the next due job of one queue.
const NEXT_CLAIM_SQL: &str = "\
SELECT id, fingerprint, queue, status::text AS status, payload::text AS payload, \
       retries::bigint AS retries, max_retries::bigint AS max_retries, priority, \
       deadline IS NOT NULL AND deadline < clock_timestamp() AS deadline_exceeded \
FROM queue_jobs \
WHERE queue = $1 AND status IN ('pending','retry') \
  AND run_after <= clock_timestamp() \
ORDER BY (status = 'retry'), priority, run_after \
FOR UPDATE SKIP LOCKED \
LIMIT 1";

/// The statements that settle a claimed job.
///
/// All of them take the job's ID and its retry count as `$1` and `$2`. The two
/// for a failure take the error as `$3`, and `retry` the delay in seconds as
/// `$4`.
struct SettleSql {
    processed: &'static str,
    retry: &'static str,
    failed: &'static str,
}

const SETTLE_TABLE: SettleSql = SettleSql {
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

/// The runtime role of this queue has no `UPDATE` on `queue_jobs`, only these
/// functions (migration 00029).
const SETTLE_INGEST_SHADOW: SettleSql = SettleSql {
    processed: "SELECT public.ingest_shadow_settle_processed($1, $2)",
    retry: "SELECT public.ingest_shadow_settle_retry($1, $2, $3, $4)",
    failed: "SELECT public.ingest_shadow_settle_failed($1, $2, $3)",
};

/// As [`SETTLE_INGEST_SHADOW`], for `process_torrent_batch` (migration 00030).
const SETTLE_PROCESS_TORRENT_BATCH: SettleSql = SettleSql {
    processed: "SELECT public.process_torrent_batch_settle_processed($1::text, $2::bigint)",
    retry: "SELECT public.process_torrent_batch_settle_retry(\
              $1::text, $2::bigint, $3::text, $4::bigint)",
    failed: "SELECT public.process_torrent_batch_settle_failed(\
              $1::text, $2::bigint, $3::text)",
};

/// Finds what a job leaves undone when it leaves the queue: processed, split, or
/// failed for good.
///
/// The queue refuses a job if an identical one is active, also if a worker has
/// that one and has already read what it needed. So whoever changes something
/// and is refused relies on the active job, which may be past the point where it
/// would notice. This is where it notices. The job is no longer active in this
/// transaction, but nothing is committed yet:
///
/// - whoever was refused because of it was refused before, so what they had
///   committed by then is visible here;
/// - whoever inserts an identical job from now on waits for the commit, and is
///   not refused.
///
/// So a change has to be committed before its job is inserted, or be undone if
/// the job is refused. Every producer does one or the other.
///
/// A job that stays in the queue, to be tried again, reads everything anew.
///
/// The handler does not say what it has read: it may have panicked or run out of
/// time. So whoever looks has to keep that outside the handler.
pub trait LastLook: fmt::Debug + Send + Sync {
    /// The job that takes the place of `job`, if something is left. It is
    /// inserted as [`crate::QueueStore::insert_job_idempotent`] inserts one.
    ///
    /// If this fails for a reason that can pass, such as a lost connection or a
    /// lock, the claim rolls back and `job` stays in the queue as it was. After
    /// any other error `job` is `failed` and names the error, because it would
    /// only come back to it, as the first job of each claim.
    fn left_over<'a>(
        &'a self,
        connection: &'a mut PgConnection,
        job: &'a DequeuedJob,
    ) -> BoxFuture<'a, Result<Option<QueueJob>, QueuePgError>>;
}

/// SQLSTATE classes of errors that say nothing about the job: a lost connection,
/// a serialization failure or a deadlock, a full server, a lock that was not to
/// be had, a cancelled statement or a server that stops, and a system error.
const PASSING_ERRORS: [&str; 6] = ["08", "40", "53", "55", "57", "58"];

/// Whether the same step may succeed the next time.
fn may_pass(error: &QueuePgError) -> bool {
    use sqlx::Error;
    let QueuePgError::Database(error) = error else {
        return false;
    };
    match error {
        Error::Database(server) => (server.code())
            .is_some_and(|code| PASSING_ERRORS.iter().any(|class| code.starts_with(class))),
        Error::RowNotFound
        | Error::TypeNotFound { .. }
        | Error::ColumnIndexOutOfBounds { .. }
        | Error::ColumnNotFound(_)
        | Error::ColumnDecode { .. }
        | Error::Encode(_)
        | Error::Decode(_) => false,
        _ => true,
    }
}

/// Which job a consumer takes next.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Claim<'a> {
    /// The next due job of this queue.
    Next(&'a str),
    /// The next due `process_torrent` job that `admission` takes and that is
    /// not one of `excluded_ids`.
    ProcessTorrent {
        admission: ProcessTorrentAdmission,
        excluded_ids: &'a [String],
        last_look: Option<&'a dyn LastLook>,
    },
}

impl<'a> Claim<'a> {
    fn last_look(&self) -> Option<&'a dyn LastLook> {
        match self {
            Self::Next(_) => None,
            Self::ProcessTorrent { last_look, .. } => *last_look,
        }
    }

    /// The claim statement, and the statements that settle what it claims.
    /// Every other difference between the queues is in this function.
    fn statements(self) -> (Query<'a, Postgres, PgArguments>, &'static SettleSql) {
        match self {
            Self::Next(PROCESS_TORRENT_SHADOW) => (
                sqlx::query("SELECT * FROM public.ingest_shadow_claim_job()"),
                &SETTLE_INGEST_SHADOW,
            ),
            Self::Next(PROCESS_TORRENT_BATCH) => (
                sqlx::query("SELECT * FROM public.process_torrent_batch_claim_job()"),
                &SETTLE_PROCESS_TORRENT_BATCH,
            ),
            Self::Next(queue) => (sqlx::query(NEXT_CLAIM_SQL).bind(queue), &SETTLE_TABLE),
            Self::ProcessTorrent {
                admission,
                excluded_ids,
                last_look: _,
            } => {
                let claim = sqlx::query(admission.claim_sql()).bind(excluded_ids);
                let claim = match admission.max_priority() {
                    Some(max_priority) => claim.bind(max_priority),
                    None => claim,
                };
                (claim, &SETTLE_TABLE)
            }
        }
    }
}

/// How a job ends when it is settled.
#[derive(Debug)]
pub(crate) enum End {
    Processed,
    /// Failed with this error: tried again later while it has retries left.
    Failed(String),
    /// Failed with this error, whatever retries it has left.
    FailedForGood(String),
}

/// A job that is claimed and whose handler has not run yet.
#[must_use = "dropping a claimed job gives it back to the queue"]
pub(crate) struct Claimed<'a> {
    ran: Ran<'a>,
    deadline_exceeded: bool,
}

/// A claimed job whose handler has run, or that was past its deadline.
#[must_use = "dropping a job without settling it gives it back to the queue"]
pub(crate) struct Ran<'a> {
    tx: Transaction<'static, Postgres>,
    job: DequeuedJob,
    /// The retry count in the row, before this attempt.
    stored_retries: u32,
    settle: &'static SettleSql,
    last_look: Option<&'a dyn LastLook>,
}

impl<'a> Claimed<'a> {
    /// Claim the next job, if there is one.
    pub(crate) async fn next(
        pool: &PgPool,
        claim: Claim<'a>,
    ) -> Result<Option<Self>, QueuePgError> {
        let mut tx = pool.begin_with(BEGIN_CLAIM_SQL).await?;
        sqlx::query(CLAIM_LOCK_TIMEOUT_SQL)
            .execute(&mut *tx)
            .await?;
        let last_look = claim.last_look();
        let (claim, settle) = claim.statements();
        let Some(row) = claim.fetch_optional(&mut *tx).await? else {
            tx.commit().await?;
            return Ok(None);
        };
        let status: String = row.try_get("status")?;
        let stored_retries = to_u32("retries", row.try_get("retries")?)?;
        let job = DequeuedJob {
            id: row.try_get("id")?,
            fingerprint: row.try_get("fingerprint")?,
            queue: row.try_get("queue")?,
            original_status: parse_status(&status)?,
            payload: row.try_get("payload")?,
            retries: stored_retries,
            max_retries: to_u32("max_retries", row.try_get("max_retries")?)?,
            priority: row.try_get("priority")?,
        };
        Ok(Some(Self {
            deadline_exceeded: row.try_get("deadline_exceeded")?,
            ran: Ran {
                tx,
                job,
                stored_retries,
                settle,
                last_look,
            },
        }))
    }

    /// Run `handler` on the job, and return what it decided.
    ///
    /// A job past its deadline fails without running it, and without counting
    /// an attempt. A panic fails the job as well: the handler may already have
    /// caused side effects. `failed` makes the handler's kind of answer from
    /// the error.
    pub(crate) async fn run<H, Fut, V>(
        self,
        handler: H,
        failed: impl FnOnce(String) -> V,
    ) -> (Ran<'a>, V)
    where
        H: FnOnce(DequeuedJob) -> Fut,
        Fut: Future<Output = V>,
    {
        let mut ran = self.ran;
        if self.deadline_exceeded {
            return (ran, failed(DEADLINE_ERROR.to_owned()));
        }
        if ran.job.original_status == QueueJobStatus::Retry {
            ran.job.retries = ran.job.retries.saturating_add(1);
        }
        let job = ran.job.clone();
        let answer = match std::panic::catch_unwind(AssertUnwindSafe(|| handler(job))) {
            Ok(future) => AssertUnwindSafe(future).catch_unwind().await,
            Err(payload) => Err(payload),
        };
        let answer = answer.unwrap_or_else(|payload| {
            failed(format!("job handler panicked: {}", panic_message(&payload)))
        });
        (ran, answer)
    }
}

impl Ran<'_> {
    /// Settle the job and commit.
    pub(crate) async fn settle(mut self, end: End) -> Result<ConsumeOutcome, QueuePgError> {
        let (outcome, _) = self.write(end, &[]).await?;
        self.tx.commit().await?;
        Ok(outcome)
    }

    /// Settle the job `processed`, insert `children` in its place, and commit all
    /// of it at once. Returns how the job ended, and one receipt for each child, in
    /// order.
    pub(crate) async fn split(
        mut self,
        children: &[QueueJob],
    ) -> Result<(ConsumeOutcome, Vec<ActiveJobInsertReceipt>), QueuePgError> {
        let ended = self.write(End::Processed, children).await?;
        self.tx.commit().await?;
        Ok(ended)
    }

    /// Give the job back, unchanged. Returns it as it is in the table.
    pub(crate) async fn release(self) -> Result<DequeuedJob, QueuePgError> {
        self.tx.rollback().await?;
        Ok(DequeuedJob {
            retries: self.stored_retries,
            ..self.job
        })
    }

    /// Mark the job, and if it leaves the queue, insert what takes its place.
    ///
    /// Every end of a job comes through here, whether its handler has returned,
    /// panicked, run out of time or not run at all.
    async fn write(
        &mut self,
        end: End,
        children: &[QueueJob],
    ) -> Result<(ConsumeOutcome, Vec<ActiveJobInsertReceipt>), QueuePgError> {
        let outcome = self.mark(end).await?;
        let leaves = match &outcome {
            ConsumeOutcome::RetryScheduled { .. } | ConsumeOutcome::Empty => false,
            ConsumeOutcome::Processed { .. } | ConsumeOutcome::Failed { .. } => true,
        };
        if !leaves || (children.is_empty() && self.last_look.is_none()) {
            return Ok((outcome, Vec::new()));
        }
        // The mark stays when this is undone, so nobody sees the job active again.
        let mut attempt = self.tx.begin().await?;
        match insert_successors(&mut attempt, &self.job, children, self.last_look).await {
            Ok(receipts) => {
                attempt.commit().await?;
                Ok((outcome, receipts))
            }
            Err(error) if may_pass(&error) => Err(error),
            Err(error) => {
                attempt.rollback().await?;
                let before = match outcome {
                    ConsumeOutcome::Failed { error, .. } => format!("{error}; "),
                    _ => String::new(),
                };
                let error = format!("{before}{SUCCESSORS_ERROR}{error}");
                let outcome = self.mark(End::FailedForGood(error)).await?;
                Ok((outcome, Vec::new()))
            }
        }
    }

    /// The only place where a job's row changes.
    async fn mark(&mut self, end: End) -> Result<ConsumeOutcome, QueuePgError> {
        let job = self.job.clone();
        let retries = i64::from(job.retries);
        let (statement, outcome) = match end {
            End::Processed => (
                sqlx::query(self.settle.processed)
                    .bind(&self.job.id)
                    .bind(retries),
                ConsumeOutcome::Processed { job },
            ),
            End::Failed(error) if job.retries < job.max_retries => {
                let delay = calculate_backoff(job.retries);
                (
                    sqlx::query(self.settle.retry)
                        .bind(&self.job.id)
                        .bind(retries)
                        .bind(error)
                        .bind(i64::try_from(delay.as_secs()).unwrap_or(i64::MAX)),
                    ConsumeOutcome::RetryScheduled { job, delay },
                )
            }
            End::Failed(error) | End::FailedForGood(error) => (
                sqlx::query(self.settle.failed)
                    .bind(&self.job.id)
                    .bind(retries)
                    .bind(error.clone()),
                ConsumeOutcome::Failed { job, error },
            ),
        };
        statement.execute(&mut *self.tx).await?;
        Ok(outcome)
    }
}

/// Insert `children`, and what the last look at `job` finds. That works only once
/// `job` is no longer active: before, a job identical to it would be refused, and
/// the look could miss a change.
async fn insert_successors(
    connection: &mut PgConnection,
    job: &DequeuedJob,
    children: &[QueueJob],
    last_look: Option<&dyn LastLook>,
) -> Result<Vec<ActiveJobInsertReceipt>, QueuePgError> {
    sqlx::query(SUCCESSORS_TIMEOUT_SQL)
        .execute(&mut *connection)
        .await?;
    let mut receipts = Vec::with_capacity(children.len());
    for child in children {
        receipts.push(insert_job_idempotent_with_executor(&mut *connection, child).await?);
    }
    let left = match last_look {
        Some(last_look) => last_look.left_over(&mut *connection, job).await?,
        None => None,
    };
    if let Some(left) = left {
        insert_job_idempotent_with_executor(&mut *connection, &left).await?;
    }
    Ok(receipts)
}
