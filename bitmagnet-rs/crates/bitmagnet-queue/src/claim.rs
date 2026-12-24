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

use std::future::Future;
use std::panic::AssertUnwindSafe;

use futures::FutureExt;
use sqlx::postgres::PgArguments;
use sqlx::query::Query;
use sqlx::{PgPool, Postgres, Row, Transaction};

use self::held::Held;
use crate::backoff::calculate_backoff;
use crate::pg::{panic_message, parse_status, to_u32, ConsumeOutcome, DequeuedJob};
use crate::producer_pg::ensure_jobs_after_commit;
use crate::{
    AdmittedConsumeOutcome, JobVerdict, ProcessTorrentAdmission, QueueJob, QueueJobStatus,
    QueuePgError, PROCESS_TORRENT, PROCESS_TORRENT_BATCH, PROCESS_TORRENT_SHADOW,
};

mod held {
    use sqlx::postgres::PgArguments;
    use sqlx::query::Query;
    use sqlx::{Postgres, Transaction};

    /// The transaction of a claim, as long as its job is still active.
    ///
    /// It gives out the transaction only once the job is marked. Until then,
    /// [`ensure_jobs_after_commit`] would take the claimed job for one that
    /// waits, since it cannot tell this transaction's own lock from none. The
    /// job would end, and nobody would do what it left.
    ///
    /// [`ensure_jobs_after_commit`]: crate::ensure_jobs_after_commit
    pub(super) struct Held(Transaction<'static, Postgres>);

    impl Held {
        pub(super) const fn new(claim: Transaction<'static, Postgres>) -> Self {
            Self(claim)
        }

        /// Give the job the status that it has once the transaction commits.
        pub(super) async fn mark(
            mut self,
            statement: Query<'_, Postgres, PgArguments>,
        ) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
            statement.execute(&mut *self.0).await?;
            Ok(self.0)
        }

        pub(super) async fn release(self) -> Result<(), sqlx::Error> {
            self.0.rollback().await
        }
    }
}

pub(crate) const DEADLINE_ERROR: &str = "the job did not complete before its deadline";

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

/// Which job a consumer takes next.
#[derive(Debug, Clone, Copy)]
pub enum Claim<'a> {
    /// The next due job of this queue.
    Next(&'a str),
    /// The next due `process_torrent` job that `admission` takes and that is
    /// not one of `excluded_ids`.
    ProcessTorrent {
        admission: ProcessTorrentAdmission,
        excluded_ids: &'a [String],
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
pub(crate) struct Claimed {
    ran: Ran,
    deadline_exceeded: bool,
}

/// A claimed job whose handler has run, or that was past its deadline.
#[must_use = "dropping a job without settling it gives it back to the queue"]
pub(crate) struct Ran {
    held: Held,
    job: DequeuedJob,
    /// The retry count in the row, before this attempt.
    stored_retries: u32,
    settle: &'static SettleSql,
}

impl Claimed {
    /// Claim the next job, if there is one.
    pub(crate) async fn next(
        pool: &PgPool,
        claim: Claim<'_>,
    ) -> Result<Option<Self>, QueuePgError> {
        let mut tx = pool.begin().await?;
        sqlx::query(CLAIM_LOCK_TIMEOUT_SQL)
            .execute(&mut *tx)
            .await?;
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
                held: Held::new(tx),
                job,
                stored_retries,
                settle,
            },
        }))
    }

    pub(crate) const fn job(&self) -> &DequeuedJob {
        &self.ran.job
    }

    /// Run `handler` on the job, and do with the job what it decided.
    pub(crate) async fn work<H, Fut>(
        self,
        handler: H,
    ) -> Result<AdmittedConsumeOutcome, QueuePgError>
    where
        H: FnOnce(DequeuedJob) -> Fut,
        Fut: Future<Output = JobVerdict>,
    {
        let (ran, verdict) = self.run(handler, JobVerdict::Fail).await;
        let end = match verdict {
            JobVerdict::Complete => End::Processed,
            JobVerdict::Fail(error) => End::Failed(error),
            JobVerdict::FailNow(error) => End::FailedForGood(error),
            JobVerdict::Split(jobs) => {
                let job = ran.split(&jobs).await?;
                return Ok(AdmittedConsumeOutcome::Split {
                    job,
                    children: jobs.len(),
                });
            }
            JobVerdict::Abstain(reason) => {
                let job = ran.release().await?;
                return Ok(AdmittedConsumeOutcome::Abstained { job, reason });
            }
        };
        ran.settle(end).await.map(AdmittedConsumeOutcome::Settled)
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
    ) -> (Ran, V)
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

impl Ran {
    /// Settle the job and commit.
    pub(crate) async fn settle(self, end: End) -> Result<ConsumeOutcome, QueuePgError> {
        let (tx, outcome) = self.mark(end).await?;
        tx.commit().await?;
        Ok(outcome)
    }

    /// Settle the job `processed`, make sure that `children` run in its place,
    /// and commit all of it at once.
    pub(crate) async fn split(self, children: &[QueueJob]) -> Result<DequeuedJob, QueuePgError> {
        let job = self.job.clone();
        let (mut tx, _) = self.mark(End::Processed).await?;
        ensure_jobs_after_commit(&mut tx, children).await?;
        tx.commit().await?;
        Ok(job)
    }

    /// Give the job back, unchanged. Returns it as it is in the table.
    pub(crate) async fn release(self) -> Result<DequeuedJob, QueuePgError> {
        self.held.release().await?;
        Ok(DequeuedJob {
            retries: self.stored_retries,
            ..self.job
        })
    }

    async fn mark(
        self,
        end: End,
    ) -> Result<(Transaction<'static, Postgres>, ConsumeOutcome), QueuePgError> {
        let job = self.job;
        let id = job.id.clone();
        let retries = i64::from(job.retries);
        let (statement, outcome) = match end {
            End::Processed => (
                sqlx::query(self.settle.processed).bind(id).bind(retries),
                ConsumeOutcome::Processed { job },
            ),
            End::Failed(error) if job.retries < job.max_retries => {
                let delay = calculate_backoff(job.retries);
                (
                    sqlx::query(self.settle.retry)
                        .bind(id)
                        .bind(retries)
                        .bind(error)
                        .bind(i64::try_from(delay.as_secs()).unwrap_or(i64::MAX)),
                    ConsumeOutcome::RetryScheduled { job, delay },
                )
            }
            End::Failed(error) | End::FailedForGood(error) => (
                sqlx::query(self.settle.failed)
                    .bind(id)
                    .bind(retries)
                    .bind(error.clone()),
                ConsumeOutcome::Failed { job, error },
            ),
        };
        Ok((self.held.mark(statement).await?, outcome))
    }
}
