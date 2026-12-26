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

use futures::FutureExt;
use sqlx::postgres::PgArguments;
use sqlx::query::Query;
use sqlx::{PgPool, Postgres, Row};

use self::held::Held;
use crate::backoff::Jitter;
use crate::error_text::ErrorText;
use crate::pg::{panic_message, parse_status, ConsumeOutcome, DequeuedJob};
use crate::settlement::{Attempt, Begun, Refused, Said, Seen, Settlement, Waiting};
use crate::started::{lost_claim, Note, Started, LAST};
use crate::{
    AdmittedConsumeOutcome, BatchReport, JobVerdict, ProcessTorrentAdmission, QueueJob,
    QueueJobStatus, QueuePgError, PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};

mod held {
    use sqlx::{Acquire as _, Postgres, Transaction};

    use super::SettleSql;
    use crate::batch_handler::PlannedBatch;
    use crate::error_text::ErrorText;
    use crate::producer_pg::ensure_jobs_beside_claim;
    use crate::settlement::Settlement;
    use crate::started::{forget, Note};
    use crate::{QueueJob, QueuePgError};

    /// The transaction of a claim. It gives out nothing: whatever happens in it
    /// after the claim happens in [`Held::add`] and [`Held::end`].
    pub(super) struct Held {
        claim: Transaction<'static, Postgres>,
        settle: &'static SettleSql,
        /// The ID of the claimed job.
        id: String,
    }

    impl Held {
        pub(super) const fn new(
            claim: Transaction<'static, Postgres>,
            settle: &'static SettleSql,
            id: String,
        ) -> Self {
            Self { claim, settle, id }
        }

        /// Add the jobs of a batch, and say how many are new. They are there once the
        /// claim ends. If PostgreSQL refuses them, this says why, and the claim can
        /// go on as if nobody had asked.
        pub(super) async fn add(
            &mut self,
            batch: &PlannedBatch,
        ) -> Result<Result<u64, String>, QueuePgError> {
            let mut savepoint = self.claim.begin().await?;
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

        /// Make sure that `children` run in place of the job, forget that it was
        /// started, write its settlement, and commit all of it at once.
        ///
        /// The settlement comes last, because others can wait for it. Whoever adds
        /// a job waits for a transaction that has settled the same one and is still
        /// open. If that one asked for jobs afterwards, the two could wait for each
        /// other. So a statement after the settlement must not wait for anybody.
        ///
        /// A job that stays as it is goes back in one commit with `note`, the one of
        /// this claim. So nobody can find the row free and the note still there.
        pub(super) async fn end(
            mut self,
            settlement: Settlement,
            error: &ErrorText,
            children: &[QueueJob],
            note: Option<&Note>,
        ) -> Result<(), QueuePgError> {
            let id = self.id.as_str();
            let error = error.as_str();
            let statement = match settlement {
                Settlement::Processed { retries } => {
                    sqlx::query(self.settle.processed).bind(id).bind(retries)
                }
                Settlement::Retry {
                    retries,
                    wait_seconds,
                } => sqlx::query(self.settle.retry)
                    .bind(id)
                    .bind(retries)
                    .bind(error)
                    .bind(i64::try_from(wait_seconds).unwrap_or(i64::MAX)),
                Settlement::Failed { retries } => sqlx::query(self.settle.failed)
                    .bind(id)
                    .bind(retries)
                    .bind(error),
                Settlement::Pause { seconds } => {
                    sqlx::query("SELECT public.queue_job_pause($1, $2)")
                        .bind(id)
                        .bind(i64::from(seconds))
                }
                Settlement::Unchanged => {
                    if let Some(note) = note {
                        note.undo().execute(&mut *self.claim).await?;
                    }
                    return Ok(self.claim.commit().await?);
                }
            };
            // A pause keeps how often there was one.
            if !matches!(settlement, Settlement::Pause { .. }) {
                forget(&mut self.claim, id).await?;
            }
            // Not every worker may call the function for it.
            if !children.is_empty() {
                ensure_jobs_beside_claim(children, id)?
                    .execute(&mut *self.claim)
                    .await?;
            }
            statement.execute(&mut *self.claim).await?;
            Ok(self.claim.commit().await?)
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

/// For `process_torrent_batch`. Its runtime role has no `UPDATE` on
/// `queue_jobs`, only these functions (migration 00030).
const SETTLE_PROCESS_TORRENT_BATCH: SettleSql = SettleSql {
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
    fn statements(self) -> (Query<'a, Postgres, PgArguments>, &'static SettleSql) {
        match self {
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
        let id: String = row.try_get("id")?;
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
            lost: lost_claim(&mut tx, &id).await?,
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
        Ok(Some(Self {
            held: Held::new(tx, settle, job.id.clone()),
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
                let ended = held.end(settlement, &error, &[], None);
                let ended = before(late(time_is_up), ended).await?;
                let failed = ConsumeOutcome::Failed {
                    job,
                    error: error.into(),
                };
                return Some(ended.map(|()| Worked::settled(failed)));
            }
            Begun::Pauses { pauses, settlement } => {
                let no_error = ErrorText::new("");
                let ended = held.end(settlement, &no_error, &[], None);
                let ended = before(late(time_is_up), ended).await?;
                return Some(ended.map(|()| Worked::Paused { pauses, settlement }));
            }
        };

        let note = Note::new(&job.id);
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
                let ended = held.end(settlement, &no_error, &[], Some(&note));
                if !matches!(tokio::time::timeout(LAST, ended).await, Ok(Ok(()))) {
                    note.take_back(pool).await;
                }
                return cut_short.and_then(Result::err).map(Err);
            }
        };
        let ended = carry_out(held, attempt, verdict, &note);
        let ended = before(late(time_is_up), ended).await;
        if !matches!(ended, Some(Ok(_))) {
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

/// Do with the job what follows from the handler's answer, and commit all of it at
/// once. Dropped before that, nothing of it stays.
async fn carry_out(
    mut held: Held,
    attempt: Attempt,
    verdict: JobVerdict,
    note: &Note,
) -> Result<(Settlement, ErrorText, Instead), QueuePgError> {
    let (said, text, instead) = match verdict {
        JobVerdict::Complete => (Said::Done, String::new(), Instead::Nothing),
        JobVerdict::Split(jobs) => (Said::Done, String::new(), Instead::Split(jobs)),
        JobVerdict::Enqueue(batch) => match held.add(&batch).await? {
            Ok(added) => {
                let report = batch.report();
                (Said::Done, String::new(), Instead::Batch { report, added })
            }
            Err(refused) => {
                tracing::error!(error = %refused, "PostgreSQL refused the jobs of a batch job");
                (Said::Again, refused, Instead::Nothing)
            }
        },
        JobVerdict::Fail(error) => (Said::Again, error, Instead::Nothing),
        JobVerdict::FailNow(error) => (Said::Never, error, Instead::Nothing),
        JobVerdict::Abstain(reason) => (Said::Leave, reason, Instead::Nothing),
    };
    let settlement = attempt.settle(said, Jitter::draw());
    let error = ErrorText::new(&text);
    let children = match &instead {
        Instead::Split(jobs) => jobs.as_slice(),
        // Those of a batch are there already.
        Instead::Nothing | Instead::Batch { .. } => &[],
    };
    held.end(settlement, &error, children, Some(note)).await?;
    Ok((settlement, error, instead))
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
