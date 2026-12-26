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
use crate::admission::ClaimSql;
use crate::backoff::Jitter;
use crate::error_text::ErrorText;
use crate::pg::{panic_message, parse_status, ConsumeOutcome, DequeuedJob, STEP};
use crate::settlement::{Begun, Refused, Said, Seen, Settlement, Waiting};
use crate::started::{self, lost_claim, Started, LAST};
use crate::{
    AdmittedConsumeOutcome, JobVerdict, ProcessTorrentAdmission, QueueJobStatus, QueuePgError,
    PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};

mod held {
    use bitmagnet_db::Resting;
    use tokio::time::Instant;

    use super::SettleSql;
    use crate::error_text::ErrorText;
    use crate::pg::{DequeuedJob, STEP};
    use crate::producer_pg::ensure_jobs_beside_claim;
    use crate::settlement::Settlement;
    use crate::started::{forget, Note};
    use crate::{QueueJob, QueuePgError};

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
            self,
            settles: impl FnOnce(Instant),
            settlement: Settlement,
            error: &ErrorText,
            children: &[QueueJob],
            note: Option<&Note>,
        ) -> Result<(), QueuePgError> {
            let until = Instant::now() + STEP;
            settles(until);
            let id = self.id.as_str();
            let error = error.as_str();
            let mut claim = self.claim.go_on(until).await?;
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
                Settlement::Pause { seconds } => sqlx::query(self.settle.notes.pause)
                    .bind(id)
                    .bind(i64::from(seconds)),
                Settlement::Unchanged => {
                    if let Some(note) = note {
                        claim = claim.execute(note.undo()).await?;
                    }
                    return Ok(claim.commit().await?);
                }
            };
            // Not every worker may call the function for it.
            let ensure = match children {
                [] => None,
                children => Some(ensure_jobs_beside_claim(children, &self.fingerprint)?),
            };
            if let Some(ensure) = ensure {
                claim = claim.execute(ensure).await?;
            }
            // A pause keeps how often there was one.
            if !matches!(settlement, Settlement::Pause { .. }) {
                claim = claim.execute(forget(self.settle.notes, id)).await?;
            }
            Ok(claim.execute(statement).await?.commit().await?)
        }
    }
}

pub(crate) const DEADLINE_ERROR: &str = "the job did not complete before its deadline";

/// A claim or settle that waits on a lock, such as `queue_jobs` held `ACCESS
/// EXCLUSIVE`, fails as a database error after this instead of waiting for as
/// long as the lock is held.
const LOCK: Duration = Duration::from_secs(30);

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
                    ClaimSql::OfAnyPriority(sql) => sqlx::query(sql).bind(excluded_ids),
                    ClaimSql::UpTo(sql, last) => sqlx::query(sql).bind(excluded_ids).bind(last),
                };
                (claim, &SETTLE_PROCESS_TORRENT)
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
                let ended = held.end(settles, settlement, &error, &[], None);
                let ended = before(late(time_is_up), ended).await?;
                let failed = ConsumeOutcome::Failed {
                    job,
                    error: error.into(),
                };
                return Some(ended.map(|()| Worked::settled(failed)));
            }
            Begun::Pauses { pauses, settlement } => {
                let no_error = ErrorText::new("");
                let ended = held.end(settles, settlement, &no_error, &[], None);
                let ended = before(late(time_is_up), ended).await?;
                return Some(ended.map(|()| Worked::Paused { pauses, settlement }));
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
                let ended = held.end(settles, settlement, &no_error, &[], Some(&note));
                if !matches!(tokio::time::timeout(LAST, ended).await, Ok(Ok(()))) {
                    note.take_back(pool).await;
                }
                return cut_short.and_then(Result::err).map(Err);
            }
        };
        let (said, text, children) = match verdict {
            JobVerdict::Complete => (Said::Done, String::new(), None),
            JobVerdict::Split(jobs) => (Said::Done, String::new(), Some(jobs)),
            JobVerdict::Fail(error) => (Said::Again, error, None),
            JobVerdict::FailNow(error) => (Said::Never, error, None),
            JobVerdict::Abstain(reason) => (Said::Leave, reason, None),
        };
        let settlement = attempt.settle(said, Jitter::draw());
        let error = ErrorText::new(&text);
        let instead = children.as_deref().unwrap_or_default();
        let ended = held.end(settles, settlement, &error, instead, Some(&note));
        let ended = before(late(time_is_up), ended).await;
        if !matches!(ended, Some(Ok(()))) {
            // The process lives, so this claim is not lost.
            note.take_back(pool).await;
        }
        if let Err(error) = ended? {
            return Some(Err(error));
        }
        Some(Ok(Worked::Ended(match settlement {
            Settlement::Processed { .. } => match children {
                Some(jobs) => AdmittedConsumeOutcome::Split {
                    job,
                    children: jobs.len(),
                },
                None => AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job }),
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
