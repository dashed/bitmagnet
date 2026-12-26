//! The note that the handler of a claimed job runs.
//!
//! A claim holds the row of its job in an open transaction. If the process dies,
//! the row is free again and as it was, and comes first again. If that happened
//! each time, no other job would get its turn.
//!
//! So a worker commits a note on another connection before the handler starts
//! ([`Started`]), and the settle removes it. Whoever claims a job and finds the
//! note of another claim knows that this one is gone, as it would still hold the
//! row. Then the job pauses ([`pause`](crate::pause)). No try is counted, since
//! anything can end a process, and the job may have nothing to do with it.
//!
//! `docs/dev/rust-rewrite/spec/lost_claims.spock` is the model, and migration 46
//! has the table and its functions.

use std::io::{Error as IoError, ErrorKind};
use std::time::Duration;

use sqlx::postgres::PgArguments;
use sqlx::query::Query;
use sqlx::{PgConnection, PgPool, Postgres};

use crate::QueuePgError;

/// The claim holds its row while the note is written, and nothing else limits that. A
/// health check counts this as part of the claim, which may wait 30 s for a lock itself.
const NOTE_LIMIT: Duration = Duration::from_secs(10);

/// What a stop still waits for when a job's time is up: this long for giving the job
/// back or for a settle that has begun, and if that fails, as long once more for the
/// note.
pub(crate) const LAST: Duration = Duration::from_millis(500);

/// The note of one claim. The worker chooses its name before it is written, so it can
/// take back a note of which it never heard whether it is there.
#[must_use = "a note that stays lets the job pause"]
pub(crate) struct Note {
    job_id: String,
    /// The name of the claim, as PostgreSQL reads a `uuid`.
    claim: String,
}

/// The note is committed. A handler gets its job only together with this.
pub(crate) struct Started<'a> {
    _note: &'a Note,
}

impl Note {
    pub(crate) fn new(job_id: &str) -> Self {
        Self {
            job_id: job_id.to_owned(),
            claim: format!("{:032x}", fastrand::u128(..)),
        }
    }

    /// Notes that the handler of the claimed job starts. `pool` gives another
    /// connection than the claim's, or the note would go with the claim.
    pub(crate) async fn commit(&self, pool: &PgPool) -> Result<Started<'_>, QueuePgError> {
        let note = self.call("SELECT public.queue_job_start($1, $2::text::uuid)");
        tokio::time::timeout(NOTE_LIMIT, note.execute(pool))
            .await
            .unwrap_or_else(|_| Err(IoError::from(ErrorKind::TimedOut).into()))
            .map_err(QueuePgError::NotNoted)?;
        Ok(Started { _note: self })
    }

    /// The statement that takes the note back. If another claim has noted its start by
    /// now, that note stays.
    pub(crate) fn undo(&self) -> Query<'_, Postgres, PgArguments> {
        self.call("SELECT public.queue_job_start_undone($1, $2::text::uuid)")
    }

    /// Takes the note back on another connection than the claim's, for a worker that is
    /// alive and whose claim has failed.
    ///
    /// If this fails too, the job pauses once although nothing has happened to it.
    pub(crate) async fn take_back(self, pool: &PgPool) {
        let error = match tokio::time::timeout(LAST, self.undo().execute(pool)).await {
            Ok(Ok(_)) => return,
            Ok(Err(error)) => error.to_string(),
            Err(late) => late.to_string(),
        };
        tracing::warn!(
            job_id = self.job_id,
            error,
            "the note that this job runs could not be taken back, so its next claim may let it pause"
        );
    }

    fn call(&self, function: &'static str) -> Query<'_, Postgres, PgArguments> {
        sqlx::query(function).bind(&self.job_id).bind(&self.claim)
    }
}

/// In the transaction that has just claimed `job_id`: how often the job has paused
/// already, if the claim before was lost, and `None` otherwise.
///
/// It is a statement after the claim. The snapshot of the claim itself can be older
/// than the end of the claim before, and would show a note that is gone.
pub(crate) async fn lost_claim(
    claim: &mut PgConnection,
    job_id: &str,
) -> Result<Option<u32>, sqlx::Error> {
    let pauses: Option<i32> = sqlx::query_scalar("SELECT public.queue_job_lost_claim($1)")
        .bind(job_id)
        .fetch_one(claim)
        .await?;
    // The table has none below zero.
    Ok(pauses.map(|pauses| u32::try_from(pauses).unwrap_or_default()))
}

/// In the transaction that settles `job_id`: whatever was noted about the job goes.
pub(crate) async fn forget(claim: &mut PgConnection, job_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT public.queue_job_start_settled($1)")
        .bind(job_id)
        .execute(claim)
        .await?;
    Ok(())
}
