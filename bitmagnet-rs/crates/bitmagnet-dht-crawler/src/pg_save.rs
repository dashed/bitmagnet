//! Saves a batch in one PostgreSQL transaction, and says what became of it.

use std::ops::Range;
use std::time::Duration;

use bitmagnet_db::{BoundedError, BoundedTransaction, CommitError};
use bitmagnet_queue::{ensure_jobs_statement, QueueJob, QueuePgError};
use sqlx::{PgPool, Postgres, QueryBuilder};
use tokio::time::Instant;

use crate::batch_write::DhtBatchWriteError;

/// How often [`PgSaver::save_again`] tries.
const ATTEMPTS: usize = 3;
/// How long one try may take, with the wait for a connection.
///
/// It is there for a lock that nobody lets go of, and for an answer that never comes, as either would
/// hold up the stage. A batch that needs longer is never saved, so this is far more than one takes.
const LIMIT: Duration = Duration::from_secs(120);
/// How long [`PgSaver::save_again`] waits before it tries again.
const PAUSE: Duration = Duration::from_secs(1);
/// The classes of PostgreSQL's errors that the same transaction may not meet again: the connection, a
/// rollback such as a deadlock's, resources, a shutdown, and the system.
const PASSING: [&str; 5] = ["08", "40", "53", "57", "58"];

/// Why a batch is not saved, or may not be.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PgSaveError {
    #[error("begin: {0}")]
    Begin(#[source] BoundedError),
    #[error("insert the rows {rows:?} of {table}: {source}")]
    Insert {
        table: &'static str,
        rows: Range<usize>,
        source: BoundedError,
    },
    #[error("prepare the jobs: {0}")]
    InvalidJob(#[source] QueuePgError),
    #[error("make sure of the jobs: {0}")]
    Jobs(#[source] BoundedError),
    #[error("commit: {0}")]
    Commit(#[from] CommitError),
}

impl PgSaveError {
    /// Whether the same transaction may succeed later.
    fn may_pass(&self) -> bool {
        let error = match self {
            Self::InvalidJob(_) => return false,
            Self::Begin(error)
            | Self::Insert { source: error, .. }
            | Self::Jobs(error)
            | Self::Commit(CommitError::RolledBack(error) | CommitError::Unknown(error)) => error,
        };
        match error {
            BoundedError::Database(sqlx::Error::Database(error)) => (error.code())
                .is_some_and(|code| PASSING.iter().any(|class| code.starts_with(class))),
            // Nobody opens it again.
            BoundedError::Database(sqlx::Error::PoolClosed) => false,
            // Something with the connection, or with the time.
            BoundedError::Database(_) | BoundedError::TimedOut => true,
        }
    }
}

/// What a writer tells its stage, as a [`DhtBatchWriteError`].
#[derive(Debug)]
pub(crate) struct NotSaved {
    /// A `COMMIT` was sent, and no answer came. PostgreSQL has saved all of the batch, or nothing.
    maybe_saved: bool,
    error: PgSaveError,
}

impl From<PgSaveError> for NotSaved {
    fn from(error: PgSaveError) -> Self {
        Self {
            maybe_saved: matches!(error, PgSaveError::Commit(CommitError::Unknown(_))),
            error,
        }
    }
}

impl From<NotSaved> for DhtBatchWriteError {
    fn from(NotSaved { maybe_saved, error }: NotSaved) -> Self {
        if maybe_saved {
            Self::outcome_unknown(error)
        } else {
            Self::rejected(error)
        }
    }
}

/// Inserts some rows of a batch.
pub(crate) struct Insert {
    table: &'static str,
    rows: Range<usize>,
    query: QueryBuilder<Postgres>,
}

/// Inserts `rows`, at most so many with one statement.
pub(crate) fn inserts<'a, R>(
    table: &'static str,
    rows: &'a [R],
    at_most: usize,
    query: fn(&[R]) -> QueryBuilder<Postgres>,
) -> impl Iterator<Item = Insert> + use<'a, R> {
    rows.chunks(at_most).enumerate().map(move |(index, chunk)| {
        let first = index * at_most;
        Insert {
            table,
            rows: first..first + chunk.len(),
            query: query(chunk),
        }
    })
}

/// Saves batches, each try in a transaction of its own that ends at a time limit.
#[derive(Clone, Debug)]
pub(crate) struct PgSaver {
    pool: PgPool,
    limit: Duration,
    pause: Duration,
}

impl PgSaver {
    pub(crate) const fn new(pool: PgPool) -> Self {
        Self {
            pool,
            limit: LIMIT,
            pause: PAUSE,
        }
    }

    pub(crate) fn with_limit(self, limit: Duration) -> Self {
        Self { limit, ..self }
    }

    pub(crate) fn with_pause(self, pause: Duration) -> Self {
        Self { pause, ..self }
    }

    /// Saves all of it, or nothing. Once it is saved, a job reads the torrents of each of `jobs`.
    pub(crate) async fn save(
        &self,
        inserts: impl Iterator<Item = Insert> + Send,
        jobs: &[QueueJob],
    ) -> Result<(), NotSaved> {
        Ok(self.attempt(inserts, jobs).await?)
    }

    /// As [`Self::save`], and again after an error that may pass, with a pause in between.
    ///
    /// If an earlier `COMMIT` was not answered, the batch may be there already. So this is only for
    /// inserts that change nothing when they meet their own rows.
    pub(crate) async fn save_again<I: Iterator<Item = Insert> + Send>(
        &self,
        inserts: impl Fn() -> I + Send + Sync,
        jobs: &[QueueJob],
    ) -> Result<(), NotSaved> {
        let mut maybe_saved = false;
        let mut attempt = 1;
        loop {
            let Err(mut not_saved) = self.save(inserts(), jobs).await else {
                return Ok(());
            };
            maybe_saved |= not_saved.maybe_saved;
            if attempt == ATTEMPTS || !not_saved.error.may_pass() {
                not_saved.maybe_saved = maybe_saved;
                return Err(not_saved);
            }
            tracing::warn!(attempt, error = %not_saved.error, "saving a batch of torrents again");
            attempt += 1;
            tokio::time::sleep(self.pause).await;
        }
    }

    /// Until the `COMMIT`, an error says that nothing is saved, whether PostgreSQL hears of it or not.
    async fn attempt(
        &self,
        inserts: impl Iterator<Item = Insert> + Send,
        jobs: &[QueueJob],
    ) -> Result<(), PgSaveError> {
        let until = Instant::now() + self.limit;
        let mut transaction =
            (BoundedTransaction::begin(&self.pool, until).await).map_err(PgSaveError::Begin)?;
        for mut insert in inserts {
            let query = insert.query.build().persistent(false);
            transaction =
                transaction
                    .execute(query)
                    .await
                    .map_err(|source| PgSaveError::Insert {
                        table: insert.table,
                        rows: insert.rows,
                        source,
                    })?;
        }
        let jobs = ensure_jobs_statement(jobs).map_err(PgSaveError::InvalidJob)?;
        transaction = transaction.execute(jobs).await.map_err(PgSaveError::Jobs)?;
        Ok(transaction.commit().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn io() -> BoundedError {
        sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into()).into()
    }

    #[test]
    fn only_what_has_nothing_to_do_with_the_batch_may_pass() {
        for passing in [
            PgSaveError::Begin(sqlx::Error::PoolTimedOut.into()),
            PgSaveError::Begin(BoundedError::TimedOut),
            PgSaveError::Insert {
                table: "torrents",
                rows: 100..200,
                source: io(),
            },
            PgSaveError::Jobs(io()),
            PgSaveError::Commit(CommitError::RolledBack(BoundedError::TimedOut)),
            PgSaveError::Commit(CommitError::Unknown(io())),
        ] {
            assert!(passing.may_pass(), "{passing}");
        }
        for lasting in [
            PgSaveError::Begin(sqlx::Error::PoolClosed.into()),
            PgSaveError::InvalidJob(QueuePgError::InvalidProducerJob("status must be pending")),
        ] {
            assert!(!lasting.may_pass(), "{lasting}");
        }
    }

    #[test]
    fn only_a_commit_without_an_answer_is_unknown() {
        for (error, unknown) in [
            (PgSaveError::Begin(io()), false),
            (PgSaveError::Jobs(BoundedError::TimedOut), false),
            (PgSaveError::Commit(CommitError::RolledBack(io())), false),
            (PgSaveError::Commit(CommitError::Unknown(io())), true),
            (
                PgSaveError::Commit(CommitError::Unknown(BoundedError::TimedOut)),
                true,
            ),
        ] {
            let text = error.to_string();
            let answer = DhtBatchWriteError::from(NotSaved::from(error));
            assert_eq!(
                matches!(answer, DhtBatchWriteError::OutcomeUnknown { .. }),
                unknown,
                "{text}"
            );
        }
    }
}
