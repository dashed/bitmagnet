//! Saves a batch in one PostgreSQL transaction, and says what became of it.

use std::ops::Range;
use std::time::Duration;

use bitmagnet_queue::{ensure_jobs_after_commit, QueueJob, QueuePgError};
use sqlx::{PgPool, Postgres, QueryBuilder, Transaction};

use crate::batch_write::DhtBatchWriteError;

/// How often [`save_again`] tries.
const ATTEMPTS: usize = 3;
/// The classes of PostgreSQL's errors that the same transaction may not meet again: the connection, a
/// rollback such as a deadlock's, resources, a shutdown, and the system.
const PASSING: [&str; 5] = ["08", "40", "53", "57", "58"];

/// Why a batch is not saved, or may not be.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PgSaveError {
    #[error("begin: {0}")]
    Begin(#[source] sqlx::Error),
    #[error("insert the rows {rows:?} of {table}: {source}")]
    Insert {
        table: &'static str,
        rows: Range<usize>,
        source: sqlx::Error,
    },
    #[error("make sure of the jobs: {0}")]
    Jobs(#[source] QueuePgError),
    #[error("commit: {0}")]
    Commit(#[source] sqlx::Error),
}

impl PgSaveError {
    /// Whether the same transaction may succeed later.
    fn may_pass(&self) -> bool {
        let (Self::Begin(error)
        | Self::Insert { source: error, .. }
        | Self::Jobs(QueuePgError::Database(error))
        | Self::Commit(error)) = self
        else {
            return false;
        };
        match error {
            sqlx::Error::Database(error) => (error.code())
                .is_some_and(|code| PASSING.iter().any(|class| code.starts_with(class))),
            // Nobody opens it again.
            sqlx::Error::PoolClosed => false,
            // Something with the connection.
            _ => true,
        }
    }
}

/// What a writer tells its stage, as a [`DhtBatchWriteError`].
#[derive(Debug)]
pub(crate) struct NotSaved {
    /// A `COMMIT` was sent, and no reply came. PostgreSQL has saved all of the batch, or nothing.
    pub(crate) maybe_saved: bool,
    pub(crate) error: PgSaveError,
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

/// Saves all of it, or nothing. Once it is saved, a job reads the torrents of each of `jobs`.
pub(crate) async fn save(
    pool: &PgPool,
    inserts: impl Iterator<Item = Insert> + Send,
    jobs: &[QueueJob],
) -> Result<(), NotSaved> {
    let refused = |error| NotSaved {
        maybe_saved: false,
        error,
    };
    let mut transaction =
        (pool.begin().await).map_err(|error| refused(PgSaveError::Begin(error)))?;
    if let Err(error) = write(&mut transaction, inserts, jobs).await {
        // Without a COMMIT nothing is saved, whether this arrives or not.
        let _ = transaction.rollback().await;
        return Err(refused(error));
    }
    transaction.commit().await.map_err(|error| NotSaved {
        maybe_saved: true,
        error: PgSaveError::Commit(error),
    })
}

async fn write(
    transaction: &mut Transaction<'_, Postgres>,
    inserts: impl Iterator<Item = Insert> + Send,
    jobs: &[QueueJob],
) -> Result<(), PgSaveError> {
    for mut insert in inserts {
        let query = insert.query.build().persistent(false);
        (query.execute(&mut **transaction).await).map_err(|source| PgSaveError::Insert {
            table: insert.table,
            rows: insert.rows,
            source,
        })?;
    }
    (ensure_jobs_after_commit(transaction, jobs).await).map_err(PgSaveError::Jobs)
}

/// As [`save`], and again after an error that may pass, with a pause in between.
///
/// If an earlier `COMMIT` was not heard, the batch may be there already. So this is only for inserts
/// that change nothing when they meet their own rows.
pub(crate) async fn save_again<I: Iterator<Item = Insert> + Send>(
    pool: &PgPool,
    inserts: impl Fn() -> I + Send + Sync,
    jobs: &[QueueJob],
    pause: Duration,
) -> Result<(), NotSaved> {
    let mut maybe_saved = false;
    let mut attempt = 1;
    loop {
        let Err(mut not_saved) = save(pool, inserts(), jobs).await else {
            return Ok(());
        };
        maybe_saved |= not_saved.maybe_saved;
        if attempt == ATTEMPTS || !not_saved.error.may_pass() {
            not_saved.maybe_saved = maybe_saved;
            return Err(not_saved);
        }
        tracing::warn!(attempt, error = %not_saved.error, "saving a batch of torrents again");
        attempt += 1;
        #[expect(
            clippy::disallowed_methods,
            reason = "the same pause each time, and at most three tries"
        )]
        tokio::time::sleep(pause).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_what_has_nothing_to_do_with_the_batch_may_pass() {
        let io = || sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into());
        for passing in [
            PgSaveError::Begin(sqlx::Error::PoolTimedOut),
            PgSaveError::Insert {
                table: "torrents",
                rows: 100..200,
                source: io(),
            },
            PgSaveError::Jobs(QueuePgError::Database(io())),
            PgSaveError::Commit(io()),
        ] {
            assert!(passing.may_pass(), "{passing}");
        }
        for lasting in [
            PgSaveError::Begin(sqlx::Error::PoolClosed),
            PgSaveError::Jobs(QueuePgError::InvalidProducerJob("status must be pending")),
        ] {
            assert!(!lasting.may_pass(), "{lasting}");
        }
    }
}
