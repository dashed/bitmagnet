//! Tries once to save a batch in one PostgreSQL transaction, and says what became of it.

use std::collections::BTreeSet;
use std::ops::Range;
use std::time::Duration;

use bitmagnet_blocking::{blocked_until_the_end, BlockError};
use bitmagnet_db::{BoundedError, BoundedTransaction, CanSave, CommitError, Means, SaveError};
use bitmagnet_model::InfoHash;
use bitmagnet_queue::{ensure_jobs_statement, QueueJob, QueuePgError};
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Postgres, QueryBuilder};
use tokio::time::{timeout_at, Instant};

use crate::chunks::chunks;

/// How long one try to save a batch may take. Each limit means something else when it is reached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PgSaveLimits {
    /// For the statements. If they need longer, the batch is too much at once, and is halved.
    pub work: Duration,
    /// For each lock that somebody else has. The batch is not to blame, and waits.
    pub lock: Duration,
    /// How much later than it should an answer may come, and how long the `COMMIT` may take. After that the
    /// connection counts as broken.
    pub answer: Duration,
}

impl Default for PgSaveLimits {
    fn default() -> Self {
        Self {
            // Many times what a full batch of ordinary torrents takes, and enough for one torrent
            // with hundreds of thousands of files.
            work: Duration::from_secs(300),
            lock: Duration::from_secs(30),
            answer: Duration::from_secs(30),
        }
    }
}

/// Why a batch is not saved, or may not be.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PgSaveError {
    #[error("begin: {0}")]
    Begin(#[source] BoundedError),
    #[error("the statements take longer than {0:?}")]
    TooLong(Duration),
    #[error("insert the rows {rows:?} of {table}: {source}")]
    Insert {
        table: &'static str,
        rows: Range<usize>,
        source: BoundedError,
    },
    #[error("ask whether a torrent is blocked: {0}")]
    Filter(#[from] BlockError),
    #[error("prepare the jobs: {0}")]
    InvalidJob(#[source] QueuePgError),
    #[error("make sure of the jobs: {0}")]
    Jobs(#[source] BoundedError),
    /// Without an answer nobody can tell a slow disk from a connection that is gone. So this has the time
    /// that the `COMMIT` had, which is less than that of the statements.
    #[error("commit within {within:?}: {source}")]
    Commit {
        within: Duration,
        source: CommitError,
    },
}

impl From<PgSaveError> for SaveError {
    /// Keeps where it has failed.
    fn from(error: PgSaveError) -> Self {
        let means: Means = match &error {
            // Without an answer from the filter nobody knows whether the torrents may be saved, also while
            // it is damaged. That is not their fault.
            PgSaveError::Begin(_) | PgSaveError::Filter(_) => Self::Busy,
            PgSaveError::TooLong(_) => Self::TooMuch,
            PgSaveError::InvalidJob(_) => Self::Rejected,
            PgSaveError::Insert { source, .. } | PgSaveError::Jobs(source) => {
                Self::of_statement(source)
            }
            PgSaveError::Commit { source, .. } => Self::of_commit(source),
        };
        means(Box::new(error))
    }
}

/// Inserts some rows of a batch.
pub(crate) struct Insert {
    pub(crate) table: &'static str,
    pub(crate) rows: Range<usize>,
    pub(crate) query: QueryBuilder<Postgres>,
}

/// Inserts `rows`, at most so many with one statement.
pub(crate) fn inserts<'a, R>(
    table: &'static str,
    rows: &'a [R],
    at_most: usize,
    query: fn(&[R]) -> QueryBuilder<Postgres>,
) -> impl Iterator<Item = Insert> + use<'a, R> {
    chunks(rows, at_most).map(move |(rows, chunk)| Insert {
        table,
        rows,
        query: query(chunk),
    })
}

/// What has become of a batch that PostgreSQL has not refused.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Tried {
    Saved,
    /// Nothing is saved, as somebody has blocked these.
    Blocked(BTreeSet<InfoHash>),
}

/// Saves batches, each try in a transaction of its own.
#[derive(Clone, Debug)]
pub(crate) struct PgSaver {
    pool: PgPool,
    limits: PgSaveLimits,
}

impl PgSaver {
    pub(crate) fn new(pool: PgPool) -> Self {
        Self {
            pool,
            limits: PgSaveLimits::default(),
        }
    }

    pub(crate) fn with_limits(self, limits: PgSaveLimits) -> Self {
        Self { limits, ..self }
    }

    /// Saves all of it, or nothing. Once it is saved, a job reads the torrents of each of `jobs`.
    ///
    /// It is only saved if none of `names` is blocked at that time. They are all the info hashes that the
    /// torrents have.
    pub(crate) async fn save(
        &self,
        inserts: impl Iterator<Item = Insert> + Send,
        names: Vec<InfoHash>,
        jobs: &[QueueJob],
    ) -> Result<Tried, SaveError> {
        Ok(self.attempt(inserts, names, jobs).await?)
    }

    /// Saves with one statement, and gives out the rows that it returns once they are saved.
    pub(crate) async fn save_at_once(&self, insert: Insert) -> Result<Vec<PgRow>, SaveError> {
        Ok(self.attempt_at_once(insert).await?)
    }

    /// Whether PostgreSQL can save anything at the moment.
    pub(crate) async fn can_save(&self) -> bool {
        self.pool.can_save().await
    }

    /// The transaction, and until when its statements may take.
    ///
    /// Until the `COMMIT`, an error says that nothing is saved, whether PostgreSQL hears of it or not.
    async fn begin(&self) -> Result<(BoundedTransaction, Instant), PgSaveError> {
        let PgSaveLimits { work, lock, answer } = self.limits;
        // One `answer` is for the connection, and one for the last statement.
        let begun_until = Instant::now() + answer;
        let until = begun_until + work + answer;
        let begun = async {
            BoundedTransaction::begin(&self.pool, until)
                .await?
                .with_limits(work, lock)
                .await
        };
        let begun = timeout_at(begun_until, begun).await;
        let transaction = begun
            .unwrap_or(Err(BoundedError::TimedOut))
            .map_err(PgSaveError::Begin)?;
        Ok((transaction, (Instant::now() + work).min(until - answer)))
    }

    async fn commit<T>(&self, transaction: BoundedTransaction<T>) -> Result<T, PgSaveError> {
        let within = self.limits.answer;
        let committed = transaction.within(within).commit().await;
        committed.map_err(|source| PgSaveError::Commit { within, source })
    }

    async fn attempt(
        &self,
        inserts: impl Iterator<Item = Insert> + Send,
        names: Vec<InfoHash>,
        jobs: &[QueueJob],
    ) -> Result<Tried, PgSaveError> {
        // PostgreSQL has a limit for each statement, and none for all of them.
        let (mut transaction, work_until) = self.begin().await?;
        let work = self.limits.work;
        let in_time = || match Instant::now() < work_until {
            true => Ok(()),
            false => Err(PgSaveError::TooLong(work)),
        };
        for mut insert in inserts {
            in_time()?;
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
        in_time()?;
        // Only now, once this has the torrents, and before it touches the jobs. That is the order of the
        // locks in `lock_order.spock`, and `blocked_while_saving.spock` says why the question can't come
        // earlier.
        let answered = transaction
            .work::<_, BlockError>(move |transaction| {
                Box::pin(async move { blocked_until_the_end(transaction, &names).await })
            })
            .await?;
        let none = |blocked: BTreeSet<_>| match blocked.is_empty() {
            true => Ok(()),
            false => Err(blocked),
        };
        transaction = match answered.check(none).await {
            Ok(transaction) => transaction,
            Err(blocked) => return Ok(Tried::Blocked(blocked)),
        };
        in_time()?;
        let jobs = ensure_jobs_statement(jobs).map_err(PgSaveError::InvalidJob)?;
        transaction = transaction.execute(jobs).await.map_err(PgSaveError::Jobs)?;
        self.commit(transaction).await?;
        Ok(Tried::Saved)
    }

    async fn attempt_at_once(&self, insert: Insert) -> Result<Vec<PgRow>, PgSaveError> {
        let Insert {
            table,
            rows,
            mut query,
        } = insert;
        let (transaction, _) = self.begin().await?;
        let transaction = transaction
            .fetch_all(query.build().persistent(false))
            .await
            .map_err(|source| PgSaveError::Insert {
                table,
                rows,
                source,
            })?;
        self.commit(transaction).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn io() -> BoundedError {
        sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into()).into()
    }

    fn insert(source: BoundedError) -> PgSaveError {
        PgSaveError::Insert {
            table: "torrents",
            rows: 100..200,
            source,
        }
    }

    #[test]
    fn each_error_gets_its_answer() {
        let commit = |source| PgSaveError::Commit {
            within: Duration::from_secs(30),
            source,
        };
        let unknown = |error| commit(CommitError::Unknown(error));
        let rolled_back = |error| commit(CommitError::RolledBack(error));
        for (error, expected) in [
            (PgSaveError::Begin(io()), "Busy"),
            (PgSaveError::Begin(BoundedError::NoConnection), "Busy"),
            (PgSaveError::Begin(BoundedError::TimedOut), "Busy"),
            (PgSaveError::Begin(sqlx::Error::PoolTimedOut.into()), "Busy"),
            (PgSaveError::TooLong(Duration::from_secs(1)), "TooMuch"),
            (insert(BoundedError::TooLong), "TooMuch"),
            (insert(BoundedError::TimedOut), "Failed"),
            (insert(io()), "Failed"),
            (PgSaveError::Jobs(io()), "Failed"),
            (PgSaveError::Filter(BoundedError::TimedOut.into()), "Busy"),
            (
                PgSaveError::InvalidJob(QueuePgError::InvalidProducerJob("status")),
                "Rejected",
            ),
            (rolled_back(io()), "Failed"),
            (unknown(io()), "Unknown"),
            (unknown(BoundedError::TimedOut), "Unknown"),
            (unknown(BoundedError::TooLong), "Unknown"),
        ] {
            let text = error.to_string();
            let answer = format!("{:?}", SaveError::from(error));
            assert!(
                answer.starts_with(&format!("{expected}(")),
                "{text}: {answer}"
            );
        }
    }

    /// The log has nothing else to tell a slow disk by.
    #[test]
    fn a_commit_without_an_answer_says_how_long_it_had() {
        let slow = PgSaveError::Commit {
            within: Duration::from_secs(30),
            source: CommitError::Unknown(BoundedError::TimedOut),
        };
        assert_eq!(
            SaveError::from(slow).to_string(),
            "unknown whether it is saved: commit within 30s: unknown whether PostgreSQL committed: \
             the time limit was reached, or the query was canceled"
        );
    }
}
