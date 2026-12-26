//! Tries once to save a batch in one PostgreSQL transaction, and says what became of it.

use std::ops::Range;
use std::time::Duration;

use bitmagnet_db::{save_nothing, BoundedError, BoundedTransaction, CommitError};
use bitmagnet_queue::{ensure_jobs_statement, QueueJob, QueuePgError};
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Postgres, QueryBuilder};
use tokio::time::{timeout_at, Instant};

use crate::batch_write::DhtBatchWriteError;
use crate::chunks::chunks;

/// How long one try to save a batch may take. Each limit means something else when it is reached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PgSaveLimits {
    /// For the statements. If they need longer, the batch is too much at once, and is halved.
    pub work: Duration,
    /// For each lock that somebody else has. The batch is not to blame, and waits.
    pub lock: Duration,
    /// How much later than it should an answer may come. After that the connection counts as broken.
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
    #[error("prepare the jobs: {0}")]
    InvalidJob(#[source] QueuePgError),
    #[error("make sure of the jobs: {0}")]
    Jobs(#[source] BoundedError),
    #[error("commit: {0}")]
    Commit(#[from] CommitError),
}

/// What an error says about the batch, if nothing of it is saved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Says {
    Busy,
    Rejected,
    TooMuch,
    Little,
}

/// By PostgreSQL's code for an error, or the class that it begins with.
fn code_says(code: &str) -> Says {
    match code {
        // Memory, the limit for temporary files, and the one for a statement: a smaller batch needs less.
        "53200" | "53400" | "57014" => Says::TooMuch,
        // Somebody keeps a lock.
        "55P03" => Says::Busy,
        // A constraint that is checked at the end.
        "40002" => Says::Rejected,
        // It is not known what became of the statement.
        "40003" => Says::Little,
        _ => match code.get(..2) {
            // A value or a constraint, and the limits for a row and an index.
            Some("22" | "23" | "54") => Says::Rejected,
            // The server is read-only, has no room, shuts down or starts, or the crawler lacks a right, a
            // table or a column. Every batch meets that. Or it was a deadlock or a conflict with somebody
            // who was there at the same time (`40`).
            Some("25" | "28" | "3D" | "40" | "42" | "53" | "57") => Says::Busy,
            _ => Says::Little,
        },
    }
}

impl PgSaveError {
    fn says(&self) -> Says {
        let error = match self {
            Self::Begin(_) => return Says::Busy,
            Self::TooLong(_) => return Says::TooMuch,
            Self::InvalidJob(_) => return Says::Rejected,
            Self::Insert { source, .. } | Self::Jobs(source) => source,
            Self::Commit(CommitError::RolledBack(error) | CommitError::Unknown(error)) => error,
        };
        error_says(error)
    }
}

fn error_says(error: &BoundedError) -> Says {
    match error {
        BoundedError::NoConnection => Says::Busy,
        BoundedError::TooLong => Says::TooMuch,
        BoundedError::Database(sqlx::Error::Database(error)) => {
            error.code().map_or(Says::Little, |code| code_says(&code))
        }
        // The connection is broken, or no answer came.
        BoundedError::Database(_) | BoundedError::TimedOut => Says::Little,
    }
}

/// Whether PostgreSQL refuses a value of the statement, and so would do it again.
pub(crate) fn is_refused(error: &BoundedError) -> bool {
    error_says(error) == Says::Rejected
}

impl From<PgSaveError> for DhtBatchWriteError {
    fn from(error: PgSaveError) -> Self {
        let maybe_saved = matches!(error, PgSaveError::Commit(CommitError::Unknown(_)));
        let says = error.says();
        let source = Box::new(error);
        match says {
            _ if maybe_saved => Self::OutcomeUnknown { source },
            Says::Busy => Self::Busy { source },
            Says::Rejected => Self::Rejected { source },
            Says::TooMuch => Self::TooMuch { source },
            Says::Little => Self::Failed { source },
        }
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
    pub(crate) async fn save(
        &self,
        inserts: impl Iterator<Item = Insert> + Send,
        jobs: &[QueueJob],
    ) -> Result<(), DhtBatchWriteError> {
        Ok(self.attempt(inserts, jobs).await?)
    }

    /// Saves with one statement, and gives out the rows that it returns once they are saved.
    pub(crate) async fn save_at_once(
        &self,
        insert: Insert,
    ) -> Result<Vec<PgRow>, DhtBatchWriteError> {
        Ok(self.attempt_at_once(insert).await?)
    }

    /// Whether PostgreSQL can save anything at the moment.
    pub(crate) async fn can_save(&self) -> bool {
        let saved = save_nothing(&self.pool, Instant::now() + self.limits.answer).await;
        if let Err(error) = &saved {
            tracing::warn!(%error, "PostgreSQL can't save anything");
        }
        saved.is_ok()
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

    async fn attempt(
        &self,
        inserts: impl Iterator<Item = Insert> + Send,
        jobs: &[QueueJob],
    ) -> Result<(), PgSaveError> {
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
        let jobs = ensure_jobs_statement(jobs).map_err(PgSaveError::InvalidJob)?;
        transaction = transaction.execute(jobs).await.map_err(PgSaveError::Jobs)?;
        Ok(transaction.commit().await?)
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
        Ok(transaction.commit().await?)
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
    fn a_code_says_whether_the_batch_is_to_blame() {
        for (says, codes) in [
            (
                Says::Rejected,
                &["22001", "22021", "23505", "40002", "54000"][..],
            ),
            (Says::TooMuch, &["53200", "53400", "57014"]),
            (
                Says::Busy,
                &[
                    "55P03", "40P01", "40001", "53100", "53300", "57P01", "57P03", "25006",
                    "42501", "42P01",
                ],
            ),
            (
                Says::Little,
                &["40003", "08006", "58030", "XX000", "P0001", ""],
            ),
        ] {
            for code in codes {
                assert_eq!(code_says(code), says, "{code}");
            }
        }
    }

    #[test]
    fn each_error_gets_its_answer() {
        let unknown = |error| PgSaveError::Commit(CommitError::Unknown(error));
        let rolled_back = |error| PgSaveError::Commit(CommitError::RolledBack(error));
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
            (
                PgSaveError::InvalidJob(QueuePgError::InvalidProducerJob("status")),
                "Rejected",
            ),
            (rolled_back(io()), "Failed"),
            (unknown(io()), "OutcomeUnknown"),
            (unknown(BoundedError::TimedOut), "OutcomeUnknown"),
            (unknown(BoundedError::TooLong), "OutcomeUnknown"),
        ] {
            let text = error.to_string();
            let answer = format!("{:?}", DhtBatchWriteError::from(error));
            assert!(
                answer.starts_with(&format!("{expected} ")),
                "{text}: {answer}"
            );
        }
    }
}
