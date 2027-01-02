//! Transactions that end at a time limit, in this process and in PostgreSQL.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::time::Duration;

use sqlx::postgres::{PgArguments, PgDatabaseError, PgRow, PgSeverity};
use sqlx::query::Query;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::time::{timeout_at, Instant};

use crate::connection::{self, Connection};

pub use self::resting::Resting;

mod resting;

/// How often PostgreSQL looks whether the client of a running query is still there.
const CONNECTION_CHECK_MILLIS: u32 = 1_000;
/// The first PostgreSQL that can look.
const CHECKS_THE_CONNECTION: u32 = 140_000;
/// PostgreSQL's code for a statement that it ended early.
const QUERY_CANCELED: &str = "57014";

/// Why a query has no answer. Nothing was saved.
#[derive(Debug, thiserror::Error)]
pub enum BoundedError {
    /// The time limit was reached before there was a connection. PostgreSQL was asked nothing.
    #[error("there was no connection to PostgreSQL in time")]
    NoConnection,
    /// The time limit was reached, or an administrator canceled the query.
    #[error("the time limit was reached, or the query was canceled")]
    TimedOut,
    /// PostgreSQL ended the statement at the limit of [`BoundedTransaction::with_limits`], or an
    /// administrator canceled it. PostgreSQL works, and the statement asks for too much.
    #[error("the statement took too long, or was canceled")]
    TooLong,
    /// PostgreSQL, or the way to it, failed.
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

impl BoundedError {
    /// What it means that a statement in a step of [`Write`](crate::Write) has failed.
    ///
    /// PostgreSQL has the same limit as this program there, and either can be the first to notice that
    /// it is reached. That must not make a difference.
    #[must_use]
    pub fn in_step(error: sqlx::Error) -> Self {
        match error {
            sqlx::Error::Database(error) if error.code().as_deref() == Some(QUERY_CANCELED) => {
                Self::TimedOut
            }
            error => error.into(),
        }
    }
}

impl From<connection::NoConnection> for BoundedError {
    fn from(why: connection::NoConnection) -> Self {
        match why {
            connection::NoConnection::InTime => Self::NoConnection,
            connection::NoConnection::Failed(error) => Self::Database(error),
        }
    }
}

/// A query canceled in a bounded transaction counts against the statement
/// limit set for it. A caller with no such policy gets PostgreSQL's error.
fn statement_error(error: sqlx::Error, canceled: Option<fn() -> BoundedError>) -> BoundedError {
    let Some(canceled) = canceled else {
        return error.into();
    };
    match BoundedError::in_step(error) {
        BoundedError::TimedOut => canceled(),
        other => other,
    }
}

/// For whoever tells only PostgreSQL's errors apart.
impl From<BoundedError> for sqlx::Error {
    fn from(error: BoundedError) -> Self {
        match error {
            BoundedError::NoConnection => Self::PoolTimedOut,
            BoundedError::TimedOut | BoundedError::TooLong => {
                Self::Io(std::io::ErrorKind::TimedOut.into())
            }
            BoundedError::Database(error) => error,
        }
    }
}

/// Why a commit gives out nothing.
#[derive(Debug, thiserror::Error)]
pub enum CommitError {
    /// PostgreSQL refused, such as for a deferred constraint, or there was no time left to ask it.
    /// Nothing was saved.
    #[error("rolled back instead of committed: {0}")]
    RolledBack(#[source] BoundedError),
    /// The answer did not arrive. Everything was saved, or nothing.
    #[error("unknown whether PostgreSQL committed: {0}")]
    Unknown(#[source] BoundedError),
}

/// A transaction that ends at a time limit, and keeps what it returns until it is committed.
///
/// Dropping the future of a query does not end the query: PostgreSQL works on, and the pool waits
/// for it before it gives the connection to anybody else. So PostgreSQL is told how much time is
/// left, and a transaction that is dropped closes its connection. PostgreSQL notices that within a
/// second or so, and rolls back. If the way between them is gone and it notices nothing, it waits for
/// the next statement for as long as the transaction had in the beginning, and then rolls back.
///
/// Every step uses the transaction up. After an error there is nothing left to commit.
/// [`Self::check`] can inspect the rows before the commit. [`Self::rest`] gives them out while
/// keeping the transaction open for a caller that needs its locks. A successful commit confirms the writes.
///
/// ```no_run
/// # async fn delete(pool: &sqlx::PgPool) -> Result<usize, Box<dyn std::error::Error>> {
/// use bitmagnet_db::BoundedTransaction;
/// use tokio::time::{Duration, Instant};
///
/// let until = Instant::now() + Duration::from_secs(10);
/// let deleted = BoundedTransaction::begin(pool, until)
///     .await?
///     .fetch_all(sqlx::query("DELETE FROM queue_jobs WHERE status = 'failed' RETURNING id"))
///     .await?
///     .commit()
///     .await?;
/// # Ok(deleted.len())
/// # }
/// ```
#[must_use = "a transaction that is dropped is rolled back"]
#[derive(Debug)]
pub struct BoundedTransaction<T = ()> {
    connection: Connection,
    until: Instant,
    /// What it means if PostgreSQL cancels a statement.
    canceled: fn() -> BoundedError,
    returned: T,
}

impl BoundedTransaction {
    /// Waits for a connection and begins. Everything has to be done at `until`.
    ///
    /// Each statement sees what was committed before it, whatever the database's default is.
    ///
    /// # Errors
    ///
    /// [`BoundedError::TimedOut`] at the limit, or [`BoundedError::NoConnection`] if there was none until
    /// then, and otherwise what PostgreSQL reports.
    pub async fn begin(pool: &PgPool, until: Instant) -> Result<Self, BoundedError> {
        Self::open(Self::READ_COMMITTED, pool, until, None).await
    }

    const READ_COMMITTED: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

    pub(crate) async fn with_session_limits(
        pool: &PgPool,
        until: Instant,
        fallback: Duration,
    ) -> Result<Self, BoundedError> {
        Self::open(Self::READ_COMMITTED, pool, until, Some(fallback)).await
    }

    /// Begins a read with the given statement.
    pub(crate) async fn begin_as(
        begin: &str,
        pool: &PgPool,
        until: Instant,
    ) -> Result<Self, BoundedError> {
        Self::open(begin, pool, until, None).await
    }

    async fn open(
        begin: &str,
        pool: &PgPool,
        until: Instant,
        fallback: Option<Duration>,
    ) -> Result<Self, BoundedError> {
        let mut connection = Connection::from(pool, until).await?;
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(BoundedError::TimedOut);
        }
        let settings = match fallback {
            Some(limit) => session_limits(left.min(limit), connection.server_version_num()),
            None => settings(left, connection.server_version_num()),
        };
        let begin = sqlx::AssertSqlSafe(format!("{begin}; {settings}"));
        run(&mut connection, until, begin).await?;
        Ok(Self {
            connection,
            until,
            canceled: || BoundedError::TimedOut,
            returned: (),
        })
    }
}

impl<T> BoundedTransaction<T> {
    /// From now on PostgreSQL ends a statement that runs for longer than `statement`, or that waits for
    /// longer than `lock` for one lock.
    ///
    /// With limits that are shorter than what is left, the caller can tell three things apart: a
    /// statement that asks for too much ([`BoundedError::TooLong`]), a lock that somebody keeps
    /// (PostgreSQL's error 55P03), and a PostgreSQL that doesn't answer ([`BoundedError::TimedOut`]).
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::begin`].
    pub async fn with_limits(
        mut self,
        statement: Duration,
        lock: Duration,
    ) -> Result<Self, BoundedError> {
        let settings = format!(
            "SET LOCAL statement_timeout = {}; SET LOCAL lock_timeout = {}",
            millis(statement),
            millis(lock)
        );
        run(
            &mut self.connection,
            self.until,
            sqlx::AssertSqlSafe(settings),
        )
        .await?;
        self.canceled = || BoundedError::TooLong;
        Ok(self)
    }

    /// What is left has to be done in this time, if the transaction doesn't end sooner anyway.
    ///
    /// Right before the commit, it says how long that may stay without an answer.
    pub fn within(self, limit: Duration) -> Self {
        Self {
            until: self.until.min(Instant::now() + limit),
            ..self
        }
    }

    /// Runs `query`. The commit gives out its rows, and not those of a query before it.
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::begin`]. The transaction is rolled back.
    pub async fn fetch_all(
        mut self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<BoundedTransaction<Vec<PgRow>>, BoundedError> {
        if self.until <= Instant::now() {
            return Err(BoundedError::TimedOut);
        }
        let rows = timeout_at(self.until, query.fetch_all(&mut *self.connection))
            .await
            .map_err(|_| BoundedError::TimedOut)?;
        match rows {
            Ok(returned) => Ok(BoundedTransaction {
                connection: self.connection,
                until: self.until,
                canceled: self.canceled,
                returned,
            }),
            Err(error @ sqlx::Error::Database(_)) => {
                roll_back(self.connection, self.until).await;
                Err(statement_error(error, Some(self.canceled)))
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Has `work` run its statements, such as those of another crate. The commit gives out what it
    /// returns.
    ///
    /// # Errors
    ///
    /// What `work` says, or that the time is over. The transaction is rolled back.
    pub async fn work<U, E: From<BoundedError>>(
        mut self,
        work: impl for<'c> FnOnce(OpenTransaction<'c>) -> Working<'c, U, E>,
    ) -> Result<BoundedTransaction<U>, E> {
        if self.until <= Instant::now() {
            return Err(BoundedError::TimedOut.into());
        }
        let open = OpenTransaction::bounded(&mut self.connection, self.canceled);
        let done = timeout_at(self.until, work(open))
            .await
            .map_err(|_| BoundedError::TimedOut)?;
        match done {
            Ok(returned) => Ok(BoundedTransaction {
                connection: self.connection,
                until: self.until,
                canceled: self.canceled,
                returned,
            }),
            Err(error) => {
                roll_back(self.connection, self.until).await;
                Err(error)
            }
        }
    }

    /// Looks at what the last query returned, and says what the commit gives out in its place, or
    /// why there is none.
    ///
    /// # Errors
    ///
    /// What `check` says. The transaction is rolled back.
    pub async fn check<U, E>(
        self,
        check: impl FnOnce(T) -> Result<U, E>,
    ) -> Result<BoundedTransaction<U>, E> {
        match check(self.returned) {
            Ok(returned) => Ok(BoundedTransaction {
                connection: self.connection,
                until: self.until,
                canceled: self.canceled,
                returned,
            }),
            Err(refused) => {
                roll_back(self.connection, self.until).await;
                Err(refused)
            }
        }
    }

    /// Runs `query`, whose rows nobody needs. The commit gives out what it would without it.
    ///
    /// # Errors
    ///
    /// As [`Self::fetch_all`].
    pub async fn execute(
        self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<Self, BoundedError> {
        let (returned, transaction) = self.split();
        let (_, transaction) = transaction.fetch_all(query).await?.split();
        Ok(Self {
            connection: transaction.connection,
            until: transaction.until,
            canceled: transaction.canceled,
            returned,
        })
    }

    /// Commits, and gives out the rows of the last query.
    ///
    /// # Errors
    ///
    /// [`CommitError::Unknown`] once PostgreSQL was asked, unless it says that it rolled back.
    pub async fn commit(mut self) -> Result<T, CommitError> {
        // A timeout looks at the clock only after it has sent the COMMIT.
        if self.until <= Instant::now() {
            return Err(CommitError::RolledBack(BoundedError::TimedOut));
        }
        match run(&mut self.connection, self.until, "COMMIT").await {
            Ok(()) => {
                self.connection.give_back();
                Ok(self.returned)
            }
            Err(BoundedError::Database(error)) if refuses(&error) => {
                self.connection.give_back();
                Err(CommitError::RolledBack(error.into()))
            }
            Err(error) => Err(CommitError::Unknown(error)),
        }
    }

    /// The rows of the last query, and the transaction without them.
    pub(crate) fn split(self) -> (T, BoundedTransaction) {
        let transaction = BoundedTransaction {
            connection: self.connection,
            until: self.until,
            canceled: self.canceled,
            returned: (),
        };
        (self.returned, transaction)
    }

    /// As [`Self::commit`], for a transaction that can't write. So it doesn't matter what became of
    /// it if this fails. There are no rows then: on a server whose transactions are `SERIALIZABLE`,
    /// they are only right once this has worked.
    pub(crate) async fn end_read(self) -> Result<T, BoundedError> {
        self.commit().await.map_err(|error| match error {
            CommitError::RolledBack(error) | CommitError::Unknown(error) => error,
        })
    }

    /// Has `work` run its statements, for [`crate::Write`]. It gets what this has returned so far, and the
    /// commit gives out what it returns.
    pub(crate) async fn step<U, E: From<BoundedError>>(
        mut self,
        work: impl AsyncFnOnce(OpenTransaction<'_>, T) -> Result<U, E>,
    ) -> Result<BoundedTransaction<U>, E> {
        if self.until <= Instant::now() {
            return Err(BoundedError::TimedOut.into());
        }
        let open = OpenTransaction::bounded(&mut self.connection, self.canceled);
        let done = timeout_at(self.until, work(open, self.returned))
            .await
            .map_err(|_| BoundedError::TimedOut)?;
        match done {
            Ok(returned) => Ok(BoundedTransaction {
                connection: self.connection,
                until: self.until,
                canceled: self.canceled,
                returned,
            }),
            Err(error) => {
                roll_back(self.connection, self.until).await;
                Err(error)
            }
        }
    }
}

/// A connection in a transaction that somebody else has begun, and ends.
///
/// Only a transaction can be made into one. So a function that takes it cannot be called with a
/// connection that commits each statement by itself.
#[derive(Debug)]
pub struct OpenTransaction<'c> {
    connection: &'c mut PgConnection,
    canceled: Option<fn() -> BoundedError>,
}

impl<'c> OpenTransaction<'c> {
    fn bounded(connection: &'c mut PgConnection, canceled: fn() -> BoundedError) -> Self {
        Self {
            connection,
            canceled: Some(canceled),
        }
    }

    /// Runs a statement inside the caller's transaction. The caller still
    /// decides whether to commit or roll back the work.
    ///
    /// # Errors
    ///
    /// PostgreSQL's error. A cancellation in [`BoundedTransaction::work`] has
    /// the same meaning as in [`BoundedTransaction::execute`].
    pub async fn execute(
        &mut self,
        statement: Query<'_, Postgres, PgArguments>,
    ) -> Result<(), BoundedError> {
        statement
            .execute(&mut *self.connection)
            .await
            .map(drop)
            .map_err(|error| statement_error(error, self.canceled))
    }

    /// Runs a statement inside the caller's transaction and returns its rows.
    ///
    /// # Errors
    ///
    /// PostgreSQL's error. A cancellation in [`BoundedTransaction::work`] or [`crate::Write`]
    /// has the same meaning as in [`BoundedTransaction::fetch_all`].
    pub async fn fetch_all(
        &mut self,
        statement: Query<'_, Postgres, PgArguments>,
    ) -> Result<Vec<PgRow>, BoundedError> {
        statement
            .fetch_all(&mut *self.connection)
            .await
            .map_err(|error| statement_error(error, self.canceled))
    }

    /// Begins a part that can be taken back alone.
    ///
    /// [`sqlx::Connection::begin`] would not do that here. It doesn't know of the transaction that is
    /// open, so its commit would end that.
    ///
    /// # Errors
    ///
    /// What PostgreSQL reports.
    pub async fn begin(&mut self) -> Result<Savepoint<'_>, sqlx::Error> {
        sqlx::raw_sql("SAVEPOINT part")
            .execute(&mut *self.connection)
            .await?;
        Ok(Savepoint(OpenTransaction {
            connection: self.connection,
            canceled: self.canceled,
        }))
    }
}

/// A part of a transaction that can be taken back alone, with the locks that it took.
///
/// If it is dropped, it stays a part of the transaction, which can go on only if nothing failed.
#[must_use = "a part is kept or taken back"]
#[derive(Debug)]
pub struct Savepoint<'c>(OpenTransaction<'c>);

impl Savepoint<'_> {
    /// Keeps the part. It is written if the transaction is committed.
    ///
    /// # Errors
    ///
    /// What PostgreSQL reports.
    pub async fn commit(self) -> Result<(), sqlx::Error> {
        let done = sqlx::raw_sql("RELEASE SAVEPOINT part").execute(self.0.connection);
        done.await.map(drop)
    }

    /// Takes the part back, and gives up its locks.
    ///
    /// # Errors
    ///
    /// What PostgreSQL reports.
    pub async fn rollback(self) -> Result<(), sqlx::Error> {
        let done = sqlx::raw_sql("ROLLBACK TO SAVEPOINT part; RELEASE SAVEPOINT part");
        done.execute(self.0.connection).await.map(drop)
    }
}

/// So a part can have parts of its own.
impl<'c> Deref for Savepoint<'c> {
    type Target = OpenTransaction<'c>;

    fn deref(&self) -> &OpenTransaction<'c> {
        &self.0
    }
}

impl<'c> DerefMut for Savepoint<'c> {
    fn deref_mut(&mut self) -> &mut OpenTransaction<'c> {
        &mut self.0
    }
}

impl<'c> From<&'c mut Transaction<'_, Postgres>> for OpenTransaction<'c> {
    fn from(transaction: &'c mut Transaction<'_, Postgres>) -> Self {
        Self {
            connection: transaction,
            canceled: None,
        }
    }
}

impl Deref for OpenTransaction<'_> {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        self.connection
    }
}

impl DerefMut for OpenTransaction<'_> {
    fn deref_mut(&mut self) -> &mut PgConnection {
        self.connection
    }
}

/// What [`BoundedTransaction::work`] waits for.
pub type Working<'c, T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'c>>;

/// Gives the connection back if it still works, and closes it otherwise.
async fn roll_back(mut connection: Connection, until: Instant) {
    if run(&mut connection, until, "ROLLBACK").await.is_ok() {
        connection.give_back();
    }
}

/// Has PostgreSQL save something that nobody needs, so `Ok` says that it can save at the moment.
///
/// It writes a message into the log that PostgreSQL saves its changes with, and waits until that is on
/// the disk, and on that of a standby that commits wait for. It asks for that itself, as a server, a
/// database or a role can be told that commits don't wait. A transaction that only takes a number
/// would not wait either way. This needs no table and no right.
///
/// # Errors
///
/// As [`BoundedTransaction::begin`].
pub async fn save_nothing(pool: &PgPool, until: Instant) -> Result<(), BoundedError> {
    let mut connection = Connection::from(pool, until).await?;
    let left = until.saturating_duration_since(Instant::now());
    // One message is one transaction.
    let sql = format!(
        "{}; SET LOCAL synchronous_commit = on; \
         SELECT pg_logical_emit_message(true, 'bitmagnet', '')",
        settings(left, connection.server_version_num())
    );
    run(&mut connection, until, sqlx::AssertSqlSafe(sql)).await?;
    connection.give_back();
    Ok(())
}

/// Whether this answer to a `COMMIT` says that there was none.
///
/// A session that ends says so with a worse severity than `ERROR`. It may have committed before: a
/// `COMMIT` that waits for a standby is durable here already. And `40003` says that it is not known.
fn refuses(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|error| error.try_downcast_ref::<PgDatabaseError>())
        .is_some_and(|error| {
            matches!(error.severity(), PgSeverity::Error) && error.code() != "40003"
        })
}

async fn in_time<T>(
    until: Instant,
    work: impl Future<Output = Result<T, sqlx::Error>>,
) -> Result<T, BoundedError> {
    if until <= Instant::now() {
        return Err(BoundedError::TimedOut);
    }
    Ok(timeout_at(until, work)
        .await
        .map_err(|_| BoundedError::TimedOut)??)
}

/// Runs what has no parameters and returns nothing.
async fn run(
    connection: &mut PgConnection,
    until: Instant,
    sql: impl sqlx::SqlSafeStr,
) -> Result<(), BoundedError> {
    in_time(until, sqlx::raw_sql(sql).execute(connection)).await?;
    Ok(())
}

/// A limit for PostgreSQL. It is rounded up, as 0 is no limit at all.
fn millis(limit: Duration) -> u128 {
    limit
        .as_nanos()
        .div_ceil(1_000_000)
        .clamp(1, i32::MAX.unsigned_abs().into())
}

/// Settings that end with the transaction.
fn settings(left: Duration, server_version: Option<u32>) -> String {
    let limit = millis(left);
    // The second one is for a client that PostgreSQL never hears of again. Without it the transaction
    // would stay open, with its locks.
    let sql = format!(
        "SET LOCAL statement_timeout = {limit}; \
         SET LOCAL idle_in_transaction_session_timeout = {limit}"
    );
    check_client(sql, server_version)
}

/// Keep explicit timeouts, including shorter ones. Supply both limits in the same trip as BEGIN.
fn session_limits(limit: Duration, server_version: Option<u32>) -> String {
    let millis = millis(limit);
    let sql = format!(
        "SELECT pg_catalog.set_config(name, '{millis}', true) FROM \
         (VALUES ('statement_timeout'), ('idle_in_transaction_session_timeout')) AS limits(name) \
         WHERE pg_catalog.current_setting(name) = '0'"
    );
    check_client(sql, server_version)
}

fn check_client(mut sql: String, server_version: Option<u32>) -> String {
    if server_version.is_some_and(|version| version >= CHECKS_THE_CONNECTION) {
        sql.push_str(&format!(
            "; SET LOCAL client_connection_check_interval = {CONNECTION_CHECK_MILLIS}"
        ));
    }
    sql
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_limit_is_never_sent_as_none() {
        assert_eq!(
            settings(Duration::from_nanos(1), None),
            "SET LOCAL statement_timeout = 1; \
             SET LOCAL idle_in_transaction_session_timeout = 1"
        );
        assert_eq!(
            settings(Duration::MAX, Some(130_011)),
            "SET LOCAL statement_timeout = 2147483647; \
             SET LOCAL idle_in_transaction_session_timeout = 2147483647"
        );
        assert_eq!(
            settings(Duration::from_millis(20_000), Some(160_009)),
            "SET LOCAL statement_timeout = 20000; \
             SET LOCAL idle_in_transaction_session_timeout = 20000; \
             SET LOCAL client_connection_check_interval = 1000"
        );
    }
}
