//! Reads that end at a time limit, in this process and in PostgreSQL.

use std::ops::{Deref, DerefMut};
use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::{PgConnection, PgPool, Postgres};
use tokio::time::{timeout_at, Instant};

/// How often PostgreSQL looks whether the client of a running query is still there.
const CONNECTION_CHECK_MILLIS: u32 = 1_000;
/// The first PostgreSQL that can look.
const CHECKS_THE_CONNECTION: u32 = 140_000;
/// PostgreSQL's code for a statement that it ended early.
const QUERY_CANCELED: &str = "57014";

/// Why a read has no rows to give.
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// The time limit was reached.
    #[error("the time limit of the read was reached")]
    TimedOut,
    /// PostgreSQL, or the way to it, failed.
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

/// A pool to read from, and until when.
///
/// Dropping the future of a query does not end the query: PostgreSQL works on, and the pool waits
/// for it before it gives the connection to anybody else. So a read with a limit tells PostgreSQL
/// how much time is left, and a read that is dropped closes its connection, which PostgreSQL
/// notices within a second or so.
#[derive(Debug, Clone, Copy)]
pub struct Reader<'a> {
    pool: &'a PgPool,
    until: Option<Instant>,
}

impl<'a> Reader<'a> {
    /// Each read ends at `until`, or before.
    #[must_use]
    pub const fn until(pool: &'a PgPool, until: Instant) -> Self {
        Self {
            pool,
            until: Some(until),
        }
    }

    /// A read may take as long as it takes.
    #[must_use]
    pub const fn without_limit(pool: &'a PgPool) -> Self {
        Self { pool, until: None }
    }

    /// All rows of `query`.
    ///
    /// # Errors
    ///
    /// [`ReadError::TimedOut`] at the limit, and otherwise what PostgreSQL reports.
    pub async fn fetch_all(
        self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<Vec<PgRow>, ReadError> {
        let Some(until) = self.until else {
            return Ok(query.fetch_all(self.pool).await?);
        };
        timeout_at(until, read_until(self.pool, until, query))
            .await
            .unwrap_or(Err(ReadError::TimedOut))
    }

    /// The first row of `query`.
    ///
    /// # Errors
    ///
    /// As [`Self::fetch_all`], and an error if there is no row.
    pub async fn fetch_one(
        self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<PgRow, ReadError> {
        let rows = self.fetch_all(query).await?;
        Ok(rows.into_iter().next().ok_or(sqlx::Error::RowNotFound)?)
    }
}

async fn read_until(
    pool: &PgPool,
    until: Instant,
    query: Query<'_, Postgres, PgArguments>,
) -> Result<Vec<PgRow>, ReadError> {
    let mut connection = ClosedIfDropped(Some(pool.acquire().await?));
    let left = until.saturating_duration_since(Instant::now());
    if left.is_zero() {
        connection.give_back();
        return Err(ReadError::TimedOut);
    }

    let begin = begin(left, connection.server_version_num());
    sqlx::raw_sql(sqlx::AssertSqlSafe(begin))
        .execute(&mut *connection)
        .await?;
    match query.fetch_all(&mut *connection).await {
        Ok(rows) => {
            // The rows are here, so an error now only says that the connection is of no more use.
            if sqlx::raw_sql("COMMIT")
                .execute(&mut *connection)
                .await
                .is_ok()
            {
                connection.give_back();
            }
            Ok(rows)
        }
        Err(sqlx::Error::Database(error)) => {
            if sqlx::raw_sql("ROLLBACK")
                .execute(&mut *connection)
                .await
                .is_ok()
            {
                connection.give_back();
            }
            // An administrator can end a query as well. That is no answer in time either.
            if error.code().as_deref() == Some(QUERY_CANCELED) {
                return Err(ReadError::TimedOut);
            }
            Err(sqlx::Error::Database(error).into())
        }
        Err(error) => Err(error.into()),
    }
}

/// Starts a transaction whose settings end with it.
fn begin(left: Duration, server_version: Option<u32>) -> String {
    // Rounded up, as 0 is no limit at all.
    let millis = left
        .as_nanos()
        .div_ceil(1_000_000)
        .min(i32::MAX.unsigned_abs().into());
    let mut sql = format!("BEGIN; SET LOCAL statement_timeout = {millis}");
    if server_version.is_some_and(|version| version >= CHECKS_THE_CONNECTION) {
        sql.push_str(&format!(
            "; SET LOCAL client_connection_check_interval = {CONNECTION_CHECK_MILLIS}"
        ));
    }
    sql
}

/// A connection that goes back to the pool only when told to.
struct ClosedIfDropped(Option<PoolConnection<Postgres>>);

impl ClosedIfDropped {
    fn give_back(mut self) {
        drop(self.0.take());
    }
}

impl Deref for ClosedIfDropped {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        self.0.as_ref().expect("held until it is given back")
    }
}

impl DerefMut for ClosedIfDropped {
    fn deref_mut(&mut self) -> &mut PgConnection {
        self.0.as_mut().expect("held until it is given back")
    }
}

impl Drop for ClosedIfDropped {
    fn drop(&mut self) {
        if let Some(connection) = self.0.take() {
            drop(connection.detach());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_limit_is_never_sent_as_none() {
        assert_eq!(
            begin(Duration::from_nanos(1), None),
            "BEGIN; SET LOCAL statement_timeout = 1"
        );
        assert_eq!(
            begin(Duration::MAX, Some(130_011)),
            "BEGIN; SET LOCAL statement_timeout = 2147483647"
        );
        assert_eq!(
            begin(Duration::from_millis(20_000), Some(160_009)),
            "BEGIN; SET LOCAL statement_timeout = 20000; \
             SET LOCAL client_connection_check_interval = 1000"
        );
    }
}
