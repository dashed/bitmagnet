//! Reads that end at a time limit, in this process and in PostgreSQL.

use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::{PgPool, Postgres};
use tokio::time::{Duration, Instant};

use crate::{BoundedError, BoundedTransaction};

/// A pool to read from, and until when. For what is written, see [`BoundedTransaction`].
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

    /// Waits for a connection, for queries that belong together. All of them, and the wait, have to
    /// be done at the limit.
    ///
    /// # Errors
    ///
    /// As [`Self::fetch_all`].
    pub async fn snapshot(self) -> Result<Snapshot, BoundedError> {
        const BEGIN: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY";
        // 30 years is what tokio takes for "never" too.
        let never = || Instant::now() + Duration::from_secs(30 * 365 * 86_400);
        let until = self.until.unwrap_or_else(never);
        let transaction = BoundedTransaction::begin_as(BEGIN, self.pool, until).await?;
        Ok(Snapshot(transaction))
    }

    /// All rows of `query`, which only reads. If they lead to another query, use a [`Snapshot`].
    ///
    /// # Errors
    ///
    /// [`BoundedError::TimedOut`] at the limit, and otherwise what PostgreSQL reports.
    pub async fn fetch_all(
        self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<Vec<PgRow>, BoundedError> {
        let Some(until) = self.until else {
            return Ok(query.fetch_all(self.pool).await?);
        };
        BoundedTransaction::begin(self.pool, until)
            .await?
            .fetch_all(query)
            .await?
            .end_read()
            .await
    }

    /// The first row of `query`.
    ///
    /// # Errors
    ///
    /// As [`Self::fetch_all`], and an error if there is no row.
    pub async fn fetch_one(
        self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<PgRow, BoundedError> {
        let rows = self.fetch_all(query).await?;
        Ok(rows.into_iter().next().ok_or(sqlx::Error::RowNotFound)?)
    }
}

/// Queries that all see the database as it was at the first of them.
///
/// Without it, a row that the first query found can be gone or different at the second.
///
/// Every step uses the snapshot up, so that none follows an error. One that is dropped closes its
/// connection.
#[must_use = "a snapshot that is dropped closes its connection"]
#[derive(Debug)]
pub struct Snapshot(BoundedTransaction);

impl Snapshot {
    /// All rows of `query`, and the snapshot for the next one. PostgreSQL refuses to write.
    ///
    /// # Errors
    ///
    /// As [`Reader::fetch_all`].
    pub async fn fetch_all(
        self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<(Vec<PgRow>, Self), BoundedError> {
        let (rows, transaction) = self.0.fetch_all(query).await?.split();
        Ok((rows, Self(transaction)))
    }

    /// Gives the connection back.
    ///
    /// # Errors
    ///
    /// [`BoundedError::TimedOut`] at the limit.
    pub async fn end(self) -> Result<(), BoundedError> {
        self.0.end_read().await
    }
}
