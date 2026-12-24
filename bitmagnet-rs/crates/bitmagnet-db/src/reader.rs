//! Reads that end at a time limit, in this process and in PostgreSQL.

use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::{PgPool, Postgres};
use tokio::time::Instant;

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

    /// All rows of `query`, which only reads.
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
