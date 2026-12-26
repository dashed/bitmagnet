//! Reads that end at a time limit, in this process and in PostgreSQL, and that can't write.

use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::{PgPool, Postgres};
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::Instant;

use crate::{BoundedError, BoundedTransaction, OpenTransaction};

/// A pool to read from, and until when. For what is written, see [`BoundedTransaction`].
///
/// Each read is a transaction in which PostgreSQL refuses to write, also in a function that a query
/// calls. So nobody has to ask what became of a write if the answer to its `COMMIT` is lost.
#[derive(Debug, Clone, Copy)]
pub struct Reader<'a> {
    pool: &'a PgPool,
    until: Instant,
}

impl<'a> Reader<'a> {
    /// Each read ends at `until`, or before.
    #[must_use]
    pub const fn until(pool: &'a PgPool, until: Instant) -> Self {
        Self { pool, until }
    }

    /// When each read has to be done.
    #[must_use]
    pub const fn limit(&self) -> Instant {
        self.until
    }

    /// Waits for a connection, for queries that belong together. All of them, and the wait, have to
    /// be done at the limit.
    ///
    /// # Errors
    ///
    /// As [`Self::fetch_all`].
    pub async fn snapshot(self) -> Result<Snapshot, BoundedError> {
        const BEGIN: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY";
        let transaction = BoundedTransaction::begin_as(BEGIN, self.pool, self.until).await?;
        Ok(Snapshot {
            transaction,
            place: None,
        })
    }

    /// All rows of `query`. If they lead to another query, use a [`Snapshot`].
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::begin`].
    pub async fn fetch_all(
        self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<Vec<PgRow>, BoundedError> {
        BoundedTransaction::begin_as("BEGIN READ ONLY", self.pool, self.until)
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
pub struct Snapshot {
    transaction: BoundedTransaction,
    /// Free again when the connection is, see [`crate::Racer`].
    place: Option<OwnedSemaphorePermit>,
}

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
        let (rows, transaction) = self.transaction.fetch_all(query).await?.split();
        let place = self.place;
        Ok((rows, Self { transaction, place }))
    }

    /// Has `work` run its reads, such as those of another crate, and gives out what it returns.
    ///
    /// # Errors
    ///
    /// What `work` says, or that the time is over.
    pub async fn work<U, E: From<BoundedError>>(
        self,
        work: impl AsyncFnOnce(OpenTransaction<'_>) -> Result<U, E>,
    ) -> Result<(U, Self), E> {
        let read = self.transaction.step(async |open, ()| work(open).await);
        let (read, transaction) = read.await?.split();
        let place = self.place;
        Ok((read, Self { transaction, place }))
    }

    /// As [`Self::fetch_all`], for a query that PostgreSQL may refuse. The snapshot stays as it was then.
    ///
    /// # Errors
    ///
    /// If there is no snapshot any more, for one of the reasons of [`Self::fetch_all`].
    pub(crate) async fn attempt(
        self,
        query: Query<'_, Postgres, PgArguments>,
    ) -> Result<(Result<Vec<PgRow>, sqlx::Error>, Self), BoundedError> {
        let work = async |mut open: OpenTransaction<'_>, ()| {
            let mut part = open.begin().await?;
            let answer = query.fetch_all(&mut **part).await;
            match answer {
                Ok(_) => part.commit().await?,
                Err(_) => part.rollback().await?,
            }
            Ok::<_, BoundedError>(answer)
        };
        let (answer, transaction) = self.transaction.step(work).await?.split();
        let place = self.place;
        Ok((answer, Self { transaction, place }))
    }

    /// Gives the connection back.
    ///
    /// # Errors
    ///
    /// As [`Reader::fetch_all`].
    pub async fn end(self) -> Result<(), BoundedError> {
        self.transaction.end_read().await
    }

    pub(crate) fn in_place(self, place: OwnedSemaphorePermit) -> Self {
        Self {
            place: Some(place),
            ..self
        }
    }
}
