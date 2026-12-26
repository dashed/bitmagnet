//! The torrents that a statement has changed, as the statement says.

use std::collections::BTreeSet;

use bitmagnet_model::InfoHash;
use futures::TryStreamExt as _;
use sqlx::postgres::PgArguments;
use sqlx::query::Query;
use sqlx::{Either, Executor as _, PgConnection, Postgres, Row as _};

/// The torrents of the rows that statements have written.
///
/// Only [`Self::by`] makes one, so nobody can leave out a torrent by hand.
#[derive(Debug)]
#[must_use = "a job has to read these torrents"]
pub struct Changed(BTreeSet<InfoHash>);

impl Changed {
    /// Runs `statement`, which ends with `RETURNING info_hash`: the torrent of each row that it has
    /// written.
    ///
    /// # Errors
    ///
    /// What PostgreSQL reports, or [`sqlx::Error::Protocol`] if the statement has written another number
    /// of rows than it returns.
    pub async fn by(
        statement: Query<'_, Postgres, PgArguments>,
        transaction: &mut PgConnection,
    ) -> sqlx::Result<Self> {
        let mut torrents = BTreeSet::new();
        let (mut written, mut returned) = (0, 0);
        let mut answers = transaction.fetch_many(statement);
        while let Some(answer) = answers.try_next().await? {
            match answer {
                Either::Left(done) => written += done.rows_affected(),
                Either::Right(row) => {
                    torrents.insert(InfoHash::new(row.try_get("info_hash")?));
                    returned += 1;
                }
            }
        }
        if written != returned {
            return Err(sqlx::Error::Protocol(format!(
                "a statement has written {written} rows, and returned the torrents of {returned}"
            )));
        }
        Ok(Self(torrents))
    }

    /// These and the `others`.
    pub fn and(mut self, others: Self) -> Self {
        self.0.extend(others.0);
        self
    }

    pub(crate) fn into_torrents(self) -> BTreeSet<InfoHash> {
        self.0
    }
}
