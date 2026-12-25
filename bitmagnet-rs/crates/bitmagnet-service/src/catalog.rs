//! What the database has about a torrent, the tags, the jobs of the queues, and how many there were.
//!
//! Each read sees the database at one moment, changes nothing, and ends at a time limit, in
//! PostgreSQL too.

mod detail;
mod metrics;
mod queue_jobs;
mod stored_files;

use std::time::Duration;

use bitmagnet_db::{BoundedError, PgPool, Reader};
use bitmagnet_model::InfoHash;
use sqlx::FromRow;
use tokio::time::Instant;

use crate::torrents::{Error, Result};

pub use detail::{Classified, ExternalLink, TorrentDetail};
pub use metrics::{
    BucketLength, JobBucket, JobMetricsQuery, Span, TorrentBucket, TorrentMetricsQuery,
    TorrentSource,
};
pub use queue_jobs::{JobOrder, JobOrderBy, JobPage, JobsQuery, QueueJob};
pub use stored_files::{FileOrder, FileOrderBy, FilePage, StoredFiles};

/// Reads from the database what no index is needed for.
#[derive(Clone)]
pub struct Catalog {
    pool: PgPool,
    time_limit: Duration,
}

/// A tag, and how many torrents have it.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct TagCount {
    pub name: String,
    #[sqlx(try_from = "i64")]
    pub count: u64,
}

/// `starts_with` takes the prefix as it is, where `LIKE` would take a `_` for any character.
const SUGGEST_TAGS: &str = "\
SELECT name, count(*) AS count
FROM torrent_tags
WHERE starts_with(name, $1) AND name <> ALL($2)
GROUP BY name
ORDER BY count DESC, name
LIMIT 10";

impl Catalog {
    /// Each read may take `time_limit`.
    #[must_use]
    pub const fn new(pool: PgPool, time_limit: Duration) -> Self {
        Self { pool, time_limit }
    }

    /// All about one torrent but for its files, or nothing if there is no such torrent.
    ///
    /// # Errors
    ///
    /// [`Error::TimedOut`] at the limit, [`Error::Unavailable`] if PostgreSQL fails, and
    /// [`Error::Damaged`] if a value in the database makes no sense.
    pub async fn torrent(&self, info_hash: InfoHash) -> Result<Option<TorrentDetail>> {
        detail::read(self.reader(), info_hash).await
    }

    /// The files of one torrent, or nothing if there is no such torrent.
    ///
    /// # Errors
    ///
    /// As [`Self::torrent`], and [`Error::Refused`] if there are more files than one request may
    /// read.
    pub async fn files(&self, info_hash: InfoHash) -> Result<Option<StoredFiles>> {
        stored_files::read(self.reader(), info_hash).await
    }

    /// The ten tags that most torrents have, of those that start with `prefix` and are not in
    /// `exclude`. Tags that are level are in the order of their names.
    ///
    /// # Errors
    ///
    /// As [`Self::torrent`].
    pub async fn suggest_tags(&self, prefix: &str, exclude: &[String]) -> Result<Vec<TagCount>> {
        let query = sqlx::query(SUGGEST_TAGS).bind(prefix).bind(exclude);
        let rows = self.reader().fetch_all(query).await?;
        let tags = rows.iter().map(TagCount::from_row);
        Ok(tags.collect::<sqlx::Result<_>>()?)
    }

    /// Some of the jobs of the queues, and how many there are of each kind.
    ///
    /// # Errors
    ///
    /// As [`Self::torrent`].
    pub async fn jobs(&self, query: &JobsQuery) -> Result<JobPage> {
        queue_jobs::read(self.reader(), query).await
    }

    /// How many jobs there were, by queue, status and time.
    ///
    /// # Errors
    ///
    /// As [`Self::torrent`], and [`Error::Refused`] if the answer would be too long.
    pub async fn job_metrics(&self, query: &JobMetricsQuery) -> Result<Vec<JobBucket>> {
        metrics::jobs(self.reader(), query).await
    }

    /// How many torrents came from which source at which time.
    ///
    /// # Errors
    ///
    /// As [`Self::job_metrics`].
    pub async fn torrent_metrics(&self, query: &TorrentMetricsQuery) -> Result<Vec<TorrentBucket>> {
        metrics::torrents(self.reader(), query).await
    }

    /// All places that torrents come from, by key.
    ///
    /// # Errors
    ///
    /// As [`Self::job_metrics`].
    pub async fn torrent_sources(&self) -> Result<Vec<TorrentSource>> {
        metrics::sources(self.reader()).await
    }

    fn reader(&self) -> Reader<'_> {
        Reader::until(&self.pool, Instant::now() + self.time_limit)
    }
}

impl From<BoundedError> for Error {
    fn from(error: BoundedError) -> Self {
        match error {
            BoundedError::TimedOut => Self::TimedOut,
            BoundedError::Database(error) => error.into(),
        }
    }
}

/// The log says which torrent it is, and what is wrong with it.
fn damaged(info_hash: InfoHash, what: impl std::fmt::Display) -> Error {
    tracing::error!(%info_hash, "a torrent is damaged in the database: {what}");
    Error::Damaged
}
