//! What the database has about a torrent, the tags, the jobs of the queues, and how many there were.
//!
//! Each read sees the database at one moment, changes nothing, and ends at a time limit, in
//! PostgreSQL too.

mod detail;
mod metrics;
mod queue_jobs;
mod room;
mod stored_files;

use std::time::Duration;

use bitmagnet_db::{BoundedError, PgPool, Reader};
use bitmagnet_model::InfoHash;
use sqlx::FromRow;
use tokio::time::Instant;

use crate::torrents::{Error, Result};

use room::Rooms;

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
    lists: Rooms,
    counts: Rooms,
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
    pub fn new(pool: PgPool, time_limit: Duration) -> Self {
        Self {
            pool,
            time_limit,
            lists: Rooms::for_lists(),
            counts: Rooms::for_counts(),
        }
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

    /// What `take` makes of the files of one torrent, or nothing if there is no such torrent.
    ///
    /// Only a few requests at once have a whole list in memory. The others wait for a quarter of the
    /// time limit. So `take` gets all files, and should return what has to leave.
    ///
    /// # Errors
    ///
    /// As [`Self::torrent`], [`Error::Refused`] if there are more files than one request may read,
    /// and [`Error::Busy`] if others have needed the memory for too long.
    pub async fn files<T: Send + 'static>(
        &self,
        info_hash: InfoHash,
        take: impl FnOnce(StoredFiles) -> T + Send + 'static,
    ) -> Result<Option<T>> {
        let began = Instant::now();
        let room = self.lists.one(began + self.time_limit / 4).await?;
        let reader = Reader::until(&self.pool, began + self.time_limit);
        stored_files::read(room, reader, info_hash, take).await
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
    /// One request at a time may ask this. The others wait for a quarter of the time limit.
    ///
    /// # Errors
    ///
    /// As [`Self::job_metrics`], and [`Error::Busy`] if others have needed PostgreSQL for too long.
    pub async fn torrent_metrics(&self, query: TorrentMetricsQuery) -> Result<Vec<TorrentBucket>> {
        let began = Instant::now();
        let room = self.counts.one(began + self.time_limit / 4).await?;
        let (pool, until) = (self.pool.clone(), began + self.time_limit);
        room.query(async move { metrics::torrents(Reader::until(&pool, until), &query).await })
            .await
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
            BoundedError::NoConnection | BoundedError::TimedOut | BoundedError::TooLong => {
                Self::TimedOut
            }
            BoundedError::Database(error) => error.into(),
        }
    }
}

/// The log says which torrent it is, and what is wrong with it.
fn damaged(info_hash: InfoHash, what: impl std::fmt::Display) -> Error {
    tracing::error!(%info_hash, "a torrent is damaged in the database: {what}");
    Error::Damaged
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    /// PostgreSQL never answers here.
    #[tokio::test(start_paused = true)]
    async fn torrents_are_counted_for_one_request_at_a_time() {
        let nobody = PgPool::connect_lazy("postgres://127.0.0.1:1/nobody").expect("an address");
        let catalog = Catalog::new(nobody, Duration::from_secs(20));
        let count = || {
            let span = Span {
                from: Some(Utc::now()),
                until: None,
            };
            let query = TorrentMetricsQuery::new(BucketLength::Hour, span, None);
            catalog.torrent_metrics(query.expect("a short time"))
        };

        let other = catalog.counts.one(Instant::now()).await.expect("room");
        let began = Instant::now();
        assert!(matches!(count().await, Err(Error::Busy)));
        assert_eq!(began.elapsed(), Duration::from_secs(5));
        // What else there is to ask doesn't wait for it.
        assert!(!matches!(catalog.torrent_sources().await, Err(Error::Busy)));
        drop(other);
        assert!(!matches!(count().await, Err(Error::Busy)));
    }
}
