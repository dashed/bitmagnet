//! How many jobs and torrents there were at which time.
//!
//! A bucket is a minute, an hour or a day long, and is named by its first moment. Days begin at
//! midnight UTC. A bucket in which nothing happened is not there.

use std::time::Duration;

use bitmagnet_db::Reader;
use bitmagnet_queue::QueueJobStatus;
use chrono::{DateTime, TimeDelta, Utc};
use sqlx::FromRow;

use super::daily_counts::{plan_daily, read_rows, DailyPlan, DailyRows};
use super::queue_jobs;
use crate::error::{Error, Result};

/// The most buckets that one answer has.
const MOST_BUCKETS: usize = 50_000;
/// The longest time whose torrents are counted. Each of them is read, and all that a large database has
/// would take longer than a request may. The web app asks for a week at the most.
const LONGEST_COUNT: TimeDelta = TimeDelta::days(8);
/// The most sources. There is one for each place that torrents come from, so a handful.
const MOST_SOURCES: usize = 1_000;

/// How long a bucket is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketLength {
    Minute,
    Hour,
    Day,
}

impl BucketLength {
    const fn as_sql(self) -> &'static str {
        match self {
            Self::Minute => "minute",
            Self::Hour => "hour",
            Self::Day => "day",
        }
    }
}

/// From when until when. Both moments belong to it, and without one it has no end there.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Span {
    pub from: Option<DateTime<Utc>>,
    pub until: Option<DateTime<Utc>>,
}

/// Which jobs to count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobMetricsQuery {
    pub length: BucketLength,
    /// When a job ran the last time, or when it was made if it is `pending`.
    pub span: Span,
    /// One of these. Nothing means any.
    pub queues: Option<Vec<String>>,
    pub statuses: Option<Vec<QueueJobStatus>>,
}

/// Jobs of one queue with the same status, made in the same bucket, that ran in the same bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobBucket {
    pub queue: String,
    pub status: QueueJobStatus,
    pub created: DateTime<Utc>,
    /// `None` if they have not run yet.
    pub ran: Option<DateTime<Utc>>,
    pub count: u64,
    /// How long all of them together waited, from when they could run until they did. `None` if that
    /// is no time at all.
    pub waited: Option<Duration>,
}

/// Which torrents to count.
///
/// Minute and hour buckets read each matching row and are limited to eight days. Day buckets use
/// the maintained daily rollups and accept any time span, including from the beginning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentMetricsQuery {
    kind: TorrentMetricsKind,
    sources: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TorrentMetricsKind {
    Raw {
        length: RawBucketLength,
        from: DateTime<Utc>,
        until: Option<DateTime<Utc>>,
    },
    Daily {
        span: Span,
        plan: DailyPlan,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RawBucketLength {
    Minute,
    Hour,
}

impl RawBucketLength {
    const fn as_sql(self) -> &'static str {
        match self {
            Self::Minute => "minute",
            Self::Hour => "hour",
        }
    }
}

impl TorrentMetricsQuery {
    /// Torrents that one of `sources` had for the last time in `span`. Without `sources` it is any.
    ///
    /// # Errors
    ///
    /// [`Error::Refused`] if `length` is [`BucketLength::Minute`] or [`BucketLength::Hour`] and
    /// `span` has no beginning or is longer than eight days.
    pub fn new(length: BucketLength, span: Span, sources: Option<Vec<String>>) -> Result<Self> {
        let kind = match length {
            BucketLength::Minute => TorrentMetricsKind::Raw {
                length: RawBucketLength::Minute,
                from: few_days(span, Utc::now())?,
                until: span.until,
            },
            BucketLength::Hour => TorrentMetricsKind::Raw {
                length: RawBucketLength::Hour,
                from: few_days(span, Utc::now())?,
                until: span.until,
            },
            BucketLength::Day => TorrentMetricsKind::Daily {
                span,
                plan: plan_daily(span.from, span.until),
            },
        };
        Ok(Self { kind, sources })
    }

    pub(super) const fn needs_raw_room(&self) -> bool {
        match self.kind {
            TorrentMetricsKind::Raw { .. } => true,
            TorrentMetricsKind::Daily { plan, .. } => plan.has_edges(),
        }
    }
}

/// The beginning of `span`, if it is short enough. Without an end it goes on until `now`.
pub(super) fn few_days(span: Span, now: DateTime<Utc>) -> Result<DateTime<Utc>> {
    let short = |from: &DateTime<Utc>| span.until.unwrap_or(now) - *from <= LONGEST_COUNT;
    span.from.filter(short).ok_or_else(|| {
        let days = LONGEST_COUNT.num_days();
        Error::Refused(format!(
            "Torrents can be counted for {days} days at once at the most, since each of them is read. \
             Ask from a later time, or until an earlier one."
        ))
    })
}

/// Torrents that one source had for the last time in the same bucket.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct TorrentBucket {
    pub source: String,
    /// Whether the source had them before, more than an hour earlier. Otherwise they are new.
    pub updated: bool,
    pub at: DateTime<Utc>,
    #[sqlx(try_from = "i64")]
    pub count: u64,
}

/// A place that torrents come from.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct TorrentSource {
    pub key: String,
    pub name: String,
}

/// By queue, then in the order in which a job has its statuses, then by time.
const JOBS: &str = "\
SELECT queue, status::text AS status,
       date_trunc($1, created_at, 'UTC') AS created,
       date_trunc($1, ran_at, 'UTC') AS ran,
       count(*) AS count,
       (EXTRACT(EPOCH FROM sum(ran_at - run_after)) * 1000000)::bigint AS waited
FROM queue_jobs
WHERE ($2::timestamptz IS NULL
       OR CASE WHEN status = 'pending' THEN created_at ELSE ran_at END >= $2)
  AND ($3::timestamptz IS NULL
       OR CASE WHEN status = 'pending' THEN created_at ELSE ran_at END <= $3)
  AND ($4::text[] IS NULL OR queue = ANY($4))
  AND ($5::text[] IS NULL OR status::text = ANY($5))
GROUP BY queue, queue_jobs.status, created, ran
ORDER BY queue, queue_jobs.status, created, ran
LIMIT $6";

/// By source, then by time, and the new ones first.
const TORRENTS: &str = "\
SELECT source,
       updated_at > created_at + interval '1 hour' AS updated,
       date_trunc($1, updated_at, 'UTC') AS at,
       count(*) AS count
FROM torrents_torrent_sources
WHERE updated_at >= $2
  AND ($3::timestamptz IS NULL OR updated_at <= $3)
  AND ($4::text[] IS NULL OR source = ANY($4))
GROUP BY source, at, updated
ORDER BY source, at, updated
LIMIT $5";

const SOURCES: &str = "SELECT key, name FROM torrent_sources ORDER BY key LIMIT $1";

#[derive(FromRow)]
struct JobRow {
    queue: String,
    status: String,
    created: DateTime<Utc>,
    ran: Option<DateTime<Utc>>,
    #[sqlx(try_from = "i64")]
    count: u64,
    /// Microseconds.
    waited: Option<i64>,
}

pub(super) async fn jobs(reader: Reader<'_>, query: &JobMetricsQuery) -> Result<Vec<JobBucket>> {
    let statuses = query.statuses.as_ref();
    let statuses = statuses.map(|all| all.iter().map(|it| it.as_str()).collect::<Vec<_>>());
    let buckets = sqlx::query(JOBS)
        .bind(query.length.as_sql())
        .bind(query.span.from)
        .bind(query.span.until)
        .bind(&query.queues)
        .bind(statuses)
        .bind(one_more(MOST_BUCKETS));
    let rows = reader.fetch_all(buckets).await?;
    no_more_than(MOST_BUCKETS, rows.len())?;
    rows.iter()
        .map(|row| {
            let row = JobRow::from_row(row)?;
            let waited = row.waited.and_then(|waited| u64::try_from(waited).ok());
            Ok(JobBucket {
                status: queue_jobs::status(&row.status)?,
                queue: row.queue,
                created: row.created,
                ran: row.ran,
                count: row.count,
                waited: waited
                    .filter(|waited| *waited > 0)
                    .map(Duration::from_micros),
            })
        })
        .collect()
}

/// Outcome of reading whole-day buckets without pre-acquiring the raw-scan room.
pub(super) enum DailyRead {
    Buckets(Vec<TorrentBucket>),
    NotReady,
}

async fn raw_torrents(
    reader: Reader<'_>,
    length_sql: &str,
    from: DateTime<Utc>,
    until: Option<DateTime<Utc>>,
    sources: Option<&[String]>,
) -> Result<Vec<TorrentBucket>> {
    let buckets = sqlx::query(TORRENTS)
        .bind(length_sql)
        .bind(from)
        .bind(until)
        .bind(sources)
        .bind(one_more(MOST_BUCKETS));
    let rows = reader.fetch_all(buckets).await?;
    decode_torrent_buckets(&rows)
}

fn decode_torrent_buckets(rows: &[sqlx::postgres::PgRow]) -> Result<Vec<TorrentBucket>> {
    no_more_than(MOST_BUCKETS, rows.len())?;
    let buckets = rows.iter().map(TorrentBucket::from_row);
    Ok(buckets.collect::<sqlx::Result<_>>()?)
}

pub(super) async fn torrents_without_room(
    reader: Reader<'_>,
    query: &TorrentMetricsQuery,
) -> Result<DailyRead> {
    let TorrentMetricsKind::Daily { plan, .. } = query.kind else {
        unreachable!("only pure whole-day queries run without the raw-scan room");
    };
    match read_rows(
        reader,
        plan,
        query.sources.as_deref(),
        one_more(MOST_BUCKETS),
    )
    .await?
    {
        DailyRows::Rows(rows) => decode_torrent_buckets(&rows).map(DailyRead::Buckets),
        DailyRows::NotReady => Ok(DailyRead::NotReady),
    }
}

pub(super) async fn torrents(
    reader: Reader<'_>,
    query: &TorrentMetricsQuery,
) -> Result<Vec<TorrentBucket>> {
    match query.kind {
        TorrentMetricsKind::Raw {
            length,
            from,
            until,
        } => {
            raw_torrents(
                reader,
                length.as_sql(),
                from,
                until,
                query.sources.as_deref(),
            )
            .await
        }
        TorrentMetricsKind::Daily { span, plan } => {
            match read_rows(
                reader,
                plan,
                query.sources.as_deref(),
                one_more(MOST_BUCKETS),
            )
            .await?
            {
                DailyRows::Rows(rows) => decode_torrent_buckets(&rows),
                DailyRows::NotReady => {
                    let from = few_days(span, Utc::now()).map_err(|_| {
                        Error::Refused(
                            "Daily torrent counts are still being prepared. \
                             Ask for at most 8 days until the first fill finishes."
                                .to_owned(),
                        )
                    })?;
                    raw_torrents(reader, "day", from, span.until, query.sources.as_deref()).await
                }
            }
        }
    }
}

pub(super) async fn sources(reader: Reader<'_>) -> Result<Vec<TorrentSource>> {
    let sources = sqlx::query(SOURCES).bind(one_more(MOST_SOURCES));
    let rows = reader.fetch_all(sources).await?;
    no_more_than(MOST_SOURCES, rows.len())?;
    let sources = rows.iter().map(TorrentSource::from_row);
    Ok(sources.collect::<sqlx::Result<_>>()?)
}

/// One row more than an answer may have shows that it would have too many.
pub(super) fn one_more(most: usize) -> i64 {
    i64::try_from(most + 1).unwrap_or(i64::MAX)
}

pub(super) fn no_more_than(most: usize, rows: usize) -> Result<()> {
    if rows <= most {
        return Ok(());
    }
    Err(Error::Refused(format!(
        "The answer would have more than {most} parts. Ask for longer buckets or a shorter time."
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_that_would_be_cut_off_is_refused() {
        assert!(no_more_than(2, 2).is_ok());
        assert!(matches!(no_more_than(2, 3), Err(Error::Refused(_))));
        assert_eq!(one_more(2), 3);
    }

    #[test]
    fn torrents_are_counted_for_a_few_days_only() {
        let now = DateTime::from_timestamp(1_700_000_000, 0).expect("a time");
        let ago =
            |days, micros| Some(now - TimeDelta::days(days) - TimeDelta::microseconds(micros));
        let asked = |from, until| few_days(Span { from, until }, now);
        assert_eq!(asked(ago(7, 0), None).ok(), ago(7, 0));
        assert_eq!(asked(ago(8, 0), None).ok(), ago(8, 0));
        // Long ago is fine, if it is not long.
        assert_eq!(asked(ago(400, 0), ago(393, 0)).ok(), ago(400, 0));
        for (from, until) in [
            (None, None),
            (None, ago(1, 0)),
            (ago(8, 1), None),
            (ago(400, 0), None),
            (ago(400, 1), ago(392, 0)),
        ] {
            assert!(matches!(asked(from, until), Err(Error::Refused(_))));
        }
    }

    #[test]
    fn daily_torrents_can_be_counted_for_any_span() {
        let now = DateTime::from_timestamp(1_700_000_000, 0).expect("a time");
        let long_ago = now - TimeDelta::days(400);
        for span in [
            Span {
                from: None,
                until: None,
            },
            Span {
                from: Some(long_ago),
                until: None,
            },
            Span {
                from: None,
                until: Some(now),
            },
            Span {
                from: Some(long_ago),
                until: Some(now),
            },
        ] {
            assert!(TorrentMetricsQuery::new(BucketLength::Day, span, None).is_ok());
            assert!(matches!(
                TorrentMetricsQuery::new(BucketLength::Hour, span, None),
                Err(Error::Refused(_))
            ));
            assert!(matches!(
                TorrentMetricsQuery::new(BucketLength::Minute, span, None),
                Err(Error::Refused(_))
            ));
        }
    }
}
