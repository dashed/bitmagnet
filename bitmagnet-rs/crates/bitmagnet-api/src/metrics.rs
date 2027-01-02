//! How many jobs and torrents there were at which time.

use bitmagnet_queue::QueueJobStatus;
use bitmagnet_service::catalog::{self, JobMetricsQuery, TorrentMetricsQuery};
use bitmagnet_service::present::rfc3339;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::endpoint::{Body, Endpoint};
use crate::failure::Failure;
use crate::input::{List, Moment, Text};
use crate::queue::JobStatus;
use crate::Server;

pub(crate) struct GetQueueMetrics;

impl Endpoint for GetQueueMetrics {
    const PATH: &'static str = "/api/queue/metrics";
    const SUMMARY: &'static str = "How many jobs there were, by queue, status and time.";
    type Request = Body<QueueMetricsRequest>;
    type Answer = QueueMetricsAnswer;

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<QueueMetricsAnswer, Failure> {
        let buckets = server.catalog.job_metrics(&request.try_into()?).await?;
        Ok(QueueMetricsAnswer {
            buckets: buckets.into_iter().map(Into::into).collect(),
        })
    }
}

pub(crate) struct GetTorrentMetrics;

impl Endpoint for GetTorrentMetrics {
    const PATH: &'static str = "/api/torrents/metrics";
    const SUMMARY: &'static str = "How many torrents came from which source, by time.";
    type Request = Body<TorrentMetricsRequest>;
    type Answer = TorrentMetricsAnswer;

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<TorrentMetricsAnswer, Failure> {
        let buckets = server.catalog.torrent_metrics(request.try_into()?).await?;
        let sources = server.catalog.torrent_sources().await?;
        Ok(TorrentMetricsAnswer {
            sources: sources.into_iter().map(Into::into).collect(),
            buckets: buckets.into_iter().map(Into::into).collect(),
        })
    }
}

/// Which jobs to count, and in how long buckets.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct QueueMetricsRequest {
    bucket: BucketLength,
    /// Only jobs that ran at this time or later, or were made then if they are `pending`.
    from: Option<Moment>,
    /// Only jobs that ran at this time or earlier, or were made then if they are `pending`.
    until: Option<Moment>,
    queue: Option<List<Text<100>>>,
    status: Option<List<JobStatus>>,
}

/// Which torrents to count, and in how long buckets.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TorrentMetricsRequest {
    bucket: BucketLength,
    /// Only torrents that a source had at this time or later. Optional for `day` buckets;
    /// required and no more than eight days before `until`, or before now without one, for
    /// `minute` and `hour` buckets.
    from: Option<Moment>,
    /// Only torrents that a source had for the last time at this time or earlier.
    until: Option<Moment>,
    /// The keys of the sources.
    source: Option<List<Text<100>>>,
}

/// Days begin at midnight UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
enum BucketLength {
    Minute,
    Hour,
    Day,
}

/// A bucket that would be empty is not there.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueueMetricsAnswer {
    /// By queue, then by status in the order `pending`, `processed`, `retry`, `failed`, then by time.
    buckets: Vec<QueueMetricsBucket>,
}

/// Jobs that were made in the same bucket, and ran in the same one.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct QueueMetricsBucket {
    queue: String,
    status: JobStatus,
    /// The beginning of the bucket in which they were made.
    created_at: String,
    /// The beginning of the bucket in which they ran the last time. `null` if they have not run yet.
    ran_at: Option<String>,
    count: u64,
    /// For how long all of them together could have run and did not, in seconds. `null` if they have not
    /// run yet, or did not wait.
    waited_seconds: Option<f64>,
}

/// A bucket that would be empty is not there.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TorrentMetricsAnswer {
    /// All places that torrents come from, by key, also if there is no bucket of one.
    sources: Vec<TorrentSource>,
    /// By source, then by time.
    buckets: Vec<TorrentMetricsBucket>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(rename = "MetricsTorrentSource")]
struct TorrentSource {
    /// For example `dht`.
    key: String,
    /// Its name, for people.
    name: String,
}

/// Torrents that a source had for the last time in the same bucket.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TorrentMetricsBucket {
    /// The key of the source.
    source: String,
    /// Whether the source had them before, more than an hour earlier. Otherwise they are new.
    updated: bool,
    /// The beginning of the bucket.
    at: String,
    count: u64,
}

/// Refuses a time that ends before it begins, since nothing can be in it.
fn span(from: Option<Moment>, until: Option<Moment>) -> Result<catalog::Span, Failure> {
    let moment = |moment: Option<Moment>| moment.map(|Moment(moment)| moment);
    let (from, until) = (moment(from), moment(until));
    if from.zip(until).is_some_and(|(from, until)| from > until) {
        let message = "the time ends before it begins";
        return Err(Failure::invalid(message, Some("until".to_owned())));
    }
    Ok(catalog::Span { from, until })
}

fn texts(list: Option<List<Text<100>>>) -> Option<Vec<String>> {
    list.map(|List(texts)| texts.into_iter().map(|Text(text)| text).collect())
}

impl TryFrom<QueueMetricsRequest> for JobMetricsQuery {
    type Error = Failure;

    fn try_from(request: QueueMetricsRequest) -> Result<Self, Failure> {
        let statuses = request.status.map(|List(statuses)| statuses.into_iter());
        Ok(Self {
            length: request.bucket.into(),
            span: span(request.from, request.until)?,
            queues: texts(request.queue),
            statuses: statuses.map(|statuses| statuses.map(QueueJobStatus::from).collect()),
        })
    }
}

impl TryFrom<TorrentMetricsRequest> for TorrentMetricsQuery {
    type Error = Failure;

    fn try_from(request: TorrentMetricsRequest) -> Result<Self, Failure> {
        let span = span(request.from, request.until)?;
        let query = Self::new(request.bucket.into(), span, texts(request.source));
        query.map_err(|error| Failure {
            field: Some("from".to_owned()),
            ..error.into()
        })
    }
}

impl From<BucketLength> for catalog::BucketLength {
    fn from(length: BucketLength) -> Self {
        match length {
            BucketLength::Minute => Self::Minute,
            BucketLength::Hour => Self::Hour,
            BucketLength::Day => Self::Day,
        }
    }
}

impl From<catalog::JobBucket> for QueueMetricsBucket {
    fn from(bucket: catalog::JobBucket) -> Self {
        Self {
            queue: bucket.queue,
            status: bucket.status.into(),
            created_at: rfc3339(bucket.created),
            ran_at: bucket.ran.map(rfc3339),
            count: bucket.count,
            waited_seconds: bucket.waited.map(|waited| waited.as_secs_f64()),
        }
    }
}

impl From<catalog::TorrentSource> for TorrentSource {
    fn from(source: catalog::TorrentSource) -> Self {
        Self {
            key: source.key,
            name: source.name,
        }
    }
}

impl From<catalog::TorrentBucket> for TorrentMetricsBucket {
    fn from(bucket: catalog::TorrentBucket) -> Self {
        Self {
            source: bucket.source,
            updated: bucket.updated,
            at: rfc3339(bucket.at),
            count: bucket.count,
        }
    }
}
