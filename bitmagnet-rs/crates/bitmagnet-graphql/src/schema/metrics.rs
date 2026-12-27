//! The `queue.metrics`, `torrent.metrics` and `torrent.listSources` fields, on what the service reads.

use async_graphql::{Error, MaybeUndefined, Result};
use bitmagnet_service::catalog::{
    BucketLength, Catalog, JobMetricsQuery, Span, TorrentMetricsQuery,
};
use bitmagnet_service::present::rfc3339;

use super::enums::MetricsBucketDuration;
use super::inputs::{QueueMetricsQueryInput, TorrentMetricsQueryInput};
use super::objects::{
    QueueMetricsBucket, QueueMetricsQueryResult, TorrentListSourcesResult, TorrentMetricsBucket,
    TorrentMetricsQueryResult, TorrentSource,
};
use super::queue_jobs::{known, shown};
use super::scalars::{DateTime, Duration};

pub(super) async fn queue(
    catalog: &Catalog,
    input: QueueMetricsQueryInput,
) -> Result<QueueMetricsQueryResult> {
    let statuses = input.statuses.map(|all| all.into_iter().map(known));
    let query = JobMetricsQuery {
        length: length(input.bucket_duration),
        span: span(input.start_time, input.end_time)?,
        queues: input.queues,
        statuses: statuses.map(Iterator::collect),
    };
    let buckets = catalog.job_metrics(&query).await.map_err(failed)?;
    let buckets = buckets.into_iter().map(|bucket| {
        let waited = bucket.waited.map(|waited| i64::try_from(waited.as_nanos()));
        Ok(QueueMetricsBucket {
            count: i32::try_from(bucket.count)?,
            created_at_bucket: DateTime(rfc3339(bucket.created)),
            latency: waited
                .transpose()?
                .map(|nanos| Duration(format_duration(nanos))),
            queue: bucket.queue,
            ran_at_bucket: bucket.ran.map(|ran| DateTime(rfc3339(ran))),
            status: shown(bucket.status),
        })
    });
    Ok(QueueMetricsQueryResult {
        buckets: buckets.collect::<Result<_>>()?,
    })
}

pub(super) async fn torrents(
    catalog: &Catalog,
    input: TorrentMetricsQueryInput,
) -> Result<TorrentMetricsQueryResult> {
    let span = span(input.start_time, input.end_time)?;
    let query = TorrentMetricsQuery::new(length(input.bucket_duration), span, input.sources);
    let buckets = catalog.torrent_metrics(query.map_err(failed)?).await;
    let buckets = buckets.map_err(failed)?;
    let buckets = buckets.into_iter().map(|bucket| {
        Ok(TorrentMetricsBucket {
            bucket: DateTime(rfc3339(bucket.at)),
            count: i32::try_from(bucket.count)?,
            source: bucket.source,
            updated: bucket.updated,
        })
    });
    Ok(TorrentMetricsQueryResult {
        buckets: buckets.collect::<Result<_>>()?,
    })
}

pub(super) async fn sources(catalog: &Catalog) -> Result<TorrentListSourcesResult> {
    let sources = catalog.torrent_sources().await.map_err(failed)?;
    let sources = sources.into_iter().map(|source| TorrentSource {
        key: source.key,
        name: source.name,
    });
    Ok(TorrentListSourcesResult {
        sources: sources.collect(),
    })
}

#[allow(clippy::needless_pass_by_value)] // for `map_err`
fn failed(error: bitmagnet_service::Error) -> Error {
    Error::new(error.to_string())
}

const fn length(duration: MetricsBucketDuration) -> BucketLength {
    match duration {
        MetricsBucketDuration::Minute => BucketLength::Minute,
        MetricsBucketDuration::Hour => BucketLength::Hour,
        MetricsBucketDuration::Day => BucketLength::Day,
    }
}

fn span(from: MaybeUndefined<DateTime>, until: MaybeUndefined<DateTime>) -> Result<Span> {
    let moment = |name: &str, moment: MaybeUndefined<DateTime>| {
        let moment = moment.value().map(|DateTime(text)| {
            let moment = chrono::DateTime::parse_from_rfc3339(text);
            let moment = moment.map(|moment| moment.to_utc());
            moment.map_err(|error| Error::new(format!("{name} is not RFC3339: {error}")))
        });
        moment.transpose()
    };
    Ok(Span {
        from: moment("startTime", from)?,
        until: moment("endTime", until)?,
    })
}

fn format_duration(nanos: i64) -> String {
    const NANOS_PER_SECOND: i64 = 1_000_000_000;
    const NANOS_PER_MINUTE: i64 = NANOS_PER_SECOND * 60;
    const NANOS_PER_HOUR: i64 = NANOS_PER_MINUTE * 60;
    const NANOS_PER_DAY: i64 = NANOS_PER_HOUR * 24;
    const NANOS_PER_WEEK: i64 = NANOS_PER_DAY * 7;
    const NANOS_PER_MONTH: i64 = NANOS_PER_HOUR * 730;
    const NANOS_PER_YEAR: i64 = NANOS_PER_HOUR * 24 * 365;

    let mut remaining = nanos;
    let mut encoded = String::from("P");
    for (unit, suffix) in [
        (NANOS_PER_YEAR, "Y"),
        (NANOS_PER_MONTH, "M"),
        (NANOS_PER_WEEK, "W"),
        (NANOS_PER_DAY, "D"),
    ] {
        let value = remaining / unit;
        if value != 0 {
            encoded.push_str(&format!("{value}{suffix}"));
            remaining %= unit;
        }
    }
    let hours = remaining / NANOS_PER_HOUR;
    remaining %= NANOS_PER_HOUR;
    let minutes = remaining / NANOS_PER_MINUTE;
    remaining %= NANOS_PER_MINUTE;
    if hours != 0 || minutes != 0 || remaining != 0 {
        encoded.push('T');
    }
    if hours != 0 {
        encoded.push_str(&format!("{hours}H"));
    }
    if minutes != 0 {
        encoded.push_str(&format!("{minutes}M"));
    }
    if remaining != 0 {
        // Match time.Duration.Seconds plus sosodev/duration's FormatFloat
        // path exactly. The split and floating-point addition are observable
        // for some nanosecond values (for example, 11.499733 seconds).
        let seconds = (remaining / NANOS_PER_SECOND) as f64
            + (remaining % NANOS_PER_SECOND) as f64 / NANOS_PER_SECOND as f64;
        encoded.push_str(&format!("{seconds}S"));
    }
    if encoded == "P" {
        encoded.push_str("T0S");
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_read_with_its_offset_or_refused() {
        let given = |text: &str| MaybeUndefined::Value(DateTime(text.to_owned()));
        let read = span(given("2024-06-01T01:00:00+01:00"), MaybeUndefined::Null);
        let read = read.expect("a time");
        assert_eq!(
            read.from.map(rfc3339).as_deref(),
            Some("2024-06-01T00:00:00Z")
        );
        assert_eq!(read.until, None);
        let wrong = span(MaybeUndefined::Undefined, given("not-a-time"));
        let wrong = wrong.expect_err("no time").message;
        assert!(wrong.starts_with("endTime is not RFC3339"), "{wrong}");
    }

    #[test]
    fn duration_format_matches_gqlgen_sosodev_decomposition() {
        assert_eq!(format_duration(0), "PT0S");
        assert_eq!(format_duration(1_234_567_890), "PT1.2345678900000001S");
        assert_eq!(format_duration(11_499_733_000), "PT11.499732999999999S");
        assert_eq!(
            format_duration(3_661_234_567_890),
            "PT1H1M1.2345678900000001S"
        );
        assert_eq!(format_duration(34_858_800_000_000_000), "P1Y1M1W1DT1H");
    }
}
