//! The `queue.jobs` field, on what the service reads.

use async_graphql::{Error, MaybeUndefined, Result};
use bitmagnet_queue::QueueJobStatus as Status;
use bitmagnet_service::catalog::{self, Catalog, JobOrder, JobOrderBy, JobsQuery};
use bitmagnet_service::present::rfc3339;

use super::enums::{QueueJobStatus, QueueJobsOrderByField};
use super::inputs::{QueueJobsOrderByInput, QueueJobsQueryInput};
use super::objects::{
    QueueJob, QueueJobQueueAgg, QueueJobStatusAgg, QueueJobsAggregations, QueueJobsQueryResult,
};
use super::scalars::DateTime;

const DEFAULT_LIMIT: i32 = 10;
/// The largest page of both web apps.
const MAX_LIMIT: i32 = 100;
const MAX_OFFSET: i64 = 1_000_000;
pub(super) const MAX_QUEUES: usize = 64;
pub(super) const MAX_QUEUE_CHARS: usize = 256;
/// Go counts these and leaves out all others.
const COUNTED_QUEUES: [&str; 2] = ["process_torrent", "process_torrent_batch"];

/// What one facet asks for.
struct Facet<T> {
    aggregate: bool,
    filter: Option<Vec<T>>,
}

pub(super) async fn resolve(
    catalog: &Catalog,
    input: QueueJobsQueryInput,
) -> Result<QueueJobsQueryResult> {
    let (limit, offset) = window(&input)?;
    let (queue, status) = facets(input.facets)?;
    check_queues(input.queues.as_deref())?;
    check_queues(queue.filter.as_deref())?;

    // A job has to match the filter and that of the facet, and the count of a facet leaves out only
    // the facet's own.
    let queues = both(input.queues.clone(), queue.filter.clone());
    let statuses = input
        .statuses
        .map(|all| all.into_iter().map(known).collect::<Vec<_>>());
    let page = catalog
        .jobs(&JobsQuery {
            queues,
            statuses: both(statuses.clone(), status.filter.clone()),
            order: order(input.order_by.unwrap_or_default()),
            offset,
            limit: u32::try_from(limit)?,
        })
        .await
        .map_err(|error| Error::new(error.to_string()))?;

    let queue_counts = queue.aggregate.then(|| {
        let is_asked = |name: &str| input.queues.as_ref().is_none_or(|all| has(all, name));
        let is_named = |name: &str| queue.filter.as_ref().is_some_and(|all| has(all, name));
        let counted = COUNTED_QUEUES.into_iter().filter_map(|name| {
            let found = page.by_queue.iter().find(|(queue, _)| queue == name);
            let count = found.map_or(0, |(_, count)| *count);
            let count = if is_asked(name) { count } else { 0 };
            (count > 0 || is_named(name)).then(|| QueueJobQueueAgg {
                value: name.to_owned(),
                label: name.to_owned(),
                count: small(count),
            })
        });
        counted.collect()
    });
    let status_counts = status.aggregate.then(|| {
        let is_asked = |one: &Status| statuses.as_ref().is_none_or(|all| all.contains(one));
        let is_named = |one: &Status| status.filter.as_ref().is_some_and(|all| all.contains(one));
        // By name, as Go.
        let all = [
            Status::Failed,
            Status::Pending,
            Status::Processed,
            Status::Retry,
        ];
        let counted = all.into_iter().filter_map(|one| {
            let found = page.by_status.iter().find(|(status, _)| *status == one);
            let count = found.map_or(0, |(_, count)| *count);
            let count = if is_asked(&one) { count } else { 0 };
            (count > 0 || is_named(&one)).then(|| QueueJobStatusAgg {
                value: shown(one),
                label: one.as_str().to_owned(),
                count: small(count),
            })
        });
        counted.collect()
    });

    let wants = |flag: MaybeUndefined<bool>| flag.value().copied().unwrap_or_default();
    Ok(QueueJobsQueryResult {
        total_count: if wants(input.total_count) {
            small(page.total)
        } else {
            0
        },
        has_next_page: Some(wants(input.has_next_page) && page.has_next),
        items: page.jobs.into_iter().map(job).collect(),
        aggregations: QueueJobsAggregations {
            queue: queue_counts,
            status: status_counts,
        },
    })
}

/// The limit, and how many jobs come before the page.
fn window(input: &QueueJobsQueryInput) -> Result<(i32, u32)> {
    let limit = input.limit.value().copied().unwrap_or(DEFAULT_LIMIT);
    if !(0..=MAX_LIMIT).contains(&limit) {
        return Err(Error::new(format!(
            "queue.jobs limit must be between 0 and {MAX_LIMIT}"
        )));
    }
    let page = input.page.value().copied().unwrap_or_default();
    let direct = input.offset.value().copied().unwrap_or_default();
    if page < 0 || direct < 0 {
        return Err(Error::new("queue.jobs page and offset must be nonnegative"));
    }
    // Neither can be larger than a number of 32 bits, so 64 are enough for this.
    let before = i64::from((page - 1).max(0)) * i64::from(limit);
    let offset = before + i64::from(direct);
    if offset > MAX_OFFSET {
        return Err(Error::new(format!(
            "queue.jobs computed offset exceeds {MAX_OFFSET}"
        )));
    }
    Ok((limit, u32::try_from(offset)?))
}

/// An empty filter of a facet is none.
fn facets(
    input: MaybeUndefined<super::inputs::QueueJobsFacetsInput>,
) -> Result<(Facet<String>, Facet<Status>)> {
    let wants = |flag: MaybeUndefined<bool>| flag.value().copied().unwrap_or_default();
    let none = || (false, None);
    let (queue, status) = match input {
        MaybeUndefined::Value(facets) => (facets.queue, facets.status),
        _ => (MaybeUndefined::Undefined, MaybeUndefined::Undefined),
    };
    let queue = match queue {
        MaybeUndefined::Value(facet) => (wants(facet.aggregate), facet.filter),
        _ => none(),
    };
    let status = match status {
        MaybeUndefined::Value(facet) => (wants(facet.aggregate), facet.filter),
        _ => (false, None),
    };
    let statuses = status
        .1
        .map(|all| all.into_iter().map(known).collect::<Vec<_>>());
    Ok((
        Facet {
            aggregate: queue.0,
            filter: queue.1.filter(|all| !all.is_empty()),
        },
        Facet {
            aggregate: status.0,
            filter: statuses.filter(|all| !all.is_empty()),
        },
    ))
}

fn check_queues(names: Option<&[String]>) -> Result<()> {
    let names = names.unwrap_or_default();
    if names.len() > MAX_QUEUES {
        return Err(Error::new(format!(
            "queue.jobs has more than {MAX_QUEUES} queues in a filter"
        )));
    }
    if names
        .iter()
        .any(|name| name.chars().count() > MAX_QUEUE_CHARS)
    {
        return Err(Error::new(format!(
            "queue.jobs queue exceeds {MAX_QUEUE_CHARS} characters"
        )));
    }
    Ok(())
}

/// What is in both lists. A list that is not there has everything.
fn both<T: PartialEq>(one: Option<Vec<T>>, other: Option<Vec<T>>) -> Option<Vec<T>> {
    match (one, other) {
        (Some(one), Some(other)) => Some(
            one.into_iter()
                .filter(|value| other.contains(value))
                .collect(),
        ),
        (one, other) => one.or(other),
    }
}

/// If a field is there twice, it keeps its first place and gets the last direction, as in Go.
fn order(input: Vec<QueueJobsOrderByInput>) -> Vec<JobOrder> {
    let mut order: Vec<JobOrder> = Vec::new();
    for one in input {
        let by = match one.field {
            QueueJobsOrderByField::CreatedAt => JobOrderBy::CreatedAt,
            QueueJobsOrderByField::RanAt => JobOrderBy::RanAt,
            QueueJobsOrderByField::Priority => JobOrderBy::Priority,
        };
        let descending = one.descending.value().copied().unwrap_or_default();
        match order.iter_mut().find(|known| known.by == by) {
            Some(known) => known.descending = descending,
            None => order.push(JobOrder { by, descending }),
        }
    }
    order
}

fn job(job: catalog::QueueJob) -> QueueJob {
    QueueJob {
        id: job.id.into(),
        queue: job.queue,
        status: shown(job.status),
        payload: job.payload,
        priority: job.priority,
        retries: small(job.retries.into()),
        max_retries: small(job.max_retries.into()),
        run_after: DateTime(rfc3339(job.run_after)),
        ran_at: job.ran_at.map(|moment| DateTime(rfc3339(moment))),
        error: job.error,
        created_at: DateTime(rfc3339(job.created_at)),
    }
}

fn has(names: &[String], name: &str) -> bool {
    names.iter().any(|one| one == name)
}

/// GraphQL has no larger numbers.
fn small(number: u64) -> i32 {
    i32::try_from(number).unwrap_or(i32::MAX)
}

pub(super) fn known(status: QueueJobStatus) -> Status {
    match status {
        QueueJobStatus::Failed => Status::Failed,
        QueueJobStatus::Pending => Status::Pending,
        QueueJobStatus::Processed => Status::Processed,
        QueueJobStatus::Retry => Status::Retry,
    }
}

pub(super) fn shown(status: Status) -> QueueJobStatus {
    match status {
        Status::Failed => QueueJobStatus::Failed,
        Status::Pending => QueueJobStatus::Pending,
        Status::Processed => QueueJobStatus::Processed,
        Status::Retry => QueueJobStatus::Retry,
    }
}
