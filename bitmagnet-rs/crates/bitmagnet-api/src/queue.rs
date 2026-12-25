//! The jobs of the queues.

use bitmagnet_queue::QueueJobStatus;
use bitmagnet_service::catalog;
use bitmagnet_service::present::rfc3339;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::endpoint::{Body, Endpoint};
use crate::failure::Failure;
use crate::input::{List, Text, Whole};
use crate::Server;

pub(crate) struct ListQueueJobs;

impl Endpoint for ListQueueJobs {
    const PATH: &'static str = "/api/queue/jobs";
    const SUMMARY: &'static str = "One page of the jobs that match, with their number.";
    type Request = Body<QueueJobsRequest>;
    type Answer = QueueJobsAnswer;

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<QueueJobsAnswer, Failure> {
        let page = server.catalog.jobs(&request.into()).await?;
        Ok(page.into())
    }
}

/// Which jobs to list. Without anything it is the newest.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub(crate) struct QueueJobsRequest {
    /// The first page is 1.
    page: Option<Whole<1, 10_000>>,
    /// How many jobs a page has: 20 if this is left out.
    limit: Option<Whole<1, 100>>,
    /// The newest first if this is left out.
    order: Option<JobOrder>,
    /// A job has to match both.
    filters: JobFilters,
}

/// What comes first. Jobs that are level are in the order in which they were made, turned round as
/// well if this is.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct JobOrder {
    by: JobOrderBy,
    /// The latest or the largest number first.
    descending: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
enum JobOrderBy {
    CreatedAt,
    /// A job that has not run yet counts as the latest.
    RanAt,
    /// A small number is more urgent.
    Priority,
}

/// Several values of one filter mean "one of them".
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
struct JobFilters {
    queue: Option<List<Text<100>>>,
    status: Option<List<JobStatus>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JobStatus {
    /// It has not run yet.
    Pending,
    /// It failed, and will run again.
    Retry,
    /// It failed as often as it may.
    Failed,
    /// It is done.
    Processed,
}

/// One page, and what is known about the others.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueueJobsAnswer {
    items: Vec<QueueJob>,
    /// How many jobs match on all pages together.
    total: u64,
    has_next_page: bool,
    counts: JobCounts,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct QueueJob {
    id: String,
    queue: String,
    status: JobStatus,
    /// What the job is about, as JSON in a text.
    payload: String,
    /// A small number is more urgent.
    priority: i32,
    retries: u32,
    max_retries: u32,
    /// Not before this time.
    run_after: String,
    /// `null` if it has not run yet.
    ran_at: Option<String>,
    /// Why it failed the last time. A URL in it has no query.
    error: Option<String>,
    created_at: String,
}

/// How many jobs there are of each kind. Each list leaves its own filter out, so it says what one
/// would get with another value. A value of the filter is there even if it has no job.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct JobCounts {
    /// By name.
    queue: Vec<QueueCount>,
    /// In the order `pending`, `retry`, `failed`, `processed`.
    status: Vec<StatusCount>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct QueueCount {
    value: String,
    count: u64,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct StatusCount {
    value: JobStatus,
    count: u64,
}

impl From<QueueJobsRequest> for catalog::JobsQuery {
    fn from(request: QueueJobsRequest) -> Self {
        let Whole(page) = request.page.unwrap_or(Whole(1));
        let Whole(limit) = request.limit.unwrap_or(Whole(20));
        let order = request.order.unwrap_or(JobOrder {
            by: JobOrderBy::CreatedAt,
            descending: Some(true),
        });
        let small = |number| u32::try_from(number).expect("the types of a request keep it small");
        let JobFilters { queue, status } = request.filters;
        Self {
            queues: queue.map(|List(names)| names.into_iter().map(|Text(name)| name).collect()),
            statuses: status.map(|List(statuses)| statuses.into_iter().map(Into::into).collect()),
            order: vec![catalog::JobOrder {
                by: match order.by {
                    JobOrderBy::CreatedAt => catalog::JobOrderBy::CreatedAt,
                    JobOrderBy::RanAt => catalog::JobOrderBy::RanAt,
                    JobOrderBy::Priority => catalog::JobOrderBy::Priority,
                },
                descending: order.descending.unwrap_or(false),
            }],
            offset: small((page - 1) * limit),
            limit: small(limit),
        }
    }
}

impl From<JobStatus> for QueueJobStatus {
    fn from(status: JobStatus) -> Self {
        match status {
            JobStatus::Pending => Self::Pending,
            JobStatus::Retry => Self::Retry,
            JobStatus::Failed => Self::Failed,
            JobStatus::Processed => Self::Processed,
        }
    }
}

impl From<QueueJobStatus> for JobStatus {
    fn from(status: QueueJobStatus) -> Self {
        match status {
            QueueJobStatus::Pending => Self::Pending,
            QueueJobStatus::Retry => Self::Retry,
            QueueJobStatus::Failed => Self::Failed,
            QueueJobStatus::Processed => Self::Processed,
        }
    }
}

impl From<catalog::JobPage> for QueueJobsAnswer {
    fn from(page: catalog::JobPage) -> Self {
        let queues = page.by_queue.into_iter();
        let statuses = page.by_status.into_iter();
        Self {
            items: page.jobs.into_iter().map(Into::into).collect(),
            total: page.total,
            has_next_page: page.has_next,
            counts: JobCounts {
                queue: queues
                    .map(|(value, count)| QueueCount { value, count })
                    .collect(),
                status: statuses
                    .map(|(status, count)| StatusCount {
                        value: status.into(),
                        count,
                    })
                    .collect(),
            },
        }
    }
}

impl From<catalog::QueueJob> for QueueJob {
    fn from(job: catalog::QueueJob) -> Self {
        Self {
            id: job.id,
            queue: job.queue,
            status: job.status.into(),
            payload: job.payload,
            priority: job.priority,
            retries: job.retries,
            max_retries: job.max_retries,
            run_after: rfc3339(job.run_after),
            ran_at: job.ran_at.map(rfc3339),
            error: job.error,
            created_at: rfc3339(job.created_at),
        }
    }
}
