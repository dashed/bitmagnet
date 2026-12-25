use bitmagnet_service as service;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::Makes;
use crate::input::{Distinct, Text};
use crate::queue::JobStatus;

pub(crate) struct PurgeQueue;

impl Makes for PurgeQueue {
    const PATH: &'static str = "/api/queue/purge";
    const SUMMARY: &'static str = "Deletes jobs, a limited number at a time.";
    type Request = PurgeQueueRequest;
    type Change = service::PurgeQueue;
    type Answer = PurgeQueueAnswer;

    fn change(request: PurgeQueueRequest) -> service::PurgeQueue {
        let queues = |Distinct(all): Distinct<1, Text<100>>| all.into_iter().map(|Text(name)| name);
        let statuses = |Distinct(all): Distinct<1, JobStatus>| all.into_iter().map(Into::into);
        service::PurgeQueue(service::JobScope {
            queues: request.queues.map(|all| queues(all).collect()),
            statuses: request.statuses.map(|all| statuses(all).collect()),
        })
    }
}

/// A job that a worker runs at the moment stays. Both fields are needed: a request that leaves one out
/// by mistake would delete more than was meant.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PurgeQueueRequest {
    /// `null` is all queues.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schemars(required)]
    queues: Option<Distinct<1, Text<100>>>,
    /// `null` is all of them.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schemars(required)]
    statuses: Option<Distinct<1, JobStatus>>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PurgeQueueAnswer {
    /// How many this request deleted.
    deleted: u64,
    /// How many jobs match and are still there.
    left: u64,
    /// `false` if there were more than one request may delete. Send it again until this is `true`.
    /// Jobs can be left all the same: those that a worker has, and those that came meanwhile.
    done: bool,
}

impl From<JobStatus> for service::QueueJobStatus {
    fn from(status: JobStatus) -> Self {
        match status {
            JobStatus::Pending => Self::Pending,
            JobStatus::Retry => Self::Retry,
            JobStatus::Failed => Self::Failed,
            JobStatus::Processed => Self::Processed,
        }
    }
}

impl From<service::Purged> for PurgeQueueAnswer {
    fn from(purged: service::Purged) -> Self {
        let service::Purged {
            deleted,
            left,
            done,
        } = purged;
        Self {
            deleted,
            left,
            done,
        }
    }
}
