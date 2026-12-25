//! The jobs of the queues.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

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
