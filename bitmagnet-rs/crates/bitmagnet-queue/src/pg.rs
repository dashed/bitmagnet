//! The queue in PostgreSQL: its jobs, how one ends, and its errors.

use std::time::Duration;

use bitmagnet_db::{BoundedError, CommitError};
use sqlx::PgPool;

use crate::QueueJobStatus;

/// Time to acquire a connection and run one queue operation, such as a claim,
/// settlement or insertion. The claim rests while its handler runs.
pub(crate) const STEP: Duration = Duration::from_secs(45);

/// A scratch queue beside `process_torrent`, for jobs that must not reach the
/// live worker. The crawler can put its jobs here. No program takes them.
pub const PROCESS_TORRENT_SHADOW: &str = "process_torrent_shadow";

#[derive(Debug, thiserror::Error)]
pub enum QueuePgError {
    #[error("queue database operation failed: {0}")]
    Database(#[from] sqlx::Error),
    /// The handler of a claimed job has not started. That says nothing about the job.
    #[error("the start of the job could not be noted: {0}")]
    NotNoted(#[source] sqlx::Error),
    #[error("invalid queue status '{0}'")]
    InvalidStatus(String),
    #[error("queue integer '{field}' is outside the supported range: {value}")]
    InvalidInteger { field: &'static str, value: i64 },
    #[error("invalid batch selection: {0}")]
    InvalidBatchSelection(&'static str),
    #[error("invalid batch payload: {0}")]
    InvalidBatchPayload(&'static str),
    #[error("selected info hash is not exactly 20 bytes: {0}")]
    InvalidInfoHashLength(usize),
    #[error("invalid producer payload JSON")]
    InvalidProducerPayload {
        #[source]
        source: serde_json::Error,
    },
    #[error("invalid producer job: {0}")]
    InvalidProducerJob(&'static str),
    #[error("producer integer '{field}' is outside PostgreSQL integer range: {value}")]
    InvalidProducerInteger { field: &'static str, value: u64 },
    #[error("producer duration '{field}' is outside PostgreSQL interval range: {microseconds} microseconds")]
    InvalidProducerDuration {
        field: &'static str,
        microseconds: u128,
    },
    #[error("producer duration '{field}' has sub-microsecond precision that PostgreSQL interval cannot represent: {submicro_nanoseconds} nanoseconds")]
    InvalidProducerDurationPrecision {
        field: &'static str,
        submicro_nanoseconds: u32,
    },
}

impl From<BoundedError> for QueuePgError {
    fn from(error: BoundedError) -> Self {
        Self::Database(error.into())
    }
}

/// An unknown outcome and none are the same here: the job is there, or it is settled.
impl From<CommitError> for QueuePgError {
    fn from(error: CommitError) -> Self {
        match error {
            CommitError::RolledBack(error) | CommitError::Unknown(error) => error.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DequeuedJob {
    pub id: String,
    pub fingerprint: String,
    pub queue: String,
    pub original_status: QueueJobStatus,
    pub payload: String,
    pub retries: u32,
    pub max_retries: u32,
    pub priority: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsumeOutcome {
    Empty,
    Processed { job: DequeuedJob },
    RetryScheduled { job: DequeuedJob, delay: Duration },
    Failed { job: DequeuedJob, error: String },
}

#[derive(Clone)]
pub struct QueueStore {
    pool: PgPool,
}

impl QueueStore {
    #[must_use]
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    #[must_use]
    pub const fn pool(&self) -> &PgPool {
        &self.pool
    }
}

pub(crate) fn parse_status(value: &str) -> Result<QueueJobStatus, QueuePgError> {
    match value {
        "pending" => Ok(QueueJobStatus::Pending),
        "processed" => Ok(QueueJobStatus::Processed),
        "retry" => Ok(QueueJobStatus::Retry),
        "failed" => Ok(QueueJobStatus::Failed),
        other => Err(QueuePgError::InvalidStatus(other.to_owned())),
    }
}

pub(crate) fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}
