//! The queue in PostgreSQL: one claimed job, run and settled.

use std::future::Future;
use std::time::Duration;

use sqlx::PgPool;

use crate::claim::{Claim, Claimed, End};
use crate::QueueJobStatus;

/// A scratch queue beside `process_torrent`, for jobs that must not reach the
/// live worker. The crawler can put its jobs here. No program takes them.
pub const PROCESS_TORRENT_SHADOW: &str = "process_torrent_shadow";

#[derive(Debug, thiserror::Error)]
pub enum QueuePgError {
    #[error("queue database operation failed: {0}")]
    Database(#[from] sqlx::Error),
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

    /// Claim, execute, and settle one job while retaining the row lock.
    pub async fn consume_one<H, Fut, E>(
        &self,
        queue: &str,
        handler: H,
    ) -> Result<ConsumeOutcome, QueuePgError>
    where
        H: FnOnce(DequeuedJob) -> Fut,
        Fut: Future<Output = Result<(), E>>,
        E: std::fmt::Display,
    {
        let Some(claimed) = Claimed::next(&self.pool, Claim::Next(queue)).await? else {
            return Ok(ConsumeOutcome::Empty);
        };
        let (ran, end) = claimed
            .run(
                |job| {
                    let result = handler(job);
                    async {
                        match result.await {
                            Ok(()) => End::Processed,
                            Err(error) => End::Failed(error.to_string()),
                        }
                    }
                },
                End::Failed,
            )
            .await;
        ran.settle(end).await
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

pub(crate) fn to_u32(field: &'static str, value: i64) -> Result<u32, QueuePgError> {
    u32::try_from(value).map_err(|_| QueuePgError::InvalidInteger { field, value })
}

pub(crate) fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}
