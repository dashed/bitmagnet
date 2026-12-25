//! Whether bitmagnet works.

use bitmagnet_service::health::{self, HealthReport};
use bitmagnet_service::present::rfc3339;
use schemars::JsonSchema;
use serde::Serialize;

use crate::endpoint::Endpoint;
use crate::failure::Failure;
use crate::Server;

pub(crate) struct GetHealth;

impl Endpoint for GetHealth {
    const PATH: &'static str = "/api/health";
    const SUMMARY: &'static str = "What works, and which workers run.";
    type Request = ();
    type Answer = Health;

    async fn call(server: &Server, (): ()) -> Result<Health, Failure> {
        let HealthReport {
            status,
            checks,
            workers,
        } = server.health.report().await;
        Ok(Health {
            status: status.into(),
            checks: checks.into_iter().map(Into::into).collect(),
            workers: workers.into_iter().map(Into::into).collect(),
            // There is no endpoint yet that changes anything.
            read_only: true,
        })
    }
}

/// This server and those that it asks about themselves.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Health {
    /// `down` if one check is, otherwise `unknown` if one is, otherwise `up`.
    status: HealthStatus,
    /// By key. `status_peer` is there if another server did not say how it is.
    checks: Vec<HealthCheck>,
    /// By key.
    workers: Vec<Worker>,
    /// Whether this server refuses every change, with the error `read_only`.
    read_only: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum HealthStatus {
    Up,
    Down,
    /// Nobody has checked it yet, or not for a long time.
    Unknown,
    /// It is switched off, so that is no fault.
    Inactive,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct HealthCheck {
    /// For example `postgres`.
    key: String,
    status: HealthStatus,
    /// `null` if it was never checked.
    checked_at: Option<String>,
    error: Option<String>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct Worker {
    /// For example `dht_crawler`.
    key: String,
    started: bool,
}

impl From<health::HealthStatus> for HealthStatus {
    fn from(status: health::HealthStatus) -> Self {
        match status {
            health::HealthStatus::Up => Self::Up,
            health::HealthStatus::Down => Self::Down,
            health::HealthStatus::Unknown => Self::Unknown,
            health::HealthStatus::Inactive => Self::Inactive,
        }
    }
}

impl From<health::HealthCheck> for HealthCheck {
    fn from(check: health::HealthCheck) -> Self {
        Self {
            key: check.key,
            status: check.status.into(),
            checked_at: check.checked_at.map(rfc3339),
            error: check.error,
        }
    }
}

impl From<health::Worker> for Worker {
    fn from(worker: health::Worker) -> Self {
        Self {
            key: worker.key,
            started: worker.started,
        }
    }
}
