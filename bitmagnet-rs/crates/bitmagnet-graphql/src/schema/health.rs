//! The `health` and `workers` fields, on what the service reports.

use bitmagnet_service::health::{self, HealthReport};
use bitmagnet_service::present::rfc3339;

use super::enums::HealthStatus;
use super::objects::{HealthCheck, Worker};
use super::roots::{HealthQuery, WorkersQuery};
use super::scalars::DateTime;

/// What Go says for "never".
const NEVER: &str = "0001-01-01T00:00:00Z";

impl From<HealthReport> for HealthQuery {
    fn from(report: HealthReport) -> Self {
        let checks = report.checks.into_iter().map(|check| {
            let checked_at = check.checked_at.map(rfc3339);
            HealthCheck {
                key: check.key,
                status: check.status.into(),
                timestamp: DateTime(checked_at.unwrap_or_else(|| NEVER.to_owned())),
                error: check.error,
            }
        });
        Self {
            status: report.status.into(),
            checks: checks.collect(),
        }
    }
}

impl From<HealthReport> for WorkersQuery {
    fn from(report: HealthReport) -> Self {
        let workers = report.workers.into_iter().map(|worker| Worker {
            key: worker.key,
            started: worker.started,
        });
        Self {
            workers: workers.collect(),
        }
    }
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
