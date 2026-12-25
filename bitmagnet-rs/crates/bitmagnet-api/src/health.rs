//! Whether bitmagnet works.

use schemars::JsonSchema;
use serde::Serialize;

use crate::endpoint::Endpoint;
use crate::failure::{Code, Failure};
use crate::Server;

pub(crate) struct GetHealth;

impl Endpoint for GetHealth {
    const PATH: &'static str = "/api/health";
    const SUMMARY: &'static str = "What works, and which workers run.";
    type Request = ();
    type Answer = Health;

    async fn call(_: &Server, (): ()) -> Result<Health, Failure> {
        Err(Failure::new(Code::Unavailable, "Not there yet."))
    }
}

/// This server and those that it asks about themselves.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Health {
    /// `down` if one check is, otherwise `unknown` if one is, otherwise `up`.
    status: HealthStatus,
    /// By key.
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
    /// Nobody has checked it yet.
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
