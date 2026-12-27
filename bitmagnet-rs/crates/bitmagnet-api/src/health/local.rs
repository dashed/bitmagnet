//! A peer answers from its own last observations, even if it has peers itself.

use std::collections::BTreeSet;

use anyhow::{ensure, Context as _, Result};
use bitmagnet_service::health::{self, LocalPeer, Snapshot};
use bitmagnet_service::present::rfc3339;
use reqwest::{Client, Url};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{HealthStatus, Worker};
use crate::endpoint::Endpoint;
use crate::failure::Failure;
use crate::Server;

pub(crate) struct GetLocal;

impl Endpoint for GetLocal {
    const PATH: &'static str = "/api/health/local";
    const SUMMARY: &'static str = "The checks and workers of this process alone.";
    type Request = ();
    type Answer = LocalHealth;

    async fn call(server: &Server, (): ()) -> Result<LocalHealth, Failure> {
        let Snapshot { checks, workers } = server.health.local();
        let checks = checks.into_iter().map(|check| LocalCheck {
            key: check.key,
            status: check.status.into(),
            checked_at: check.checked_at.map(rfc3339),
        });
        Ok(LocalHealth {
            checks: checks.collect(),
            workers: workers.into_iter().map(Into::into).collect(),
        })
    }
}

/// A peer cannot forward the checker's diagnostics or an aggregate answer.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct LocalHealth {
    checks: Vec<LocalCheck>,
    workers: Vec<Worker>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LocalCheck {
    key: String,
    status: HealthStatus,
    checked_at: Option<String>,
}

struct Peer {
    http: Client,
    url: Url,
}

const MAX_PEERS: usize = 32;
const MAX_BYTES: usize = 64 * 1024;

/// Parse the additional peers at startup. No request until somebody asks for the aggregate.
///
/// # Errors
/// Every address must identify a local snapshot without credentials, a query or a fragment.
pub fn json_peers(addresses: &str) -> Result<Vec<Box<dyn LocalPeer>>> {
    if addresses.is_empty() {
        return Ok(Vec::new());
    }
    let http = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("could not initialize the health peer client")?;
    let mut peers: Vec<Box<dyn LocalPeer>> = Vec::new();
    for raw in addresses.split(',') {
        ensure!(peers.len() < MAX_PEERS, "too many HEALTH_PEER_JSON_URLS");
        let url = Url::parse(raw.trim())
            .ok()
            .filter(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.has_host()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.path() == GetLocal::PATH
                    && url.query().is_none()
                    && url.fragment().is_none()
            })
            .context("HEALTH_PEER_JSON_URLS must name local snapshot endpoints")?;
        peers.push(Box::new(Peer {
            http: http.clone(),
            url,
        }));
    }
    Ok(peers)
}

#[async_trait::async_trait]
impl LocalPeer for Peer {
    async fn snapshot(&self) -> Result<Snapshot, &'static str> {
        let mut answer = self
            .http
            .get(self.url.clone())
            .send()
            .await
            .map_err(|_| "request failed")?;
        if answer.status() != reqwest::StatusCode::OK {
            return Err("unexpected status");
        }
        let mut body = Vec::new();
        while let Some(bytes) = answer.chunk().await.map_err(|_| "incomplete answer")? {
            if bytes.len() > MAX_BYTES - body.len() {
                return Err("answer too large");
            }
            body.extend_from_slice(&bytes);
        }
        let local: LocalHealth =
            serde_json::from_slice(&body).map_err(|_| "invalid local snapshot")?;
        local.try_into()
    }
}

// Peers send identifiers only. No diagnostics, duplicate keys or nested peer failures.
fn keys<'a>(mut names: impl Iterator<Item = &'a str>) -> bool {
    let mut seen = BTreeSet::new();
    names.all(|name| {
        !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
            && seen.insert(name)
    })
}

impl TryFrom<LocalHealth> for Snapshot {
    type Error = &'static str;

    fn try_from(local: LocalHealth) -> Result<Self, Self::Error> {
        if local.checks.is_empty() || local.workers.is_empty() {
            return Err("empty local snapshot");
        }
        if !keys(local.checks.iter().map(|c| c.key.as_str()))
            || !keys(local.workers.iter().map(|w| w.key.as_str()))
        {
            return Err("invalid snapshot keys");
        }
        let mut checks = Vec::new();
        for check in local.checks {
            let checked_at = check
                .checked_at
                .map(|text| text.parse())
                .transpose()
                .map_err(|_| "invalid check time")?;
            if check.key == health::PEERS
                || (check.status == HealthStatus::Up && checked_at.is_none())
            {
                return Err("invalid local check");
            }
            checks.push(health::HealthCheck {
                key: check.key,
                status: match check.status {
                    HealthStatus::Up => health::HealthStatus::Up,
                    HealthStatus::Down => health::HealthStatus::Down,
                    HealthStatus::Unknown => health::HealthStatus::Unknown,
                    HealthStatus::Inactive => health::HealthStatus::Inactive,
                },
                checked_at,
                error: None,
            });
        }
        let workers = local.workers.into_iter().map(|worker| health::Worker {
            key: worker.key,
            started: worker.started,
        });
        Ok(Self {
            checks,
            workers: workers.collect(),
        })
    }
}
