//! Whether bitmagnet works: what this server knows, and what others say about themselves.
//!
//! `spec/health.spock` is the model of it.

#[cfg(test)]
mod drive;

use std::collections::BTreeMap;
use std::time::Duration;

use bitmagnet_db::{PgPool, Reader};
use chrono::{DateTime, Datelike as _, Utc};
use futures::future::join_all;
use serde::{Deserialize, Deserializer, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{interval, timeout, Instant, MissedTickBehavior};

/// The check that names the servers that did not say how they are.
pub const PEERS: &str = "status_peer";

/// What Go's servers answer to.
const QUESTION: &str = "query HealthPeer { \
health { status checks { key status timestamp error } } \
workers { listAll { workers { key started } } } }";

#[derive(Debug, Clone)]
pub struct HealthConfig {
    /// How often PostgreSQL is asked.
    pub every: Duration,
    /// How long it has for an answer.
    pub limit: Duration,
    /// Other servers, by the address of their GraphQL.
    pub peers: Vec<String>,
    /// How long each of them has. All are asked at once. Zero stands for the default.
    pub peer_limit: Duration,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            every: Duration::from_secs(30),
            limit: Duration::from_secs(5),
            peers: Vec::new(),
            peer_limit: Duration::from_millis(1500),
        }
    }
}

/// The better ones come first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HealthStatus {
    /// It is switched off, so that is no fault.
    Inactive,
    Up,
    /// Nobody has looked, or not for a long time.
    Unknown,
    Down,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct HealthCheck {
    pub key: String,
    pub status: HealthStatus,
    /// `None` if nobody has looked yet.
    #[serde(rename = "timestamp", deserialize_with = "moment")]
    pub checked_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
}

/// Go has no other word for "never" than the first moment of the year 1.
fn moment<'de, D: Deserializer<'de>>(answer: D) -> Result<Option<DateTime<Utc>>, D::Error> {
    let moment = Option::<DateTime<Utc>>::deserialize(answer)?;
    Ok(moment.filter(|moment| moment.year() > 1))
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Worker {
    pub key: String,
    pub started: bool,
}

/// How this server and all others are, at the time of the question.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthReport {
    /// The worst of all checks. One that is switched off is as good as one that is up.
    pub status: HealthStatus,
    /// By key. If two servers have the same check, it is the worse one, and then the later one.
    pub checks: Vec<HealthCheck>,
    /// By key. A worker runs if it runs anywhere.
    pub workers: Vec<Worker>,
}

/// The checks and workers of one process. A snapshot never asks that process's peers.
pub struct Snapshot {
    pub checks: Vec<HealthCheck>,
    pub workers: Vec<Worker>,
}

/// A transport provides one local snapshot. All transports share the time limit and merge rules.
#[async_trait::async_trait]
pub trait LocalPeer: Send + Sync {
    /// # Errors
    /// Only a fixed reason, without the address, transport diagnostics or response contents.
    async fn snapshot(&self) -> Result<Snapshot, &'static str>;
}

enum Target<'a> {
    Go(&'a str),
    Local(usize, &'a dyn LocalPeer),
}

pub struct Health {
    config: HealthConfig,
    postgresql: watch::Receiver<Heard>,
    asks: JoinHandle<()>,
    client: reqwest::Client,
    local_peers: Vec<Box<dyn LocalPeer>>,
}

impl Drop for Health {
    fn drop(&mut self) {
        self.asks.abort();
    }
}

/// What PostgreSQL said last.
#[derive(Debug, Clone)]
struct Heard {
    check: HealthCheck,
    at: Instant,
}

impl Health {
    /// Starts to ask PostgreSQL. That ends when this is dropped.
    #[must_use]
    pub fn start(pool: PgPool, mut config: HealthConfig) -> Self {
        // As Go has it. Without any time nobody could answer.
        if config.peer_limit.is_zero() {
            config.peer_limit = HealthConfig::default().peer_limit;
        }
        let mut nothing = Heard::now(HealthStatus::Unknown, None);
        nothing.check.checked_at = None;
        let (says, postgresql) = watch::channel(nothing);
        let asks = tokio::spawn(ask_postgresql(pool, config.every, config.limit, says));
        Self {
            config,
            postgresql,
            asks,
            client: reqwest::Client::new(),
            local_peers: Vec::new(),
        }
    }

    /// Also ask these servers for their own checks and workers.
    #[must_use]
    pub fn with_local_peers(mut self, peers: Vec<Box<dyn LocalPeer>>) -> Self {
        self.local_peers = peers;
        self
    }

    /// The same local observation for the web app and for another server. No I/O.
    #[must_use]
    pub fn local(&self) -> Snapshot {
        Snapshot {
            checks: vec![self.postgresql()],
            workers: vec![Worker {
                key: "http_server".to_owned(),
                started: true,
            }],
        }
    }

    /// Takes the limit of a peer at most, however many are silent.
    pub async fn report(&self) -> HealthReport {
        let peers = self.config.peers.iter();
        let peers = peers.map(|url| url.trim()).filter(|url| !url.is_empty());
        let local = self
            .local_peers
            .iter()
            .enumerate()
            .map(|(i, peer)| Target::Local(i + 1, peer.as_ref()));
        let limit = self.config.peer_limit;
        let answers = peers.map(Target::Go).chain(local).map(|target| async move {
            let question = async {
                match target {
                    Target::Go(url) => self.ask(url).await,
                    Target::Local(_, peer) => peer.snapshot().await.map_err(str::to_owned),
                }
            };
            let answer = match timeout(limit, question).await {
                Ok(answer) => answer,
                Err(_) => Err(format!("no answer in {limit:?}")),
            };
            answer.map_err(|error| match target {
                Target::Go(url) => format!("{url}: {error}"),
                Target::Local(number, _) => format!("JSON peer {number}: {error}"),
            })
        });
        let answers = join_all(answers).await;

        let mut checks = Checks::default();
        let mut workers = BTreeMap::new();
        let mut silent = Vec::new();
        for answer in std::iter::once(Ok(self.local())).chain(answers) {
            match answer {
                Ok(peer) => {
                    peer.checks.into_iter().for_each(|check| checks.add(check));
                    for worker in peer.workers {
                        *workers.entry(worker.key).or_default() |= worker.started;
                    }
                }
                Err(error) => silent.push(error),
            }
        }
        if !silent.is_empty() {
            checks.add(HealthCheck {
                key: PEERS.to_owned(),
                status: HealthStatus::Down,
                checked_at: Some(Utc::now()),
                error: Some(silent.join("; ")),
            });
        }
        let workers = workers.into_iter();
        HealthReport {
            status: checks.worst(),
            checks: checks.0.into_values().collect(),
            workers: workers
                .map(|(key, started)| Worker { key, started })
                .collect(),
        }
    }

    /// What was heard longer ago than two checks can take is not known any more: then the task that
    /// asks has ended or hangs.
    fn postgresql(&self) -> HealthCheck {
        let heard = self.postgresql.borrow().clone();
        let old = self.config.every + self.config.limit * 2;
        if heard.at.elapsed() <= old {
            return heard.check;
        }
        HealthCheck {
            status: HealthStatus::Unknown,
            error: Some(format!("nobody has asked for more than {old:?}")),
            ..heard.check
        }
    }

    async fn ask(&self, url: &str) -> Result<Snapshot, String> {
        #[derive(Serialize)]
        struct Question {
            query: &'static str,
        }

        let question = self.client.post(url).json(&Question { query: QUESTION });
        let answer = question.send().await.map_err(|error| error.to_string())?;
        if !answer.status().is_success() {
            return Err(format!("status {}", answer.status()));
        }
        let answer: PeerAnswer = answer
            .json()
            .await
            .map_err(|error| format!("not an answer: {error}"))?;
        if !answer.errors.is_empty() {
            let errors = answer.errors.into_iter().map(|error| error.message);
            return Err(errors.collect::<Vec<_>>().join("; "));
        }
        let peer = answer
            .data
            .ok_or_else(|| "an answer without data".to_owned())?;
        Ok(Snapshot {
            checks: peer.health.checks,
            workers: peer.workers.list_all.workers,
        })
    }
}

impl Heard {
    fn now(status: HealthStatus, error: Option<String>) -> Self {
        Self {
            check: HealthCheck {
                key: "postgres".to_owned(),
                status,
                checked_at: Some(Utc::now()),
                error,
            },
            at: Instant::now(),
        }
    }
}

async fn ask_postgresql(
    pool: PgPool,
    every: Duration,
    limit: Duration,
    says: watch::Sender<Heard>,
) {
    #[expect(
        clippy::disallowed_methods,
        reason = "a steady beat, also while PostgreSQL is down"
    )]
    let mut turns = interval(every);
    turns.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        turns.tick().await;
        // At the limit this closes the connection. Otherwise each check of a PostgreSQL that hangs
        // would keep one more from the searches.
        let reader = Reader::until(&pool, Instant::now() + limit);
        let answer = reader.fetch_one(sqlx::query("SELECT 1")).await;
        says.send_replace(match answer {
            Ok(_) => Heard::now(HealthStatus::Up, None),
            Err(error) => Heard::now(HealthStatus::Down, Some(error.to_string())),
        });
    }
}

#[derive(Default)]
struct Checks(BTreeMap<String, HealthCheck>);

impl Checks {
    fn add(&mut self, check: HealthCheck) {
        let rank = |check: &HealthCheck| (check.status, check.checked_at);
        match self.0.get(&check.key) {
            Some(known) if rank(known) >= rank(&check) => {}
            _ => {
                self.0.insert(check.key.clone(), check);
            }
        }
    }

    fn worst(&self) -> HealthStatus {
        let worst = self.0.values().map(|check| check.status).max();
        worst.map_or(HealthStatus::Unknown, |worst| worst.max(HealthStatus::Up))
    }
}

#[derive(Deserialize)]
struct PeerAnswer {
    data: Option<Peer>,
    #[serde(default)]
    errors: Vec<PeerError>,
}

#[derive(Deserialize)]
struct PeerError {
    message: String,
}

#[derive(Deserialize)]
struct Peer {
    health: PeerHealth,
    workers: PeerWorkers,
}

#[derive(Deserialize)]
struct PeerHealth {
    checks: Vec<HealthCheck>,
}

#[derive(Deserialize)]
struct PeerWorkers {
    #[serde(rename = "listAll")]
    list_all: PeerWorkersList,
}

#[derive(Deserialize)]
struct PeerWorkersList {
    workers: Vec<Worker>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(status: &str, second: u32) -> HealthCheck {
        let check = serde_json::json!({
            "key": "one",
            "status": status,
            "timestamp": format!("2026-01-02T03:04:{second:02}Z"),
            "error": null,
        });
        serde_json::from_value(check).expect("a check")
    }

    #[test]
    fn of_two_checks_the_worse_one_counts_and_then_the_later_one() {
        for (one, other, counts) in [
            (check("inactive", 9), check("up", 1), check("up", 1)),
            (check("up", 9), check("unknown", 1), check("unknown", 1)),
            (check("unknown", 9), check("down", 1), check("down", 1)),
            (check("down", 1), check("down", 9), check("down", 9)),
        ] {
            for (first, second) in [(&one, &other), (&other, &one)] {
                let mut checks = Checks::default();
                checks.add(first.clone());
                checks.add(second.clone());
                assert_eq!(checks.0["one"], counts, "{first:?} and then {second:?}");
            }
        }
    }

    #[test]
    fn what_is_switched_off_is_no_fault() {
        let mut checks = Checks::default();
        assert_eq!(checks.worst(), HealthStatus::Unknown);
        checks.add(check("inactive", 1));
        assert_eq!(checks.worst(), HealthStatus::Up);
    }

    #[test]
    fn go_says_never_with_the_year_1() {
        let never = serde_json::json!({
            "key": "one", "status": "unknown", "timestamp": "0001-01-01T00:00:00Z", "error": null,
        });
        let never: HealthCheck = serde_json::from_value(never).expect("a check");
        assert_eq!(never.checked_at, None);
        assert!(check("up", 1).checked_at.is_some());
    }
}
