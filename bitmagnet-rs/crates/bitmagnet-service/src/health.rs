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
const PEERS: &str = "status_peer";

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

pub struct Health {
    config: HealthConfig,
    postgresql: watch::Receiver<Heard>,
    asks: JoinHandle<()>,
    client: reqwest::Client,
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
        }
    }

    /// Takes the limit of a peer at most, however many are silent.
    pub async fn report(&self) -> HealthReport {
        let peers = self.config.peers.iter();
        let peers = peers.map(|url| url.trim()).filter(|url| !url.is_empty());
        let limit = self.config.peer_limit;
        let answers = peers.map(|url| async move {
            let answer = match timeout(limit, self.ask(url)).await {
                Ok(answer) => answer,
                Err(_) => Err(format!("no answer in {limit:?}")),
            };
            answer.map_err(|error| format!("{url}: {error}"))
        });
        let answers = join_all(answers).await;

        let mut checks = Checks::default();
        checks.add(self.postgresql());
        let mut workers = BTreeMap::from([("http_server".to_owned(), true)]);
        let mut silent = Vec::new();
        for answer in answers {
            match answer {
                Ok(peer) => {
                    peer.health
                        .checks
                        .into_iter()
                        .for_each(|check| checks.add(check));
                    for worker in peer.workers.list_all.workers {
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

    async fn ask(&self, url: &str) -> Result<Peer, String> {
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
        answer
            .data
            .ok_or_else(|| "an answer without data".to_owned())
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
