//! The two programs, as they are released.

use std::net::{SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::time::Duration;

use bitmagnet_db::NEWEST_MIGRATION;
use tokio::runtime::Runtime;

use super::database::Database;
use super::enclosed::Enclosed;
use super::support::{a_free_address, get, Running};

const GO: &str = "BITMAGNET_GO_PROGRAM";
const PERSISTED: &str = "bitmagnet_dht_crawler_torrents_persisted";
const UNKNOWN: &str = "bitmagnet_dht_crawler_torrent_writer_outcomes_unknown";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Program {
    Go,
    Rust,
}

pub(crate) enum Setting {
    Connections(u8),
    RefreshCounts,
}

impl Setting {
    fn apply(self, command: &mut std::process::Command, program: Program) {
        match self {
            Self::Connections(n) => {
                assert_eq!(program, Program::Rust, "Go has its own way to say that");
                command.env("BITMAGNET_POSTGRES_MAX_CONNECTIONS", n.to_string());
            }
            Self::RefreshCounts => {
                command.env("DHT_CRAWLER_RESCRAPE_THRESHOLD", "0");
            }
        }
    }
}

pub(crate) struct Crawler {
    pub(crate) running: Running,
    program: Program,
    metrics: SocketAddr,
    /// Only ours has this one.
    status: SocketAddr,
}

impl Crawler {
    fn torrents(&self) -> &'static str {
        match self.program {
            Program::Go => r#"bitmagnet_dht_crawler_persisted_total{entity="Torrent"}"#,
            Program::Rust => PERSISTED,
        }
    }

    /// How many torrents it has saved, by its own words. Nothing before it can be asked.
    pub(crate) fn says_it_saved(&self) -> Option<u64> {
        self.metric(self.torrents())
    }

    /// How many batches may be saved or not, because no reply came to their commit. Only ours counts
    /// them.
    pub(crate) fn says_it_does_not_know(&self) -> Option<u64> {
        assert_eq!(self.program, Program::Rust);
        self.metric(UNKNOWN)
    }

    /// How many connections it has closed because they gave no answer when they were given back.
    pub(crate) fn says_it_closed(&self) -> Option<u64> {
        assert_eq!(self.program, Program::Rust);
        self.metric("bitmagnet_postgres_silent_connections_total")
    }

    fn metrics(&self) -> Option<String> {
        let (status, metrics) = get(self.metrics, "/metrics")?;
        assert_eq!(status, 200, "{metrics}");
        Some(metrics)
    }

    fn count(metrics: &str, name: &str) -> Option<u64> {
        let mut values = metrics
            .lines()
            .filter_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
        let count = values.next()?;
        assert!(values.next().is_none(), "repeated {name}");
        Some(count.parse().expect(count))
    }

    fn metric(&self, name: &str) -> Option<u64> {
        // Go names it only once there is one.
        Some(Self::count(&self.metrics()?, name).unwrap_or(0))
    }

    /// The two writer gauges and the count and sum of successful lookups from one scrape.
    pub(super) fn saves_and_peers(&self) -> ([u64; 2], [Option<u64>; 2]) {
        assert_eq!(self.program, Program::Rust);
        let metrics = self.metrics().expect("the crawler's metrics");
        let writes = [PERSISTED, UNKNOWN].map(|name| Self::count(&metrics, name).expect(name));
        (writes, Self::found(&metrics))
    }

    fn found(metrics: &str) -> [Option<u64>; 2] {
        [
            r#"bitmagnet_dht_crawler_peers_asked_count{result="found"}"#,
            r#"bitmagnet_dht_crawler_peers_asked_sum{result="found"}"#,
        ]
        .map(|name| Self::count(metrics, name))
    }

    /// On the second visit only the sources change. Go creates the torrent label
    /// on the first save, Rust reports zero and neither has asked a peer.
    pub(super) fn check_visit(&self, first: bool, zero: bool) {
        let metrics = self.metrics().expect("the crawler's metrics");
        let (source, expected) = match self.program {
            Program::Go => (
                r#"bitmagnet_dht_crawler_persisted_total{entity="TorrentsTorrentSource"}"#,
                first.then_some(1),
            ),
            Program::Rust => (
                "bitmagnet_dht_crawler_sources_persisted",
                Some(u64::from(first)),
            ),
        };
        let sources = Self::count(&metrics, source).expect("source saves");
        let torrents = Self::count(&metrics, self.torrents());
        let found = Self::found(&metrics);
        assert_eq!(sources, 1 + u64::from(!first && zero), "source saves");
        assert_eq!(torrents, expected, "torrent saves");
        assert_eq!(found, [first.then_some(1); 2], "found");
        let checks = [
            "bitmagnet_meta_info_requester_info_hash_matched_total",
            "bitmagnet_meta_info_requester_info_hash_mismatched_total",
        ]
        .map(|name| Self::count(&metrics, name));
        assert_eq!(
            checks,
            [Some(u64::from(first)), Some(0)],
            "info hash checks"
        );
        let decisions = [
            "bitmagnet_dht_crawler_metadata_policy_accepted_total",
            "bitmagnet_dht_crawler_metadata_policy_unwanted_total",
        ]
        .map(|name| Self::count(&metrics, name));
        assert_eq!(
            decisions,
            [Some(u64::from(first)), Some(0)],
            "local metadata decisions"
        );
        let series = metrics
            .lines()
            .filter(|line| line.starts_with("bitmagnet_dht_crawler_metadata_policy_"))
            .count();
        assert_eq!(series, 2, "metadata policy series");
        let results = metrics
            .lines()
            .filter(|line| line.starts_with("bitmagnet_dht_crawler_peers_asked_count{"))
            .count();
        assert_eq!(results, usize::from(first), "lookup outcomes");
        println!(
            "{:?} zero={zero} first={first} torrents={torrents:?} sources={sources} found={found:?} results={results}",
            self.program
        );
    }

    pub(super) fn status(&self) -> serde_json::Value {
        assert_eq!(self.program, Program::Rust, "Go doesn't say that");
        // It answers 503 as long as the database is away.
        let (_, status) = get(self.status, "/status").expect("the crawler's status");
        serde_json::from_str(&status).expect(&status)
    }

    /// How long it has had torrents to save, and the database gave no answer, by its own account. That is
    /// since its first try failed, whether it asked what may be saved, or saved.
    pub(crate) fn cannot_save_for(&self) -> Duration {
        let status = self.status();
        let seconds = &status["writes"]["torrents_not_saved_for_seconds"];
        if seconds.is_null() {
            return Duration::ZERO;
        }
        Duration::from_secs_f64(seconds.as_f64().expect("seconds"))
    }
}

impl Program {
    pub(crate) const BOTH: [Self; 2] = [Self::Go, Self::Rust];

    pub(crate) fn database<'a>(self, runtime: &'a Runtime, purpose: &str) -> Database<'a> {
        let mut database = Database::copy(runtime, purpose);
        if self == Self::Rust {
            database.add_crawler_role();
        }
        database
    }

    /// Without a node to begin with, both would ask those of the real network. So here it is no
    /// option.
    pub(crate) fn start(
        self,
        _: &Enclosed,
        database: (&Database<'_>, SocketAddr),
        first_node: SocketAddrV4,
        port: u16,
        scaling_factor: u8,
        setting: Option<Setting>,
    ) -> Crawler {
        let [metrics, status] = [a_free_address(), a_free_address()];
        let start = match self {
            Self::Go => start_go,
            Self::Rust => start_rust,
        };
        Crawler {
            running: start(
                database,
                first_node,
                port,
                scaling_factor,
                metrics,
                status,
                setting,
            ),
            program: self,
            metrics,
            status,
        }
    }
}

fn start_rust(
    (database, proxy): (&Database<'_>, SocketAddr),
    first_node: SocketAddrV4,
    port: u16,
    scaling_factor: u8,
    metrics: SocketAddr,
    status: SocketAddr,
    setting: Option<Setting>,
) -> Running {
    const DSN: &str = "BITMAGNET_POSTGRES_DSN";
    Running::start(env!("CARGO_BIN_EXE_bitmagnet-dht-crawler"), |command| {
        if let Some(setting) = setting {
            setting.apply(command, Program::Rust);
        }
        command
            .env(DSN, database.rust_address(proxy))
            .env("DHT_CRAWLER_SCALING_FACTOR", scaling_factor.to_string())
            .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
            .args(["--expected-goose-version", &NEWEST_MIGRATION.to_string()])
            .args(["--http-server-local-address", &status.to_string()])
            .args(["--dht-server-port", &port.to_string()])
            .args(["--dht-crawler-bootstrap-nodes", &first_node.to_string()]);
        let address = command
            .get_envs()
            .find(|(name, _)| *name == DSN)
            .and_then(|(_, value)| value?.to_str())
            .expect("database URL for the Rust crawler");
        database.check_rust_address(address);
    })
}

fn start_go(
    (database, proxy): (&Database<'_>, SocketAddr),
    first_node: SocketAddrV4,
    port: u16,
    scaling_factor: u8,
    metrics: SocketAddr,
    _: SocketAddr,
    setting: Option<Setting>,
) -> Running {
    let program = std::env::var(GO).unwrap_or_else(|_| panic!("{GO} must name Go's program"));
    // It reads settings from the directory in which it starts, and from the user's.
    let empty = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("go-{port}"));
    let _ = std::fs::remove_dir_all(&empty);
    std::fs::create_dir_all(&empty).unwrap();
    Running::start(&program, |command| {
        if let Some(setting) = setting {
            setting.apply(command, Program::Go);
        }
        command
            .current_dir(&empty)
            .env("HOME", &empty)
            .env("POSTGRES_DSN", database.owner_address(proxy))
            .env("DHT_CRAWLER_SCALING_FACTOR", scaling_factor.to_string())
            .env("TMDB_ENABLED", "false")
            .env("HTTP_SERVER_LOCAL_ADDRESS", metrics.to_string())
            .env("DHT_SERVER_PORT", port.to_string())
            .env("DHT_CRAWLER_BOOTSTRAP_NODES", first_node.to_string())
            // The second one shows the metrics.
            .args([
                "worker",
                "run",
                "--keys",
                "dht_crawler",
                "--keys",
                "http_server",
            ]);
    })
}
