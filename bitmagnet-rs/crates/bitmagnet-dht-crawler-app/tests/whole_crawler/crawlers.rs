//! The two programs, as they are released.

use std::net::{SocketAddr, SocketAddrV4};
use std::path::PathBuf;

use bitmagnet_db::NEWEST_MIGRATION;

use super::enclosed::Enclosed;
use super::support::{a_free_address, get, Running};

const GO: &str = "BITMAGNET_GO_PROGRAM";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Program {
    Go,
    Rust,
}

pub(crate) struct Crawler {
    pub(crate) running: Running,
    program: Program,
    metrics: SocketAddr,
}

impl Crawler {
    /// How many torrents it has saved, by its own words. Nothing before it can be asked.
    pub(crate) fn says_it_saved(&self) -> Option<u64> {
        self.metric(match self.program {
            Program::Go => r#"bitmagnet_dht_crawler_persisted_total{entity="Torrent"}"#,
            Program::Rust => "bitmagnet_dht_crawler_torrents_persisted",
        })
    }

    /// How many batches may be saved or not, because no reply came to their commit. Only ours counts
    /// them.
    pub(crate) fn says_it_does_not_know(&self) -> Option<u64> {
        assert_eq!(self.program, Program::Rust);
        self.metric("bitmagnet_dht_crawler_torrent_writer_outcomes_unknown")
    }

    fn metric(&self, name: &str) -> Option<u64> {
        let (status, metrics) = get(self.metrics, "/metrics")?;
        assert_eq!(status, 200, "{metrics}");
        let count = (metrics.lines()).find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
        // Go names it only once there is one.
        Some(count.map_or(0, |count| count.parse().expect(count)))
    }
}

impl Program {
    pub(crate) const BOTH: [Self; 2] = [Self::Go, Self::Rust];

    /// Without a node to begin with, both would ask those of the real network. So here it is no
    /// option.
    pub(crate) fn start(
        self,
        _: &Enclosed,
        database: &str,
        first_node: SocketAddrV4,
        port: u16,
        scaling_factor: u8,
    ) -> Crawler {
        let metrics = a_free_address();
        let start = match self {
            Self::Go => start_go,
            Self::Rust => start_rust,
        };
        Crawler {
            running: start(database, first_node, port, scaling_factor, metrics),
            program: self,
            metrics,
        }
    }
}

fn start_rust(
    database: &str,
    first_node: SocketAddrV4,
    port: u16,
    scaling_factor: u8,
    metrics: SocketAddr,
) -> Running {
    Running::start(env!("CARGO_BIN_EXE_bitmagnet-dht-crawler"), |command| {
        command
            .env("BITMAGNET_POSTGRES_DSN", database)
            .env("DHT_CRAWLER_SCALING_FACTOR", scaling_factor.to_string())
            .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
            .args(["--expected-goose-version", &NEWEST_MIGRATION.to_string()])
            .args(["--http-server-local-address", &a_free_address().to_string()])
            .args(["--dht-server-port", &port.to_string()])
            .args(["--dht-crawler-bootstrap-nodes", &first_node.to_string()]);
    })
}

fn start_go(
    database: &str,
    first_node: SocketAddrV4,
    port: u16,
    scaling_factor: u8,
    metrics: SocketAddr,
) -> Running {
    let program = std::env::var(GO).unwrap_or_else(|_| panic!("{GO} must name Go's program"));
    // It reads settings from the directory in which it starts, and from the user's.
    let empty = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("go-{port}"));
    let _ = std::fs::remove_dir_all(&empty);
    std::fs::create_dir_all(&empty).unwrap();
    Running::start(&program, |command| {
        command
            .current_dir(&empty)
            .env("HOME", &empty)
            .env("POSTGRES_DSN", database)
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
