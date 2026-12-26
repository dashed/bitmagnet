//! The two programs, as they are released.

use std::net::SocketAddrV4;
use std::path::PathBuf;

use bitmagnet_db::NEWEST_MIGRATION;

use super::enclosed::Enclosed;
use super::support::{a_free_address, Running};

const GO: &str = "BITMAGNET_GO_PROGRAM";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Program {
    Go,
    Rust,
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
    ) -> Running {
        let start = match self {
            Self::Go => start_go,
            Self::Rust => start_rust,
        };
        start(database, first_node, port, scaling_factor)
    }
}

fn start_rust(database: &str, first_node: SocketAddrV4, port: u16, scaling_factor: u8) -> Running {
    Running::start(env!("CARGO_BIN_EXE_bitmagnet-dht-crawler"), |command| {
        command
            .env("BITMAGNET_POSTGRES_DSN", database)
            .env("DHT_CRAWLER_SCALING_FACTOR", scaling_factor.to_string())
            .env("BITMAGNET_METRICS_ADDR", a_free_address().to_string())
            .args(["--expected-goose-version", &NEWEST_MIGRATION.to_string()])
            .args(["--http-server-local-address", &a_free_address().to_string()])
            .args(["--dht-server-port", &port.to_string()])
            .args(["--dht-crawler-bootstrap-nodes", &first_node.to_string()]);
    })
}

fn start_go(database: &str, first_node: SocketAddrV4, port: u16, scaling_factor: u8) -> Running {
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
            .env("HTTP_SERVER_LOCAL_ADDRESS", a_free_address().to_string())
            .env("DHT_SERVER_PORT", port.to_string())
            .env("DHT_CRAWLER_BOOTSTRAP_NODES", first_node.to_string())
            .args(["worker", "run", "--keys", "dht_crawler"]);
    })
}
