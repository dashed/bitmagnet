//! The server of the JSON API.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Context as _, Result};
use bitmagnet_api::{Api, Server};
use bitmagnet_common::go::parse_go_duration;
use bitmagnet_db::{admit_pg, DbConfig};
use bitmagnet_program::{run, Ended, Program, Start, StopLimit, Work};
use bitmagnet_service::catalog::Catalog;
use bitmagnet_service::health::{Health, HealthConfig};
use bitmagnet_service::{PathsearchMetrics, Service, Settings};
use clap::{Parser, Subcommand};

/// `bitmagnet-api` — the JSON API of the web app.
#[derive(Debug, Parser)]
#[command(name = "bitmagnet-api", about = "The JSON API of the web app")]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,

    #[command(flatten)]
    serve: Serve,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Print the OpenAPI description, and do nothing else.
    Describe,
}

#[derive(Debug, clap::Args)]
struct Serve {
    /// Where to listen.
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:3338")]
    listen_addr: SocketAddr,

    /// The longest that any request may take. It must be longer than `SEARCH_TIME_LIMIT`. A stop
    /// takes up to six seconds more, and a pod's grace period another two.
    #[arg(
        long,
        env = "BITMAGNET_API_TIME_LIMIT",
        default_value = "22s",
        value_parser = parse_go_duration
    )]
    time_limit: Duration,

    /// Other servers to ask how they are, by the address of their GraphQL, with commas between them.
    #[arg(long, env = "HEALTH_PEER_GRAPHQL_URLS", value_delimiter = ',')]
    health_peers: Vec<String>,

    /// How long each of them has to answer. All are asked at once.
    #[arg(
        long,
        env = "HEALTH_PEER_TIMEOUT",
        default_value = "1500ms",
        value_parser = parse_go_duration
    )]
    health_peer_limit: Duration,

    /// The version of the schema that the database must have, as the number of its newest migration.
    /// A server needs it to start.
    #[arg(long, env = "BITMAGNET_API_EXPECTED_GOOSE_VERSION")]
    expected_goose_version: Option<i64>,

    #[command(flatten)]
    search: Settings,
}

/// PostgreSQL has to answer in this time.
const START_WITHIN: Duration = Duration::from_secs(30);

fn main() -> Result<Ended> {
    let Args { command, serve } = Args::parse();
    let api = Api::new();
    if let Some(Command::Describe) = command {
        println!("{:#}", api.description());
        // This is no run of the server, so there is no end that the frame could make.
        std::process::exit(0);
    }

    bitmagnet_common::init_tracing();
    let program = Program {
        name: "bitmagnet-api",
        http: serve.listen_addr,
        start_within: START_WITHIN,
        stop: StopLimit::for_requests_within(serve.time_limit),
    };
    Ok(run(program, async |start| answer(api, serve, start).await))
}

/// Connects to PostgreSQL, and answers the web app from it.
async fn answer(api: Api, serve: Serve, start: &mut Start) -> Result<Work> {
    let expected = serve.expected_goose_version.context(
        "set BITMAGNET_API_EXPECTED_GOOSE_VERSION to the version of the schema that the database has",
    )?;
    let database = DbConfig::from_compatible_env()?;
    let pool = bitmagnet_db::connect(&database)
        .await
        .context("could not connect to PostgreSQL")?;
    let closes = pool.clone();
    start.close_at_the_end("the PostgreSQL pool", async move { closes.close().await });
    let schema = admit_pg(&pool, expected).await?;
    tracing::info!(
        version = schema.version,
        "the database has the expected schema"
    );
    let metrics = Arc::new(PathsearchMetrics::register());
    let searches = Service::start(pool.clone(), &serve.search, metrics)?;
    let search_limit = searches.time_limit();
    ensure!(
        serve.time_limit > search_limit,
        "BITMAGNET_API_TIME_LIMIT ({:?}) must be longer than SEARCH_TIME_LIMIT ({search_limit:?})",
        serve.time_limit,
    );
    let version =
        std::env::var("BITMAGNET_VERSION").unwrap_or_else(|_| env!("CARGO_PKG_VERSION").to_owned());
    let health = Health::start(
        pool.clone(),
        HealthConfig {
            peers: serve.health_peers,
            peer_limit: serve.health_peer_limit,
            ..HealthConfig::default()
        },
    );
    let router = api.serve(Server {
        torrents: Arc::new(searches),
        catalog: Catalog::new(pool, search_limit),
        health,
        version,
        time_limit: serve.time_limit,
    });
    Ok(Work::http_only(router, serve.time_limit))
}
