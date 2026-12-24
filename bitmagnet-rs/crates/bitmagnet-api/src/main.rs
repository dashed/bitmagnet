//! The server of the JSON API.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Context as _, Result};
use bitmagnet_api::{Api, Server};
use bitmagnet_common::go::parse_go_duration;
use bitmagnet_db::DbConfig;
use bitmagnet_service::{PathsearchMetrics, Service, Settings};
use clap::{Parser, Subcommand};
use tracing::info;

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

    /// The longest that any request may take. It must be longer than `SEARCH_TIME_LIMIT`.
    #[arg(
        long,
        env = "BITMAGNET_API_TIME_LIMIT",
        default_value = "30s",
        value_parser = parse_go_duration
    )]
    time_limit: Duration,

    #[command(flatten)]
    search: Settings,
}

#[tokio::main]
async fn main() -> Result<()> {
    let Args { command, serve } = Args::parse();
    let api = Api::new();
    if let Some(Command::Describe) = command {
        println!("{:#}", api.description());
        return Ok(());
    }

    bitmagnet_common::init_tracing();
    let pool = bitmagnet_db::connect(&DbConfig::from_compatible_env()?).await?;
    let metrics = Arc::new(PathsearchMetrics::register());
    let _metrics_server = bitmagnet_common::metrics::maybe_spawn_metrics_server().await?;
    let searches = Service::start(pool, &serve.search, metrics)?;
    let search_limit = searches.time_limit();
    ensure!(
        serve.time_limit > search_limit,
        "BITMAGNET_API_TIME_LIMIT ({:?}) must be longer than SEARCH_TIME_LIMIT ({search_limit:?})",
        serve.time_limit,
    );
    let version =
        std::env::var("BITMAGNET_VERSION").unwrap_or_else(|_| env!("CARGO_PKG_VERSION").to_owned());
    let router = api.serve(Server {
        torrents: Arc::new(searches),
        version,
        time_limit: serve.time_limit,
    });

    let listener = tokio::net::TcpListener::bind(serve.listen_addr)
        .await
        .with_context(|| format!("listen on {}", serve.listen_addr))?;
    info!(address = %listener.local_addr()?, "bitmagnet-api starting");
    axum::serve(listener, router)
        .with_graceful_shutdown(bitmagnet_common::serve::shutdown_signal())
        .await?;
    info!("bitmagnet-api stopped");
    Ok(())
}
