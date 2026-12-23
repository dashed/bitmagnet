//! Entry point for the L3 pathsearch sidecar.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use bitmagnet_common::metrics::maybe_spawn_metrics_server;
use bitmagnet_common::serve::{serve_router, shutdown_signal, Listen};
use bitmagnet_proto::v1::path_search_service_server::PathSearchServiceServer;
use bitmagnet_search::follow::{spawn_follow_loop, FollowConfig};
use bitmagnet_search::pathsearch::index::DEFAULT_WRITER_HEAP_BYTES;
use bitmagnet_search::pathsearch::{
    PathSearchServer, PrefixIndex, PrefixIndexConfig, PREFIX_INDEX_FILENAME,
};
use clap::Parser;
use tonic::transport::Server;
use tracing::info;

/// `bitmagnet-pathsearch` — the L3 path-bag candidate sidecar.
#[derive(Debug, Parser)]
#[command(
    name = "bitmagnet-pathsearch",
    about = "Tantivy-backed L3 pathsearch candidate sidecar"
)]
struct Args {
    /// Listen address. HOST:PORT starts TCP; any other value, optionally
    /// prefixed `unix:`, is treated as a Unix-domain-socket path.
    #[arg(
        long,
        env = "BITMAGNET_PATHSEARCH_ADDR",
        default_value = "127.0.0.1:50053"
    )]
    addr: String,

    /// Directory holding the pathsearch Tantivy index.
    #[arg(
        long,
        env = "BITMAGNET_PATHSEARCH_INDEX",
        default_value = "/var/lib/bitmagnet/pathsearch"
    )]
    index_path: PathBuf,

    /// Total writer heap in MiB.
    #[arg(long, default_value_t = DEFAULT_WRITER_HEAP_BYTES / 1024 / 1024)]
    writer_heap_mb: usize,

    /// Tantivy writer threads. Keep 1 for ngram follow/backfill unless re-tested.
    #[arg(long, default_value_t = 1)]
    writer_threads: usize,

    /// Enable the PG-tail follow loop.
    #[arg(long, env = "BITMAGNET_PATHSEARCH_FOLLOW", default_value_t = false)]
    follow: bool,

    /// PostgreSQL DSN for follow mode. When empty, BITMAGNET_POSTGRES_* env vars
    /// are used.
    #[arg(long, default_value = "")]
    postgres_dsn: String,

    /// Follow poll interval in seconds.
    #[arg(long, env = "BITMAGNET_PATHSEARCH_FOLLOW_SECS", default_value_t = 15)]
    follow_secs: u64,

    /// Commit-visibility lag for the follow window upper bound.
    #[arg(
        long,
        env = "BITMAGNET_PATHSEARCH_CARVE_LAG_SECS",
        default_value_t = 30
    )]
    carve_lag_secs: i64,

    /// Changed-torrent page size for follow mode.
    #[arg(long, default_value_t = 1000)]
    follow_batch_size: usize,

    /// How many rows that name changed torrents are read at a time. More of them only
    /// take more reads: this is no longer a limit on deletions.
    #[arg(long, default_value_t = 100_000)]
    deleted_limit: i64,

    /// Watermark file for follow mode.
    #[arg(
        long,
        env = "BITMAGNET_PATHSEARCH_WATERMARK_FILE",
        default_value = "/var/lib/bitmagnet/pathsearch/watermark"
    )]
    watermark_file: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    bitmagnet_common::init_tracing();
    let args = Args::parse();
    let heap = args.writer_heap_mb * 1024 * 1024;
    let suggest_path = args.index_path.join(PREFIX_INDEX_FILENAME);
    let prefix = PrefixIndex::open(&suggest_path, PrefixIndexConfig::default())
        .with_context(|| format!("opening prefix index at {}", suggest_path.display()))?
        .map(Arc::new);
    match &prefix {
        Some(index) => info!(
            entries = index.len(),
            path = %suggest_path.display(),
            "prefix index loaded"
        ),
        None => info!(
            path = %suggest_path.display(),
            "prefix index absent — Suggest disabled"
        ),
    }
    let server = PathSearchServer::open(&args.index_path, heap, args.writer_threads, prefix)
        .with_context(|| format!("opening pathsearch index at {}", args.index_path.display()))?;
    let _metrics_server = maybe_start_metrics().await?;

    // Prefix suggestions are intentionally rebuilt only by backfill. Typeahead
    // tolerates staleness; the backend can fall back to live path candidates.
    let _follow_task = if args.follow {
        let config = FollowConfig {
            postgres_dsn: args.postgres_dsn.clone(),
            interval_secs: args.follow_secs,
            carve_lag_secs: args.carve_lag_secs,
            batch_size: args.follow_batch_size,
            key_page_size: args.deleted_limit,
            watermark_file: args.watermark_file.clone(),
            ..FollowConfig::default()
        };
        Some(spawn_follow_loop(config, server.clone()).await?)
    } else {
        None
    };

    let service = PathSearchServiceServer::new(server);
    info!(
        index_path = %args.index_path.display(),
        follow = args.follow,
        "bitmagnet-pathsearch starting"
    );

    let listen = Listen::parse(&args.addr);
    let termination_context = match &listen {
        Listen::Tcp(_) => "gRPC server (TCP) terminated with an error",
        Listen::Unix(_) => "gRPC server (unix) terminated with an error",
    };
    let router = Server::builder().add_service(service);
    serve_router(router, listen, shutdown_signal())
        .await
        .context(termination_context)?;

    info!("bitmagnet-pathsearch stopped");
    Ok(())
}

async fn maybe_start_metrics(
) -> anyhow::Result<Option<(tokio::task::JoinHandle<()>, std::net::SocketAddr)>> {
    maybe_spawn_metrics_server()
        .await
        .context("starting Prometheus metrics listener")
}

#[cfg(test)]
mod tests {
    use super::maybe_start_metrics;
    use std::ffi::OsString;

    struct MetricsAddrRestore(Option<OsString>);

    impl MetricsAddrRestore {
        fn clear() -> Self {
            let original = std::env::var_os("BITMAGNET_METRICS_ADDR");
            std::env::remove_var("BITMAGNET_METRICS_ADDR");
            Self(original)
        }
    }

    impl Drop for MetricsAddrRestore {
        fn drop(&mut self) {
            match self.0.take() {
                Some(value) => std::env::set_var("BITMAGNET_METRICS_ADDR", value),
                None => std::env::remove_var("BITMAGNET_METRICS_ADDR"),
            }
        }
    }

    #[tokio::test]
    async fn metrics_listener_is_disabled_by_default() {
        let _restore = MetricsAddrRestore::clear();
        let server = maybe_start_metrics()
            .await
            .expect("an unset metrics address is valid");

        assert!(server.is_none(), "no metrics listener should be created");
    }
}
