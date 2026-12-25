//! Entry point for the L3 pathsearch sidecar.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use bitmagnet_common::serve::Listen;
use bitmagnet_program::{run, Ended, Program, Start, StopLimit, Work};
use bitmagnet_proto::v1::path_search_service_server::PathSearchServiceServer;
use bitmagnet_search::follow::{FollowConfig, Follower};
use bitmagnet_search::pathsearch::index::DEFAULT_WRITER_HEAP_BYTES;
use bitmagnet_search::pathsearch::{
    PathSearchServer, PrefixIndex, PrefixIndexConfig, PREFIX_INDEX_FILENAME,
};
use bitmagnet_search::{START_WITHIN, TIME_FOR_CLIENTS};
use clap::Parser;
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

fn main() -> Ended {
    bitmagnet_common::init_tracing();
    let args = Args::parse();
    let program = Program {
        name: "bitmagnet-pathsearch",
        http: (),
        start_within: START_WITHIN,
        stop: StopLimit::OfTheWork(TIME_FOR_CLIENTS),
    };
    run(program, async |start| start_pathsearch(args, start).await)
}

async fn start_pathsearch(args: Args, start: &mut Start) -> anyhow::Result<Work<()>> {
    let index_path = args.index_path.clone();
    let heap = args.writer_heap_mb * 1024 * 1024;
    let server = start
        .blocking(move || open(&index_path, heap, args.writer_threads))
        .await?;
    // Prefix suggestions are intentionally rebuilt only by backfill. Typeahead
    // tolerates staleness; the backend can fall back to live path candidates.
    let follower = if args.follow {
        let config = FollowConfig {
            postgres_dsn: args.postgres_dsn,
            interval_secs: args.follow_secs,
            carve_lag_secs: args.carve_lag_secs,
            batch_size: args.follow_batch_size,
            key_page_size: args.deleted_limit,
            watermark_file: args.watermark_file,
            ..FollowConfig::default()
        };
        Some(Follower::connect(config, server.clone()).await?)
    } else {
        None
    };
    info!(index_path = %args.index_path.display(), follow = args.follow, "the index is open");

    let follows = follower.map(Follower::run);
    serve(server, follows, &Listen::parse(&args.addr)).await
}

/// An index that nobody follows any more looks healthy from outside, so the follower's end is the end
/// of the service.
async fn serve(
    server: PathSearchServer,
    follows: Option<impl Future<Output = ()> + Send + 'static>,
    listen: &Listen,
) -> anyhow::Result<Work<()>> {
    let work = Work::grpc(PathSearchServiceServer::new(server), listen).await?;
    Ok(work.beside("the follower", follows))
}

fn open(index_path: &Path, heap: usize, threads: usize) -> anyhow::Result<PathSearchServer> {
    let suggest_path = index_path.join(PREFIX_INDEX_FILENAME);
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
    PathSearchServer::open(index_path, heap, threads, prefix)
        .with_context(|| format!("opening pathsearch index at {}", index_path.display()))
}

#[cfg(test)]
#[path = "../../../bitmagnet-program/tests/support/parts.rs"]
mod parts;

#[cfg(test)]
mod tests {
    use super::{parts, serve, PathSearchServer};

    #[test]
    fn the_end_of_the_follower_is_the_end_of_the_service() {
        parts::the_program_ends_with("the follower", |part, listen| async move {
            let server = PathSearchServer::in_ram().expect("an index in memory");
            serve(server, Some(part), &listen).await
        });
    }
}
