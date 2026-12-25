//! Entry point for the bitmagnet Tantivy search sidecar.
//!
//! Serves the Tantivy-backed `bitmagnet.v1` `SearchService` plus the standard
//! `grpc.health.v1.Health` service over gRPC for operators and orchestrators.

use std::future::Future;
use std::path::PathBuf;

use anyhow::Context;
use bitmagnet_common::metrics::register_computed_gauge;
use bitmagnet_common::serve::Listen;
use bitmagnet_program::{run, Ended, Program, Start, StopLimit, Work};
use bitmagnet_search::follow::{
    resolve_watermark_file, FollowConfig, Follower, DEFAULT_CARVE_LAG_SECS,
    DEFAULT_FOLLOW_BATCH_SIZE, DEFAULT_FOLLOW_INTERVAL_SECS, DEFAULT_FOLLOW_MAX_WINDOW_SECS,
    DEFAULT_KEY_PAGE_SIZE,
};
use bitmagnet_search::pathsearch::watermark::current_epoch;
use bitmagnet_search::proto::search_service_server::SearchServiceServer;
use bitmagnet_search::{SearchServer, START_WITHIN, TIME_FOR_CLIENTS};
use clap::Parser;
use tracing::info;

/// `bitmagnet-search` — the Tantivy-backed search sidecar.
#[derive(Debug, Parser)]
#[command(
    name = "bitmagnet-search",
    about = "Tantivy-backed search sidecar for bitmagnet"
)]
struct Args {
    /// Listen address. `HOST:PORT` (e.g. `127.0.0.1:50051`) starts a TCP
    /// listener; any other value, optionally prefixed `unix:`, is treated as a
    /// Unix-domain-socket path.
    #[arg(long, env = "BITMAGNET_SEARCH_ADDR", default_value = "127.0.0.1:50051")]
    addr: String,

    /// Directory holding the Tantivy index.
    #[arg(
        long,
        env = "BITMAGNET_SEARCH_INDEX",
        default_value = "/var/lib/bitmagnet/search"
    )]
    index_path: PathBuf,

    /// Enable the in-process PostgreSQL-tail follow loop.
    #[arg(long, env = "BITMAGNET_SEARCH_FOLLOW", default_value_t = false)]
    follow: bool,

    /// PostgreSQL DSN for follow mode. When empty, BITMAGNET_POSTGRES_* env vars
    /// are used.
    #[arg(long, env = "BITMAGNET_POSTGRES_DSN", default_value = "")]
    postgres_dsn: String,

    /// Follow poll interval in seconds.
    #[arg(
        long,
        env = "BITMAGNET_SEARCH_FOLLOW_INTERVAL_SECS",
        default_value_t = DEFAULT_FOLLOW_INTERVAL_SECS
    )]
    follow_interval_secs: u64,

    /// Commit-visibility lag for the follow window upper bound.
    #[arg(
        long,
        env = "BITMAGNET_SEARCH_CARVE_LAG_SECS",
        default_value_t = DEFAULT_CARVE_LAG_SECS
    )]
    carve_lag_secs: i64,

    /// Maximum follow window width in seconds.
    #[arg(
        long,
        env = "BITMAGNET_SEARCH_FOLLOW_MAX_WINDOW_SECS",
        default_value_t = DEFAULT_FOLLOW_MAX_WINDOW_SECS
    )]
    follow_max_window_secs: i64,

    /// Changed-torrent page size for follow mode.
    #[arg(
        long,
        env = "BITMAGNET_SEARCH_FOLLOW_BATCH_SIZE",
        default_value_t = DEFAULT_FOLLOW_BATCH_SIZE
    )]
    follow_batch_size: usize,

    /// How many rows that name changed torrents are read at a time. More of them only
    /// take more reads: this is no longer a limit on deletions.
    #[arg(
        long,
        env = "BITMAGNET_SEARCH_DELETED_LIMIT",
        default_value_t = DEFAULT_KEY_PAGE_SIZE
    )]
    deleted_limit: i64,

    /// Watermark file for follow mode. Defaults to `<index-path>/watermark`.
    #[arg(long, env = "BITMAGNET_SEARCH_WATERMARK_FILE", value_name = "PATH")]
    watermark_file: Option<PathBuf>,
}

fn main() -> Ended {
    bitmagnet_common::init_tracing();
    let args = Args::parse();
    let program = Program {
        name: "bitmagnet-search",
        http: (),
        start_within: START_WITHIN,
        stop: StopLimit::OfTheWork(TIME_FOR_CLIENTS),
    };
    run(program, async |start| start_search(args, start).await)
}

async fn start_search(args: Args, start: &mut Start) -> anyhow::Result<Work<()>> {
    let index_path = args.index_path.clone();
    let server = start
        .blocking(move || {
            SearchServer::open(&index_path)
                .with_context(|| format!("opening search index at {}", index_path.display()))
        })
        .await?;
    register_search_metrics(&server);
    let follower = if args.follow {
        let config = FollowConfig {
            postgres_dsn: args.postgres_dsn,
            interval_secs: args.follow_interval_secs,
            carve_lag_secs: args.carve_lag_secs,
            max_window_secs: args.follow_max_window_secs,
            batch_size: args.follow_batch_size,
            key_page_size: args.deleted_limit,
            watermark_file: resolve_watermark_file(
                &args.index_path,
                args.watermark_file.as_deref(),
            ),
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
    server: SearchServer,
    follows: Option<impl Future<Output = ()> + Send + 'static>,
    listen: &Listen,
) -> anyhow::Result<Work<()>> {
    let work = Work::grpc(SearchServiceServer::new(server), listen).await?;
    Ok(work.beside("the follower", follows))
}

fn watermark_age_seconds(now_epoch: i64, watermark_epoch: i64) -> f64 {
    now_epoch.saturating_sub(watermark_epoch).max(0) as f64
}

fn register_search_metrics(server: &SearchServer) {
    let followed = server.clone();
    register_computed_gauge(
        "search_follow_watermark_age_seconds",
        "Seconds since the main-search follow watermark.",
        move || watermark_age_seconds(current_epoch(), followed.watermark_epoch()),
    );
    let written = server.clone();
    register_computed_gauge(
        "search_writable",
        "1 while the main-search index takes changes, 0 once only a restart helps.",
        move || f64::from(u8::from(written.is_writable())),
    );
}

#[cfg(test)]
#[path = "../../bitmagnet-program/tests/support/parts.rs"]
mod parts;

#[cfg(test)]
mod tests {
    use super::{parts, register_search_metrics, serve, watermark_age_seconds, Args};
    use bitmagnet_common::metrics::gather_text;
    use bitmagnet_search::follow::resolve_watermark_file;
    use bitmagnet_search::SearchServer;
    use clap::Parser;
    use std::path::{Path, PathBuf};

    #[test]
    fn computed_default_watermark_path_follows_index_path_and_explicit_flag_wins() {
        let index_path = Path::new("/tmp/custom-search-index");
        let explicit_args = Args::try_parse_from([
            "bitmagnet-search",
            "--index-path",
            "/tmp/custom-search-index",
            "--watermark-file",
            "/tmp/explicit-watermark",
        ])
        .expect("explicit watermark flag parses");

        assert_eq!(
            resolve_watermark_file(index_path, None),
            PathBuf::from("/tmp/custom-search-index/watermark")
        );
        assert_eq!(
            resolve_watermark_file(index_path, explicit_args.watermark_file.as_deref()),
            PathBuf::from("/tmp/explicit-watermark")
        );
    }

    #[test]
    fn watermark_age_is_saturating_and_never_negative() {
        assert_eq!(watermark_age_seconds(120, 100), 20.0);
        assert_eq!(watermark_age_seconds(100, 120), 0.0);
        assert_eq!(watermark_age_seconds(i64::MAX, i64::MIN), i64::MAX as f64);
    }

    #[test]
    fn watermark_metric_reads_the_shared_atomic() {
        const METRIC_NAME: &str = "search_follow_watermark_age_seconds";

        let server = SearchServer::in_ram().expect("in-memory search server");
        server.set_watermark_epoch(i64::MAX);
        register_search_metrics(&server);
        let first = metric_value(&gather_text(), METRIC_NAME);
        assert_eq!(first, 0.0, "a future watermark clamps the age to zero");

        server.set_watermark_epoch(0);
        let second = metric_value(&gather_text(), METRIC_NAME);
        assert!(second > 1_000_000_000.0, "the updated atomic is re-read");
        assert_eq!(metric_value(&gather_text(), "search_writable"), 1.0);
    }

    fn metric_value(text: &str, name: &str) -> f64 {
        let prefix = format!("{name} ");
        text.lines()
            .find_map(|line| line.strip_prefix(prefix.as_str()))
            .expect("metric sample is present")
            .parse()
            .expect("metric value is numeric")
    }

    #[test]
    fn the_end_of_the_follower_is_the_end_of_the_service() {
        parts::the_program_ends_with("the follower", |part, listen| async move {
            let server = SearchServer::in_ram().expect("an index in memory");
            serve(server, Some(part), &listen).await
        });
    }
}
