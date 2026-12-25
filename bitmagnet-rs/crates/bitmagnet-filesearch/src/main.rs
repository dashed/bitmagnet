//! Entry point for the bitmagnet file-search sidecar.
//!
//! Serves the `bitmagnet.v1` `FileSearchService` over gRPC from the current
//! immutable Parquet generation. The real (DuckDB) engine is compiled only with
//! the `duckdb-engine` feature (the production image); without it the binary
//! still builds and starts but refuses to serve (so CI / the default build stay
//! fast and offline).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use bitmagnet_filesearch::generation::GenerationManager;
use bitmagnet_filesearch::service::ServiceConfig;
use bitmagnet_parquet::generation::Layout;
use bitmagnet_program::{run, Ended, Program, Start, StopLimit, Work};
use clap::Parser;

#[derive(Debug, Parser)]
#[command(
    name = "bitmagnet-filesearch",
    about = "DuckDB-on-Parquet file-search sidecar"
)]
struct Args {
    /// gRPC listen address (`HOST:PORT`), or a `unix:` socket path.
    #[arg(
        long,
        env = "BITMAGNET_FILESEARCH_ADDR",
        default_value = "127.0.0.1:50052"
    )]
    addr: String,

    /// Generation root (the `{base,seg,delta}/…` tree written by bitmagnet-parquet).
    #[arg(
        long,
        env = "BITMAGNET_PARQUET_ROOT",
        default_value = "/var/lib/bitmagnet/parquet"
    )]
    root: PathBuf,

    /// Max concurrent in-flight engine queries (CB knee).
    #[arg(long, env = "BITMAGNET_FILESEARCH_CONCURRENCY", default_value_t = 6)]
    concurrency: usize,

    /// Per-query deadline in milliseconds.
    #[arg(
        long,
        env = "BITMAGNET_FILESEARCH_DEADLINE_MS",
        default_value_t = 10_000
    )]
    deadline_ms: u64,

    /// DuckDB per-query threads (production engine only).
    #[arg(long, env = "BITMAGNET_FILESEARCH_THREADS", default_value_t = 4)]
    threads: u32,

    /// DuckDB memory limit (production engine only).
    #[arg(long, env = "BITMAGNET_FILESEARCH_MEMORY", default_value = "4GB")]
    memory: String,

    /// Periodic generation re-resolve interval in seconds (0 = disabled).
    /// The refresh CronJob publishes new generations by atomic symlink swap;
    /// without a self-reload the sidecar would keep serving its open
    /// generation until a Reload RPC or restart. Each time it reads the names
    /// and the end of each file that they lead to.
    #[arg(long, env = "BITMAGNET_FILESEARCH_RELOAD_SECS", default_value_t = 30)]
    reload_secs: u64,
}

/// Delta swaps become visible within this interval, without any RPC. Never ends.
async fn reload_periodically(gens: Arc<GenerationManager>, every: Duration) {
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        match gens.reload() {
            Ok((gen, true)) => tracing::info!(
                base = %gen.base_version,
                manifest_version = gen.manifest_version,
                segment_count = gen.segment_count,
                delta = %gen.delta_version,
                "generation reloaded"
            ),
            Ok((_, false)) => {}
            Err(e) => tracing::warn!(error = %e, "generation reload failed; keeping current"),
        }
    }
}

/// Opening a generation and the engine takes as long as the disk does. So this is only for a start
/// that hangs.
const START_WITHIN: Duration = Duration::from_secs(300);

/// Beside a query, for its answer to be put together and sent.
const BESIDE_A_QUERY: Duration = Duration::from_secs(2);

fn main() -> Ended {
    bitmagnet_common::init_tracing();
    let args = Args::parse();
    let deadline = Duration::from_millis(args.deadline_ms);
    let program = Program {
        name: "bitmagnet-filesearch",
        http: (),
        start_within: START_WITHIN,
        stop: StopLimit::OfTheWork(deadline.saturating_add(BESIDE_A_QUERY)),
    };
    let config = ServiceConfig {
        max_concurrency: args.concurrency,
        query_deadline: deadline,
    };
    run(program, async |start| {
        start_filesearch(args, config, start).await
    })
}

async fn start_filesearch(
    args: Args,
    config: ServiceConfig,
    start: &mut Start,
) -> anyhow::Result<Work<()>> {
    let root = args.root.clone();
    let gens = start
        .blocking(move || {
            GenerationManager::open(Layout::new(&root))
                .with_context(|| format!("opening generation at {}", root.display()))
        })
        .await?;
    let gens = Arc::new(gens);
    let reload_every = Duration::from_secs(args.reload_secs);
    let work = serve(args, Arc::clone(&gens), config, start).await?;
    if reload_every.is_zero() {
        return Ok(work);
    }
    Ok(work.beside("the reload loop", reload_periodically(gens, reload_every)))
}

#[cfg(feature = "duckdb-engine")]
async fn serve(
    args: Args,
    gens: Arc<GenerationManager>,
    config: ServiceConfig,
    start: &mut Start,
) -> anyhow::Result<Work<()>> {
    use bitmagnet_common::serve::Listen;
    use bitmagnet_filesearch::engine::duck::{DuckConfig, DuckEngine};
    use bitmagnet_filesearch::service::FileSearchServer;
    use bitmagnet_proto::v1::file_search_service_server::FileSearchServiceServer;

    let engine = start
        .blocking(move || {
            Ok(DuckEngine::open(DuckConfig {
                threads: args.threads,
                memory_limit: args.memory,
                pool_size: args.concurrency.max(1) + 1,
                ..DuckConfig::default() // temp_dir: BITMAGNET_FILESEARCH_TMPDIR or $TMPDIR spill dir
            })?)
        })
        .await?;
    let service =
        FileSearchServiceServer::new(FileSearchServer::new(gens, Arc::new(engine), config));
    Work::grpc(service, &Listen::parse(&args.addr)).await
}

/// Default build: no engine compiled — refuse to serve with a clear message.
#[cfg(not(feature = "duckdb-engine"))]
async fn serve(
    _args: Args,
    _gens: Arc<GenerationManager>,
    _config: ServiceConfig,
    _start: &mut Start,
) -> anyhow::Result<Work<()>> {
    anyhow::bail!(
        "bitmagnet-filesearch was built WITHOUT the `duckdb-engine` feature — the production \
         image must build with `--features duckdb-engine` (needs a C++ toolchain for libduckdb). \
         See docs/dev/dv2-l2-build-notes.md."
    )
}
