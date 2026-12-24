//! The Rust cleaner in a process of its own, for the driver of
//! `docs/dev/rust-rewrite/spec/queue_cleanup.spock`
//! (`internal/queue/server/spock_cleanup_drive_integration_test.go`), which runs
//! Go's cleaner beside it. `docs/dev/rust-rewrite/spec/drive-queue-cleanup.sh`
//! starts both.
//!
//! The cleaner runs from the start until `SIGTERM` or `SIGKILL`. The driver writes
//! a command per line on stdin:
//!
//! - `again` moves tokio's clock past the pause between two sweeps.
//! - `metrics` answers with what `/metrics` would, as one JSON string.

use std::time::Duration;

use anyhow::{bail, Context as _, Result};
use bitmagnet_queue::QueueStore;
use prometheus::{Registry, TextEncoder};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tokio::io::{AsyncBufReadExt as _, BufReader};
use tokio::signal::unix::{signal, SignalKind};

/// The database, with the name that the driver knows this side by.
const DATABASE_URL: &str = "SPOCK_DRIVE_CLEANUP_DATABASE_URL";

/// Longer than the ten minutes between two sweeps.
const PAUSE: Duration = Duration::from_secs(601);

fn main() -> Result<()> {
    // `cargo test` runs this too. Only the driver starts it with a database.
    let Ok(url) = std::env::var(DATABASE_URL) else {
        println!("{DATABASE_URL} not set: run by spock test");
        return Ok(());
    };
    // Tokio's clock can only be moved in this kind of runtime.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let ended = runtime.block_on(run(&url));
    // Otherwise it waits for the thread that reads stdin.
    runtime.shutdown_background();
    ended
}

async fn run(url: &str) -> Result<()> {
    let mut stop = signal(SignalKind::terminate())?;
    let pool = PgPoolOptions::new()
        .max_connections(2)
        // The moved clock would close them.
        .idle_timeout(None)
        .max_lifetime(None)
        .connect(url)
        .await
        .context("connect the cleaner")?;
    let registry = Registry::new();
    let cleaner = clean(&pool, &registry, async {
        stop.recv().await;
    });
    tokio::select! {
        ended = cleaner => ended,
        answered = answer(&registry) => answered,
    }
}

/// The real cleaner, until `stop`.
async fn clean(
    pool: &PgPool,
    _registry: &Registry,
    stop: impl std::future::Future<Output = ()>,
) -> Result<()> {
    QueueStore::new(pool.clone())
        .run_terminal_gc_until(stop)
        .await;
    Ok(())
}

async fn answer(registry: &Registry) -> Result<()> {
    let mut commands = BufReader::new(tokio::io::stdin()).lines();
    while let Some(command) = commands.next_line().await? {
        match command.as_str() {
            "again" => {
                tokio::time::pause();
                tokio::time::advance(PAUSE).await;
                tokio::time::resume();
            }
            "metrics" => {
                let text = TextEncoder::new().encode_to_string(&registry.gather())?;
                println!("{}", serde_json::to_string(&text)?);
            }
            other => bail!("unknown command {other:?}"),
        }
    }
    // The driver is gone.
    std::process::exit(1)
}
