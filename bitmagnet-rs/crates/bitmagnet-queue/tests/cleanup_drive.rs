//! A Rust worker with the cleanup in a process of its own, for the driver of
//! `docs/dev/rust-rewrite/spec/queue_cleanup.spock`
//! (`internal/queue/server/spock_cleanup_drive_integration_test.go`), which runs
//! Go's cleaner beside it. `docs/dev/rust-rewrite/spec/drive-queue-cleanup.sh`
//! starts both.
//!
//! It is the shared loop with the batch worker's queue, and gives every job back.
//! So if there is a job, the worker is never idle, and otherwise it always is.
//!
//! It runs from the start until `SIGTERM` or `SIGKILL`. The driver writes a
//! command per line on stdin:
//!
//! - `again` moves tokio's clock past the pause between two sweeps.
//! - `metrics` answers with what `/metrics` would, as one JSON string.

use std::convert::Infallible;
use std::time::Duration;

use anyhow::{bail, Context as _, Result};
use bitmagnet_queue::worker::{work, Pace, QueueWork, Refused, WorkerCounts};
use bitmagnet_queue::{Claim, Cleanup, DequeuedJob, JobVerdict, PROCESS_TORRENT_BATCH};
use prometheus::{Registry, TextEncoder};
use sqlx::postgres::PgPoolOptions;
use tokio::io::{AsyncBufReadExt as _, BufReader};
use tokio::signal::unix::{signal, SignalKind};

/// The database, with the name that the driver knows this side by.
const DATABASE_URL: &str = "SPOCK_DRIVE_CLEANUP_DATABASE_URL";

/// Longer than the ten minutes between two sweeps.
const PAUSE: Duration = Duration::from_secs(601);

/// Nothing but a sweep is to happen because the clock was moved.
const LONG: Duration = Duration::from_secs(7 * 24 * 60 * 60);

const PACE: Pace = Pace {
    check_interval: LONG,
    check_jitter: Duration::ZERO,
    job_timeout: LONG,
    // Half of it is how long a sweep may take, and the driver holds some.
    stop_grace: LONG,
    flush_every: None,
    flush_timeout: Duration::ZERO,
};

struct GivesBack;

impl QueueWork for GivesBack {
    type FlushError = Infallible;

    fn claim(&self) -> Claim<'_> {
        Claim::Next(PROCESS_TORRENT_BATCH)
    }

    async fn handle(&self, _job: DequeuedJob) -> JobVerdict {
        JobVerdict::Abstain("the driver wants it back".to_owned())
    }

    /// Which is not true, so the loop takes it again at once.
    fn refused(&self, _job: &DequeuedJob) -> Refused {
        Refused::Remembered
    }
}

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
        // The moved clock would close them, or run out.
        .idle_timeout(None)
        .max_lifetime(None)
        .acquire_timeout(LONG)
        .connect(url)
        .await
        .context("connect the worker")?;
    let registry = Registry::new();
    let counts = WorkerCounts::register(&registry, PROCESS_TORRENT_BATCH)?;
    let cleanup = Cleanup::register(&registry)?;
    let worker = work(&pool, &GivesBack, &PACE, &counts, Some(&cleanup), async {
        stop.recv().await;
    });
    tokio::select! {
        stopped = worker => stopped.flushed.context("the last flush"),
        answered = answer(&registry) => answered,
    }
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
