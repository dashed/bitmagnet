//! Standalone, non-deployed Rust `process_torrent_batch` queue worker.

use std::convert::Infallible;
use std::time::Duration;

use anyhow::{Context, Result};
use bitmagnet_program::{run, Ended, Program, Start, StopLimit, Work};
use bitmagnet_queue::worker::{work_until, Pace, QueueWork, Stopped, WorkerCounts};
use bitmagnet_queue::{Claim, Cleanup, DequeuedJob, JobVerdict, QueueStore, PROCESS_TORRENT_BATCH};
use clap::Parser;
use sqlx::postgres::PgPoolOptions;

#[derive(Debug, Parser)]
#[command(name = "bitmagnet-process-torrent-batch")]
struct Args {
    #[arg(long, env = "BITMAGNET_POSTGRES_DSN")]
    postgres_dsn: String,
    #[arg(long, env = "BITMAGNET_POSTGRES_MAX_CONNECTIONS", default_value_t = 2)]
    postgres_max_connections: u32,
    #[arg(
        long,
        env = "BITMAGNET_POSTGRES_ACQUIRE_TIMEOUT_SECONDS",
        default_value_t = 5
    )]
    postgres_acquire_timeout_seconds: u64,
    #[arg(long, default_value_t = 30)]
    check_interval_seconds: u64,
    #[arg(long, default_value_t = 600)]
    job_timeout_seconds: u64,
    /// How long an in-flight job may run after SIGTERM before it is abandoned
    /// (0 abandons it at once). A second SIGTERM abandons it too. The pod's
    /// `terminationGracePeriodSeconds` has to be at least 7 seconds longer.
    #[arg(long, default_value_t = 20)]
    shutdown_grace_seconds: u64,
    /// Also delete the finished jobs of all queues once they have been kept for
    /// long enough, as Go's queue server does. The role needs `EXECUTE` on
    /// `queue_delete_overdue_jobs()`.
    #[arg(long, env = "BITMAGNET_QUEUE_CLEANUP")]
    cleanup: bool,
}

/// The `process_torrent_batch` queue: every due job of it, one after the other.
struct Batch {
    store: QueueStore,
}

impl QueueWork for Batch {
    type FlushError = Infallible;

    fn claim(&self) -> Claim<'_> {
        Claim::Next(PROCESS_TORRENT_BATCH)
    }

    async fn handle(&self, job: DequeuedJob) -> JobVerdict {
        match self
            .store
            .handle_process_torrent_batch_payload(&job.payload)
            .await
        {
            Ok(report) => {
                tracing::info!(
                    job_id = %job.id,
                    selected = report.selected,
                    child_jobs = report.child_jobs,
                    already_active = report.already_active,
                    continued = report.continued,
                    max_info_hash = %report.max_info_hash.to_hex(),
                    done = report.done,
                    "Rust batch job planned and enqueued"
                );
                JobVerdict::Complete
            }
            Err(error) => {
                tracing::error!(job_id = %job.id, %error, "Rust batch job failed");
                JobVerdict::Fail(error.to_string())
            }
        }
    }
}

/// What the start does beside the wait for a connection.
const TO_START: Duration = Duration::from_secs(5);

fn main() -> Result<Ended> {
    bitmagnet_common::init_tracing();
    let args = Args::parse();
    validate_args(&args)?;
    let program = Program {
        name: "bitmagnet-process-torrent-batch",
        // Whoever asks how it is asks the metrics server.
        http: (),
        start_within: Duration::from_secs(args.postgres_acquire_timeout_seconds) + TO_START,
        stop: StopLimit::OfTheWork(Duration::from_secs(args.shutdown_grace_seconds)),
    };
    Ok(run(program, async |start| start_worker(&args, start).await))
}

async fn start_worker(args: &Args, start: &mut Start) -> Result<Work<()>> {
    let pool = PgPoolOptions::new()
        .max_connections(args.postgres_max_connections)
        .acquire_timeout(Duration::from_secs(args.postgres_acquire_timeout_seconds))
        .connect(&args.postgres_dsn)
        .await
        .context("connecting batch worker to PostgreSQL")?;
    let closes = pool.clone();
    start.close_at_the_end("the PostgreSQL pool", async move {
        // A COMMIT that never had an answer keeps its connection. That is no loss.
        let _ = tokio::time::timeout(Duration::from_secs(1), closes.close()).await;
    });
    let store = QueueStore::new(pool.clone());
    let metrics_store = store.clone();
    start.measure(move || {
        let store = metrics_store.clone();
        async move { Ok(store.status_metric_families().await?) }
    });
    let counts =
        WorkerCounts::register(bitmagnet_common::metrics::registry(), PROCESS_TORRENT_BATCH)
            .context("registering batch worker metrics")?;
    let cleanup = args
        .cleanup
        .then(|| Cleanup::register(bitmagnet_common::metrics::registry()))
        .transpose()
        .context("registering cleanup metrics")?;
    let pace = Pace {
        check_interval: Duration::from_secs(args.check_interval_seconds),
        check_jitter: Duration::ZERO,
        job_timeout: Duration::from_secs(args.job_timeout_seconds),
        stop_grace: Duration::from_secs(args.shutdown_grace_seconds),
        // The batch queue has nothing to flush.
        flush_every: None,
        flush_timeout: Duration::ZERO,
    };

    tracing::info!(
        queue = PROCESS_TORRENT_BATCH,
        postgres_max_connections = args.postgres_max_connections,
        postgres_acquire_timeout_seconds = args.postgres_acquire_timeout_seconds,
        check_interval_seconds = args.check_interval_seconds,
        job_timeout_seconds = args.job_timeout_seconds,
        shutdown_grace_seconds = args.shutdown_grace_seconds,
        cleanup = args.cleanup,
        "starting standalone Rust batch worker"
    );
    Ok(Work::new(
        (),
        |stop| async move {
            let asked = async {
                stop.asked().await;
                stop.time_is_up()
            };
            let batch = Batch { store };
            work_until(&pool, &batch, &pace, &counts, cleanup.as_ref(), asked).await
        },
        ended_well,
    ))
}

/// A job that was dropped is still in the queue, so that is no failure.
fn ended_well(stopped: Option<&Stopped<Infallible>>) -> Result<()> {
    let stopped = stopped.context("the loop did not end")?;
    if let Err(error) = &stopped.flushed {
        anyhow::bail!("the last flush failed: {error}");
    }
    Ok(())
}

fn validate_args(args: &Args) -> Result<()> {
    anyhow::ensure!(
        args.postgres_max_connections >= 2,
        "batch worker requires at least two PostgreSQL connections: one held by the parent queue transaction and one for selection and child insertion"
    );
    anyhow::ensure!(
        args.postgres_acquire_timeout_seconds > 0,
        "postgres-acquire-timeout-seconds must be positive"
    );
    anyhow::ensure!(
        args.check_interval_seconds > 0,
        "check-interval-seconds must be positive"
    );
    anyhow::ensure!(
        args.job_timeout_seconds > 0,
        "job-timeout-seconds must be positive"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{validate_args, Args};

    fn args() -> Args {
        Args {
            postgres_dsn: "postgres://example.invalid/bitmagnet".to_owned(),
            postgres_max_connections: 2,
            postgres_acquire_timeout_seconds: 5,
            check_interval_seconds: 30,
            job_timeout_seconds: 600,
            shutdown_grace_seconds: 20,
            cleanup: false,
        }
    }

    #[test]
    fn runtime_contract_requires_two_connections_and_positive_durations() {
        assert!(validate_args(&args()).is_ok());

        let mut invalid = args();
        invalid.postgres_max_connections = 1;
        assert!(validate_args(&invalid)
            .expect_err("one connection would deadlock the retained parent transaction")
            .to_string()
            .contains("at least two"));

        for mutate in [
            |args: &mut Args| args.postgres_acquire_timeout_seconds = 0,
            |args: &mut Args| args.check_interval_seconds = 0,
            |args: &mut Args| args.job_timeout_seconds = 0,
        ] {
            let mut invalid = args();
            mutate(&mut invalid);
            assert!(validate_args(&invalid).is_err());
        }
    }
}
