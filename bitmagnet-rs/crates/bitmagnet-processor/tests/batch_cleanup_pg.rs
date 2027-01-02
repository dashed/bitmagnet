//! The real batch worker cleans up finished jobs if its setting is on, and only
//! then.
//!
//! What the cleanup does is tested where it is (`bitmagnet-queue`). Truncates
//! `queue_jobs` in the disposable, migrated database that
//! `BITMAGNET_PROCESSOR_TEST_DATABASE_URL` names.

#[path = "../../bitmagnet-common/tests/support/address.rs"]
mod address;
#[path = "drive/roles.rs"]
mod roles;

use std::panic::{resume_unwind, AssertUnwindSafe};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use address::a_free_address;
use futures::FutureExt as _;
use roles::Roles;
use sqlx::{Connection as _, PgConnection, PgPool};

const LAST_SUCCESS: &str = "bitmagnet_queue_cleanup_last_success_timestamp_seconds";

/// Killed if the test fails.
struct Worker(Child);

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn ids(pool: &PgPool, sql: &'static str) -> Vec<String> {
    sqlx::query_scalar(sql).fetch_all(pool).await.expect(sql)
}

#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at a disposable, migrated PostgreSQL"]
async fn the_batch_worker_cleans_up_if_it_is_told_to() {
    let url = std::env::var("BITMAGNET_PROCESSOR_TEST_DATABASE_URL").expect("a database");
    let pool = PgPool::connect(&url).await.expect("connect");
    let mut admin = PgConnection::connect(&url)
        .await
        .expect("connect admin for batch roles");
    let (roles, worker_url) = Roles::make(&url, "process_torrent_batch.sql")
        .await
        .expect("make process_torrent_batch roles");

    let run = async {
        for (setting, left) in [
            (None, ["finished", "overdue"].as_slice()),
            (Some("false"), &["finished", "overdue"]),
            (Some("true"), &["finished"]),
        ] {
            sqlx::raw_sql(
                "TRUNCATE queue_jobs, queue_job_starts; \
                 INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, max_retries, \
                   run_after, ran_at, archival_duration, created_at) \
                 SELECT id, id, queue, status::queue_job_status, '{}', 0, \
                   now(), now() - ago, '7 days', now() \
                 FROM (VALUES \
                   ('overdue', 'process_torrent', 'processed', interval '8 days'), \
                   ('finished', 'process_torrent', 'processed', '6 days'), \
                   ('polled', 'process_torrent_batch', 'pending', NULL) \
                 ) AS job (id, queue, status, ago)",
            )
            .execute(&pool)
            .await
            .expect("fill the queue");
            let address = a_free_address();
            let mut command = Command::new(env!("CARGO_BIN_EXE_bitmagnet-process-torrent-batch"));
            command
                .args(["--postgres-dsn", &worker_url])
                .env("BITMAGNET_METRICS_ADDR", address.to_string())
                .env_remove("BITMAGNET_QUEUE_CLEANUP")
                .stdin(Stdio::null());
            if let Some(setting) = setting {
                command.env("BITMAGNET_QUEUE_CLEANUP", setting);
            }
            let mut worker = Worker(command.spawn().expect("start the batch worker"));

            // The first sweep comes before the first poll, and so before this job, whose
            // payload is no request, has failed.
            let polled = "SELECT id FROM queue_jobs WHERE id = 'polled' AND ran_at IS NOT NULL";
            tokio::time::timeout(Duration::from_secs(30), async {
                while ids(&pool, polled).await.is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the worker polls");
            let finished = "SELECT id FROM queue_jobs WHERE queue = 'process_torrent' ORDER BY id";
            assert_eq!(ids(&pool, finished).await, left, "{setting:?}");

            let metrics = reqwest::get(format!("http://{address}/metrics"));
            let metrics = metrics.await.expect("/metrics").text().await.expect("text");
            assert!(metrics.contains("bitmagnet_queue_worker_database_errors_total"));
            assert!(
                metrics.contains(
                    "bitmagnet_queue_jobs_total{queue=\"process_torrent_batch\",status=\"failed\"}"
                ),
                "metrics scrape under restricted batch role must expose batch status counts: {metrics}"
            );
            let success = metrics
                .lines()
                .find_map(|line| line.strip_prefix(LAST_SUCCESS)?.strip_prefix(' '))
                .map(|value| value.parse::<f64>().expect("a number"));
            if setting == Some("true") {
                assert!(success.is_some_and(|at| at > 1.7e9), "{success:?}");
            } else {
                assert_eq!(success, None, "it does not look like a cleaner");
            }

            let pid = worker.0.id().to_string();
            let told = Command::new("kill").args(["-TERM", &pid]).status();
            assert!(told.expect("run kill").success());
            assert!(worker.0.wait().expect("the worker ends").success());
        }
    };

    let result = AssertUnwindSafe(run).catch_unwind().await;
    pool.close().await;
    let dropped = roles.drop(&mut admin).await;
    match result {
        Ok(()) => dropped.expect("drop batch roles"),
        Err(payload) => {
            let _ = dropped;
            resume_unwind(payload);
        }
    }
}
