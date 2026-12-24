//! A worker that runs the jobs: the real queue of Rust, or that of Go.
//!
//! The claim and the settle are real. The handler does nothing until the test
//! says how the job ends.

use std::collections::BTreeMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_queue::{
    AdmittedConsumeOutcome, ConsumeOutcome, JobVerdict, ProcessTorrentAdmission, QueuePgError,
    QueueStore,
};
use serde_json::{json, Value};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::caller::job;
use super::database::Database;

pub(super) enum Worker {
    Rust(BTreeMap<String, Running>),
    Go(Go),
}

/// A job that the Rust queue has claimed.
pub(super) struct Running {
    end: oneshot::Sender<JobVerdict>,
    claim: JoinHandle<Result<AdmittedConsumeOutcome, QueuePgError>>,
}

/// How a job ends.
pub(super) enum End {
    /// It did everything, except for these torrents, which it puts back.
    Done {
        left: Vec<String>,
    },
    Failed,
}

impl Worker {
    pub(super) const fn rust() -> Self {
        Self::Rust(BTreeMap::new())
    }

    /// Has it claim this job. `false` if the queue does not give it out.
    pub(super) async fn claim(&mut self, database: &Database, id: &str) -> Result<bool> {
        make_due(database, id).await?;
        match self {
            Self::Go(go) => go.ask(&json!({ "claim": id })),
            Self::Rust(jobs) => {
                let (claimed, was_claimed) = oneshot::channel();
                let (end, ended) = oneshot::channel();
                let store = QueueStore::new(database.pool.clone());
                let mut claim = tokio::spawn(async move {
                    store
                        .consume_admitted_process_torrent_with(
                            ProcessTorrentAdmission::Sole,
                            &[],
                            |job| async move {
                                let _ = claimed.send(job.id);
                                ended.await.expect("the test ends the job")
                            },
                        )
                        .await
                });
                tokio::select! {
                    biased;
                    Ok(claimed) = was_claimed => {
                        ensure!(claimed == id, "the worker took {claimed} instead of {id}");
                        jobs.insert(claimed, Running { end, claim });
                        Ok(true)
                    }
                    outcome = &mut claim => match outcome?? {
                        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => Ok(false),
                        other => bail!("job {id} ended before it began: {other:?}"),
                    },
                }
            }
        }
    }

    /// Ends a job that it has claimed.
    pub(super) async fn end(&mut self, database: &Database, id: &str, end: End) -> Result<()> {
        if let End::Done { left } = &end {
            sqlx::query("INSERT INTO test_left SELECT $1, unnest($2::text[])")
                .bind(id)
                .bind(left)
                .execute(&database.pool)
                .await?;
        }
        match self {
            Self::Go(go) => {
                let error = match end {
                    End::Done { left } if left.is_empty() => "",
                    End::Done { .. } => bail!("Go's worker puts nothing back"),
                    End::Failed => "the test says so",
                };
                let has_ended = go.ask(&json!({ "end": id, "error": error }))?;
                ensure!(has_ended, "Go does not run {id}");
                Ok(())
            }
            Self::Rust(jobs) => {
                let running = jobs.remove(id).context("a job that runs")?;
                let verdict = match end {
                    End::Done { left } if left.is_empty() => JobVerdict::Complete,
                    End::Done { left } => JobVerdict::Split(vec![job(&left)]),
                    End::Failed => JobVerdict::Fail("the test says so".to_owned()),
                };
                ensure!(running.end.send(verdict).is_ok(), "the worker has ended");
                match running.claim.await?? {
                    AdmittedConsumeOutcome::Split { .. }
                    | AdmittedConsumeOutcome::Settled(
                        ConsumeOutcome::Processed { .. } | ConsumeOutcome::RetryScheduled { .. },
                    ) => Ok(()),
                    other => bail!("job {id} ended as {other:?}"),
                }
            }
        }
    }

    /// Ends all its jobs where they are. They go back to the queue.
    pub(super) async fn abandon(&mut self) -> Result<()> {
        match self {
            Self::Go(go) => {
                go.ask(&json!({ "abandon": true }))?;
            }
            Self::Rust(jobs) => {
                for running in std::mem::take(jobs).into_values() {
                    running.claim.abort();
                    let _ = running.claim.await;
                }
            }
        }
        Ok(())
    }
}

/// Go's queue server, in a process of its own: `TestEnsureJobWorker` in
/// `internal/queue/server`.
pub(super) struct Go {
    process: Child,
    requests: Option<ChildStdin>,
    replies: BufReader<ChildStdout>,
}

impl Go {
    pub(super) fn start(program: &str, database: &Database) -> Result<Self> {
        let mut process = Command::new(program)
            .args(["-test.run", "^TestEnsureJobWorker$"])
            .env("ENSURE_JOB_WORKER_DSN", database.url())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context("start Go's worker")?;
        let requests = process.stdin.take();
        let replies = BufReader::new(process.stdout.take().context("its stdout")?);
        Ok(Self {
            process,
            requests,
            replies,
        })
    }

    fn ask(&mut self, request: &Value) -> Result<bool> {
        let requests = self.requests.as_mut().context("Go's worker has ended")?;
        writeln!(requests, "{request}")?;
        let mut reply = String::new();
        self.replies.read_line(&mut reply)?;
        let reply: Value =
            serde_json::from_str(&reply).with_context(|| format!("Go says {reply:?}"))?;
        if let Some(error) = reply["error"].as_str() {
            bail!("Go's worker: {error}");
        }
        reply["took"].as_bool().context("whether it took the step")
    }
}

impl Drop for Go {
    fn drop(&mut self) {
        // It ends at the end of its input.
        self.requests = None;
        let _ = self.process.wait();
    }
}

/// Makes this job due, and no other. Locked jobs stay as they are.
async fn make_due(database: &Database, id: &str) -> Result<()> {
    sqlx::query(
        "UPDATE queue_jobs SET run_after = clock_timestamp() \
         + CASE WHEN id = $1 THEN interval '-1 second' ELSE interval '1 day' END \
         WHERE id IN (SELECT id FROM queue_jobs \
                      WHERE status IN ('pending', 'retry') FOR UPDATE SKIP LOCKED)",
    )
    .bind(id)
    .execute(&database.pool)
    .await?;
    Ok(())
}
