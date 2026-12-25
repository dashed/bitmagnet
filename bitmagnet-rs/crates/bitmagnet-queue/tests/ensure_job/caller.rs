//! A transaction that changes torrents, and asks for the jobs that read them.

use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_queue::{
    ensure_jobs_after_commit, ensure_jobs_due_now, insert_job_idempotent_with_executor,
    process_torrent_job, ProcessTorrentParams, ProtocolId, QueueJob, QueueJobOptions, QueuePgError,
};
use serde_json::json;
use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection as _, PgConnection, Postgres, Transaction};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::database::Database;
use super::go::Go;

const TIMEOUT: Duration = Duration::from_secs(30);

/// Where a caller has stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Stop {
    /// After an insert, of the job whose fingerprint starts like this.
    Inserted { fingerprint: String, result: Insert },
    /// It has all its jobs, and is about to commit.
    Commits,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Insert {
    Added,
    Refused,
    /// It waits for another transaction, which has added the same job.
    Blocked,
}

/// How a caller asks for its jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Asks {
    /// The real code.
    EnsuresJobs,
    /// The real code, for jobs that are due as well.
    EnsuresDueJobs,
    /// The same in two statements: whatever waits and is free becomes due before the
    /// jobs are ensured, or after that.
    PullsThenEnsures,
    EnsuresThenPulls,
    /// Go's real code, in a program of its own.
    EnsuresJobsInGo,
    /// An insert that skips active jobs, which was all there was before.
    InsertsJobs,
    /// Not at all.
    Nothing,
}

pub(super) struct Caller {
    name: String,
    /// The inserts that it was let past.
    passed: i32,
    asked: oneshot::Receiver<Result<(), QueuePgError>>,
    has_asked: bool,
    commit: oneshot::Sender<()>,
    task: JoinHandle<Result<()>>,
}

/// A job for these torrents, in this order.
pub(super) fn job(torrents: &[String]) -> QueueJob {
    let params = ProcessTorrentParams {
        info_hashes: (torrents.iter())
            .map(|hash| ProtocolId::from_hex(hash).expect("an info hash"))
            .collect(),
        ..ProcessTorrentParams::default()
    };
    process_torrent_job(&params, QueueJobOptions::default()).expect("a job")
}

/// What a user asks for, in a transaction that is open.
pub(super) async fn ensure_due_now(
    transaction: &mut Transaction<'_, Postgres>,
    jobs: &[QueueJob],
) -> Result<(), QueuePgError> {
    ensure_jobs_due_now(jobs)?
        .execute(&mut **transaction)
        .await?;
    Ok(())
}

async fn insert_all(
    transaction: &mut Transaction<'_, Postgres>,
    jobs: &[QueueJob],
) -> Result<(), QueuePgError> {
    for job in jobs {
        insert_job_idempotent_with_executor(&mut **transaction, job).await?;
    }
    Ok(())
}

async fn pull(
    transaction: &mut Transaction<'_, Postgres>,
    jobs: &[QueueJob],
) -> Result<(), QueuePgError> {
    for job in jobs {
        sqlx::query(
            "UPDATE queue_jobs SET status = 'pending', retries = 0, run_after = now() \
             WHERE id IN (SELECT id FROM queue_jobs \
                          WHERE payload = $1::jsonb AND status IN ('pending', 'retry') \
                          FOR UPDATE SKIP LOCKED)",
        )
        .bind(&job.payload)
        .execute(&mut **transaction)
        .await?;
    }
    Ok(())
}

async fn in_two_statements(
    transaction: &mut Transaction<'_, Postgres>,
    jobs: &[QueueJob],
    pulls_first: bool,
) -> Result<(), QueuePgError> {
    if pulls_first {
        pull(transaction, jobs).await?;
        return ensure_jobs_after_commit(transaction, jobs).await;
    }
    ensure_jobs_after_commit(transaction, jobs).await?;
    pull(transaction, jobs).await
}

/// `asked` hears when all jobs were asked for. If `may_commit` ends without a
/// word, the transaction is rolled back.
async fn run(
    options: PgConnectOptions,
    asks: Asks,
    jobs: Vec<Vec<String>>,
    asked: oneshot::Sender<Result<(), QueuePgError>>,
    may_commit: oneshot::Receiver<()>,
) -> Result<()> {
    let mut connection = PgConnection::connect_with(&options).await?;
    let mut transaction = connection.begin().await?;
    sqlx::query("INSERT INTO test_changes SELECT DISTINCT unnest($1::text[])")
        .bind(jobs.concat())
        .execute(&mut *transaction)
        .await?;
    let jobs: Vec<_> = jobs.iter().map(|torrents| job(torrents)).collect();
    let result = match asks {
        Asks::EnsuresJobs => ensure_jobs_after_commit(&mut transaction, &jobs).await,
        Asks::EnsuresDueJobs => ensure_due_now(&mut transaction, &jobs).await,
        Asks::PullsThenEnsures => in_two_statements(&mut transaction, &jobs, true).await,
        Asks::EnsuresThenPulls => in_two_statements(&mut transaction, &jobs, false).await,
        Asks::InsertsJobs => insert_all(&mut transaction, &jobs).await,
        Asks::Nothing => Ok(()),
        Asks::EnsuresJobsInGo => bail!("Go does that"),
    };
    let _ = asked.send(result);
    match may_commit.await {
        Ok(()) => transaction.commit().await?,
        Err(_) => transaction.rollback().await?,
    }
    connection.close().await?;
    Ok(())
}

/// The same in Go: `TestEnsureJobCaller` in `internal/queue`.
fn run_in_go(
    url: &str,
    jobs: &[Vec<String>],
    asked: oneshot::Sender<Result<(), QueuePgError>>,
    may_commit: oneshot::Receiver<()>,
) -> Result<()> {
    let (program, dsn) = ("SPOCK_DRIVE_GO_CALLER", "ENSURE_JOB_CALLER_DSN");
    let mut go = Go::start(program, "TestEnsureJobCaller", dsn, url)?;
    let has_asked = go.ask(&json!(jobs))?;
    ensure!(has_asked["did"] == "ask", "Go did {has_asked}");
    let _ = asked.send(Ok(()));
    if may_commit.blocking_recv().is_ok() {
        let has_committed = go.ask(&json!("commit"))?;
        ensure!(has_committed["did"] == "commit", "Go did {has_committed}");
    }
    Ok(())
}

impl Caller {
    /// Starts a transaction that changes every torrent of these jobs.
    pub(super) async fn start(
        database: &Database,
        name: &str,
        asks: Asks,
        jobs: Vec<Vec<String>>,
    ) -> Result<Self> {
        let name = format!("caller {name}");
        sqlx::query(
            "INSERT INTO test_gate VALUES ($1, 0) ON CONFLICT (caller) DO UPDATE SET passes = 0",
        )
        .bind(&name)
        .execute(&database.pool)
        .await?;
        let (has_asked, asked) = oneshot::channel();
        let (commit, may_commit) = oneshot::channel();
        let task = if asks == Asks::EnsuresJobsInGo {
            let url = database.url(&name);
            tokio::task::spawn_blocking(move || run_in_go(&url, &jobs, has_asked, may_commit))
        } else {
            let options = database.options.clone().application_name(&name);
            tokio::spawn(run(options, asks, jobs, has_asked, may_commit))
        };
        Ok(Self {
            name,
            passed: 0,
            asked,
            has_asked: false,
            commit,
            task,
        })
    }

    /// Lets it run until it stops.
    pub(super) async fn stop(&mut self, database: &Database) -> Result<Stop> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Ok(asked) = self.asked.try_recv() {
                asked?;
                self.has_asked = true;
            }
            if self.has_asked {
                return Ok(Stop::Commits);
            }
            if self.task.is_finished() {
                (&mut self.task).await??;
                bail!("{} has ended", self.name);
            }
            let session: Option<(String, bool)> = sqlx::query_as(
                "SELECT application_name, cardinality(pg_blocking_pids(pid)) > 0 \
                 FROM pg_stat_activity \
                 WHERE datname = current_database() AND application_name LIKE $1 || ' #%'",
            )
            .bind(&self.name)
            .fetch_optional(&database.pool)
            .await?;
            if let Some((place, is_blocked)) = session {
                let mut place = place.rsplit(' ');
                let fingerprint = place.next().context("a fingerprint")?.to_owned();
                let result = match place.next() {
                    Some("added") => Some(Insert::Added),
                    Some("refused") => Some(Insert::Refused),
                    _ => is_blocked.then_some(Insert::Blocked),
                };
                let nth: i32 = place
                    .next()
                    .and_then(|nth| nth.strip_prefix('#'))
                    .context("the number of its insert")?
                    .parse()?;
                if let (Some(result), true) = (result, nth > self.passed) {
                    return Ok(Stop::Inserted {
                        fingerprint,
                        result,
                    });
                }
            }
            ensure!(Instant::now() < deadline, "{} does not stop", self.name);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Lets it past one more insert, up to where it stops next.
    pub(super) async fn go_on(&mut self, database: &Database) -> Result<Stop> {
        self.passed += 1;
        sqlx::query("UPDATE test_gate SET passes = $2 WHERE caller = $1")
            .bind(&self.name)
            .bind(self.passed)
            .execute(&database.pool)
            .await?;
        self.stop(database).await
    }

    pub(super) async fn commit(self) -> Result<()> {
        ensure!(self.commit.send(()).is_ok(), "{} has ended", self.name);
        self.task.await?
    }

    /// Breaks its connection, wherever it is, and waits until that is over.
    pub(super) async fn kill(self, database: &Database) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let left: Vec<bool> = sqlx::query_scalar(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE datname = current_database() \
                 AND split_part(application_name, ' #', 1) = $1",
            )
            .bind(&self.name)
            .fetch_all(&database.pool)
            .await?;
            if left.is_empty() {
                break;
            }
            ensure!(Instant::now() < deadline, "{} does not end", self.name);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // Go ends once it hears that nobody lets it commit.
        drop(self.commit);
        self.task.abort();
        let _ = self.task.await;
        Ok(())
    }

    /// Lets it run through all its inserts.
    pub(super) async fn finish_asking(&mut self, database: &Database) -> Result<Vec<Stop>> {
        let mut stops = vec![self.stop(database).await?];
        while stops.last() != Some(&Stop::Commits) {
            stops.push(self.go_on(database).await?);
        }
        Ok(stops)
    }
}
