//! A transaction that changes torrents, and asks for the jobs that read them.

use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_queue::{
    ensure_jobs_after_commit, insert_job_idempotent_with_executor, process_torrent_job,
    ProcessTorrentParams, ProtocolId, QueueJob, QueueJobOptions, QueuePgError,
};
use sqlx::{Connection as _, PgConnection, Postgres, Transaction};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::database::Database;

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

async fn insert_all(
    transaction: &mut Transaction<'_, Postgres>,
    jobs: &[QueueJob],
) -> Result<(), QueuePgError> {
    for job in jobs {
        insert_job_idempotent_with_executor(&mut **transaction, job).await?;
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
        let options = database.options.clone().application_name(&name);
        let (has_asked, asked) = oneshot::channel();
        let (commit, may_commit) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut connection = PgConnection::connect_with(&options).await?;
            let mut transaction = connection.begin().await?;
            sqlx::query("INSERT INTO test_changes SELECT DISTINCT unnest($1::text[])")
                .bind(jobs.concat())
                .execute(&mut *transaction)
                .await?;
            let jobs: Vec<_> = jobs.iter().map(|torrents| job(torrents)).collect();
            let asked = match asks {
                Asks::EnsuresJobs => ensure_jobs_after_commit(&mut transaction, &jobs).await,
                Asks::InsertsJobs => insert_all(&mut transaction, &jobs).await,
                Asks::Nothing => Ok(()),
            };
            let _ = has_asked.send(asked);
            match may_commit.await {
                Ok(()) => transaction.commit().await?,
                Err(_) => transaction.rollback().await?,
            }
            connection.close().await?;
            Ok(())
        });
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
