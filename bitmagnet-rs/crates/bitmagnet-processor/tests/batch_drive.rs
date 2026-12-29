//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/batch_queue.spock` with the real batch worker,
//! on PostgreSQL. `docs/dev/rust-rewrite/spec/drive-batch-worker.sh` starts it.
//!
//! What is real: the program `bitmagnet-process-torrent-batch` in a process of
//! its own, which is killed with `SIGKILL`; the database functions it calls; and
//! the claim and the settle of each `process_torrent` job, by `QueueStore`.
//! What stands in: the handler of a `process_torrent` job only reads its
//! torrents, and the driver decides which job is due, so that the worker takes
//! the one that spock named. For the same reason, a trigger puts off the job for
//! the next chunk, which would be due as soon as it is committed.
//!
//! The worker has the rights that it has in a deployment, and no others
//! (`testdata/roles/process_torrent_batch.sql`).
//!
//! A trigger in the test database stops the worker after its insert and before its
//! settle, at a lock that the driver holds. The driver kills it there, and then
//! nothing of it may be left, or lets it go on.
//!
//! Every reply is read back from the database. The driver keeps no copy of the
//! model's state; it counts only the kills and the failures it caused.

#[path = "../../bitmagnet-queue/tests/consume/mod.rs"]
pub(crate) mod consume;
#[path = "drive/mod.rs"]
pub(crate) mod drive;

#[cfg(test)]
#[path = "batch_drive/replay.rs"]
#[allow(dead_code, reason = "only worker_pg runs the comparison")]
pub(crate) mod replay;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_queue::{
    fingerprint, new_queue_job, process_torrent_job, AdmittedConsumeOutcome, ConsumeOutcome,
    JobVerdict, ProcessTorrentAdmission, ProcessTorrentBatchParams, QueueJobOptions, QueuePgError,
    QueueStore, PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};
use consume::consume_process_torrent;
use drive::{Database, Drive};
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection as _, PgConnection, PgPool, Row as _};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_QUEUE_TEST_DATABASE_URL";

// The constants of the `driven` model.
const CHUNKS: u64 = 2;
const CHUNK: u64 = 2;
const MAX_RETRIES: u32 = 2;

/// Torrents in a page, and in all. The last page is not full, so the last chunk
/// queues no job for a next one.
const PAGE_SIZE: u64 = 2;
const TORRENTS: u64 = CHUNKS * CHUNK * PAGE_SIZE - 1;

const WORKER_NAME: &str = "drive-batch-worker";
const BARRIER: i64 = 0x00ba_7c40;
const TIMEOUT: Duration = Duration::from_secs(30);

/// A `process_torrent` job: its page, and a number. Two active jobs for one page
/// differ in it.
type PageJob = (u64, u64);

fn main() -> Result<()> {
    // `cargo test` runs this too. Only spock talks to it.
    let Ok(settings) = std::env::var("SPOCK_DRIVE_BATCH") else {
        println!("SPOCK_DRIVE_BATCH not set: run by spock test");
        return Ok(());
    };
    let settings = Settings::read(&settings)?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(serve(&settings))
}

/// What a test in the spec passes: `kills=1 failures=1 runners=2 [BUG]`.
struct Settings {
    /// The model's bounds. The real worker has none, so the driver refuses what goes past them.
    kills: u64,
    failures: u64,
    runners: usize,
    bug: Option<String>,
}

impl Settings {
    fn read(settings: &str) -> Result<Self> {
        let (mut kills, mut failures, mut runners, mut bug) = (None, None, None, None);
        for setting in settings.split_whitespace() {
            match setting.split_once('=') {
                Some(("kills", most)) => kills = Some(most.parse()?),
                Some(("failures", most)) => failures = Some(most.parse()?),
                Some(("runners", most)) => runners = Some(most.parse()?),
                None => bug = Some(setting.to_owned()),
                _ => bail!("unknown setting {setting:?}"),
            }
        }
        Ok(Self {
            kills: kills.context("kills=N not given")?,
            failures: failures.context("failures=N not given")?,
            runners: runners.context("runners=N not given")?,
            bug,
        })
    }
}

async fn serve(settings: &Settings) -> Result<()> {
    let mut database = Database::copy(TEMPLATE_URL, "bitmagnet_batch_drive").await?;
    let served = async {
        let mut worker = Worker::new(settings, &mut database).await?;
        let answered = drive::answer(&mut worker).await;
        worker.stop().await?;
        answered
    }
    .await;
    let dropped = database.drop().await;
    served.and(dropped)
}

/// A `process_torrent` job that a worker has claimed and that has read its torrents.
struct Running {
    finish: oneshot::Sender<()>,
    claim: Claim,
}

type Claim = JoinHandle<Result<AdmittedConsumeOutcome, QueuePgError>>;

struct Worker {
    /// For the real worker, with its own role.
    worker_url: String,
    pool: PgPool,
    store: QueueStore,
    /// Holds the barrier's lock.
    barrier: PgConnection,
    worker: Option<Child>,
    #[cfg(test)]
    stop_at_update: Option<std::process::ChildStdout>,
    running: BTreeMap<PageJob, Running>,
    /// For each batch, the version of the torrents when it was requested.
    requested: BTreeMap<String, u64>,
    /// For each page, the newest version that one of its jobs has read.
    read: BTreeMap<u64, u64>,
    disturbed: BTreeSet<PageJob>,
    kills: u64,
    failures: u64,
    most_kills: u64,
    most_failures: u64,
    most_running: usize,
}

impl Worker {
    async fn new(settings: &Settings, database: &mut Database) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(12)
            .connect(&database.url)
            .await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE public.drive_fault (); \
             GRANT SELECT ON public.drive_fault TO PUBLIC; \
             CREATE FUNCTION public.drive_barrier() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF pg_catalog.current_setting('application_name') = '{WORKER_NAME}' THEN \
                 PERFORM pg_catalog.pg_advisory_xact_lock_shared({BARRIER}); \
               END IF; \
               RETURN NEW; \
             END $$; \
             CREATE TRIGGER drive_barrier BEFORE UPDATE ON public.queue_jobs FOR EACH ROW \
               WHEN (NEW.status = 'processed' AND OLD.queue = '{PROCESS_TORRENT_BATCH}') \
               EXECUTE FUNCTION public.drive_barrier(); \
             CREATE FUNCTION public.drive_later() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               NEW.run_after := pg_catalog.clock_timestamp() + interval '1 day'; \
               RETURN NEW; \
             END $$; \
             CREATE TRIGGER drive_later BEFORE INSERT ON public.queue_jobs FOR EACH ROW \
               WHEN (NEW.queue = '{PROCESS_TORRENT_BATCH}') \
               EXECUTE FUNCTION public.drive_later(); \
             CREATE FUNCTION public.drive_fault() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF EXISTS (SELECT FROM public.drive_fault) THEN \
                 RAISE EXCEPTION 'drive: this insert fails'; \
               END IF; \
               RETURN NULL; \
             END $$; \
             CREATE TRIGGER drive_fault AFTER INSERT ON public.queue_jobs \
               FOR EACH STATEMENT EXECUTE FUNCTION public.drive_fault()"
        )))
        .execute(&pool)
        .await
        .context("install the barrier and the fault")?;
        if let Some(bug) = &settings.bug {
            misconfigure(bug, &pool).await?;
        }
        let mut barrier = PgConnection::connect(&database.url).await?;
        lock(&mut barrier).await?;
        Ok(Self {
            store: QueueStore::new(pool.clone()),
            worker_url: database.roles("process_torrent_batch.sql").await?,
            pool,
            barrier,
            worker: None,
            #[cfg(test)]
            stop_at_update: None,
            running: BTreeMap::new(),
            requested: BTreeMap::new(),
            read: BTreeMap::new(),
            disturbed: BTreeSet::new(),
            kills: 0,
            failures: 0,
            most_kills: settings.kills,
            most_failures: settings.failures,
            most_running: settings.runners,
        })
    }
}

impl Drive for Worker {
    /// A new run. A worker that waits for work lives on, as it would.
    async fn reset(&mut self) -> Result<()> {
        for (_, job) in std::mem::take(&mut self.running) {
            job.claim.abort();
            // Its transaction ends before the tables are emptied.
            let _ = job.claim.await;
        }
        if !self.locked(PROCESS_TORRENT_BATCH).await?.is_empty() {
            self.kill().await?;
        }
        sqlx::raw_sql("TRUNCATE queue_jobs, queue_job_starts, torrents CASCADE")
            .execute(&self.pool)
            .await?;
        for torrent in 1..=TORRENTS {
            sqlx::query(
                "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
                 VALUES (decode($1, 'hex'), '0', 1, false, now(), now())",
            )
            .bind(hash(torrent))
            .execute(&self.pool)
            .await?;
        }
        self.requested.clear();
        self.read.clear();
        self.disturbed.clear();
        self.kills = 0;
        self.failures = 0;
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<&'static str> {
        let row = || -> Result<(String, u64)> {
            Ok((
                args[0][0].as_str().context("a batch")?.to_owned(),
                args[0][1].as_u64().context("a chunk")?,
            ))
        };
        let took = match action {
            "start" => self.start(args[0].as_str().context("a batch")?).await?,
            "run" => self.run(row()?).await?,
            "fail" => self.fail(row()?).await?,
            "kill" => self.crash(row()?).await?,
            "begin" => self.begin(serde_json::from_value(args[0].clone())?).await?,
            "finish" => {
                self.finish(serde_json::from_value(args[0].clone())?)
                    .await?
            }
            _ => return Ok("unsupported"),
        };
        Ok(if took { "took" } else { "refused" })
    }

    async fn state(&mut self) -> Result<Value> {
        let batch_rows = self.jobs(PROCESS_TORRENT_BATCH).await?;
        let mut started = BTreeSet::new();
        let mut failed = Vec::new();
        for job in &batch_rows {
            let row = row_of(&job.payload)?;
            started.insert(row.0.clone());
            if job.status == "failed" {
                failed.push(row);
            }
        }
        let batches = self.batch_jobs().await?;
        for (row, job) in &batches {
            let expected = serde_json::to_value(request_of(&row.0, row.1)?)?;
            ensure!(
                serde_json::from_str::<Value>(&job.payload)? == expected,
                "the job of {row:?} asks for {}, not {expected}",
                job.payload
            );
        }

        let mut pages = BTreeSet::new();
        for job in self.jobs(PROCESS_TORRENT).await? {
            let page_job = page_job(&job)?;
            ensure!(
                job.priority == 4,
                "priority {} on {page_job:?}",
                job.priority
            );
            if job.active {
                ensure!(pages.insert(page_job), "two active jobs {page_job:?}");
            }
        }
        let locked = self.locked(PROCESS_TORRENT).await?;
        let running = locked.iter().map(page_job).collect::<Result<Vec<_>>>()?;

        ensure!(!self.at_barrier().await?, "the worker waits to settle");
        let unread: Vec<_> = self
            .requested
            .iter()
            .flat_map(|(batch, version)| {
                (0..CHUNKS * CHUNK)
                    .filter(|page| self.read.get(page).copied().unwrap_or(0) < *version)
                    .map(move |page| json!([batch, page]))
            })
            .collect();
        let batches: Vec<_> = batches
            .iter()
            .map(|(row, job)| json!([row, job.failures]))
            .collect();
        Ok(json!({
            "batches": batches,
            "pages": pages,
            "running": running,
            "disturbed": self.disturbed,
            "unread": unread,
            "started": started,
            "failed": failed,
            // Nobody sees a batch job between its insert and its settle.
            "phase": "Idle",
            "crashes": self.kills,
            "failures": self.failures,
        }))
    }
}

impl Worker {
    /// The torrents change, and then someone asks for a reprocess of all of them.
    async fn start(&mut self, batch: &str) -> Result<bool> {
        if self.requested.contains_key(batch) {
            return Ok(false);
        }
        let version = self.requested.len() as u64 + 1;
        sqlx::query("UPDATE torrents SET name = $1")
            .bind(version.to_string())
            .execute(&self.pool)
            .await?;
        let job = new_queue_job(
            PROCESS_TORRENT_BATCH,
            &request_of(batch, 0)?,
            // Not due before spock names it.
            QueueJobOptions::default()
                .with_max_retries(MAX_RETRIES)
                .with_delay(Duration::from_secs(86_400)),
        )?;
        self.store.insert_job_idempotent(&job).await?;
        self.requested.insert(batch.to_owned(), version);
        Ok(true)
    }

    /// Lets the worker claim this job, and waits until it has inserted and wants to settle, or
    /// has settled because the insert failed. Refused if it waits for a running job instead.
    async fn claim_batch(&mut self, row: &(String, u64)) -> Result<bool> {
        let Some(job) = self.batch_jobs().await?.remove(row) else {
            return Ok(false);
        };
        self.make_due(PROCESS_TORRENT_BATCH, Some(&job.id)).await?;
        if self.worker.is_none() {
            self.worker = Some(spawn_worker(&self.worker_url)?);
        }
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if self.at_barrier().await? || self.runs_of(&job.id).await? != job.ran_at {
                return Ok(true);
            }
            if self.waits_for_a_running_job().await? {
                return Ok(false);
            }
            if let Some(status) = self.worker.as_mut().context("a worker")?.try_wait()? {
                bail!("the worker ended by itself: {status}");
            }
            ensure!(
                Instant::now() < deadline,
                "the worker did not take {row:?} within {TIMEOUT:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Observe the committed result in both `run` and `fail`. A worker that skips the
    /// insert also skips the fault on it and reaches the barrier for a successful settle.
    async fn finish_batch(&mut self, row: &(String, u64)) -> Result<bool> {
        if !self.claim_batch(row).await? {
            return Ok(false);
        }
        if self.at_barrier().await? {
            self.settle().await?;
        }
        Ok(true)
    }

    async fn run(&mut self, row: (String, u64)) -> Result<bool> {
        let before = self.active_page_jobs().await?;
        if !self.finish_batch(&row).await? {
            return Ok(false);
        }
        let after = self.active_page_jobs().await?;
        for (job, row) in &before {
            if after.get(job) != Some(row) {
                self.disturbed.insert(*job);
            }
        }
        // Some of the new jobs fail once and wait for their retry: the usual leftover.
        for job in after.keys().filter(|job| !before.contains_key(job)) {
            if job.0 % 2 == 1 {
                self.put_back(*job).await?;
            }
        }
        Ok(true)
    }

    async fn fail(&mut self, row: (String, u64)) -> Result<bool> {
        if self.failures == self.most_failures {
            return Ok(false);
        }
        sqlx::raw_sql("INSERT INTO drive_fault DEFAULT VALUES")
            .execute(&self.pool)
            .await?;
        let took = self.finish_batch(&row).await;
        sqlx::raw_sql("TRUNCATE drive_fault")
            .execute(&self.pool)
            .await?;
        if !took? {
            return Ok(false);
        }
        self.failures += 1;
        if let Some(job) = self.batch_jobs().await?.get(&row) {
            ensure!(!job.retry_is_early, "a failed job is due again too early");
        }
        // Its retry is due in a few seconds, and the worker polls by itself: not before spock
        // names it.
        self.make_due(PROCESS_TORRENT_BATCH, None).await?;
        Ok(true)
    }

    /// Lets the worker go on from the barrier until it has settled.
    async fn settle(&mut self) -> Result<()> {
        let (id, ran_at) = self.claimed_batch_job().await?;
        #[cfg(test)]
        if let Some(output) = self.stop_at_update.take() {
            replay::signal(self, &id, output).await?;
        }
        self.unlock().await?;
        self.wait_until("the worker did not settle", async |drive| {
            Ok(drive.runs_of(&id).await? != ran_at)
        })
        .await?;
        lock(&mut self.barrier).await
    }

    /// Kills the worker between its insert and its settle.
    async fn crash(&mut self, row: (String, u64)) -> Result<bool> {
        if self.kills == self.most_kills {
            return Ok(false);
        }
        if !self.claim_batch(&row).await? {
            return Ok(false);
        }
        ensure!(self.at_barrier().await?, "it settled before it was killed");
        let (id, _) = self.claimed_batch_job().await?;
        self.kill().await?;
        // Only this job would pause now. lost_claims.spock checks the pause.
        let start = sqlx::query(
            "DELETE FROM queue_job_starts \
             WHERE queue = $1 AND job_id = $2 AND claim IS NOT NULL AND pauses = 0 \
             AND NOT EXISTS (SELECT FROM queue_job_starts WHERE queue = $1 AND job_id <> $2)",
        )
        .bind(PROCESS_TORRENT_BATCH)
        .bind(id)
        .execute(&self.pool)
        .await?;
        ensure!(start.rows_affected() == 1, "expected the batch job's start");
        self.make_due(PROCESS_TORRENT_BATCH, None).await?;
        self.kills += 1;
        Ok(true)
    }

    /// Kills the worker, and waits until PostgreSQL has ended what it left open.
    async fn kill(&mut self) -> Result<()> {
        let Some(mut worker) = self.worker.take() else {
            return Ok(());
        };
        worker.kill()?;
        worker.wait()?;
        self.unlock().await?;
        self.wait_for_disconnect().await?;
        lock(&mut self.barrier).await
    }

    async fn wait_for_disconnect(&self) -> Result<()> {
        self.wait_until("the dead worker's connections stay", async |drive| {
            let left: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE application_name = $1 AND datname = current_database()",
            )
            .bind(WORKER_NAME)
            .fetch_one(&drive.pool)
            .await?;
            Ok(left == 0)
        })
        .await
    }

    /// A worker claims this job and reads its torrents.
    async fn begin(&mut self, job: PageJob) -> Result<bool> {
        if self.running.len() == self.most_running {
            return Ok(false);
        }
        let (read, mut reads) = mpsc::unbounded_channel();
        let (finish, finished) = oneshot::channel();
        let pool = self.pool.clone();
        let mut claim = self
            .claim_page_job(job, move |payload| async move {
                match versions(&pool, &payload).await {
                    Ok(version) => {
                        let _ = read.send((page_of(&payload), version));
                    }
                    Err(error) => return JobVerdict::Fail(error.to_string()),
                }
                let _ = finished.await;
                JobVerdict::Complete
            })
            .await?;
        tokio::select! {
            biased;
            Some((claimed, version)) = reads.recv() => {
                ensure!(claimed == Some(job.0), "claimed page {claimed:?}, not {job:?}");
                let newest = self.read.entry(job.0).or_default();
                *newest = version.max(*newest);
                self.running.insert(job, Running { finish, claim });
                Ok(true)
            }
            outcome = &mut claim => match outcome?? {
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => Ok(false),
                other => bail!("{job:?} ended before it began: {other:?}"),
            },
        }
    }

    async fn finish(&mut self, job: PageJob) -> Result<bool> {
        let Some(running) = self.running.remove(&job) else {
            return Ok(false);
        };
        let _ = running.finish.send(());
        match running.claim.await?? {
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. }) => Ok(true),
            other => bail!("{job:?} did not settle: {other:?}"),
        }
    }

    /// The job fails before it reads anything, and waits for its retry.
    async fn put_back(&self, job: PageJob) -> Result<()> {
        let claim = self
            .claim_page_job(job, |_| async { JobVerdict::Fail("drive".to_owned()) })
            .await?;
        match claim.await?? {
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { .. }) => Ok(()),
            other => bail!("{job:?} was not put back: {other:?}"),
        }
    }

    /// The queue's real claim, with no other job due.
    async fn claim_page_job<H, Fut>(&self, job: PageJob, handler: H) -> Result<Claim>
    where
        H: FnOnce(String) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = JobVerdict> + Send + 'static,
    {
        let mut id = None;
        for row in self.jobs(PROCESS_TORRENT).await? {
            if row.active && page_job(&row)? == job {
                id = Some(row.id);
            }
        }
        self.make_due(PROCESS_TORRENT, id.as_deref()).await?;
        let store = self.store.clone();
        Ok(tokio::spawn(async move {
            let admission = ProcessTorrentAdmission::Sole;
            consume_process_torrent(&store, admission, &[], |job| handler(job.payload)).await
        }))
    }

    async fn jobs(&self, queue: &str) -> Result<Vec<Job>> {
        let rows = sqlx::query(JOBS).bind(queue).fetch_all(&self.pool).await?;
        rows.iter().map(Job::read).collect()
    }

    async fn batch_jobs(&self) -> Result<BTreeMap<(String, u64), Job>> {
        let mut found = BTreeMap::new();
        for job in self.jobs(PROCESS_TORRENT_BATCH).await? {
            if job.active {
                let row = row_of(&job.payload)?;
                ensure!(
                    found.insert(row.clone(), job).is_none(),
                    "two active jobs for {row:?}"
                );
            }
        }
        Ok(found)
    }

    /// The whole row of each active `process_torrent` job.
    async fn active_page_jobs(&self) -> Result<BTreeMap<PageJob, String>> {
        self.jobs(PROCESS_TORRENT)
            .await?
            .into_iter()
            .filter(|job| job.active)
            .map(|job| Ok((page_job(&job)?, job.whole)))
            .collect()
    }

    /// The active jobs of a queue that a worker has claimed.
    async fn locked(&self, queue: &str) -> Result<Vec<Job>> {
        let mut tx = self.pool.begin().await?;
        let free: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM queue_jobs WHERE queue = $1 AND status IN ('pending', 'retry') \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(queue)
        .fetch_all(&mut *tx)
        .await?;
        tx.rollback().await?;
        let mut jobs = self.jobs(queue).await?;
        jobs.retain(|job| job.active && !free.contains(&job.id));
        Ok(jobs)
    }

    async fn claimed_batch_job(&self) -> Result<(String, Option<String>)> {
        let mut claimed = self.locked(PROCESS_TORRENT_BATCH).await?;
        let job = claimed.pop().context("no claimed batch job")?;
        ensure!(claimed.is_empty(), "more than one claimed batch job");
        Ok((job.id, job.ran_at))
    }

    /// Makes one job of a queue due, or none. Claimed jobs stay as they are.
    async fn make_due(&self, queue: &str, id: Option<&str>) -> Result<()> {
        sqlx::query(
            "UPDATE queue_jobs SET run_after = clock_timestamp() \
             + CASE WHEN id = $2 THEN interval '-1 second' ELSE interval '1 day' END \
             WHERE id IN (SELECT id FROM queue_jobs WHERE queue = $1 \
             AND status IN ('pending', 'retry') FOR UPDATE SKIP LOCKED)",
        )
        .bind(queue)
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn runs_of(&self, id: &str) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT ran_at::text FROM queue_jobs WHERE id = $1")
                .bind(id)
                .fetch_one(&self.pool)
                .await?,
        )
    }

    /// The worker has inserted and wants to settle.
    async fn at_barrier(&self) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
             AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    /// The worker waits for a job that someone else has claimed. No insert should.
    ///
    /// Here, such a job is a transaction of this driver that stays open and idle until `finish`.
    /// Any other wait ends by itself. An insert into the queue notifies, for one, and PostgreSQL
    /// commits transactions that notify one at a time, whatever database they are in.
    async fn waits_for_a_running_job(&self) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM pg_stat_activity AS worker \
             JOIN pg_stat_activity AS other ON other.pid = ANY (pg_blocking_pids(worker.pid)) \
             WHERE worker.application_name = $1 AND worker.datname = current_database() \
             AND other.application_name <> $1 AND other.datname = current_database() \
             AND other.state = 'idle in transaction')",
        )
        .bind(WORKER_NAME)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn unlock(&mut self) -> Result<()> {
        let held: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(BARRIER)
            .fetch_one(&mut self.barrier)
            .await?;
        ensure!(held, "the driver did not hold the barrier");
        Ok(())
    }

    async fn wait_until(
        &self,
        what: &str,
        done: impl AsyncFn(&Self) -> Result<bool>,
    ) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        while !done(self).await? {
            ensure!(Instant::now() < deadline, "{what} within {TIMEOUT:?}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok(())
    }

    async fn stop(mut self) -> Result<()> {
        // The worker may wait for one of these.
        for (_, job) in std::mem::take(&mut self.running) {
            job.claim.abort();
            let _ = job.claim.await;
        }
        self.kill().await?;
        self.pool.close().await;
        Ok(())
    }
}

/// What the driver reads of a `queue_jobs` row.
struct Job {
    id: String,
    fingerprint: String,
    status: String,
    payload: String,
    priority: i32,
    ran_at: Option<String>,
    whole: String,
    active: bool,
    /// The first retry waits for 16 seconds. This asks the row and not the clock, which goes on
    /// meanwhile. Only right after a failure: later the driver moves `run_after`.
    retry_is_early: bool,
    /// The runs that failed so far. The table counts retries, and starts one after the first.
    failures: i64,
}

const JOBS: &str = "\
SELECT id, fingerprint, status::text, payload::text, priority, ran_at::text, retries::bigint, \
       to_jsonb(queue_jobs)::text AS whole, \
       coalesce(run_after < ran_at + interval '10 seconds', true) AS retry_is_early \
FROM queue_jobs WHERE queue = $1";

impl Job {
    fn read(row: &sqlx::postgres::PgRow) -> Result<Self> {
        let status: String = row.try_get("status")?;
        let retries: i64 = row.try_get("retries")?;
        Ok(Self {
            id: row.try_get("id")?,
            fingerprint: row.try_get("fingerprint")?,
            payload: row.try_get("payload")?,
            priority: row.try_get("priority")?,
            ran_at: row.try_get("ran_at")?,
            whole: row.try_get("whole")?,
            retry_is_early: row.try_get("retry_is_early")?,
            active: status == "pending" || status == "retry",
            failures: if status == "retry" { retries + 1 } else { 0 },
            status,
        })
    }
}

/// Go's `reprocess` request for every torrent, from this chunk on.
fn request_of(batch: &str, chunk: u64) -> Result<ProcessTorrentBatchParams> {
    Ok(serde_json::from_value(json!({
        "InfoHashGreaterThan": hash(chunk * CHUNK * PAGE_SIZE),
        "UpdatedBefore": updated_before(batch),
        "ClassifierWorkflow": "driven",
        "ClassifierFlags": { "apis_enabled": false },
        "ChunkSize": CHUNK * PAGE_SIZE,
        "BatchSize": PAGE_SIZE,
    }))?)
}

fn updated_before(batch: &str) -> String {
    // Two requests differ in their time, as two real ones do.
    format!("{}-01-01T00:00:00Z", if batch == "a" { 2100 } else { 2101 })
}

fn row_of(payload: &str) -> Result<(String, u64)> {
    let payload: Value = serde_json::from_str(payload)?;
    let batch = ["a", "b"]
        .into_iter()
        .find(|batch| payload["UpdatedBefore"] == updated_before(batch))
        .context("a batch of this run")?;
    let chunk = (0..CHUNKS)
        .find(|chunk| payload["InfoHashGreaterThan"] == hash(chunk * CHUNK * PAGE_SIZE))
        .with_context(|| format!("no chunk starts at {}", payload["InfoHashGreaterThan"]))?;
    Ok((batch.to_owned(), chunk))
}

/// The page whose job has exactly this payload.
fn page_of(payload: &str) -> Option<u64> {
    let payload: Value = serde_json::from_str(payload).ok()?;
    (0..CHUNKS * CHUNK).find(|page| payload == payload_of(*page))
}

/// From what was asked for, and not from the planner.
fn payload_of(page: u64) -> Value {
    let torrents = page * PAGE_SIZE + 1..=((page + 1) * PAGE_SIZE).min(TORRENTS);
    json!({
        "ClassifierWorkflow": "driven",
        "ClassifierFlags": { "apis_enabled": false },
        "InfoHashes": torrents.map(hash).collect::<Vec<_>>(),
    })
}

/// Which job this is, by its payload and its fingerprint.
fn page_job(job: &Job) -> Result<PageJob> {
    identify_page(&job.payload, &job.fingerprint)
}

fn identify_page(payload: &str, observed: &str) -> Result<PageJob> {
    let page = page_of(payload).with_context(|| format!("not a page of the request: {payload}"))?;
    let first = process_torrent_job(
        &serde_json::from_value(payload_of(page))?,
        QueueJobOptions::default(),
    )?;
    // Each batch and each kill adds one at most.
    let number = (0..8)
        .find(|number| {
            observed
                == match number {
                    0 => first.fingerprint.clone(),
                    more => {
                        fingerprint(PROCESS_TORRENT, &format!("{}#{}", first.payload, more + 1))
                    }
                }
        })
        .with_context(|| format!("page {page} has the fingerprint {observed}"))?;
    Ok((page, number))
}

fn hash(torrent: u64) -> String {
    format!("{torrent:040x}")
}

/// The oldest version among the torrents of a job.
async fn versions(pool: &PgPool, payload: &str) -> Result<u64> {
    let payload: Value = serde_json::from_str(payload)?;
    let hashes: Vec<String> = serde_json::from_value(payload["InfoHashes"].clone())?;
    let version: Option<String> = sqlx::query_scalar(
        "SELECT min(name) FROM torrents WHERE encode(info_hash, 'hex') = ANY($1)",
    )
    .bind(hashes)
    .fetch_one(pool)
    .await?;
    Ok(version.context("no torrents")?.parse()?)
}

async fn lock(connection: &mut PgConnection) -> Result<()> {
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(BARRIER)
        .execute(connection)
        .await?;
    Ok(())
}

fn spawn_worker(url: &str) -> Result<Child> {
    worker_command(url)?
        .spawn()
        .context("start the batch worker")
}

fn worker_command(url: &str) -> Result<Command> {
    let mut dsn = reqwest::Url::parse(url)?;
    dsn.query_pairs_mut()
        .append_pair("application_name", WORKER_NAME);
    let mut command = Command::new(env!("CARGO_BIN_EXE_bitmagnet-process-torrent-batch"));
    command
        .args(["--postgres-dsn", dsn.as_str()])
        .args(["--check-interval-seconds", "1"])
        .stdin(Stdio::null())
        // Spock talks to the driver on stdout.
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    Ok(command)
}

/// The mistakes that the tests in the spec must catch, made in the functions
/// that insert.
async fn misconfigure(bug: &str, pool: &PgPool) -> Result<()> {
    let sql = match bug {
        // As they were, from the migrations that changed them.
        "strict-insert" => undo("process_torrent_batch_skip_active_jobs")?,
        "skips-running" => undo("process_torrent_batch_read_again")?,
        "resets-active" => {
            let insert = "ON CONFLICT (fingerprint) WHERE status IN ('pending', 'retry') DO";
            replace(
                pool,
                "public.ensure_process_torrent_jobs",
                &format!("{insert} NOTHING"),
                &format!(
                    "{insert} UPDATE SET status = 'pending', retries = 0, \
                     run_after = EXCLUDED.run_after"
                ),
            )
            .await?
        }
        "queues-nothing" => {
            replace(
                pool,
                "public.process_torrent_batch_enqueue_plan",
                "BEGIN\n",
                "BEGIN\n  RETURN 0;\n",
            )
            .await?
        }
        _ => bail!("unknown bug {bug:?}"),
    };
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(pool)
        .await
        .with_context(|| format!("plant {bug}"))?;
    Ok(())
}

/// The function with one part of it replaced.
async fn replace(pool: &PgPool, function: &str, part: &str, instead: &str) -> Result<String> {
    let text: String = sqlx::query_scalar("SELECT pg_get_functiondef($1::regproc)")
        .bind(function)
        .fetch_one(pool)
        .await?;
    ensure!(
        text.matches(part).count() == 1,
        "{function} no longer has one {part:?}"
    );
    Ok(text.replace(part, instead))
}

/// What the migration with this name runs to undo itself.
fn undo(name: &str) -> Result<String> {
    let migrations = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../migrations");
    for entry in std::fs::read_dir(&migrations)? {
        let path = entry?.path();
        let file = path.file_name().unwrap_or_default().to_string_lossy();
        if file.ends_with(&format!("_{name}.sql")) {
            let text = std::fs::read_to_string(&path)?;
            let (_, down) = text
                .split_once("-- +goose Down")
                .with_context(|| format!("{file} has no way back"))?;
            return Ok(down.to_owned());
        }
    }
    bail!("no migration {name}")
}
