//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/batch_queue.spock` with the real batch worker,
//! on PostgreSQL. `docs/dev/rust-rewrite/spec/drive-batch-worker.sh` starts it.
//!
//! What is real: the program `bitmagnet-process-torrent-batch` in a process of
//! its own, which is killed with `SIGKILL`; the database functions it calls; and
//! the claim and the settle of each `process_torrent` job, by `QueueStore`.
//! What stands in: the handler of a `process_torrent` job only reads its
//! torrents, and the driver decides which job is due, so that the worker takes
//! the one that spock named.
//!
//! The worker is stopped between its insert and its settle by a trigger in the
//! test database, which waits for a lock that the driver holds.
//!
//! Every reply is read back from the database. The driver keeps no copy of the
//! model's state; it counts only the kills and the failures it caused.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_queue::{
    new_queue_job, AdmittedConsumeOutcome, ConsumeOutcome, JobVerdict, ProcessTorrentAdmission,
    ProcessTorrentBatchParams, QueueJobOptions, QueuePgError, QueueStore, PROCESS_TORRENT,
    PROCESS_TORRENT_BATCH,
};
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

/// What a test in the spec passes: `kills=1 failures=1 [strict-insert | resets-active]`.
struct Settings {
    /// The model's bounds. The real worker has none, so the driver refuses what goes past them.
    kills: u64,
    failures: u64,
    bug: Option<String>,
}

impl Settings {
    fn read(settings: &str) -> Result<Self> {
        let (mut kills, mut failures, mut bug) = (None, None, None);
        for setting in settings.split_whitespace() {
            match setting.split_once('=') {
                Some(("kills", most)) => kills = Some(most.parse()?),
                Some(("failures", most)) => failures = Some(most.parse()?),
                None => bug = Some(setting.to_owned()),
                _ => bail!("unknown setting {setting:?}"),
            }
        }
        Ok(Self {
            kills: kills.context("kills=N not given")?,
            failures: failures.context("failures=N not given")?,
            bug,
        })
    }
}

async fn serve(settings: &Settings) -> Result<()> {
    let template =
        std::env::var(TEMPLATE_URL).with_context(|| format!("{TEMPLATE_URL} not set"))?;
    let database = Database::copy(&template).await?;
    let served = answer_all(settings, &database).await;
    let dropped = database.drop().await;
    served.and(dropped)
}

async fn answer_all(settings: &Settings, database: &Database) -> Result<()> {
    let mut drive = Drive::new(settings, database.url.clone()).await?;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let reply = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => drive.reset().await.map(|()| "took"),
            Some("step") => drive.step(&request).await,
            _ => bail!("unknown request {request}"),
        };
        let reply = match reply {
            Ok(outcome) => drive
                .state()
                .await
                .map(|state| json!({ "outcome": outcome, "state": state })),
            Err(error) => Err(error),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{reply}")?;
        stdout.flush()?;
    }
    drive.stop().await
}

/// A copy of the migrated database, for this process alone.
struct Database {
    server: String,
    name: String,
    url: String,
}

impl Database {
    async fn copy(template: &str) -> Result<Self> {
        let mut url = reqwest::Url::parse(template)?;
        let from = url.path().trim_start_matches('/').to_owned();
        let name = format!("bitmagnet_batch_drive_{}", std::process::id());
        url.set_path("/postgres");
        let server = url.to_string();
        url.set_path(&format!("/{name}"));
        let mut admin = PgConnection::connect(&server).await?;
        // One statement each: neither runs in a transaction.
        for statement in [
            format!(r#"DROP DATABASE IF EXISTS "{name}" WITH (FORCE)"#),
            format!(r#"CREATE DATABASE "{name}" TEMPLATE "{from}""#),
        ] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .with_context(|| format!("copy {from}"))?;
        }
        Ok(Self {
            server,
            name,
            url: url.to_string(),
        })
    }

    async fn drop(self) -> Result<()> {
        let mut admin = PgConnection::connect(&self.server).await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"DROP DATABASE "{}" WITH (FORCE)"#,
            self.name
        )))
        .execute(&mut admin)
        .await?;
        Ok(())
    }
}

/// A `process_torrent` job that a worker has claimed and that has read its torrents.
struct Running {
    finish: oneshot::Sender<()>,
    claim: Claim,
}

type Claim = JoinHandle<Result<AdmittedConsumeOutcome, QueuePgError>>;

struct Drive {
    url: String,
    pool: PgPool,
    store: QueueStore,
    /// Holds the barrier's lock.
    barrier: PgConnection,
    worker: Option<Child>,
    running: BTreeMap<u64, Running>,
    /// For each batch, the version of the torrents when it was requested.
    requested: BTreeMap<String, u64>,
    /// For each page, the newest version that one of its jobs has read.
    read: BTreeMap<u64, u64>,
    disturbed: BTreeSet<u64>,
    kills: u64,
    failures: u64,
    most_kills: u64,
    most_failures: u64,
}

impl Drive {
    async fn new(settings: &Settings, url: String) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(12)
            .connect(&url)
            .await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE public.drive_fault (); \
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
        let mut barrier = PgConnection::connect(&url).await?;
        lock(&mut barrier).await?;
        Ok(Self {
            store: QueueStore::new(pool.clone()),
            url,
            pool,
            barrier,
            worker: None,
            running: BTreeMap::new(),
            requested: BTreeMap::new(),
            read: BTreeMap::new(),
            disturbed: BTreeSet::new(),
            kills: 0,
            failures: 0,
            most_kills: settings.kills,
            most_failures: settings.failures,
        })
    }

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
        sqlx::raw_sql("TRUNCATE queue_jobs, torrents CASCADE")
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

    async fn step(&mut self, request: &Value) -> Result<&'static str> {
        let action = request["action"].as_str().unwrap_or_default();
        let args = &request["args"];
        let row = || -> Result<(String, u64)> {
            Ok((
                args[0][0].as_str().context("a batch")?.to_owned(),
                args[0][1].as_u64().context("a chunk")?,
            ))
        };
        let took = match action.rsplit("::").next().unwrap_or_default() {
            "start" => self.start(args[0].as_str().context("a batch")?).await?,
            "run" => self.run(row()?).await?,
            "fail" => self.fail(row()?).await?,
            "settle" => self.settle().await?,
            "crash" => self.crash().await?,
            "begin" => self.begin(args[0].as_u64().context("a page")?).await?,
            "finish" => self.finish(args[0].as_u64().context("a page")?).await?,
            _ => return Ok("unsupported"),
        };
        Ok(if took { "took" } else { "refused" })
    }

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
        if self.at_barrier().await? {
            return Ok(false);
        }
        let Some(job) = self.batch_jobs().await?.remove(row) else {
            return Ok(false);
        };
        self.make_due(PROCESS_TORRENT_BATCH, Some(&job.id)).await?;
        if self.worker.is_none() {
            self.worker = Some(spawn_worker(&self.url)?);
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

    async fn run(&mut self, row: (String, u64)) -> Result<bool> {
        let before = self.waiting_pages().await?;
        if !self.claim_batch(&row).await? {
            return Ok(false);
        }
        let after = self.waiting_pages().await?;
        for (page, job) in &before {
            if after.get(page) != Some(job) {
                self.disturbed.insert(*page);
            }
        }
        // Some of the new jobs fail once and wait for their retry: the usual leftover.
        for page in after.keys().filter(|page| !before.contains_key(page)) {
            if page % 2 == 1 {
                self.put_back(*page).await?;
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
        let took = self.claim_batch(&row).await;
        sqlx::raw_sql("TRUNCATE drive_fault")
            .execute(&self.pool)
            .await?;
        if !took? {
            return Ok(false);
        }
        self.failures += 1;
        if let Some(job) = self.batch_jobs().await?.get(&row) {
            ensure!(!job.due, "a failed job is due again at once");
        }
        Ok(true)
    }

    async fn settle(&mut self) -> Result<bool> {
        if !self.at_barrier().await? {
            return Ok(false);
        }
        // Not the next chunk's job yet: that is a step of its own.
        self.make_due(PROCESS_TORRENT_BATCH, None).await?;
        let (id, ran_at) = self.claimed_batch_job().await?;
        self.unlock().await?;
        self.wait_until("the worker did not settle", async |drive| {
            Ok(drive.runs_of(&id).await? != ran_at)
        })
        .await?;
        lock(&mut self.barrier).await?;
        Ok(true)
    }

    async fn crash(&mut self) -> Result<bool> {
        if self.kills == self.most_kills || !self.at_barrier().await? {
            return Ok(false);
        }
        self.make_due(PROCESS_TORRENT_BATCH, None).await?;
        self.kill().await?;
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
        .await?;
        lock(&mut self.barrier).await
    }

    /// A worker claims the page's job and reads its torrents.
    async fn begin(&mut self, page: u64) -> Result<bool> {
        let (read, mut reads) = mpsc::unbounded_channel();
        let (finish, finished) = oneshot::channel();
        let pool = self.pool.clone();
        let mut claim = self
            .claim_page(page, move |payload| async move {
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
                ensure!(claimed == Some(page), "claimed page {claimed:?}, not {page}");
                let newest = self.read.entry(page).or_default();
                *newest = version.max(*newest);
                self.running.insert(page, Running { finish, claim });
                Ok(true)
            }
            outcome = &mut claim => match outcome?? {
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => Ok(false),
                other => bail!("page {page} ended before it began: {other:?}"),
            },
        }
    }

    async fn finish(&mut self, page: u64) -> Result<bool> {
        let Some(job) = self.running.remove(&page) else {
            return Ok(false);
        };
        let _ = job.finish.send(());
        match job.claim.await?? {
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. }) => Ok(true),
            other => bail!("page {page} did not settle: {other:?}"),
        }
    }

    /// The page's job fails before it reads anything, and waits for its retry.
    async fn put_back(&self, page: u64) -> Result<()> {
        let claim = self
            .claim_page(page, |_| async { JobVerdict::Fail("drive".to_owned()) })
            .await?;
        match claim.await?? {
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { .. }) => Ok(()),
            other => bail!("page {page} was not put back: {other:?}"),
        }
    }

    /// The queue's real claim, with no other page due.
    async fn claim_page<H, Fut>(&self, page: u64, handler: H) -> Result<Claim>
    where
        H: FnOnce(String) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = JobVerdict> + Send + 'static,
    {
        let id = self
            .jobs(PROCESS_TORRENT)
            .await?
            .into_iter()
            .find(|job| job.active && page_of(&job.payload) == Some(page))
            .map(|job| job.id);
        self.make_due(PROCESS_TORRENT, id.as_deref()).await?;
        let store = self.store.clone();
        Ok(tokio::spawn(async move {
            let admission = ProcessTorrentAdmission::Sole;
            store
                .consume_admitted_process_torrent_with(admission, &[], None, |job| {
                    handler(job.payload)
                })
                .await
        }))
    }

    async fn state(&self) -> Result<Value> {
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
            // The whole payload, from what was asked for and not from the planner.
            let page = page_of(&job.payload)
                .with_context(|| format!("not a page of the request: {}", job.payload))?;
            ensure!(
                job.priority == 4,
                "priority {} on page {page}",
                job.priority
            );
            if job.active {
                ensure!(pages.insert(page), "two active jobs for page {page}");
            }
        }
        let locked = self.locked(PROCESS_TORRENT).await?;
        let running: Vec<_> = locked
            .iter()
            .filter_map(|job| page_of(&job.payload))
            .collect();

        let phase = if self.at_barrier().await? {
            let claimed = self.locked(PROCESS_TORRENT_BATCH).await?;
            let [job] = claimed.as_slice() else {
                bail!(
                    "the worker waits to settle, with {} jobs claimed",
                    claimed.len()
                );
            };
            json!({ "Inserted": { "row": row_of(&job.payload)? } })
        } else {
            json!("Idle")
        };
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
            "phase": phase,
            "crashes": self.kills,
            "failures": self.failures,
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

    /// The whole row of each active `process_torrent` job, by page.
    async fn waiting_pages(&self) -> Result<BTreeMap<u64, String>> {
        Ok(self
            .jobs(PROCESS_TORRENT)
            .await?
            .into_iter()
            .filter(|job| job.active)
            .filter_map(|job| Some((page_of(&job.payload)?, job.whole)))
            .collect())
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
    status: String,
    payload: String,
    priority: i32,
    ran_at: Option<String>,
    whole: String,
    active: bool,
    due: bool,
    /// The runs that failed so far. The table counts retries, and starts one after the first.
    failures: i64,
}

const JOBS: &str = "\
SELECT id, status::text, payload::text, priority, ran_at::text, retries::bigint, \
       to_jsonb(queue_jobs)::text AS whole, run_after <= clock_timestamp() AS due \
FROM queue_jobs WHERE queue = $1";

impl Job {
    fn read(row: &sqlx::postgres::PgRow) -> Result<Self> {
        let status: String = row.try_get("status")?;
        let retries: i64 = row.try_get("retries")?;
        Ok(Self {
            id: row.try_get("id")?,
            payload: row.try_get("payload")?,
            priority: row.try_get("priority")?,
            ran_at: row.try_get("ran_at")?,
            whole: row.try_get("whole")?,
            due: row.try_get("due")?,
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
    (0..CHUNKS * CHUNK).find(|page| {
        let torrents = page * PAGE_SIZE + 1..=((page + 1) * PAGE_SIZE).min(TORRENTS);
        payload
            == json!({
                "ClassifierWorkflow": "driven",
                "ClassifierFlags": { "apis_enabled": false },
                "InfoHashes": torrents.map(hash).collect::<Vec<_>>(),
            })
    })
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
    let mut dsn = reqwest::Url::parse(url)?;
    dsn.query_pairs_mut()
        .append_pair("application_name", WORKER_NAME);
    Command::new(env!("CARGO_BIN_EXE_bitmagnet-process-torrent-batch"))
        .args(["--postgres-dsn", dsn.as_str()])
        .args(["--check-interval-seconds", "1"])
        .stdin(Stdio::null())
        // Spock talks to the driver on stdout.
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .context("start the batch worker")
}

/// The mistakes that the tests in the spec must catch, made in the function that inserts.
async fn misconfigure(bug: &str, pool: &PgPool) -> Result<()> {
    const SKIP: &str = "ON CONFLICT (fingerprint) WHERE status IN ('pending', 'retry') DO NOTHING";
    let instead = match bug {
        "strict-insert" => "",
        "resets-active" => {
            "ON CONFLICT (fingerprint) WHERE status IN ('pending', 'retry') \
             DO UPDATE SET status = 'pending', retries = 0, run_after = EXCLUDED.run_after"
        }
        _ => bail!("unknown bug {bug:?}"),
    };
    let function: String = sqlx::query_scalar(
        "SELECT pg_get_functiondef('public.process_torrent_batch_enqueue_plan'::regproc)",
    )
    .fetch_one(pool)
    .await?;
    ensure!(function.contains(SKIP), "the function no longer has {SKIP}");
    sqlx::raw_sql(sqlx::AssertSqlSafe(function.replace(SKIP, instead)))
        .execute(pool)
        .await?;
    Ok(())
}
