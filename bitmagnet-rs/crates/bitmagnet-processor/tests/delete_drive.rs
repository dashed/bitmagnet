//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/delete_jobs.spock` with the real sole worker, on
//! PostgreSQL. `docs/dev/rust-rewrite/spec/drive-delete-worker.sh` starts it.
//!
//! What is real: `ProcessTorrentWorker::run_once` with its claim, loader,
//! classifier, writer, retries and settle, and the persistent blocking manager.
//! What stands in: TMDB, which fails every request, and the driver decides
//! which job is due, so that the worker takes the one that spock named.
//!
//! The driver stops the worker only from outside, with PostgreSQL:
//!
//! - It locks `torrent_hints`. The worker reads that table after it has taken
//!   its snapshot of a job's torrents, so what is written then is news to it.
//! - A trigger on the settle waits for a lock that the driver holds.
//! - Two other triggers make a commit or a settle fail. A flush between two
//!   jobs fails because the filter's table is gone for the moment.
//!
//! The driver calls the flush itself, as the worker's loop does when it is due.
//! A flush's reply is lost because the driver gives up on it while its commit
//! waits for that same lock, as the worker does after its flush timeout.
//!
//! Every reply is read back from the database. The driver keeps no copy of the
//! model's state. It remembers only what the database forgets: the changes and
//! the failures it caused.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use async_trait::async_trait;
use bitmagnet_blocking::{BlockingFinalizeOutcome, BlockingFinalizer as _, BlockingManager};
use bitmagnet_bloom::{StableBloomFilter, StableBloomGeometry};
use bitmagnet_classifier::resolver::tmdb;
use bitmagnet_classifier::{ContentResolver, ContentResultItem, ResolveError};
use bitmagnet_model::{Content, ContentType, InfoHash};
use bitmagnet_processor::{Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig};
use bitmagnet_queue::{
    process_torrent_job, ActiveJobInsertReceipt, AdmittedConsumeOutcome, ConsumeOutcome,
    ProcessTorrentParams, ProtocolId, QueueJobOptions, QueueStore,
};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection as _, PgConnection, PgPool, Row as _};
use tokio::task::JoinHandle;

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_PROCESSOR_TEST_DATABASE_URL";

// The model's constants, for the steps that it does not allow.
const JOBS: usize = 1;
const FAILED_COMMITS: u64 = 1;
const FAILED_SETTLES: u64 = 1;

/// The model's torrents and kinds, and the name that makes a torrent of a kind.
const TORRENTS: [&str; 3] = ["a", "b", "c"];
const KINDS: [(&str, &str); 3] = [
    ("Banned", "Synthetic paedo marker.txt"),
    ("Plain", "Synthetic Story.m4b"),
    ("Broken", "Unknown Picture 2004 720p WEB-DL x264-GRP.mkv"),
];

const WORKER: &str = "drive-delete-worker";
const BARRIER: i64 = 0x0de1_e7e5;
const TIMEOUT: Duration = Duration::from_secs(60);

fn main() -> Result<()> {
    // `cargo test` runs this too. Only spock talks to it.
    let Ok(variant) = std::env::var("SPOCK_DRIVE_DELETES") else {
        println!("SPOCK_DRIVE_DELETES not set: run by spock test");
        return Ok(());
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(serve(&variant))
}

async fn serve(variant: &str) -> Result<()> {
    let template =
        std::env::var(TEMPLATE_URL).with_context(|| format!("{TEMPLATE_URL} not set"))?;
    let mut url = reqwest::Url::parse(&template)?;
    let from = url.path().trim_start_matches('/').to_owned();
    let copy = format!("bitmagnet_delete_drive_{}", std::process::id());
    url.set_path("/postgres");
    let mut admin = PgConnection::connect(url.as_str()).await?;
    // Neither statement runs in a transaction.
    let drop = format!(r#"DROP DATABASE IF EXISTS "{copy}" WITH (FORCE)"#);
    let create = format!(r#"CREATE DATABASE "{copy}" TEMPLATE "{from}""#);
    for statement in [&drop, &create] {
        execute(&mut admin, statement).await?;
    }
    url.set_path(&format!("/{copy}"));
    let answered = answer_all(variant, url.as_str()).await;
    execute(&mut admin, &drop).await?;
    answered
}

async fn execute(connection: &mut PgConnection, sql: &str) -> Result<()> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(connection)
        .await
        .with_context(|| sql.to_owned())?;
    Ok(())
}

async fn answer_all(variant: &str, url: &str) -> Result<()> {
    let mut drive = Drive::new(variant, url).await?;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let outcome = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => drive.reset(request["seed"].as_u64()).await.map(|()| "took"),
            Some("step") => drive.step(&request).await,
            _ => bail!("unknown request {request}"),
        };
        let reply = match outcome {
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
    drive.release_worker().await
}

/// TMDB and the local search are down.
struct Down;

fn down<T>() -> Result<T, ResolveError> {
    Err(ResolveError::Tmdb("operation timed out".to_owned()))
}

#[async_trait]
impl ContentResolver for Down {
    async fn content_by_id(
        &self,
        _: ContentType,
        _: &str,
        _: &str,
    ) -> Result<Option<Content>, ResolveError> {
        down()
    }

    async fn content_by_search(
        &self,
        _: ContentType,
        _: &str,
        _: Option<u16>,
    ) -> Result<Vec<ContentResultItem>, ResolveError> {
        down()
    }

    async fn tmdb_find_by_external_id(
        &self,
        _: &tmdb::FindByIdRequest,
    ) -> Result<tmdb::FindByIdResponse, ResolveError> {
        down()
    }

    async fn tmdb_movie_details(
        &self,
        _: &tmdb::MovieDetailsRequest,
    ) -> Result<Option<tmdb::MovieDetailsResponse>, ResolveError> {
        down()
    }

    async fn tmdb_tv_details(
        &self,
        _: &tmdb::TvDetailsRequest,
    ) -> Result<Option<tmdb::TvDetailsResponse>, ResolveError> {
        down()
    }

    async fn tmdb_search_movie(
        &self,
        _: &tmdb::SearchMovieRequest,
    ) -> Result<tmdb::SearchMovieResponse, ResolveError> {
        down()
    }

    async fn tmdb_search_tv(
        &self,
        _: &tmdb::SearchTvRequest,
    ) -> Result<tmdb::SearchTvResponse, ResolveError> {
        down()
    }
}

type Poll = JoinHandle<Result<AdmittedConsumeOutcome, String>>;

/// Where the worker is stopped.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stopped {
    /// It has read the torrents, and waits for `torrent_hints`.
    Reading,
    /// It has committed what it writes, and waits to settle.
    Settling,
}

struct Drive {
    pool: PgPool,
    store: QueueStore,
    worker: Arc<ProcessTorrentWorker>,
    manager: BlockingManager,
    /// Each operation of the manager flushes what it has in memory.
    flushes: bool,
    poll: Option<Poll>,
    /// Holds the lock that the settle waits for.
    barrier: PgConnection,
    /// Holds the lock on `torrent_hints` while the worker is at [`Stopped::Reading`],
    /// in the transaction that has the changes.
    reader: PgConnection,
    /// The persisted filter after the last step that can write it.
    filter: Option<StableBloomFilter>,
    /// Sets the info hashes of a run apart.
    run: u32,
    changes: u64,
    failed_commits: u64,
    failed_settles: u64,
    lost_replies: u64,
}

impl Drive {
    /// `variant` says when the worker flushes, and what is broken on purpose.
    async fn new(variant: &str, url: &str) -> Result<Self> {
        let mut words = variant.split_whitespace();
        let max_flush_wait = match words.next() {
            Some("flush") => Duration::ZERO,
            Some("buffer") => Duration::from_secs(86_400),
            other => bail!("flush or buffer, not {other:?}"),
        };
        // This trigger drops a deletion by the worker without an error.
        let swallows = match words.next() {
            None => "false",
            Some("deletes-nothing") => "true",
            // Go's rule, and the worker's before #47.
            Some("needs-a-neighbour") => {
                "NOT EXISTS (SELECT FROM torrent_contents WHERE xmin = pg_current_xact_id()::xid)"
            }
            Some(other) => bail!("unknown variant {other}"),
        };
        let options: PgConnectOptions = url.parse()?;
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options.clone())
            .await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE drive_fault (what text); \
             CREATE FUNCTION drive_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               IF current_setting('application_name') = '{WORKER}' AND {swallows} THEN \
                 RETURN NULL; \
               END IF; \
               RETURN OLD; END $$; \
             CREATE TRIGGER drive_delete BEFORE DELETE ON torrents FOR EACH ROW \
               EXECUTE FUNCTION drive_delete(); \
             CREATE FUNCTION drive_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               IF current_setting('application_name') = '{WORKER}' \
                  AND EXISTS (SELECT FROM drive_fault WHERE what = 'commit') THEN \
                 RAISE EXCEPTION 'drive: this commit fails'; \
               END IF; \
               IF current_setting('application_name') = '{WORKER}' \
                  AND EXISTS (SELECT FROM drive_fault WHERE what = 'lose') THEN \
                 PERFORM pg_advisory_xact_lock_shared({BARRIER}); \
               END IF; \
               RETURN NULL; END $$; \
             CREATE CONSTRAINT TRIGGER drive_commit AFTER DELETE ON torrents \
               DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION drive_commit(); \
             CREATE FUNCTION drive_settle() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               PERFORM pg_advisory_xact_lock_shared({BARRIER}); \
               IF EXISTS (SELECT FROM drive_fault WHERE what = 'settle') THEN \
                 RAISE EXCEPTION 'drive: this settle fails'; \
               END IF; \
               RETURN NEW; END $$; \
             CREATE TRIGGER drive_settle BEFORE UPDATE ON queue_jobs FOR EACH ROW \
               WHEN (NEW.status = 'processed') EXECUTE FUNCTION drive_settle()"
        )))
        .execute(&pool)
        .await
        .context("install the triggers")?;

        let worker_pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options.clone().application_name(WORKER))
            .await?;
        let manager = BlockingManager::with_max_flush_wait(worker_pool.clone(), max_flush_wait);
        // A manager's first block always flushes.
        manager
            .block(&["ff".repeat(20).parse()?], true)
            .await
            .context("the first flush")?;
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(worker_pool),
            Materializer::from_core_with_resolver(
                Arc::new(Down),
                tokio::runtime::Handle::current(),
            )?,
            Arc::new(manager.clone()),
            ProcessTorrentWorkerConfig {
                sole: true,
                ..ProcessTorrentWorkerConfig::default()
            },
        );
        let mut barrier = PgConnection::connect_with(&options).await?;
        lock_barrier(&mut barrier).await?;
        Ok(Self {
            store: QueueStore::new(pool.clone()),
            pool,
            worker: Arc::new(worker),
            manager,
            flushes: max_flush_wait.is_zero(),
            poll: None,
            barrier,
            reader: PgConnection::connect_with(&options).await?,
            filter: None,
            run: 0,
            changes: 0,
            failed_commits: 0,
            failed_settles: 0,
            lost_replies: 0,
        })
    }

    /// Lets the worker end the job it has.
    async fn release_worker(&mut self) -> Result<()> {
        sqlx::raw_sql("TRUNCATE drive_fault")
            .execute(&self.pool)
            .await?;
        if self.poll.is_none() {
            return Ok(());
        }
        if self.stopped().await? == Some(Stopped::Reading) {
            execute(&mut self.reader, "COMMIT").await?;
        }
        let _ = self.pass_barrier().await?;
        Ok(())
    }

    /// A new run. Its seed picks what each torrent is, so 27 of them have every mix.
    async fn reset(&mut self, seed: Option<u64>) -> Result<()> {
        self.release_worker().await?;
        sqlx::raw_sql("TRUNCATE queue_jobs, torrents, deleted_torrents CASCADE")
            .execute(&self.pool)
            .await?;
        self.run += 1;
        let mut mix = seed.context("a seed")?;
        for torrent in TORRENTS {
            let kinds = KINDS.len() as u64;
            let (_, name) = KINDS[usize::try_from(mix % kinds)?];
            write_torrent(&mut *self.pool.acquire().await?, &self.hash(torrent), name).await?;
            mix /= kinds;
        }
        self.filter = self.persisted_filter().await?;
        (self.changes, self.lost_replies) = (0, 0);
        (self.failed_commits, self.failed_settles) = (0, 0);
        Ok(())
    }

    fn hash(&self, torrent: &str) -> String {
        format!("{:08x}{:0>32}", self.run, torrent)
    }

    fn torrent(&self, hash: &str) -> Result<&'static str> {
        TORRENTS
            .into_iter()
            .find(|torrent| self.hash(torrent) == hash)
            .with_context(|| format!("{hash} is no torrent of this run"))
    }

    async fn step(&mut self, request: &Value) -> Result<&'static str> {
        let action = request["action"].as_str().unwrap_or_default();
        let args = &request["args"];
        let job = || -> Result<BTreeSet<String>> { Ok(serde_json::from_value(args[0].clone())?) };
        let stopped = self.stopped().await?;
        let took = match (action.rsplit("::").next().unwrap_or_default(), stopped) {
            ("enqueue", None) => self.enqueue(&job()?).await?,
            ("read_job", None) => self.read_job(&job()?).await?,
            ("change", None | Some(Stopped::Reading)) => {
                let torrent = args[0].as_str().context("a torrent")?;
                self.change(torrent, args[1].as_str().context("a kind")?, stopped)
                    .await?
            }
            ("flush", None) => self.flush().await?,
            ("fail_to_flush", None) => self.fail_to_flush().await?,
            ("lose_a_flush", None) => {
                self.lose_a_flush().await?;
                true
            }
            ("write", Some(Stopped::Reading)) => {
                self.write().await?;
                true
            }
            ("fail_to_write", Some(Stopped::Reading)) => self.fail_to_write().await?,
            ("settle", Some(Stopped::Settling)) => match self.pass_barrier().await? {
                Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. })) => true,
                other => bail!("the job did not settle: {other:?}"),
            },
            ("fail_to_settle", Some(Stopped::Settling)) => self.fail_to_settle().await?,
            (
                "enqueue" | "read_job" | "change" | "flush" | "fail_to_flush" | "lose_a_flush"
                | "write" | "fail_to_write" | "settle" | "fail_to_settle",
                _,
            ) => false,
            _ => return Ok("unsupported"),
        };
        Ok(if took { "took" } else { "refused" })
    }

    async fn enqueue(&mut self, job: &BTreeSet<String>) -> Result<bool> {
        if job.is_empty() || self.jobs().await?.iter().filter(|job| job.active).count() >= JOBS {
            return Ok(false);
        }
        let params = ProcessTorrentParams {
            info_hashes: job
                .iter()
                .map(|torrent| ProtocolId::from_hex(&self.hash(torrent)))
                .collect::<Result<_, _>>()?,
            ..ProcessTorrentParams::default()
        };
        // Not due before spock names it.
        let options = QueueJobOptions::default().with_delay(Duration::from_secs(86_400));
        let receipt = self
            .store
            .insert_job_idempotent(&process_torrent_job(&params, options)?)
            .await?;
        Ok(matches!(receipt, ActiveJobInsertReceipt::Inserted { .. }))
    }

    /// Lets the worker claim this job, and waits until it has read the torrents.
    async fn read_job(&mut self, job: &BTreeSet<String>) -> Result<bool> {
        let jobs = self.jobs().await?;
        let Some(job) = jobs
            .iter()
            .find(|row| row.active && row.torrents.iter().map(|t| (*t).to_owned()).eq(job.clone()))
        else {
            return Ok(false);
        };
        sqlx::query(
            "UPDATE queue_jobs SET run_after = clock_timestamp() \
             + CASE WHEN id = $1 THEN interval '-1 second' ELSE interval '1 day' END \
             WHERE status IN ('pending', 'retry')",
        )
        .bind(&job.id)
        .execute(&self.pool)
        .await?;
        execute(
            &mut self.reader,
            "BEGIN; LOCK TABLE torrent_hints IN ACCESS EXCLUSIVE MODE",
        )
        .await?;
        let worker = Arc::clone(&self.worker);
        self.poll = Some(tokio::spawn(async move {
            worker.run_once().await.map_err(|error| error.to_string())
        }));
        self.run_to_a_stop().await?;
        ensure!(
            self.stopped().await? == Some(Stopped::Reading),
            "the worker ended before it had read the torrents"
        );
        Ok(true)
    }

    /// What the worker has read of its job's torrents, and which of them were
    /// written since. What was written is not committed before the worker goes
    /// on, so everyone else still sees what the worker does.
    async fn read(&mut self) -> Result<BTreeMap<String, Read>> {
        let mut read = BTreeMap::new();
        for torrent in self.claimed().await? {
            let hash = self.hash(&torrent);
            let mut others = self.pool.acquire().await?;
            let row = Read {
                was: kind_of(&mut others, &hash).await?,
                is: kind_of(&mut self.reader, &hash).await?,
                touched: version_of(&mut others, &hash).await?
                    != version_of(&mut self.reader, &hash).await?,
            };
            read.insert(torrent, row);
        }
        Ok(read)
    }

    /// Someone else writes a torrent: one that the worker has read to delete it,
    /// or any between two jobs.
    async fn change(
        &mut self,
        torrent: &str,
        kind: &str,
        stopped: Option<Stopped>,
    ) -> Result<bool> {
        let hash = self.hash(torrent);
        let is = if stopped.is_some() {
            match self.read().await?.get(torrent) {
                Some(row) if row.was == "Banned" => row.is,
                _ => return Ok(false),
            }
        } else {
            kind_of(&mut self.reader, &hash).await?
        };
        let changes = if self.flushes { 2 } else { 1 };
        if self.changes >= changes || (is, kind) == ("Gone", "Gone") {
            return Ok(false);
        }
        if kind == "Gone" {
            sqlx::query("DELETE FROM torrents WHERE info_hash = decode($1, 'hex')")
                .bind(&hash)
                .execute(&mut self.reader)
                .await?;
        } else {
            let mut kinds = KINDS.into_iter();
            let (_, name) = kinds.find(|(of, _)| *of == kind).context("a kind")?;
            write_torrent(&mut self.reader, &hash, name).await?;
        }
        self.changes += 1;
        Ok(true)
    }

    async fn flush(&mut self) -> Result<bool> {
        let flushed = self.manager.finalize().await?;
        self.filter = self.persisted_filter().await?;
        Ok(flushed != BlockingFinalizeOutcome::NothingPending)
    }

    async fn fail_to_flush(&mut self) -> Result<bool> {
        if self.failed_commits >= FAILED_COMMITS {
            return Ok(false);
        }
        let rename = "ALTER TABLE bloom_filters RENAME TO bloom_filters_away";
        sqlx::raw_sql(rename).execute(&self.pool).await?;
        let flushed = self.manager.finalize().await;
        let rename = "ALTER TABLE bloom_filters_away RENAME TO bloom_filters";
        sqlx::raw_sql(rename).execute(&self.pool).await?;
        match flushed {
            Ok(BlockingFinalizeOutcome::NothingPending) => Ok(false),
            Ok(flushed) => bail!("the flush did not fail: {flushed:?}"),
            Err(_) => {
                self.failed_commits += 1;
                Ok(true)
            }
        }
    }

    /// Needs a waiting hash whose torrent the flush deletes. Its commit is what
    /// the trigger stops.
    async fn lose_a_flush(&mut self) -> Result<()> {
        self.fail_next("lose").await?;
        let manager = self.manager.clone();
        let mut flush = manager.finalize();
        while self.stopped().await?.is_none() {
            tokio::select! {
                flushed = &mut flush => bail!("the flush did not wait: {flushed:?}"),
                () = tokio::time::sleep(Duration::from_millis(2)) => {}
            }
        }
        // Nobody polls the flush from here on, so nobody hears of its commit.
        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(BARRIER)
            .execute(&mut self.barrier)
            .await?;
        // Returns once the commit has let go of it.
        lock_barrier(&mut self.barrier).await?;
        drop(flush);
        self.fail_next("").await?;
        self.filter = self.persisted_filter().await?;
        self.lost_replies += 1;
        Ok(())
    }

    /// Lets the worker go on, until it wants to settle or has given the job back.
    async fn write(&mut self) -> Result<()> {
        execute(&mut self.reader, "COMMIT").await?;
        self.run_to_a_stop().await?;
        self.filter = self.persisted_filter().await?;
        if self.stopped().await?.is_some() {
            return Ok(());
        }
        match self.poll.take().context("a poll")?.await? {
            Ok(AdmittedConsumeOutcome::Settled(
                ConsumeOutcome::RetryScheduled { .. } | ConsumeOutcome::Failed { .. },
            )) => Ok(()),
            other => bail!("the job ended without a settle: {other:?}"),
        }
    }

    /// Needs a torrent whose deletion can fail: one that is there, and that no
    /// one has written since.
    async fn fail_to_write(&mut self) -> Result<bool> {
        let read = self.read().await?;
        let mut to_delete = (read.values()).filter(|row| row.was == "Banned" && row.is != "Gone");
        let deletes = to_delete.clone().count() > 0 && to_delete.all(|row| !row.touched);
        if !deletes || self.failed_commits >= FAILED_COMMITS {
            return Ok(false);
        }
        self.fail_next("commit").await?;
        self.write().await?;
        self.fail_next("").await?;
        self.failed_commits += 1;
        Ok(true)
    }

    async fn fail_to_settle(&mut self) -> Result<bool> {
        if self.failed_settles >= FAILED_SETTLES {
            return Ok(false);
        }
        self.fail_next("settle").await?;
        let ended = self.pass_barrier().await?;
        ensure!(ended.is_err(), "the settle did not fail: {ended:?}");
        self.fail_next("").await?;
        self.failed_settles += 1;
        Ok(true)
    }

    async fn fail_next(&self, what: &str) -> Result<()> {
        sqlx::raw_sql("TRUNCATE drive_fault")
            .execute(&self.pool)
            .await?;
        sqlx::query("INSERT INTO drive_fault VALUES ($1)")
            .bind(what)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Lets the worker settle, and says how its poll ended.
    async fn pass_barrier(&mut self) -> Result<Result<AdmittedConsumeOutcome, String>> {
        let poll = self.poll.take().context("a poll")?;
        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(BARRIER)
            .execute(&mut self.barrier)
            .await?;
        let ended = tokio::time::timeout(TIMEOUT, poll)
            .await
            .context("the worker did not end the job")??;
        lock_barrier(&mut self.barrier).await?;
        Ok(ended)
    }

    /// Waits until the worker is stopped, or its poll has ended.
    async fn run_to_a_stop(&self) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        while self.stopped().await?.is_none() {
            if self.poll.as_ref().context("a poll")?.is_finished() {
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "the worker did not stop");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok(())
    }

    async fn stopped(&self) -> Result<Option<Stopped>> {
        let waits: Option<String> = sqlx::query_scalar(
            "SELECT l.locktype FROM pg_locks l JOIN pg_stat_activity a USING (pid) \
             WHERE NOT l.granted AND a.application_name = $1 AND a.datname = current_database() \
             AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
             AND (l.locktype = 'advisory' OR l.relation = 'torrent_hints'::regclass) LIMIT 1",
        )
        .bind(WORKER)
        .fetch_optional(&self.pool)
        .await?;
        Ok(waits.map(|lock| match lock.as_str() {
            "advisory" => Stopped::Settling,
            _ => Stopped::Reading,
        }))
    }

    async fn state(&mut self) -> Result<Value> {
        let stopped = self.stopped().await?;
        let names = TORRENTS.map(|name| (name, self.hash(name)));
        let (mut read, mut touched) = (BTreeMap::new(), BTreeSet::new());
        if stopped == Some(Stopped::Reading) {
            for (name, row) in self.read().await? {
                read.insert(name.clone(), row.was);
                if row.touched {
                    touched.insert(name);
                }
            }
        }
        let jobs = self.jobs().await?;
        let mut active = BTreeMap::new();
        for job in jobs.iter().filter(|job| job.active) {
            let twice = active.insert(job.torrents.clone(), job.failed_runs);
            ensure!(twice.is_none(), "two active jobs for {:?}", job.torrents);
        }
        let failed: BTreeSet<_> = jobs
            .iter()
            .filter(|job| job.status == "failed")
            .flat_map(|job| job.torrents.clone())
            .collect();
        // What was written while the worker waits is not committed before it goes on.
        let mut others = self.pool.acquire().await?;
        let sees = if stopped == Some(Stopped::Reading) {
            &mut self.reader
        } else {
            &mut *others
        };
        let mut torrent = Vec::new();
        for (name, hash) in names {
            torrent.push(json!([name, kind_of(sees, &hash).await?]));
        }
        let audited = hashes(sees, "deleted_torrents").await?;
        let classified = hashes(sees, "torrent_contents").await?;
        let named = |hashes: Vec<String>| -> Result<BTreeSet<_>> {
            hashes.iter().map(|hash| self.torrent(hash)).collect()
        };
        let (mut filter, mut buffer) = (BTreeSet::new(), BTreeSet::new());
        for name in TORRENTS {
            if self.is_filtered(name)? {
                filter.insert(name);
            } else if !self.flushes {
                let hash: InfoHash = self.hash(name).parse()?;
                if self.manager.filter(&[hash]).await?.is_empty() {
                    buffer.insert(name);
                }
            }
        }
        let mut state = json!({
            "torrent": torrent,
            "jobs": active.into_iter().collect::<Vec<_>>(),
            "worker": match stopped {
                None => "Idle",
                Some(Stopped::Reading) => "Reading",
                Some(Stopped::Settling) => "Settling",
            },
            "claimed": self.claimed().await?,
            "read": read.into_iter().collect::<Vec<_>>(),
            "touched": touched,
            "classified": named(classified)?,
            "failed": failed,
            "audited": named(audited)?,
            "filter": filter,
            "changes": self.changes,
            "failed_commits": self.failed_commits,
            "failed_settles": self.failed_settles,
            "lost_replies": self.lost_replies,
        });
        // After a lost reply it can't tell a hash that waits from one in the filter.
        if !self.flushes && self.lost_replies == 0 {
            state["buffer"] = json!(buffer);
        }
        Ok(state)
    }

    async fn jobs(&self) -> Result<Vec<Job>> {
        let rows = sqlx::query(
            "SELECT id, status::text, payload::text, retries::bigint FROM queue_jobs ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let payload: Value = serde_json::from_str(row.try_get("payload")?)?;
                let hashes: Vec<String> = serde_json::from_value(payload["InfoHashes"].clone())?;
                let status: String = row.try_get("status")?;
                let retries: i64 = row.try_get("retries")?;
                Ok(Job {
                    id: row.try_get("id")?,
                    torrents: hashes
                        .iter()
                        .map(|hash| self.torrent(hash))
                        .collect::<Result<_>>()?,
                    active: status == "pending" || status == "retry",
                    failed_runs: if status == "retry" { retries + 1 } else { 0 },
                    status,
                })
            })
            .collect()
    }

    /// The torrents of the job that the worker holds.
    async fn claimed(&self) -> Result<BTreeSet<String>> {
        let mut tx = self.pool.begin().await?;
        let free: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM queue_jobs WHERE status IN ('pending', 'retry') \
             FOR UPDATE SKIP LOCKED",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.rollback().await?;
        let jobs = self.jobs().await?;
        let mut held = jobs
            .iter()
            .filter(|job| job.active && !free.contains(&job.id));
        let claimed = held.next();
        ensure!(held.next().is_none(), "the worker holds two jobs");
        Ok(claimed
            .into_iter()
            .flat_map(|job| job.torrents.iter().map(|torrent| (*torrent).to_owned()))
            .collect())
    }

    /// Whether the persisted filter has the torrent's hash.
    fn is_filtered(&self, torrent: &str) -> Result<bool> {
        let hash: InfoHash = self.hash(torrent).parse()?;
        Ok((self.filter.as_ref()).is_some_and(|filter| filter.test(hash.as_slice())))
    }

    async fn persisted_filter(&self) -> Result<Option<StableBloomFilter>> {
        let bytes: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT lo_get(oid) FROM bloom_filters WHERE key = 'blocked_torrents'",
        )
        .fetch_optional(&self.pool)
        .await?;
        let geometry = StableBloomGeometry::new(100_000_000, 2, 5, 49)?;
        Ok(bytes
            .map(|bytes| StableBloomFilter::from_bytes(&bytes, geometry))
            .transpose()?)
    }
}

/// A torrent of the job that the worker has read.
struct Read {
    was: &'static str,
    is: &'static str,
    touched: bool,
}

/// What the driver reads of a `queue_jobs` row.
struct Job {
    id: String,
    status: String,
    torrents: BTreeSet<&'static str>,
    active: bool,
    /// The table counts retries, and starts one after the first.
    failed_runs: i64,
}

/// The kind that a torrent's row makes it.
async fn kind_of(connection: &mut PgConnection, hash: &str) -> Result<&'static str> {
    let name: Option<String> =
        sqlx::query_scalar("SELECT name FROM torrents WHERE info_hash = decode($1, 'hex')")
            .bind(hash)
            .fetch_optional(connection)
            .await?;
    let Some(name) = name else {
        return Ok("Gone");
    };
    KINDS
        .into_iter()
        .find(|(_, of)| *of == name)
        .map(|(kind, _)| kind)
        .with_context(|| format!("no kind has the name {name}"))
}

/// PostgreSQL's version of a torrent's row.
async fn version_of(connection: &mut PgConnection, hash: &str) -> Result<Option<String>> {
    let version = "SELECT xmin::text FROM torrents WHERE info_hash = decode($1, 'hex')";
    let query = sqlx::query_scalar(version).bind(hash);
    Ok(query.fetch_optional(connection).await?)
}

async fn hashes(connection: &mut PgConnection, table: &str) -> Result<Vec<String>> {
    let sql = format!("SELECT DISTINCT encode(info_hash, 'hex') FROM {table}");
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_all(connection)
        .await?)
}

/// As a crawler does: a new row, or the old one written again.
async fn write_torrent(connection: &mut PgConnection, hash: &str, name: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
         updated_at) VALUES (decode($1, 'hex'), $2, 1000000000, false, 'single', now(), now()) \
         ON CONFLICT (info_hash) DO UPDATE SET name = excluded.name",
    )
    .bind(hash)
    .bind(name)
    .execute(connection)
    .await?;
    Ok(())
}

async fn lock_barrier(barrier: &mut PgConnection) -> Result<()> {
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(BARRIER)
        .execute(barrier)
        .await?;
    Ok(())
}
