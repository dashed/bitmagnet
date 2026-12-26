//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/stale_results.spock` with two real sole workers,
//! on PostgreSQL. `docs/dev/rust-rewrite/spec/drive-two-rust-workers.sh` starts
//! it.
//!
//! What is real: `ProcessTorrentWorker::run_once` of both, with its claim,
//! loader, classifier, writer and settle. What stands in: TMDB, which
//! knows nothing and fails what the driver says. The driver makes jobs due at
//! once, and gives each the model's number of retries.
//!
//! A worker stops at each [`Step`] of the model, at an advisory lock that the
//! driver holds. Triggers take it, so the worker is stopped by PostgreSQL in the
//! middle of its own statements and commits, and holds the locks that it holds
//! there. Whatever else is to go on meanwhile really has to get past them.
//!
//! Every reply is read back from the database. The driver remembers only what
//! that forgets: what a deleted torrent was, whose job is whose, and how often
//! it has written.

mod drive;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use async_trait::async_trait;
use bitmagnet_classifier::resolver::tmdb;
use bitmagnet_classifier::{ContentResolver, ContentResultItem, ResolveError};
use bitmagnet_model::{Content, ContentType};
use bitmagnet_processor::{Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig};
use bitmagnet_queue::{
    ensure_jobs_after_commit, fingerprint, process_torrent_job, AdmittedConsumeOutcome,
    ProcessTorrentParams, ProtocolId, QueueJobOptions, QueueStore, PROCESS_TORRENT,
};
use drive::{Database, Drive};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgRow};
use sqlx::{Connection as _, PgConnection, PgPool, Postgres, Row as _, Transaction};
use tokio::task::JoinHandle;

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_PROCESSOR_TEST_DATABASE_URL";
const WORKERS: [&str; 2] = ["First", "Second"];
/// The model's torrents, and the title of each.
const TORRENTS: [(&str, &str); 2] = [("a", "Synthetic Story"), ("b", "Unknown Picture")];
/// The model's kinds, and the hint that makes a torrent of each.
const HINTS: [(&str, &str); 2] = [("Movie", "movie"), ("Show", "tv_show")];
/// The classifier deletes a torrent for this in its name.
const BANNED: &str = "paedo";
/// How long a job may take in a run that is to be too slow. TMDB does not answer it.
const SLOW_JOB_TIMEOUT: Duration = Duration::from_millis(1_500);
const TIMEOUT: Duration = Duration::from_secs(60);

fn main() -> Result<()> {
    // `cargo test` runs this too. Only spock talks to it.
    let Ok(variant) = std::env::var("SPOCK_DRIVE_STALE") else {
        println!("SPOCK_DRIVE_STALE not set: run by spock test");
        return Ok(());
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(serve(&variant))
}

async fn serve(variant: &str) -> Result<()> {
    let mut database = Database::copy(TEMPLATE_URL, "bitmagnet_stale_drive").await?;
    let served = async {
        let program = database.roles("process_torrent.sql").await?;
        let mut workers = Workers::new(variant, &database.url, &program).await?;
        let answered = drive::answer(&mut workers).await;
        answered.and(workers.release().await)
    }
    .await;
    let dropped = database.drop().await;
    served.and(dropped)
}

async fn execute(connection: &mut PgConnection, sql: &str) -> Result<()> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(connection)
        .await
        .with_context(|| sql.to_owned())?;
    Ok(())
}

/// Where a worker is stopped. The numbers are those of the locks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// At its first request to TMDB, or if it needs none, before the first thing
    /// that it does with its answers.
    Asking = 1,
    /// In the commit of what it saves, or in the statement that deletes. After that
    /// one it takes the filter of blocked torrents, which the other worker may need.
    Writing,
    /// Before its first new job. If there is none, in the statement that marks its job,
    /// before the row changes. So nobody waits yet who wants to add the same one.
    Written,
    /// In that statement, for a job that failed.
    AllFailed,
}

/// As long as the driver holds this lock of a worker, PostgreSQL refuses what that one saves.
const REFUSES: i32 = 5;
/// What PostgreSQL says then: a text has a byte that its encoding doesn't have.
const NO_SUCH_BYTE: &str = "22021";
const CANCELLED: &str = "57014";

const STEPS: [Step; 4] = [Step::Asking, Step::Writing, Step::Written, Step::AllFailed];

/// `drive_stop_at` waits for the lock of a step, and keeps nothing. Only the
/// two workers' connections stop, for as long as spock takes to pick the next step.
/// The queue's own function inserts jobs without `public` in its search path.
const TRIGGERS: &str = "\
CREATE FUNCTION public.drive_stop_at(step int) RETURNS void LANGUAGE plpgsql \
SET lock_timeout = 0 AS $$ \
DECLARE worker int := array_position(ARRAY['drive-First', 'drive-Second'], \
                                     current_setting('application_name')); \
BEGIN \
  IF worker IS NOT NULL THEN \
    PERFORM pg_advisory_lock_shared(worker, step); \
    PERFORM pg_advisory_unlock_shared(worker, step); \
  END IF; \
END $$; \
CREATE FUNCTION drive_stop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
  PERFORM public.drive_stop_at(TG_ARGV[0]::int); \
  RETURN NEW; END $$; \
CREATE TRIGGER drive_new_job BEFORE INSERT ON queue_jobs \
  FOR EACH ROW EXECUTE FUNCTION drive_stop(3); \
CREATE CONSTRAINT TRIGGER drive_save AFTER INSERT OR UPDATE OR DELETE ON torrent_contents \
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION drive_stop(2); \
CREATE TRIGGER drive_delete AFTER DELETE ON torrents \
  FOR EACH ROW EXECUTE FUNCTION drive_stop(2); \
CREATE TRIGGER drive_done BEFORE UPDATE ON queue_jobs FOR EACH ROW \
  WHEN (NEW.status = 'processed') EXECUTE FUNCTION drive_stop(3); \
CREATE TRIGGER drive_failed BEFORE UPDATE ON queue_jobs FOR EACH ROW \
  WHEN (NEW.status IN ('retry', 'failed')) EXECUTE FUNCTION drive_stop(4)";

const REFUSAL: &str = "\
CREATE FUNCTION drive_refuse() RETURNS trigger LANGUAGE plpgsql AS $$ \
DECLARE worker int := array_position(ARRAY['drive-First', 'drive-Second'], \
                                     current_setting('application_name')); \
BEGIN \
  IF worker IS NOT NULL AND NOT pg_try_advisory_xact_lock_shared(worker, TG_ARGV[0]::int) THEN \
    RAISE EXCEPTION 'refused by the driver' USING ERRCODE = TG_ARGV[1]; \
  END IF; \
  RETURN NEW; END $$; \
CREATE TRIGGER drive_refuse BEFORE INSERT ON torrent_contents \
  FOR EACH ROW EXECUTE FUNCTION drive_refuse";

async fn stop_at_asking(connection: &mut PgConnection) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT drive_stop_at(1)")
        .execute(connection)
        .await
        .map(drop)
}

/// A worker's connections. In each poll it takes one to claim a job, and one to read
/// the torrents. It gets no other one before the driver lets it go on from
/// [`Step::Asking`]. `taken` counts them.
async fn worker_pool(options: PgConnectOptions, taken: &Arc<AtomicUsize>) -> Result<PgPool> {
    let counts = |taken: &Arc<AtomicUsize>| {
        let taken = Arc::clone(taken);
        move || taken.fetch_add(1, Ordering::SeqCst) >= 2
    };
    let (is_new, is_idle) = (counts(taken), counts(taken));
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(TIMEOUT)
        .after_connect(move |connection, _| {
            let stops = is_new();
            Box::pin(async move {
                if stops {
                    stop_at_asking(connection).await?;
                }
                Ok(())
            })
        })
        .before_acquire(move |connection, _| {
            let stops = is_idle();
            Box::pin(async move {
                if stops {
                    stop_at_asking(connection).await?;
                }
                Ok(true)
            })
        });
    Ok(pool.connect_with(options).await?)
}

/// TMDB and the local search know nothing.
struct Tmdb {
    pool: PgPool,
    failures: Arc<Mutex<Failures>>,
}

/// What TMDB fails to answer.
#[derive(Default)]
struct Failures {
    titles: BTreeSet<&'static str>,
    /// The worker has given up the run, and what is left of it is to end.
    all: bool,
}

impl Tmdb {
    async fn answer<T: Default>(&self, query: &str) -> Result<T, ResolveError> {
        if !self.failures.lock().expect("the failures").all {
            let failed = |error: sqlx::Error| ResolveError::Tmdb(error.to_string());
            // To get the connection is the stop.
            self.pool.acquire().await.map(drop).map_err(failed)?;
        }
        let failures = self.failures.lock().expect("the failures");
        if failures.all || failures.titles.iter().any(|title| query.contains(title)) {
            return Err(ResolveError::Tmdb("operation timed out".to_owned()));
        }
        Ok(T::default())
    }
}

#[async_trait]
impl ContentResolver for Tmdb {
    async fn content_by_id(
        &self,
        _: ContentType,
        _: &str,
        _: &str,
    ) -> Result<Option<Content>, ResolveError> {
        self.answer("").await
    }

    async fn content_by_search(
        &self,
        _: ContentType,
        _: &str,
        _: Option<u16>,
    ) -> Result<Vec<ContentResultItem>, ResolveError> {
        self.answer("").await
    }

    async fn tmdb_find_by_external_id(
        &self,
        _: &tmdb::FindByIdRequest,
    ) -> Result<tmdb::FindByIdResponse, ResolveError> {
        self.answer("").await
    }

    async fn tmdb_movie_details(
        &self,
        _: &tmdb::MovieDetailsRequest,
    ) -> Result<Option<tmdb::MovieDetailsResponse>, ResolveError> {
        self.answer("").await
    }

    async fn tmdb_tv_details(
        &self,
        _: &tmdb::TvDetailsRequest,
    ) -> Result<Option<tmdb::TvDetailsResponse>, ResolveError> {
        self.answer("").await
    }

    async fn tmdb_search_movie(
        &self,
        request: &tmdb::SearchMovieRequest,
    ) -> Result<tmdb::SearchMovieResponse, ResolveError> {
        self.answer(&request.query).await
    }

    async fn tmdb_search_tv(
        &self,
        request: &tmdb::SearchTvRequest,
    ) -> Result<tmdb::SearchTvResponse, ResolveError> {
        self.answer(&request.query).await
    }
}

/// A job as the model has it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Job {
    torrents: BTreeSet<&'static str>,
    rematch: bool,
    /// Jobs that ask for the same differ in this.
    copy: usize,
}

impl Job {
    fn json(&self) -> Value {
        json!({ "torrents": self.torrents, "rematch": self.rematch, "copy": self.copy })
    }
}

struct Side {
    name: &'static str,
    /// The first key of its locks.
    key: i32,
    pool: PgPool,
    /// The connections that the worker has taken in this poll.
    taken: Arc<AtomicUsize>,
    worker: Arc<ProcessTorrentWorker>,
    failures: Arc<Mutex<Failures>>,
    /// What TMDB fails in the run that the worker has now, if it is too slow.
    slow: Option<Arc<Mutex<Failures>>>,
    poll: Option<JoinHandle<Result<AdmittedConsumeOutcome, String>>>,
    has: Option<Job>,
}

impl Side {
    async fn new(index: usize, options: &PgConnectOptions) -> Result<Self> {
        let name = WORKERS[index];
        let taken = Arc::default();
        let options = options.clone().application_name(&format!("drive-{name}"));
        let pool = worker_pool(options, &taken).await?;
        let (worker, failures) = worker(&pool, ProcessTorrentWorkerConfig::default().job_timeout)?;
        Ok(Self {
            name,
            key: i32::try_from(index)? + 1,
            pool,
            taken,
            worker,
            failures,
            slow: None,
            poll: None,
            has: None,
        })
    }
}

fn worker(
    pool: &PgPool,
    job_timeout: Duration,
) -> Result<(Arc<ProcessTorrentWorker>, Arc<Mutex<Failures>>)> {
    let failures = Arc::default();
    let worker = ProcessTorrentWorker::new(
        QueueStore::new(pool.clone()),
        Materializer::from_core_with_resolver(
            Arc::new(Tmdb {
                pool: pool.clone(),
                failures: Arc::clone(&failures),
            }),
            tokio::runtime::Handle::current(),
        )?,
        ProcessTorrentWorkerConfig {
            sole: true,
            job_timeout,
            ..ProcessTorrentWorkerConfig::default()
        },
    );
    Ok((Arc::new(worker), failures))
}

struct Workers {
    pool: PgPool,
    options: PgConnectOptions,
    /// Before a worker writes, someone writes each of its torrents, and the
    /// driver does not say so.
    is_busy: bool,
    sides: [Side; 2],
    /// Holds the locks at which the workers stop.
    gates: PgConnection,
    /// The open transactions that add a source, by torrent.
    sources: BTreeMap<&'static str, PgConnection>,
    /// What each torrent was when it was last there.
    kinds: BTreeMap<&'static str, &'static str>,
    /// Sets the info hashes of a run apart.
    run: u32,
    max_retries: i32,
    counts: BTreeMap<&'static str, u32>,
}

/// What the model counts.
const COUNTS: [&str; 7] = [
    "asked",
    "touches",
    "sources_added",
    "failures",
    "crashes",
    "timeouts",
    "splits",
];

impl Workers {
    /// `variant` is the model's MAX_RETRIES, and perhaps `busy` or `is-cancelled`. The two
    /// workers connect with `program`, and the driver itself with `url`.
    async fn new(variant: &str, url: &str, program: &str) -> Result<Self> {
        let mut words = variant.split_whitespace();
        let max_retries = words.next().context("the number of retries")?.parse()?;
        let (is_busy, refusal) = match words.next() {
            None => (false, NO_SUCH_BYTE),
            Some("busy") => (true, NO_SUCH_BYTE),
            Some("is-cancelled") => (false, CANCELLED),
            Some(other) => bail!("unknown variant {other}"),
        };
        // A lock that is too strong must end the test, not hold it up.
        let impatient = |url: &str| {
            let options: PgConnectOptions = url.parse()?;
            anyhow::Ok(options.options([("lock_timeout", "10s")]))
        };
        let (options, program) = (impatient(url)?, impatient(program)?);
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options.clone())
            .await?;
        let refusal = format!("{REFUSAL}({REFUSES}, '{refusal}')");
        for triggers in [TRIGGERS, &refusal] {
            execute(&mut *pool.acquire().await?, triggers).await?;
        }
        let mut gates = PgConnection::connect_with(&options).await?;
        for key in 1..=2 {
            for step in STEPS.into_iter().filter(|step| *step != Step::Asking) {
                gate(&mut gates, "lock", key, step as i32).await?;
            }
        }
        Ok(Self {
            pool,
            is_busy,
            sides: [Side::new(0, &program).await?, Side::new(1, &program).await?],
            options,
            gates,
            sources: BTreeMap::new(),
            kinds: BTreeMap::new(),
            run: 0,
            max_retries,
            counts: BTreeMap::new(),
        })
    }

    /// Lets both workers end what they do.
    async fn release(&mut self) -> Result<()> {
        for (_, mut source) in std::mem::take(&mut self.sources) {
            execute(&mut source, "ROLLBACK").await?;
        }
        for index in 0..self.sides.len() {
            if self.sides[index].slow.is_some() {
                self.runs_out_of_time(index).await?;
            }
            while let Some(step) = self.stopped(index).await? {
                self.pass(index, step).await?;
            }
        }
        Ok(())
    }

    fn hash(&self, torrent: &str) -> String {
        format!("{:08x}{:0>32}", self.run, torrent)
    }

    fn torrent(&self, hash: &str) -> Result<&'static str> {
        TORRENTS
            .into_iter()
            .map(|(torrent, _)| torrent)
            .find(|torrent| self.hash(torrent) == hash)
            .with_context(|| format!("{hash} is no torrent of this run"))
    }

    /// What an importer or the crawler does in one transaction.
    async fn import(&self, torrents: &BTreeSet<&'static str>, kind: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for (torrent, title) in TORRENTS {
            if !torrents.contains(torrent) {
                continue;
            }
            let hash = self.hash(torrent);
            let name = name_of(title, kind == "Banned");
            let is_there: Option<String> =
                sqlx::query_scalar("SELECT name FROM torrents WHERE info_hash = decode($1, 'hex')")
                    .bind(&hash)
                    .fetch_optional(&mut *tx)
                    .await?;
            // An importer leaves the torrent alone if it is there.
            if is_there != Some(name.clone()) {
                write_torrent(&mut tx, &hash, &name).await?;
            }
            let hint = HINTS.into_iter().find(|(of, _)| *of == kind);
            sqlx::query(
                "INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at) \
                 VALUES (decode($1, 'hex'), $2, now(), now()) \
                 ON CONFLICT (info_hash) DO UPDATE \
                 SET content_type = excluded.content_type, updated_at = excluded.updated_at",
            )
            .bind(&hash)
            .bind(hint.map_or("movie", |(_, content_type)| content_type))
            .execute(&mut *tx)
            .await?;
        }
        self.enqueue(&mut tx, torrents, false).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn enqueue(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        torrents: &BTreeSet<&'static str>,
        rematch: bool,
    ) -> Result<()> {
        // As the worker's own jobs are, so that the same job has the same fingerprint.
        let params = ProcessTorrentParams {
            classify_mode: i32::from(rematch),
            classifier_workflow: "default".to_owned(),
            info_hashes: torrents
                .iter()
                .map(|torrent| ProtocolId::from_hex(&self.hash(torrent)))
                .collect::<Result<_, _>>()?,
            ..ProcessTorrentParams::default()
        };
        let job = process_torrent_job(&params, QueueJobOptions::default())?;
        ensure_jobs_after_commit(tx, &[job]).await?;
        Ok(())
    }

    async fn touch(&self, torrent: &str) -> Result<()> {
        let touched = sqlx::query(
            "UPDATE torrents SET updated_at = now() WHERE info_hash = decode($1, 'hex')",
        )
        .bind(self.hash(torrent))
        .execute(&self.pool)
        .await?;
        ensure!(touched.rows_affected() == 1, "{torrent} is gone");
        Ok(())
    }

    async fn source_comes(&mut self, torrent: &'static str) -> Result<()> {
        let source = format!("drive-{}-{}", self.run, self.counts["sources_added"]);
        sqlx::query(
            "INSERT INTO torrent_sources (key, name, created_at, updated_at) \
             VALUES ($1, $1, now(), now())",
        )
        .bind(&source)
        .execute(&self.pool)
        .await?;
        let mut connection = PgConnection::connect_with(&self.options).await?;
        execute(&mut connection, "BEGIN").await?;
        write_source(&mut connection, &source, &self.hash(torrent)).await?;
        self.sources.insert(torrent, connection);
        Ok(())
    }

    /// Lets the worker claim whatever job comes first, and read its torrents. In a
    /// slow run it has to ask TMDB about one of them.
    async fn reads(&mut self, index: usize, is_slow: bool) -> Result<()> {
        // In any order. A job that a worker has is locked.
        sqlx::query(
            "UPDATE queue_jobs SET max_retries = $1, \
             run_after = clock_timestamp() - (1 + random()) * interval '1 minute' + \
               CASE WHEN $2 AND NOT EXISTS ( \
                 SELECT FROM torrents WHERE name NOT LIKE '%' || $3 || '%' \
                 AND payload -> 'InfoHashes' ? encode(info_hash, 'hex')) \
               THEN interval '1 day' ELSE interval '0' END \
             WHERE id IN (SELECT id FROM queue_jobs WHERE status IN ('pending', 'retry') \
                          FOR UPDATE SKIP LOCKED)",
        )
        .bind(self.max_retries)
        .bind(is_slow)
        .bind(BANNED)
        .execute(&self.pool)
        .await?;
        let free = self.free_jobs().await?;
        let side = &mut self.sides[index];
        ensure!(side.poll.is_none(), "{} has a job", side.name);
        side.failures.lock().expect("the failures").titles.clear();
        gate(&mut self.gates, "lock", side.key, Step::Asking as i32).await?;
        let worker = if is_slow {
            let (worker, failures) = worker(&side.pool, SLOW_JOB_TIMEOUT)?;
            side.slow = Some(failures);
            worker
        } else {
            Arc::clone(&side.worker)
        };
        side.taken.store(0, Ordering::SeqCst);
        side.poll = Some(tokio::spawn(async move {
            worker.run_once().await.map_err(|error| error.to_string())
        }));
        let reached = self.run_to_a_stop(index, None).await?;
        ensure!(reached.is_some(), "the worker ended without a job");
        if reached != Some(Step::Asking) {
            gate(
                &mut self.gates,
                "unlock",
                self.sides[index].key,
                Step::Asking as i32,
            )
            .await?;
        }
        let now_free = self.free_jobs().await?;
        let mut taken = free
            .into_iter()
            .filter(|(id, _)| !now_free.contains_key(id));
        let (_, job) = taken.next().context("the worker has taken no job")?;
        ensure!(taken.next().is_none(), "the worker has taken two jobs");
        let torrents: Vec<_> = (job.torrents.iter()).map(|name| self.hash(name)).collect();
        self.sides[index].has = Some(job);
        // If none of them is there, it asks only the filter, and nobody else decides
        // how that ends.
        let some_are_there: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM torrents WHERE encode(info_hash, 'hex') = ANY ($1))",
        )
        .bind(torrents)
        .fetch_one(&self.pool)
        .await?;
        if reached == Some(Step::Asking) && !some_are_there {
            self.pass(index, Step::Asking).await?;
        }
        Ok(())
    }

    /// Waits until the worker has given up the run, and ends what is left of it.
    async fn runs_out_of_time(&mut self, index: usize) -> Result<()> {
        let reached = self.run_to_a_stop(index, Some(Step::Asking)).await?;
        ensure!(
            reached == Some(Step::AllFailed),
            "the worker is at {reached:?}, and its time is up"
        );
        let side = &mut self.sides[index];
        let failures = side.slow.take().context("a slow run")?;
        failures.lock().expect("the failures").all = true;
        gate(&mut self.gates, "unlock", side.key, Step::Asking as i32).await?;
        let deadline = Instant::now() + TIMEOUT;
        while self.waits_at(index).await?.contains(&Step::Asking) {
            ensure!(Instant::now() < deadline, "a request to TMDB does not end");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    }

    async fn compares(&mut self, index: usize, failed: &BTreeSet<&'static str>) -> Result<()> {
        let side = &self.sides[index];
        if self.is_busy {
            let torrents = side.has.clone().context("a job")?.torrents;
            for torrent in torrents {
                sqlx::query(
                    "UPDATE torrents SET updated_at = now() WHERE info_hash = decode($1, 'hex')",
                )
                .bind(self.hash(torrent))
                .execute(&self.pool)
                .await?;
            }
        }
        let titles = TORRENTS
            .into_iter()
            .filter(|(name, _)| failed.contains(name));
        side.failures.lock().expect("the failures").titles =
            titles.map(|(_, title)| title).collect();
        self.pass_from(index, &[Step::Asking]).await
    }

    /// PostgreSQL refuses what the worker saves, and the worker ends the job.
    async fn is_refused(&mut self, index: usize) -> Result<()> {
        let key = self.sides[index].key;
        gate(&mut self.gates, "lock", key, REFUSES).await?;
        self.pass_from(index, &[Step::Asking]).await?;
        while let Some(step) = self.stopped(index).await? {
            self.pass(index, step).await?;
        }
        gate(&mut self.gates, "unlock", key, REFUSES).await
    }

    /// PostgreSQL ends the connection that has claimed the job.
    async fn crashes(&mut self, index: usize) -> Result<()> {
        let step = self.stopped(index).await?;
        ensure!(step == Some(Step::Written), "the worker is at {step:?}");
        let pid: i32 = sqlx::query_scalar(waiting("pid"))
            .bind(self.sides[index].key)
            .fetch_one(&self.pool)
            .await?;
        // It waits until the process is gone, and its locks with it.
        let ended: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1, 10000)")
            .bind(pid)
            .fetch_one(&self.pool)
            .await?;
        ensure!(ended, "the connection did not end");
        let side = &mut self.sides[index];
        side.has = None;
        let poll = side.poll.take().context("a poll")?;
        let ended = tokio::time::timeout(TIMEOUT, poll).await??;
        ensure!(ended.is_err(), "the worker did not notice: {ended:?}");
        Ok(())
    }

    async fn pass_from(&mut self, index: usize, expected: &[Step]) -> Result<()> {
        let step = self.stopped(index).await?;
        match step.filter(|step| expected.contains(step)) {
            Some(step) => self.pass(index, step).await,
            None => bail!("the worker is at {step:?}, not at {expected:?}"),
        }
    }

    /// Lets the worker go on to its next stop, or to the end of its poll.
    async fn pass(&mut self, index: usize, step: Step) -> Result<()> {
        let key = self.sides[index].key;
        gate(&mut self.gates, "unlock", key, step as i32).await?;
        let reached = self.run_to_a_stop(index, Some(step)).await?;
        if step != Step::Asking {
            gate(&mut self.gates, "lock", key, step as i32).await?;
        }
        if reached.is_none() {
            let side = &mut self.sides[index];
            side.has = None;
            let poll = side.poll.take().context("a poll")?;
            let ended = poll.await?;
            ensure!(ended.is_ok(), "the job did not end: {ended:?}");
        }
        Ok(())
    }

    /// Waits until the worker is at another stop than `from`, or its poll has ended.
    async fn run_to_a_stop(&self, index: usize, from: Option<Step>) -> Result<Option<Step>> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let ended = self.sides[index]
                .poll
                .as_ref()
                .context("a poll")?
                .is_finished();
            let stopped = self.stopped(index).await?;
            if stopped.is_some() && stopped != from {
                return Ok(stopped);
            }
            if ended {
                return Ok(None);
            }
            ensure!(
                Instant::now() < deadline,
                "{} went on from {from:?} and did not stop",
                self.sides[index].name
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Where the worker is stopped. If it has given up a run, that one can still
    /// wait for TMDB.
    async fn stopped(&self, index: usize) -> Result<Option<Step>> {
        let steps = self.waits_at(index).await?;
        Ok(steps.into_iter().max_by_key(|step| *step as i32))
    }

    async fn waits_at(&self, index: usize) -> Result<Vec<Step>> {
        let steps: Vec<i32> = sqlx::query_scalar(waiting("objid::int"))
            .bind(self.sides[index].key)
            .fetch_all(&self.pool)
            .await?;
        let at = |step| STEPS.into_iter().find(|at| *at as i32 == step);
        let steps = steps.into_iter().map(|step| at(step).context("a step"));
        steps.collect()
    }

    /// The jobs that no worker has, by ID.
    async fn free_jobs(&self) -> Result<BTreeMap<String, Job>> {
        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(
            "SELECT id, payload::text AS payload, fingerprint FROM queue_jobs \
             WHERE status IN ('pending', 'retry') FOR UPDATE SKIP LOCKED",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.rollback().await?;
        rows.iter()
            .map(|row| Ok((row.try_get("id")?, self.job(row)?)))
            .collect()
    }

    fn job(&self, row: &PgRow) -> Result<Job> {
        let params: ProcessTorrentParams = serde_json::from_str(row.try_get("payload")?)?;
        // The fingerprint is of the text that was queued. PostgreSQL stores it in another form.
        let text = process_torrent_job(&params, QueueJobOptions::default())?.payload;
        let its_own: &str = row.try_get("fingerprint")?;
        let copy = ["", "#2", "#3"]
            .into_iter()
            .position(|suffix| fingerprint(PROCESS_TORRENT, &format!("{text}{suffix}")) == its_own);
        Ok(Job {
            torrents: (params.info_hashes.iter())
                .map(|id| self.torrent(&id.to_hex()))
                .collect::<Result<_>>()?,
            rematch: params.classify_mode == 1,
            copy: copy.context("the fingerprint is not that of a third copy or less")?,
        })
    }
}

impl Drive for Workers {
    async fn reset(&mut self) -> Result<()> {
        self.release().await?;
        let mut connection = self.pool.acquire().await?;
        execute(
            &mut connection,
            "TRUNCATE queue_jobs, torrents, deleted_torrents CASCADE",
        )
        .await?;
        self.run += 1;
        self.counts = COUNTS.into_iter().map(|name| (name, 0)).collect();
        for (torrent, title) in TORRENTS {
            write_torrent(&mut connection, &self.hash(torrent), &name_of(title, false)).await?;
        }
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<&'static str> {
        let name = |index: usize| args[index].as_str().context("a name");
        let torrents = |index: usize| -> Result<BTreeSet<&'static str>> {
            let names: BTreeSet<String> = serde_json::from_value(args[index].clone())?;
            names.iter().map(|name| torrent_named(name)).collect()
        };
        let worker = || {
            let index = WORKERS.iter().position(|worker| args[0] == *worker);
            index.context("a worker")
        };
        let counts = match action {
            "import" => {
                self.import(&torrents(0)?, name(1)?).await?;
                Some("asked")
            }
            "ask_to_rematch" => {
                let mut tx = self.pool.begin().await?;
                self.enqueue(&mut tx, &torrents(0)?, true).await?;
                tx.commit().await?;
                Some("asked")
            }
            "touch" => {
                self.touch(name(0)?).await?;
                Some("touches")
            }
            "source_comes" => {
                self.source_comes(torrent_named(name(0)?)?).await?;
                Some("sources_added")
            }
            "source_is_there" => {
                let source = self.sources.remove(name(0)?);
                execute(&mut source.context("an open transaction")?, "COMMIT").await?;
                None
            }
            "reads" => {
                self.reads(worker()?, false).await?;
                None
            }
            "reads_and_is_slow" => {
                self.reads(worker()?, true).await?;
                Some("timeouts")
            }
            "runs_out_of_time" => {
                self.runs_out_of_time(worker()?).await?;
                None
            }
            "compares" => {
                let failed = torrents(1)?;
                self.compares(worker()?, &failed).await?;
                (!failed.is_empty()).then_some("failures")
            }
            "splits" => {
                self.is_refused(worker()?).await?;
                Some("splits")
            }
            "commits" => {
                self.pass_from(worker()?, &[Step::Writing]).await?;
                None
            }
            "fails" => {
                self.pass_from(worker()?, &[Step::AllFailed]).await?;
                None
            }
            "ends" => {
                self.pass_from(worker()?, &[Step::Written, Step::AllFailed])
                    .await?;
                None
            }
            "crashes_before_it_ends" => {
                self.crashes(worker()?).await?;
                Some("crashes")
            }
            _ => bail!("the driver has no step {action}"),
        };
        if let Some(what) = counts {
            *self.counts.get_mut(what).context("a count")? += 1;
        }
        Ok("took")
    }

    async fn state(&mut self) -> Result<Value> {
        let (mut gone, mut rows) = (BTreeSet::new(), Vec::new());
        for (torrent, _) in TORRENTS {
            let row = sqlx::query(
                "SELECT (SELECT name FROM torrents WHERE info_hash = h) AS name, \
                        (SELECT content_type FROM torrent_hints WHERE info_hash = h) AS hint, \
                        ARRAY(SELECT content_type FROM torrent_contents WHERE info_hash = h) AS rows \
                 FROM decode($1, 'hex') AS h",
            )
            .bind(self.hash(torrent))
            .fetch_one(&self.pool)
            .await?;
            let name: Option<String> = row.try_get("name")?;
            let hint: Option<String> = row.try_get("hint")?;
            match name {
                None => {
                    gone.insert(torrent);
                }
                Some(name) if name.contains(BANNED) => {
                    self.kinds.insert(torrent, "Banned");
                }
                Some(_) => {
                    let kind = hint.map_or(Ok("Movie"), |hint| kind_of(&hint))?;
                    self.kinds.insert(torrent, kind);
                }
            }
            let contents: Vec<String> = row.try_get("rows")?;
            let contents = contents.iter().map(|of| kind_of(of));
            rows.push(json!([torrent, contents.collect::<Result<BTreeSet<_>>>()?]));
        }
        let jobs = sqlx::query(
            "SELECT payload::text AS payload, fingerprint, status::text AS status, retries \
             FROM queue_jobs WHERE status IN ('pending', 'retry')",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut active = BTreeMap::new();
        for row in &jobs {
            let job = self.job(row)?;
            let is_retry = row.try_get::<&str, _>("status")? == "retry";
            // The first failure is no retry yet.
            let failures = row.try_get::<i32, _>("retries")? + i32::from(is_retry);
            active.insert(job, failures);
        }
        let (mut claimed, mut steps) = (Vec::new(), Vec::new());
        for (index, side) in self.sides.iter().enumerate() {
            if let Some(job) = &side.has {
                claimed.push(json!([side.name, job.json()]));
                // Nobody can tell when the time is up, and nothing comes of it before the
                // next stop.
                let step = match side.slow {
                    Some(_) => Step::Asking,
                    None => self.stopped(index).await?.context("a step")?,
                };
                steps.push(json!([side.name, format!("{step:?}")]));
            }
        }
        let jobs = active
            .iter()
            .map(|(job, failures)| json!([job.json(), failures]));
        let mut state = json!({
            "kind": self.kinds.iter().collect::<Vec<_>>(),
            "gone": gone,
            "rows": rows,
            "jobs": jobs.collect::<Vec<_>>(),
            "claimed": claimed,
            "step": steps,
            "sources": self.sources.keys().collect::<Vec<_>>(),
        });
        for (name, count) in &self.counts {
            state[*name] = json!(count);
        }
        Ok(state)
    }
}

/// Reads one thing about the lock that the worker `$1` waits for.
fn waiting(what: &str) -> sqlx::AssertSqlSafe<String> {
    sqlx::AssertSqlSafe(format!(
        "SELECT {what} FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
         AND classid = $1::int::oid AND objsubid = 2 \
         AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
    ))
}

/// Closes or opens one of a worker's stops, or [`REFUSES`]: `lock` or `unlock`.
async fn gate(connection: &mut PgConnection, what: &str, key: i32, lock: i32) -> Result<()> {
    let sql = format!("SELECT pg_advisory_{what}({key}, {lock})");
    execute(connection, &sql).await
}

fn torrent_named(name: &str) -> Result<&'static str> {
    let mut torrents = TORRENTS.into_iter().map(|(torrent, _)| torrent);
    let torrent = torrents.find(|torrent| *torrent == name);
    torrent.with_context(|| format!("no torrent {name}"))
}

fn name_of(title: &str, is_banned: bool) -> String {
    let banned = if is_banned { BANNED } else { "WEB-DL" };
    format!("{title} 2004 720p {banned} x264-GRP.mkv")
}

fn kind_of(content_type: &str) -> Result<&'static str> {
    let kind = HINTS.into_iter().find(|(_, of)| *of == content_type);
    Ok(kind
        .with_context(|| format!("no kind is {content_type}"))?
        .0)
}

/// A new torrent and its source, or another name for the old one.
async fn write_torrent(connection: &mut PgConnection, hash: &str, name: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
         updated_at) VALUES (decode($1, 'hex'), $2, 1000000000, false, 'single', now(), now()) \
         ON CONFLICT (info_hash) DO UPDATE SET name = excluded.name",
    )
    .bind(hash)
    .bind(name)
    .execute(&mut *connection)
    .await?;
    write_source(connection, "dht", hash).await
}

async fn write_source(connection: &mut PgConnection, source: &str, hash: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at) \
         VALUES ($1, decode($2, 'hex'), now(), now()) ON CONFLICT DO NOTHING",
    )
    .bind(source)
    .bind(hash)
    .execute(connection)
    .await?;
    Ok(())
}
