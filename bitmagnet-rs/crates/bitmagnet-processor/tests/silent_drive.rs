//! Has the real `process_torrent` worker take the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/silent_claims.spock`, on PostgreSQL. A proxy stands between them and falls
//! silent when a step says so. `docs/dev/rust-rewrite/spec/drive-silent-claims.sh` starts it.
//!
//! What is real: `ProcessTorrentWorker::run_once` with its claim, classifier, writer and settle, its pool
//! of connections, and the rights of its role. What stands in: the driver drops a poll where the worker's
//! loop would at a stop.
//!
//! The worker's time stands still, and passes only while a poll waits. PostgreSQL's own time goes on, so
//! none of its limits is over here. The proxy tells PostgreSQL when the worker closes a connection, as no
//! network has to: without that, the role's own limit ends a claim, for which `worker_pg` has a test.

// This driver keeps the complete worker poll in its paused runtime's future.
// Computing that layout takes more than the default 128 nested queries.
#![recursion_limit = "256"]

#[path = "../../bitmagnet-common/tests/support/spock.rs"]
mod spock;

// This driver doesn't need all of them.
#[allow(dead_code)]
mod drive;
#[allow(dead_code)]
#[path = "drive/proxy.rs"]
mod proxy;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant as Real};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_processor::{
    Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig, WorkerLiveness,
};
use bitmagnet_queue::{
    process_torrent_job, ActiveJobInsertReceipt, AdmittedConsumeOutcome, ConsumeOutcome,
    ProcessTorrentParams, ProtocolId, QueueJobOptions, QueueStore, PROCESS_TORRENT,
};
use drive::Database;
use proxy::{Moment, Proxy};
use serde_json::{json, Value};
use spock::{answer_spock, args_of_spock, Run};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::PgPool;
use tokio::task::spawn_blocking;
use tokio::time::{advance, Instant};

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_PROCESSOR_TEST_DATABASE_URL";

/// Longer than PostgreSQL may take to answer on a connection that nobody uses.
const TICK: Duration = Duration::from_secs(3);
/// The time of a claim and of a settle, and a tick for each.
const STEPS: Duration = Duration::from_secs(96);
/// What a job has for its reads.
const READS: Duration = Duration::from_secs(300);

/// How long PostgreSQL may take for a step, in real time.
const PATIENCE: Duration = Duration::from_secs(10);
/// Nothing may be under way for so long after that.
const STILL: Duration = Duration::from_millis(30);

fn main() -> Result<()> {
    let Some(given) = args_of_spock()? else {
        return Ok(());
    };
    let places = given.get("places").context("places=N")?.parse()?;
    let does_nothing = match given.get("bug").map(String::as_str) {
        None => false,
        Some("does-nothing") => true,
        Some(other) => bail!("{other} is no bug"),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?;
    let (done, until_done) = std::sync::mpsc::channel::<()>();
    runtime.block_on(async {
        // Tokio lets no time pass by itself as long as such a task runs.
        let stands_still = spawn_blocking(move || until_done.recv());
        let result = serve(places, does_nothing).await;
        drop(done);
        let _ = stands_still.await;
        result
    })
}

async fn serve(places: u32, does_nothing: bool) -> Result<()> {
    let mut database = Database::copy(TEMPLATE_URL, "bitmagnet_silent_drive").await?;
    let served = async {
        let program = database.roles("process_torrent.sql").await?;
        let program: PgConnectOptions = program.parse()?;
        let server = (program.get_host().to_owned(), program.get_port());
        let mut addresses = tokio::net::lookup_host(server).await?;
        let proxy = Proxy::start(addresses.next().context("the server's address")?).await?;
        let program = program
            .host(&proxy.address.ip().to_string())
            .port(proxy.address.port())
            .ssl_mode(PgSslMode::Disable);
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&database.url)
            .await?;
        let start = async || {
            let silent = Silent::start(&pool, &proxy, program.clone(), places).await?;
            if does_nothing {
                silent.program.close().await;
            }
            Ok(silent)
        };
        answer_spock(start).await
    }
    .await;
    database.drop().await?;
    served
}

struct Silent {
    /// The driver's own, past the proxy.
    pool: PgPool,
    proxy: Arc<Proxy>,
    /// The worker's.
    program: PgPool,
    worker: ProcessTorrentWorker,
    /// The model's number of each job, and its row as it was at first.
    jobs: BTreeMap<String, (i64, String)>,
    /// The last poll did not end, or it was to be dropped while its job reads, and the job read nothing.
    stuck: bool,
    met: Option<Moment>,
    says_done: bool,
}

/// Returns once the worker waits for nothing but its own time.
async fn nothing_moves(proxy: &Proxy) -> Result<()> {
    let since = Real::now();
    let mut still_since = Real::now();
    while still_since.elapsed() < STILL {
        ensure!(since.elapsed() < PATIENCE, "PostgreSQL does not answer");
        // Real time, in which the tasks go on.
        spawn_blocking(|| std::thread::sleep(Duration::from_millis(3))).await?;
        if proxy.is_busy() {
            still_since = Real::now();
        }
    }
    Ok(())
}

/// Lets time pass until the poll has ended. `None` if it takes longer than `longest`, or if `/livez` fails
/// before.
async fn end_of<T>(
    proxy: &Proxy,
    liveness: &WorkerLiveness,
    longest: Duration,
    poll: impl Future<Output = T>,
) -> Result<Option<T>> {
    let mut poll = pin!(poll);
    let began = Instant::now();
    while began.elapsed() < longest && liveness.check().is_ok() {
        tokio::select! {
            biased;
            ended = &mut poll => return Ok(Some(ended)),
            still = nothing_moves(proxy) => still?,
        }
        advance(TICK).await;
    }
    Ok(None)
}

/// `None` for the model's `Never`.
fn moment(name: &Value) -> Result<Option<Moment>> {
    Ok(Some(match name.as_str().context("a moment")? {
        "Never" => return Ok(None),
        "AtTheClaim" => Moment::AtTheClaim,
        "DuringTheJob" => Moment::DuringTheJob,
        "AtTheSettle" => Moment::AtTheSettle,
        "AtTheCommit" => Moment::AtTheCommit,
        "OnTheWayBack" => Moment::OnTheWayBack,
        other => bail!("no moment {other}"),
    }))
}

impl Silent {
    async fn start(
        pool: &PgPool,
        proxy: &Arc<Proxy>,
        program: PgConnectOptions,
        places: u32,
    ) -> Result<Self> {
        sqlx::raw_sql("TRUNCATE queue_jobs, queue_job_starts, torrents CASCADE")
            .execute(pool)
            .await?;
        // As the program has it, but nothing is closed because of its age.
        let program = PgPoolOptions::new()
            .max_connections(places)
            .acquire_timeout(Duration::from_secs(5))
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_lazy_with(program);
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(program.clone()),
            Materializer::from_core()?,
            ProcessTorrentWorkerConfig::default(),
        );
        Ok(Self {
            pool: pool.clone(),
            proxy: Arc::clone(proxy),
            program,
            worker,
            jobs: BTreeMap::new(),
            stuck: false,
            met: None,
            says_done: false,
        })
    }

    async fn enqueue(&mut self, job: i64) -> Result<()> {
        let hash = format!("{job:040x}");
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
             updated_at) VALUES (decode($1, 'hex'), 'Synthetic Story.m4b', 60000000, false, \
             'single', now(), now())",
        )
        .bind(&hash)
        .execute(&self.pool)
        .await?;
        let off = |flag: &str| (flag.to_owned(), Value::Bool(false));
        let params = ProcessTorrentParams {
            classifier_workflow: "default".to_owned(),
            classifier_flags: Some(BTreeMap::from(
                ["apis_enabled", "local_search_enabled", "tmdb_enabled"].map(off),
            )),
            info_hashes: vec![ProtocolId::from_hex(&hash)?].into(),
            ..ProcessTorrentParams::default()
        };
        // The lowest number comes first.
        let options = QueueJobOptions::default().with_priority(job.try_into()?);
        let new = process_torrent_job(&params, options)?;
        let store = QueueStore::new(self.pool.clone());
        let ActiveJobInsertReceipt::Inserted { id } = store.insert_job_idempotent(&new).await?
        else {
            bail!("job {job} is there already");
        };
        let row = sqlx::query_scalar("SELECT q::text FROM queue_jobs q WHERE id = $1")
            .bind(&id)
            .fetch_one(&self.pool)
            .await?;
        self.jobs.insert(id, (job, row));
        Ok(())
    }

    async fn polls(&mut self, at: Option<Moment>) -> Result<()> {
        if let Some(at) = at {
            self.proxy.fall_silent(at, true);
        }
        let liveness = self.worker.liveness();
        let longest = match at {
            Some(Moment::DuringTheJob) => STEPS + READS,
            _ => STEPS,
        };
        let ended = end_of(&self.proxy, &liveness, longest, self.worker.run_once()).await?;
        // The connection goes back only after the poll.
        nothing_moves(&self.proxy).await?;
        let has_not_come = self.proxy.call_off();
        self.met = at.filter(|_| !has_not_come);
        self.stuck = ended.is_none();
        self.says_done = match ended {
            Some(Ok(AdmittedConsumeOutcome::Settled(outcome))) => {
                matches!(outcome, ConsumeOutcome::Processed { .. })
            }
            Some(Ok(other)) => bail!("the worker neither did the job nor failed: {other:?}"),
            Some(Err(_)) | None => false,
        };
        Ok(())
    }

    /// Drops a poll whose job reads something.
    async fn is_dropped(&mut self, silent: bool) -> Result<()> {
        // Otherwise only the job's own connection waits for its answer.
        self.proxy.fall_silent(Moment::DuringTheJob, silent);
        let since = Real::now();
        let proxy = &self.proxy;
        let reads = async {
            while proxy.is_waiting_for_silence() && since.elapsed() < PATIENCE {
                spawn_blocking(|| std::thread::sleep(Duration::from_millis(3))).await?;
            }
            anyhow::Ok(())
        };
        // The last poll may have left silent idle connections. Their pings must be
        // able to time out before the next claim can reach the job.
        let liveness = self.worker.liveness();
        let dropped = tokio::select! {
            ended = end_of(proxy, &liveness, STEPS, self.worker.run_once()) => {
                drop(ended?);
                false
            }
            reads = reads => {
                reads?;
                true
            }
        };
        self.stuck = self.proxy.call_off() || !dropped;
        self.met = (silent && !self.stuck).then_some(Moment::DuringTheJob);
        Ok(())
    }

    /// One worker runs one poll at a time, starting with no notes. Only a
    /// poll interrupted after the start may leave one. A live worker may
    /// already have taken it back, but a poll dropped during its read cannot.
    /// Pass that pause without touching the job, its lock or the worker pool.
    async fn pass_pause(&self, dropped: bool) -> Result<()> {
        let lost = matches!(self.met, Some(Moment::DuringTheJob | Moment::AtTheSettle));
        let starts: Vec<(String, Option<String>)> =
            sqlx::query_as("SELECT job_id, claim::text FROM public.queue_job_starts")
                .fetch_all(&self.pool)
                .await?;
        let (id, claim) = match starts.as_slice() {
            [] if !dropped => return Ok(()),
            [(id, Some(claim))] if (dropped || lost) && self.jobs.contains_key(id) => (id, claim),
            _ => bail!("unexpected starts after the poll: {starts:?}"),
        };
        let start = sqlx::query(
            "DELETE FROM public.queue_job_starts s USING public.queue_jobs j \
             WHERE s.job_id = $1 AND s.queue = $2 AND s.claim = $3::text::uuid AND s.pauses = 0 \
             AND j.id = s.job_id AND j.queue = s.queue AND j.status = 'pending'",
        )
        .bind(id)
        .bind(PROCESS_TORRENT)
        .bind(claim)
        .execute(&self.pool)
        .await?;
        ensure!(
            start.rows_affected() == 1,
            "the start is not a pending job's"
        );
        Ok(())
    }

    /// What still goes on after a poll has some time for it.
    async fn settle(&self) -> Result<()> {
        for _ in 0..2 {
            nothing_moves(&self.proxy).await?;
            advance(TICK).await;
        }
        nothing_moves(&self.proxy).await
    }

    /// The waiting jobs that an old claim still has.
    async fn locked(&self, waiting: &BTreeSet<i64>) -> Result<BTreeSet<i64>> {
        let since = Real::now();
        loop {
            let free: Vec<String> = sqlx::query_scalar(
                "SELECT id FROM queue_jobs WHERE status IN ('pending', 'retry') \
                 FOR UPDATE SKIP LOCKED",
            )
            .fetch_all(&self.pool)
            .await?;
            let free = free.iter().filter_map(|id| self.jobs.get(id));
            let free: BTreeSet<i64> = free.map(|(job, _)| *job).collect();
            let locked: BTreeSet<i64> = waiting.difference(&free).copied().collect();
            // PostgreSQL needs a moment to notice that a connection is closed.
            if locked.is_empty() || since.elapsed() > PATIENCE / 5 {
                return Ok(locked);
            }
            spawn_blocking(|| std::thread::sleep(Duration::from_millis(10))).await?;
        }
    }
}

impl Run for Silent {
    async fn step(&mut self, action: &str, args: &Value) -> Result<Option<bool>> {
        (self.met, self.says_done) = (None, false);
        match action {
            "enqueue" => self.enqueue(args[0].as_i64().context("a job")?).await?,
            "polls" => self.polls(moment(&args[0])?).await?,
            "is_dropped" => {
                self.is_dropped(args[0].as_bool().context("silent or not")?)
                    .await?;
            }
            _ => return Ok(None),
        }
        self.settle().await?;
        if !self.stuck {
            self.pass_pause(action == "is_dropped").await?;
        }
        Ok(Some(true))
    }

    async fn state(&mut self) -> Result<Value> {
        let rows: Vec<(String, String, bool)> =
            sqlx::query_as("SELECT id, q::text, status = 'processed' FROM queue_jobs q")
                .fetch_all(&self.pool)
                .await?;
        let (mut waiting, mut settled) = (BTreeSet::new(), BTreeSet::new());
        for (id, row, is_processed) in rows {
            let (job, first) = self.jobs.get(&id).context("the worker has added a job")?;
            if is_processed {
                settled.insert(*job);
            } else if row == *first {
                waiting.insert(*job);
            }
        }
        let met = self.met.map_or("Never".to_owned(), |at| format!("{at:?}"));
        Ok(json!({
            "locked": self.locked(&waiting).await?,
            "waiting": waiting,
            "settled": settled,
            "held": self.program.size() as usize - self.program.num_idle(),
            "stuck": self.stuck,
            "met": met,
            "says_done": self.says_done,
        }))
    }

    async fn end(self) -> Result<()> {
        self.settle().await
    }
}
