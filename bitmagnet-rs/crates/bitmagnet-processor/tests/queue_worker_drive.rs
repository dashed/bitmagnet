//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/queue_worker.spock` with the real queue workers,
//! on PostgreSQL. `docs/dev/rust-rewrite/spec/drive-queue-worker.sh` starts it.
//!
//! What is real: the program, in a process of its own, with a real `SIGTERM` or
//! `SIGKILL`; its claims, handler and settles; and its exit status. It is
//! `bitmagnet-process-torrent-batch` or `bitmagnet-process-torrent-worker`, and
//! the driver treats them alike.
//!
//! The driver stops the worker only from outside:
//!
//! - Both handlers read `torrents`, which the driver has locked.
//! - The worker reaches PostgreSQL through a proxy (`drive/proxy.rs`), which can
//!   break a connection, leave a claim without an answer, and hold a `COMMIT`.
//! - Only the job that spock named is due.
//!
//! Rows, their locks and who has them are read from the database, and the rest
//! from the process. The driver remembers only what it did itself: how often it
//! stopped, killed, failed and stalled the worker.
//!
//! A job whose process has died pauses before it runs again. The model has no
//! pauses: `lost_claims.spock` is about them. So the driver removes the note of a
//! worker that it has killed, and of one whose `COMMIT` it held until the end. No
//! other worker may leave one.

//!
//! Its module [`lost_claims`] is another driver for the same program.

mod drive;
#[path = "queue_worker_drive/lost_claims.rs"]
mod lost_claims;
#[allow(dead_code)] // Its other user needs more of it.
#[path = "drive/proxy.rs"]
mod proxy;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt as _;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_queue::{
    new_queue_job, QueueJobOptions, QueueStore, PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};
use drive::{Database, Drive};
use proxy::{Claims, Link, Proxy};
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection as _, PgConnection, PgPool};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_QUEUE_TEST_DATABASE_URL";

/// The least that the programs take. A worker that polls again sooner has not waited.
const INTERVAL: Duration = Duration::from_secs(1);
/// What a stop leaves a job. Each step in between has to fit into it.
const GRACE: Duration = Duration::from_secs(8);
/// A worker without a job that lives on for so long after a stop waits for something.
const PROMPT: Duration = Duration::from_secs(3);
const TIMEOUT: Duration = Duration::from_secs(60);
/// How a worker says on `/metrics` that it had a database error.
const ERRORS: &str = "bitmagnet_queue_worker_database_errors_total";
/// The start of a series that the `process_torrent` worker shows from the beginning.
const DELETIONS_THAT_FAILED: &str = "\nbitmagnet_process_torrent_worker_blocking_failures_total{";

fn main() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    // `cargo test` runs this too. Only spock talks to it.
    if let Ok(settings) = std::env::var("SPOCK_DRIVE_QUEUE_WORKER") {
        runtime.block_on(serve(Settings::read(&settings)?))
    } else if let Ok(settings) = std::env::var("SPOCK_DRIVE_LOST_CLAIMS") {
        runtime.block_on(lost_claims::serve(&settings))
    } else {
        println!("neither SPOCK_DRIVE_QUEUE_WORKER nor SPOCK_DRIVE_LOST_CLAIMS is set: run by spock test");
        Ok(())
    }
}

async fn serve(settings: Settings) -> Result<()> {
    let mut database = Database::copy(TEMPLATE_URL, "bitmagnet_queue_worker_drive").await?;
    let served = async {
        let program = database.roles(settings.program.roles()).await?;
        let mut workers = Workers::new(settings, &database.url, &program).await?;
        let answered = drive::answer(&mut workers).await;
        workers.end().await?;
        answered
    }
    .await;
    let dropped = database.drop().await;
    served.and(dropped)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Program {
    Batch,
    ProcessTorrent,
}

impl Program {
    /// The file in `testdata/roles` with the rights that it has in a deployment.
    fn roles(self) -> &'static str {
        match self {
            Self::Batch => "process_torrent_batch.sql",
            Self::ProcessTorrent => "process_torrent.sql",
        }
    }

    /// Starts it. It reaches PostgreSQL through `proxy`, at the database and as the role of `url`,
    /// and `name` is its `application_name`.
    fn start(
        self,
        url: &reqwest::Url,
        proxy: &Proxy,
        name: &str,
        grace: Duration,
    ) -> Result<Child> {
        let mut dsn = url.clone();
        dsn.set_ip_host(proxy.address.ip())
            .and_then(|()| dsn.set_port(Some(proxy.address.port())))
            .map_err(|()| anyhow::anyhow!("no address in {dsn}"))?;
        dsn.query_pairs_mut()
            .clear()
            .append_pair("sslmode", "disable")
            .append_pair("application_name", name);
        let program = match self {
            Self::Batch => env!("CARGO_BIN_EXE_bitmagnet-process-torrent-batch"),
            Self::ProcessTorrent => env!("CARGO_BIN_EXE_bitmagnet-process-torrent-worker"),
        };
        let mut command = Command::new(program);
        command.env("BITMAGNET_METRICS_ADDR", metrics(proxy).to_string());
        command.args(["--postgres-dsn", dsn.as_str()]);
        command.args(["--check-interval-seconds", &INTERVAL.as_secs().to_string()]);
        if self != Self::Batch {
            let digest = bitmagnet_classifier::core_config_digest()?;
            command.args(["--expected-classifier-config-digest", &digest]);
        }
        command.args(["--shutdown-grace-seconds", &grace.as_secs().to_string()]);
        command
            .stdin(Stdio::null())
            // Spock talks to the driver on stdout.
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .with_context(|| format!("start {program}"))
    }
}

/// Where a worker behind this proxy serves `/metrics`. The proxy has its port to itself on another
/// address.
fn metrics(proxy: &Proxy) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 2], proxy.address.port()))
}

async fn metrics_page(proxy: &Proxy) -> Result<String> {
    let mut stream = TcpStream::connect(metrics(proxy)).await?;
    let request = b"GET /metrics HTTP/1.1\r\nHost: worker\r\nConnection: close\r\n\r\n";
    stream.write_all(request).await?;
    let mut page = String::new();
    stream.read_to_string(&mut page).await?;
    Ok(page)
}

/// What a test in the spec passes: `PROGRAM stops=N kills=N polls=N errors=N stalls=N [commits-hang] [told-twice] [BUG]`.
struct Settings {
    program: Program,
    /// The model's bounds. The real worker has none, so the driver refuses what goes past them.
    most: BTreeMap<String, u64>,
    /// The model has no `COMMIT` that is answered while the worker lives.
    commits_hang: bool,
    /// Somebody ends the program at every database error, and starts it again at once.
    supervised: bool,
    /// The program gives a job an hour after a stop.
    patient: bool,
    /// It has the same hour, and a second `SIGTERM` ends it.
    told_twice: bool,
    /// The program does not hear of a stop while a claim is on its way.
    deaf: bool,
    /// The jobs are not of the kind that the program takes.
    refused: bool,
}

impl Settings {
    fn read(settings: &str) -> Result<Self> {
        let mut words = settings.split_whitespace();
        let mut read = Self {
            program: match words.next() {
                Some("batch") => Program::Batch,
                Some("process-torrent") => Program::ProcessTorrent,
                other => bail!("no such program: {other:?}"),
            },
            most: BTreeMap::new(),
            commits_hang: false,
            supervised: false,
            patient: false,
            told_twice: false,
            deaf: false,
            refused: false,
        };
        for word in words {
            match (word, word.split_once('=')) {
                (_, Some((what, most))) => {
                    read.most.insert(what.to_owned(), most.parse()?);
                }
                ("commits-hang", _) => read.commits_hang = true,
                ("restarted-at-once", _) => read.supervised = true,
                ("waits-for-its-job", _) => read.patient = true,
                ("told-twice", _) => (read.patient, read.told_twice) = (true, true),
                ("waits-for-its-claim", _) => read.deaf = true,
                ("refuses-everything", _) => read.refused = true,
                _ => bail!("unknown setting {word:?}"),
            }
        }
        Ok(read)
    }
}

/// Where the worker is, as the model has it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum At {
    Idle,
    Polling,
    Working(&'static str),
    Committing(&'static str),
    Exited { ok: bool },
    Killed,
}

struct Process {
    child: Child,
    /// Its `application_name`, which no other process on the server has.
    name: String,
    stopping: bool,
    /// The errors that the driver gave it.
    errors: u64,
}

struct Workers {
    settings: Settings,
    pool: PgPool,
    store: QueueStore,
    url: reqwest::Url,
    proxy: Arc<Proxy>,
    /// Has `torrents` locked while a handler must not go on.
    handlers: PgConnection,
    /// The server's process for that connection.
    holder: i32,
    process: Option<Process>,
    started: u64,
    hurried: bool,
    late: bool,
    counts: BTreeMap<&'static str, u64>,
    /// The connections of workers that are gone, whose `COMMIT` is still on its way.
    unanswered: BTreeMap<&'static str, Unanswered>,
    /// The jobs whose worker was killed, or gave up on a `COMMIT`. Their notes may stay.
    lost: BTreeSet<&'static str>,
}

/// One job, as PostgreSQL has it.
#[derive(sqlx::FromRow)]
struct Row {
    id: String,
    status: String,
    retries: i32,
    /// The process whose transaction has the row locked.
    owner: Option<String>,
}

const JOBS: [&str; 2] = ["a", "b"];

/// `FOR UPDATE` and `UPDATE` leave the number of their transaction in `xmax`.
/// While that transaction is open, it has a lock on this number.
const ROWS: &str = "\
SELECT job.id, job.status::text, job.retries, session.application_name AS owner \
FROM queue_jobs job \
LEFT JOIN pg_locks lock ON lock.locktype = 'transactionid' AND lock.granted \
  AND lock.mode = 'ExclusiveLock' AND lock.transactionid = job.xmax \
LEFT JOIN pg_stat_activity session ON session.pid = lock.pid \
WHERE job.queue = $1";

/// A `COMMIT` that is still on its way when its worker is gone.
struct Unanswered {
    link: Arc<Link>,
    /// The worker's `application_name`.
    worker: String,
}

/// How many sessions `$1` has, but for those that wait for another one of its own.
const LEFT: &str = "\
SELECT count(*) FROM pg_stat_activity AS session \
WHERE application_name = $1 AND NOT EXISTS ( \
  SELECT FROM pg_stat_activity AS other \
  WHERE other.application_name = $1 AND other.pid = ANY (pg_blocking_pids(session.pid)))";

/// The worker's sessions that wait for the lock on `torrents`, which the driver
/// has: a handler. A wait for any other lock says nothing here. PostgreSQL makes
/// even transactions of different databases wait for each other, for a moment,
/// when they commit a notification.
const HELD: &str = "\
SELECT pid FROM pg_stat_activity \
WHERE application_name = $1 AND $2 = ANY (pg_blocking_pids(pid))";

impl Workers {
    /// The program connects to `program`, and the driver as a superuser to `url`.
    async fn new(settings: Settings, url: &str, program: &str) -> Result<Self> {
        let pool = PgPoolOptions::new().max_connections(4).connect(url).await?;
        for job in JOBS {
            add_torrent(&pool, job).await?;
        }
        let mut handlers = PgConnection::connect(url).await?;
        hold_handlers(&mut handlers).await?;
        let holder = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut handlers)
            .await?;
        let url = reqwest::Url::parse(program)?;
        let server = url.socket_addrs(|| Some(5432))?;
        Ok(Self {
            settings,
            store: QueueStore::new(pool.clone()),
            pool,
            proxy: Proxy::start(*server.first().context("the server's address")?).await?,
            url,
            handlers,
            holder,
            process: None,
            started: 0,
            hurried: false,
            late: false,
            counts: BTreeMap::new(),
            unanswered: BTreeMap::new(),
            lost: BTreeSet::new(),
        })
    }

    async fn end(mut self) -> Result<()> {
        self.kill().await?;
        self.pool.close().await;
        Ok(())
    }

    fn queue(&self) -> &'static str {
        match self.settings.program {
            Program::Batch => PROCESS_TORRENT_BATCH,
            Program::ProcessTorrent => PROCESS_TORRENT,
        }
    }

    /// Whether the model's bound allows one more of these.
    fn may(&self, what: &'static str) -> bool {
        self.count(what) < self.settings.most.get(what).copied().unwrap_or(0)
    }

    fn count(&self, what: &'static str) -> u64 {
        self.counts.get(what).copied().unwrap_or(0)
    }

    fn counted(&mut self, what: &'static str) {
        *self.counts.entry(what).or_default() += 1;
    }

    // ---- The process

    fn spawn(&mut self) -> Result<()> {
        self.started += 1;
        // The server's lists of sessions and locks have those of other drivers too. Only this one
        // has a database of this name.
        let database = self.url.path().trim_start_matches('/');
        let name = format!("{database}-{}", self.started);
        let grace = if self.settings.patient {
            Duration::from_secs(3600)
        } else {
            GRACE
        };
        let program = self.settings.program;
        let child = program.start(&self.url, &self.proxy, &name, grace)?;
        self.process = Some(Process {
            child,
            name,
            stopping: false,
            errors: 0,
        });
        Ok(())
    }

    /// How many database errors the worker says it had.
    async fn errors_counted(&self) -> Result<u64> {
        let page = metrics_page(&self.proxy).await?;
        let counter = format!("{ERRORS}{{queue=\"{}\"}} ", self.queue());
        let count = page.lines().find_map(|line| line.strip_prefix(&counter));
        // An alert on a counter that the program does not show would never fire.
        if self.settings.program == Program::ProcessTorrent {
            ensure!(
                page.contains(DELETIONS_THAT_FAILED),
                "/metrics has no count of failed deletions"
            );
        }
        Ok(count.context("/metrics has no count of errors")?.parse()?)
    }

    fn process(&mut self) -> Result<&mut Process> {
        self.process.as_mut().context("no worker was started")
    }

    /// How the process ended, if it did.
    fn ended(&mut self) -> Result<Option<At>> {
        let Some(process) = &mut self.process else {
            return Ok(Some(At::Killed));
        };
        Ok(process.child.try_wait()?.map(|status| {
            if status.signal().is_some() {
                At::Killed
            } else {
                At::Exited {
                    ok: status.success(),
                }
            }
        }))
    }

    async fn at(&mut self) -> Result<At> {
        if let Some(ended) = self.ended()? {
            return Ok(ended);
        }
        let name = self.process()?.name.clone();
        let held = self.proxy.claimer().is_some_and(|link| link.is_held());
        let mut own = Vec::new();
        for (job, row) in self.rows().await? {
            if row.owner.as_ref() == Some(&name) {
                own.push(job);
            }
        }
        Ok(match (own.as_slice(), held) {
            ([], false) => At::Idle,
            ([], true) => At::Polling,
            ([job], false) => At::Working(job),
            ([job], true) => At::Committing(job),
            _ => bail!("the worker has several jobs: {own:?}"),
        })
    }

    /// Whether the worker's handler waits for the driver's lock.
    async fn handler_waits(&mut self) -> Result<bool> {
        let name = self.process()?.name.clone();
        let held: Vec<i32> = sqlx::query_scalar(HELD)
            .bind(name)
            .bind(self.holder)
            .fetch_all(&self.pool)
            .await?;
        Ok(!held.is_empty())
    }

    /// Ends the connection of a handler that waits for the driver's lock.
    async fn end_handler(&self, worker: &str) -> Result<()> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT pg_terminate_backend(pid) FROM ({HELD}) held"
        )))
        .bind(worker)
        .bind(self.holder)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Waits for the process to end, or for its claim with this number.
    ///
    /// A claim shows that the loop goes on: that is all an idle worker does.
    async fn goes_on(&mut self, poll: usize) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if self.proxy.polls() > poll {
                return Ok(());
            }
            if self.ended()?.is_some() {
                return self.buried().await;
            }
            ensure!(
                Instant::now() < deadline,
                "the worker neither polls nor ends within {TIMEOUT:?}"
            );
            pause().await;
        }
    }

    /// As [`Self::goes_on`], after an error at `since`.
    async fn recovers(&mut self, next: usize, since: Instant) -> Result<()> {
        if self.settings.supervised {
            self.lost.extend(JOBS);
            let child = &mut self.process()?.child;
            child.kill()?;
            child.wait()?;
            self.spawn()?;
        } else {
            self.process()?.errors += 1;
        }
        self.goes_on(next).await?;
        // The other two programs have no such count yet.
        if self.ended()?.is_none() {
            let (had, counted) = (self.process()?.errors, self.errors_counted().await?);
            ensure!(
                counted >= had,
                "the worker had {had} errors and counted {counted}"
            );
        }
        if let Some(poll) = self.proxy.poll(next) {
            self.hurried |= poll.duration_since(since) < INTERVAL * 9 / 10;
        }
        Ok(())
    }

    async fn ends_within(&mut self, limit: Duration) -> Result<bool> {
        let deadline = Instant::now() + limit;
        while self.ended()?.is_none() {
            if Instant::now() > deadline {
                return Ok(false);
            }
            pause().await;
        }
        Ok(true)
    }

    async fn kill(&mut self) -> Result<()> {
        if self.ended()?.is_none() {
            if let At::Working(job) | At::Committing(job) = self.at().await? {
                self.lost.insert(job);
            }
            let child = &mut self.process()?.child;
            child.kill()?;
            child.wait()?;
        }
        self.buried().await
    }

    /// What a process that ended left behind in PostgreSQL ends too, but for a `COMMIT` that is
    /// on its way.
    async fn buried(&mut self) -> Result<()> {
        let Some(process) = &self.process else {
            return Ok(());
        };
        let name = process.name.clone();
        let mut left = 0;
        if let Some(link) = self.proxy.claimer().filter(|link| link.is_held()) {
            let rows = self.rows().await?;
            match rows
                .iter()
                .find(|(_, row)| row.owner.as_ref() == Some(&name))
            {
                Some((job, _)) => {
                    let worker = name.clone();
                    self.unanswered.insert(job, Unanswered { link, worker });
                    self.lost.insert(job);
                    left = 1;
                }
                // A claim: the server never got it.
                None => link.sever(),
            }
        }
        // A handler that waits for a lock does not see that its worker is gone. Nor does the
        // statement that takes a note back: it waits for the `COMMIT` that is on its way.
        self.wait_until("the dead worker's connections stay", async |workers| {
            workers.end_handler(&name).await?;
            Ok(workers.sessions(&name).await? <= left)
        })
        .await?;
        self.make_due(&[]).await
    }

    async fn sessions(&self, worker: &str) -> Result<i64> {
        let sessions = sqlx::query_scalar(LEFT).bind(worker);
        Ok(sessions.fetch_one(&self.pool).await?)
    }

    // ---- The queue

    async fn rows(&self) -> Result<BTreeMap<&'static str, Row>> {
        let rows: Vec<Row> = sqlx::query_as(ROWS)
            .bind(self.queue())
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|row| {
                let job = JOBS.iter().find(|job| row.id.ends_with(*job));
                Ok((*job.context("a job of this run")?, row))
            })
            .collect()
    }

    /// Makes these jobs due, and no other. Claimed ones stay as they are.
    async fn make_due(&self, jobs: &[&str]) -> Result<()> {
        sqlx::query(
            "UPDATE queue_jobs SET run_after = clock_timestamp() \
             + CASE WHEN right(id, 1) = ANY($2) THEN interval '-1 second' \
               ELSE interval '1 day' END \
             WHERE id IN (SELECT id FROM queue_jobs WHERE queue = $1 \
             AND status IN ('pending', 'retry') FOR UPDATE SKIP LOCKED)",
        )
        .bind(self.queue())
        .bind(jobs)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Waits until nobody has the job, and makes it wait for spock to name it again.
    async fn given_back(&self, job: &'static str) -> Result<()> {
        self.wait_until("the job stays locked", async |workers| {
            Ok(workers.rows().await?[job].owner.is_none())
        })
        .await?;
        self.make_due(&[]).await
    }

    async fn processed(&self, job: &'static str) -> Result<()> {
        self.wait_until("the job is not processed", async |workers| {
            let row = &workers.rows().await?[job];
            // The new status shows a moment before the transaction's lock is gone.
            Ok(row.status == "processed" && row.owner.is_none())
        })
        .await
    }

    async fn wait_until(
        &self,
        what: &str,
        done: impl AsyncFn(&Self) -> Result<bool>,
    ) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        while !done(self).await? {
            ensure!(Instant::now() < deadline, "{what} within {TIMEOUT:?}");
            pause().await;
        }
        Ok(())
    }

    /// Lets the handler end that waits now. The next one waits again.
    async fn release_handler(&mut self) -> Result<()> {
        sqlx::raw_sql("ROLLBACK")
            .execute(&mut self.handlers)
            .await?;
        Ok(())
    }

    /// Removes the note of a claim that was lost, if there is one, so that the job doesn't
    /// pause. Nobody may have the job.
    async fn forget_lost(&mut self, job: &'static str) -> Result<()> {
        let forgotten = sqlx::query("DELETE FROM queue_job_starts WHERE job_id = $1")
            .bind(format!("job-{job}"))
            .execute(&self.pool)
            .await?;
        let was_lost = self.lost.remove(job);
        ensure!(
            was_lost || forgotten.rows_affected() == 0,
            "a worker that lived has left its note about {job}"
        );
        Ok(())
    }

    // ---- Steps

    async fn enqueue(&mut self, job: &'static str) -> Result<bool> {
        if self.rows().await?.contains_key(job) {
            return Ok(false);
        }
        let payload = self.payload(job);
        let options = QueueJobOptions::default()
            .with_max_retries(2)
            // Not due before spock names it.
            .with_delay(Duration::from_secs(86_400));
        let new = new_queue_job(self.queue(), &payload, options)?;
        self.store.insert_job_idempotent(&new).await?;
        // The row says which job it is.
        sqlx::query("UPDATE queue_jobs SET id = $2 WHERE fingerprint = $1")
            .bind(&new.fingerprint)
            .bind(format!("job-{job}"))
            .execute(&self.pool)
            .await?;
        Ok(true)
    }

    fn payload(&self, job: &str) -> Value {
        match self.settings.program {
            Program::ProcessTorrent if self.settings.refused => {
                let mut payload = torrent_payload(job);
                payload["ClassifierFlags"] = json!({});
                payload
            }
            Program::ProcessTorrent => torrent_payload(job),
            // No torrent comes after these.
            Program::Batch => json!({
                "InfoHashGreaterThan": hash(job).replace('0', "f"),
                "UpdatedBefore": "2100-01-01T00:00:00Z",
                "ChunkSize": 10,
                "BatchSize": 10,
            }),
        }
    }

    /// Makes the job due, and waits until the worker has it and its handler runs.
    async fn claim(&mut self, job: &'static str) -> Result<bool> {
        let waits = self
            .rows()
            .await?
            .get(job)
            .is_some_and(|row| row.owner.is_none() && row.status != "processed");
        if self.at().await? != At::Idle || !waits {
            return Ok(false);
        }
        self.forget_lost(job).await?;
        self.make_due(&[job]).await?;
        // The second poll from here on was sent after the job fell due.
        let last = self.proxy.polls() + 2;
        let deadline = Instant::now() + TIMEOUT;
        while !(self.at().await? == At::Working(job) && self.handler_waits().await?) {
            if self.ended()?.is_some() || self.proxy.polls() > last {
                self.make_due(&[]).await?;
                return Ok(false);
            }
            ensure!(Instant::now() < deadline, "no claim within {TIMEOUT:?}");
            pause().await;
        }
        Ok(true)
    }

    /// The handler ends, and the settle gets as far as its `COMMIT`.
    async fn settle(&mut self) -> Result<bool> {
        let At::Working(job) = self.at().await? else {
            return Ok(false);
        };
        self.claimer()?.hold_commit();
        self.release_handler().await?;
        let deadline = Instant::now() + TIMEOUT;
        while self.at().await? != At::Committing(job) {
            ensure!(self.ended()?.is_none(), "the worker ended in its settle");
            ensure!(Instant::now() < deadline, "no COMMIT within {TIMEOUT:?}");
            pause().await;
        }
        hold_handlers(&mut self.handlers).await?;
        Ok(true)
    }

    async fn commit(&mut self) -> Result<bool> {
        let At::Committing(job) = self.at().await? else {
            return Ok(false);
        };
        if self.settings.commits_hang {
            return Ok(false);
        }
        let next = self.proxy.polls();
        self.claimer()?.let_commit_go();
        self.processed(job).await?;
        self.goes_on(next).await?;
        Ok(true)
    }

    async fn fail(&mut self) -> Result<bool> {
        let At::Working(job) = self.at().await? else {
            return Ok(false);
        };
        if failures(&self.rows().await?[job]) > 0 {
            return Ok(false);
        }
        let next = self.proxy.polls();
        let name = self.process()?.name.clone();
        self.end_handler(&name).await?;
        self.wait_until("the job's failure is not stored", async |workers| {
            Ok(workers.rows().await?[job].status == "retry")
        })
        .await?;
        self.given_back(job).await?;
        self.goes_on(next).await?;
        Ok(true)
    }

    async fn polls_fail(&mut self) -> Result<bool> {
        if !self.may("polls") || self.at().await? != At::Idle {
            return Ok(false);
        }
        self.counted("polls");
        let first = self.proxy.polls();
        self.proxy.set_claims(Claims::Fail);
        self.goes_on(first).await?;
        if let Some(failed) = self.proxy.poll(first) {
            self.recovers(first + 1, failed).await?;
        }
        self.proxy.set_claims(Claims::Pass);
        Ok(true)
    }

    /// The claim's connection breaks. The job is taken off the worker's next
    /// claims before the worker can know.
    async fn lose_connection(&mut self) -> Result<bool> {
        if !self.may("errors") {
            return Ok(false);
        }
        let at = self.at().await?;
        let (At::Working(job) | At::Committing(job)) = at else {
            return Ok(false);
        };
        self.counted("errors");
        let link = self.claimer()?;
        link.sever();
        self.given_back(job).await?;
        let (next, since) = (self.proxy.polls(), Instant::now());
        link.close();
        if at == At::Working(job) {
            self.release_handler().await?;
            self.recovers(next, since).await?;
            hold_handlers(&mut self.handlers).await?;
        } else {
            self.recovers(next, since).await?;
        }
        Ok(true)
    }

    async fn lose_answer(&mut self) -> Result<bool> {
        if !self.may("errors") {
            return Ok(false);
        }
        let At::Committing(job) = self.at().await? else {
            return Ok(false);
        };
        self.counted("errors");
        let link = self.claimer()?;
        link.keep_answers();
        link.let_commit_go();
        self.processed(job).await?;
        let (next, since) = (self.proxy.polls(), Instant::now());
        link.close();
        self.recovers(next, since).await?;
        Ok(true)
    }

    async fn stall(&mut self) -> Result<bool> {
        if !self.may("stalls") || self.at().await? != At::Idle {
            return Ok(false);
        }
        self.counted("stalls");
        self.proxy.set_claims(Claims::Hang);
        let deadline = Instant::now() + TIMEOUT;
        while self.at().await? != At::Polling {
            ensure!(self.ended()?.is_none(), "the worker ended while it waited");
            ensure!(Instant::now() < deadline, "no claim within {TIMEOUT:?}");
            pause().await;
        }
        Ok(true)
    }

    async fn answer(&mut self) -> Result<bool> {
        if self.at().await? != At::Polling {
            return Ok(false);
        }
        let next = self.proxy.polls();
        self.proxy.set_claims(Claims::Pass);
        if self.process()?.stopping {
            // The jobs are due since the stop.
            let deadline = Instant::now() + TIMEOUT;
            while self.ended()?.is_none() && !self.late {
                ensure!(
                    Instant::now() < deadline,
                    "the worker neither takes a job nor ends within {TIMEOUT:?}"
                );
                self.late = self.handler_waits().await?;
                pause().await;
            }
            self.after_the_end().await?;
        } else {
            self.goes_on(next).await?;
        }
        Ok(true)
    }

    /// `SIGTERM`. From here on every job is due, and the worker must take none.
    async fn stop(&mut self) -> Result<bool> {
        if !self.may("stops") || self.ended()?.is_some() || self.process()?.stopping {
            return Ok(false);
        }
        let at = self.at().await?;
        self.counted("stops");
        self.process()?.stopping = true;
        if !(self.settings.deaf && at == At::Polling) {
            self.signal_term().await?;
        }
        self.make_due(&JOBS).await?;
        if matches!(at, At::Idle | At::Polling) {
            self.ends_within(PROMPT).await?;
        }
        self.after_the_end().await?;
        Ok(true)
    }

    /// Sends the signal, and waits until the process has got it, or has died of it.
    async fn signal_term(&mut self) -> Result<()> {
        const SIGTERM: u64 = 1 << 14;
        let pid = self.process()?.child.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status()?;
        ensure!(sent.success(), "kill -TERM: {sent}");
        let deadline = Instant::now() + TIMEOUT;
        while self.ended()?.is_none() {
            let status = std::fs::read_to_string(format!("/proc/{pid}/status"))?;
            let mask = |field: &str| {
                let line = status.lines().find_map(|line| line.strip_prefix(field));
                u64::from_str_radix(line.unwrap_or_default().trim(), 16).unwrap_or(0) & SIGTERM
            };
            // Without a handler it is about to die.
            if mask("SigCgt:") != 0 && mask("ShdPnd:") == 0 {
                break;
            }
            ensure!(Instant::now() < deadline, "SIGTERM is not delivered");
            pause().await;
        }
        Ok(())
    }

    async fn grace_ends(&mut self) -> Result<bool> {
        if self.ended()?.is_some() || !self.process()?.stopping {
            return Ok(false);
        }
        let grace = if self.settings.told_twice {
            // Two signals that come at once may count as one.
            tokio::time::sleep(Duration::from_secs(1)).await;
            self.signal_term().await?;
            Duration::ZERO
        } else {
            GRACE
        };
        let ended = self.ends_within(grace + PROMPT).await?;
        self.after_the_end().await?;
        Ok(ended)
    }

    async fn after_the_end(&mut self) -> Result<()> {
        if self.ended()?.is_some() {
            self.buried().await?;
        }
        Ok(())
    }

    /// The `COMMIT` of a worker that is gone gets through, or its connection breaks.
    async fn end_unanswered(&mut self, job: &'static str, commits: bool) -> Result<bool> {
        let Some(Unanswered { link, worker }) = self.unanswered.remove(job) else {
            return Ok(false);
        };
        if commits {
            link.let_commit_go();
            self.processed(job).await?;
        } else {
            link.sever();
            self.given_back(job).await?;
        }
        // Also the one that has waited for it.
        self.wait_until(
            "the unanswered worker's connections stay",
            async |workers| Ok(workers.sessions(&worker).await? == 0),
        )
        .await?;
        Ok(true)
    }

    /// A new process, once it has polled.
    async fn start(&mut self) -> Result<bool> {
        if self.ended()?.is_none() {
            return Ok(false);
        }
        for job in JOBS {
            if !self.unanswered.contains_key(job) {
                self.forget_lost(job).await?;
            }
        }
        self.proxy.set_claims(Claims::Pass);
        let first = self.proxy.polls();
        self.spawn()?;
        self.goes_on(first).await?;
        ensure!(self.ended()?.is_none(), "the worker does not start");
        Ok(true)
    }

    fn claimer(&self) -> Result<Arc<Link>> {
        self.proxy.claimer().context("no claim was sent")
    }
}

impl Drive for Workers {
    /// A new run. A worker that waits for its next poll lives on, as it would.
    async fn reset(&mut self) -> Result<()> {
        let idle = self.at().await? == At::Idle && !self.process()?.stopping;
        if !idle {
            self.kill().await?;
        }
        for job in JOBS {
            self.end_unanswered(job, false).await?;
        }
        self.proxy.set_claims(Claims::Pass);
        sqlx::raw_sql("DELETE FROM queue_jobs; DELETE FROM queue_job_starts")
            .execute(&self.pool)
            .await?;
        self.lost.clear();
        self.counts.clear();
        self.hurried = false;
        self.late = false;
        if !idle {
            self.start().await?;
        }
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<&'static str> {
        let job = || {
            let job = JOBS.iter().find(|job| args[0] == **job);
            job.copied().context("a job")
        };
        let took = match action {
            "enqueue" => self.enqueue(job()?).await?,
            "claim" => self.claim(job()?).await?,
            "settle" => self.settle().await?,
            "commit" => self.commit().await?,
            "fail" => self.fail().await?,
            "polls_fail" => self.polls_fail().await?,
            "lose_connection" => self.lose_connection().await?,
            "lose_answer" => self.lose_answer().await?,
            "stall" => self.stall().await?,
            "answer" => self.answer().await?,
            "stop" => self.stop().await?,
            "grace_ends" => self.grace_ends().await?,
            "kill" => {
                let may = self.may("kills") && self.ended()?.is_none();
                if may {
                    self.counted("kills");
                    self.kill().await?;
                }
                may
            }
            "commit_late" => self.end_unanswered(job()?, true).await?,
            "roll_back_late" => self.end_unanswered(job()?, false).await?,
            "start" => self.start().await?,
            _ => return Ok("unsupported"),
        };
        Ok(if took { "took" } else { "refused" })
    }

    async fn state(&mut self) -> Result<Value> {
        let worker = match self.at().await? {
            At::Idle => json!("Idle"),
            At::Polling => json!("Polling"),
            At::Working(job) => json!({ "Working": { "job": job } }),
            At::Committing(job) => json!({ "Committing": { "job": job } }),
            At::Exited { ok } => json!({ "Exited": { "ok": ok } }),
            At::Killed => json!("Killed"),
        };
        let rows = self.rows().await?;
        let row = |row: &Row| {
            if row.owner.is_some() {
                "Taken"
            } else if row.status == "processed" {
                "Processed"
            } else {
                "Waiting"
            }
        };
        ensure!(
            rows.values().all(|row| row.status != "failed"),
            "a job failed for good"
        );
        Ok(json!({
            "rows": rows.iter().map(|(job, r)| json!([job, row(r)])).collect::<Vec<_>>(),
            "failures": rows.iter().map(|(job, r)| json!([job, failures(r)])).collect::<Vec<_>>(),
            "worker": worker,
            "stopping": self.process()?.stopping,
            "hurried": self.hurried,
            "late": self.late,
            "stops": self.count("stops"),
            "kills": self.count("kills"),
            "bad_polls": self.count("polls"),
            "errors": self.count("errors"),
            "stalls": self.count("stalls"),
        }))
    }
}

/// The runs that count against the job's retries. The table counts retries, and
/// starts one when it claims a row that has failed.
fn failures(row: &Row) -> i32 {
    row.retries + i32::from(row.status == "retry")
}

/// `job` is one hexadecimal digit.
fn hash(job: &str) -> String {
    format!("{job:0>40}")
}

async fn add_torrent(pool: &PgPool, job: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
         VALUES (decode($1, 'hex'), 'Synthetic Story.m4b', 60000000, false, now(), now())",
    )
    .bind(hash(job))
    .execute(pool)
    .await?;
    Ok(())
}

/// What the `process_torrent` worker classifies without asking anybody.
fn torrent_payload(job: &str) -> Value {
    json!({
        "ClassifierWorkflow": "default",
        "ClassifierFlags": {
            "apis_enabled": false, "local_search_enabled": false, "tmdb_enabled": false,
        },
        "InfoHashes": [hash(job)],
    })
}

async fn hold_handlers(connection: &mut PgConnection) -> Result<()> {
    sqlx::raw_sql("BEGIN; LOCK TABLE torrents IN ACCESS EXCLUSIVE MODE")
        .execute(connection)
        .await?;
    Ok(())
}

async fn pause() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}
