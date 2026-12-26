//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/lost_claims.spock` with two real `process_torrent`
//! workers, on PostgreSQL. `docs/dev/rust-rewrite/spec/drive-lost-claims.sh` starts it.
//!
//! Each worker is the program in a process of its own, which dies of a real `SIGKILL`
//! and stops at a real `SIGTERM`. It reaches PostgreSQL through a proxy of its own,
//! which stops it at each [`Place`]: before a claim, before the note, and before the
//! first statement of the handler. Between two steps every worker waits at one of them.
//!
//! Only the clock is not real. A pause lasts at least ten minutes, so the driver moves
//! `run_after` back by ten minutes where the model lets the time go on.
//!
//! Rows, their locks, the notes and the pauses are read from the database. The driver
//! remembers which worker has written which note, and which job a worker had when its
//! session ended.

use std::collections::BTreeMap;
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_queue::{new_queue_job, QueueJobOptions, QueueStore, PROCESS_TORRENT};
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

use super::drive::{self, Database, Drive};
use super::proxy::{Place, Proxy, Then};
use super::{add_torrent, metrics_page, pause, torrent_payload, Program, TEMPLATE_URL, TIMEOUT};

/// The model's jobs, and the digit of their torrents.
const JOBS: [(&str, &str); 3] = [("lost", "c"), ("a", "a"), ("b", "b")];
/// The model's `LOST_EACH_TIME`.
const LOST: &str = "lost";
const WORKERS: [&str; 2] = ["v", "w"];
/// The model's `MAX_RETRIES`.
const MAX_RETRIES: i32 = 1;
/// The model's `LONGEST`: a day, in the ten minutes of the first pause.
const LONGEST: i64 = 144;

/// Each job, who has its row locked, and what is noted about it. `xmax` is as in
/// [`super::ROWS`].
const ROWS: &str = "\
SELECT substr(job.id, 5) AS name, job.status::text, job.retries, \
  lock.pid AS holder, session.application_name AS owner, \
  greatest(ceil(extract(epoch FROM job.run_after - clock_timestamp()) / 600), 0)::bigint AS pause, \
  note.claim::text AS claim, coalesce(note.pauses, 0) AS pauses, \
  coalesce(note.claim IS NOT NULL AND note.started_at < job.ran_at, false) AS old \
FROM queue_jobs job \
LEFT JOIN queue_job_starts note ON note.job_id = job.id AND note.queue = job.queue \
LEFT JOIN pg_locks lock ON lock.locktype = 'transactionid' AND lock.granted \
  AND lock.mode = 'ExclusiveLock' AND lock.transactionid = job.xmax \
LEFT JOIN pg_stat_activity session ON session.pid = lock.pid";

/// What `drive-lost-claims.sh` passes: `deaths=N cuts=N stops=N failures=N [FAULT]`.
pub(super) async fn serve(settings: &str) -> Result<()> {
    let mut most = BTreeMap::new();
    let mut fault = None;
    for word in settings.split_whitespace() {
        match (word, word.split_once('=')) {
            (_, Some((what, times))) => {
                most.insert(what.to_owned(), times.parse()?);
            }
            ("without-notes", _) => fault = Some(("BEFORE INSERT OR UPDATE", "RETURN NULL")),
            ("keeps-notes", _) => fault = Some(("BEFORE DELETE", "RETURN NULL")),
            ("refuses-everything", _) => {
                fault = Some(("BEFORE INSERT OR UPDATE", "RAISE 'drive: no notes'"));
            }
            _ => bail!("unknown setting {word:?}"),
        }
    }
    let mut database = Database::copy(TEMPLATE_URL, "bitmagnet_lost_claims_drive").await?;
    let served = async {
        let program = database.roles(Program::ProcessTorrent.roles()).await?;
        let mut drive = LostClaims::new(most, &database.url, &program).await?;
        if let Some((when, what)) = fault {
            drive.break_notes(when, what).await?;
        }
        let answered = drive::answer(&mut drive).await;
        drive.end().await?;
        answered
    }
    .await;
    let dropped = database.drop().await;
    served.and(dropped)
}

struct Worker {
    proxy: Arc<Proxy>,
    /// `None` once it is dead.
    process: Option<Child>,
    /// Its `application_name`, which no other process on the server has.
    name: String,
    /// The job that it claimed last.
    job: Option<String>,
}

struct LostClaims {
    /// The model's bounds. The real worker has none, so the driver refuses what goes past them.
    most: BTreeMap<String, u32>,
    counts: BTreeMap<&'static str, u32>,
    pool: PgPool,
    store: QueueStore,
    /// With the rights that the worker has when deployed.
    url: reqwest::Url,
    workers: BTreeMap<&'static str, Worker>,
    started: u32,
    /// Who has written a note, by the claim that it names.
    writers: BTreeMap<String, &'static str>,
}

#[derive(sqlx::FromRow)]
struct Row {
    name: String,
    status: String,
    retries: i32,
    /// The session that has the row locked, and the `application_name` of its worker.
    holder: Option<i32>,
    owner: Option<String>,
    /// How many times ten minutes until the job is due, rounded up.
    pause: i64,
    claim: Option<String>,
    pauses: i32,
    old: bool,
}

impl Row {
    fn is_open(&self) -> bool {
        matches!(self.status.as_str(), "pending" | "retry")
    }
}

/// Where a worker is, as the model has it.
enum At {
    Idle,
    Holds { job: String, noted: bool },
    Runs { job: String },
    Dead,
}

impl LostClaims {
    async fn new(most: BTreeMap<String, u32>, url: &str, program: &str) -> Result<Self> {
        let pool = PgPoolOptions::new().max_connections(4).connect(url).await?;
        for (_, digit) in JOBS {
            add_torrent(&pool, digit).await?;
        }
        let url = reqwest::Url::parse(program)?;
        let server = url.socket_addrs(|| Some(5432))?;
        let server = *server.first().context("the server's address")?;
        let mut workers = BTreeMap::new();
        for worker in WORKERS {
            let proxy = Proxy::start(server).await?;
            proxy.stop_everywhere();
            let dead = Worker {
                proxy,
                process: None,
                name: String::new(),
                job: None,
            };
            workers.insert(worker, dead);
        }
        Ok(Self {
            most,
            counts: BTreeMap::new(),
            store: QueueStore::new(pool.clone()),
            pool,
            url,
            workers,
            started: 0,
            writers: BTreeMap::new(),
        })
    }

    /// Breaks the notes on purpose. The worker can't tell.
    async fn break_notes(&self, when: &str, what: &str) -> Result<()> {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE FUNCTION drive_fault() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN {what}; END $$; \
             CREATE TRIGGER drive_fault {when} ON queue_job_starts \
             FOR EACH ROW EXECUTE FUNCTION drive_fault()"
        )))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn end(mut self) -> Result<()> {
        for worker in WORKERS {
            self.kill(worker).await?;
        }
        self.pool.close().await;
        Ok(())
    }

    fn worker(&mut self, worker: &str) -> Result<&mut Worker> {
        self.workers.get_mut(worker).context("a worker")
    }

    /// Counts one more of these, if the model's bound allows it.
    fn may(&mut self, what: &'static str) -> bool {
        let count = self.counts.entry(what).or_default();
        let may = *count < self.most.get(what).copied().unwrap_or(0);
        *count += u32::from(may);
        may
    }

    async fn rows(&self) -> Result<BTreeMap<String, Row>> {
        let rows: Vec<Row> = sqlx::query_as(ROWS).fetch_all(&self.pool).await?;
        let rows = rows.into_iter().map(|row| (row.name.clone(), row));
        Ok(rows.collect())
    }

    // ---- The processes

    /// Starts a process, and waits until it claims.
    async fn start(&mut self, worker: &'static str) -> Result<()> {
        self.started += 1;
        // The server's lists of sessions and locks have those of other drivers too. Only this one
        // has a database of this name.
        let database = self.url.path().trim_start_matches('/');
        let name = format!("{database}-{worker}{}", self.started);
        let proxy = &self.workers[worker].proxy;
        // A job is given up at once when the worker is stopped.
        let process = Program::ProcessTorrent.start(&self.url, proxy, &name, Duration::ZERO)?;
        let started = self.worker(worker)?;
        started.process = Some(process);
        started.name = name;
        started.job = None;
        let place = self.stands(worker).await?;
        ensure!(place == Place::Claim, "a new worker is at {place:?}");
        Ok(())
    }

    /// Waits until the worker stands at a place, and returns it.
    async fn stands(&mut self, worker: &str) -> Result<Place> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let Worker { proxy, process, .. } = self.worker(worker)?;
            let ended = match process {
                Some(process) => process.try_wait()?,
                None => bail!("{worker} is dead"),
            };
            ensure!(ended.is_none(), "{worker} has ended: {ended:?}");
            match proxy.stopped_at().as_slice() {
                [] => {}
                [place] => return Ok(*place),
                // It has not waited for its note.
                [Place::Note, Place::Read] => return Ok(Place::Read),
                places => bail!("{worker} is at several places: {places:?}"),
            }
            ensure!(
                Instant::now() < deadline,
                "{worker} gets nowhere in {TIMEOUT:?}"
            );
            pause().await;
        }
    }

    /// Lets the worker go on to its next place, and returns that.
    async fn go_on(&mut self, worker: &str, then: Then) -> Result<Place> {
        let from = self.stands(worker).await?;
        self.worker(worker)?.proxy.go_on(from, then);
        self.stands(worker).await
    }

    async fn kill(&mut self, worker: &str) -> Result<()> {
        if let Some(process) = &mut self.worker(worker)?.process {
            process.kill()?;
        }
        self.bury(worker).await
    }

    /// Waits for the end of the process, and of its sessions.
    async fn bury(&mut self, worker: &str) -> Result<()> {
        let Worker {
            proxy,
            process,
            name,
            ..
        } = self.worker(worker)?;
        let Some(mut child) = process.take() else {
            return Ok(());
        };
        let deadline = Instant::now() + TIMEOUT;
        while child.try_wait()?.is_none() {
            if Instant::now() > deadline {
                child.kill()?;
                child.wait()?;
                bail!("{worker} doesn't end within {TIMEOUT:?}");
            }
            pause().await;
        }
        proxy.break_all().await;
        let name = name.clone();
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let left: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
            )
            .bind(&name)
            .fetch_one(&self.pool)
            .await?;
            if left == 0 {
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "{worker}'s sessions stay");
            pause().await;
        }
    }

    async fn at(&mut self, worker: &str, rows: &BTreeMap<String, Row>) -> Result<At> {
        if self.worker(worker)?.process.is_none() {
            return Ok(At::Dead);
        }
        let place = self.stands(worker).await?;
        let worker = self.worker(worker)?;
        let owned = rows
            .values()
            .find(|row| row.owner.as_ref() == Some(&worker.name));
        if let Some(row) = owned {
            worker.job = Some(row.name.clone());
        }
        Ok(match (place, owned) {
            (Place::Claim, None) => At::Idle,
            (Place::Claim, Some(row)) => bail!("a worker without a job has {} locked", row.name),
            (Place::Note | Place::Read, Some(row)) => At::Holds {
                job: row.name.clone(),
                noted: place == Place::Read,
            },
            (Place::Read, None) => At::Runs {
                job: worker.job.clone().context("a handler without a job")?,
            },
            (Place::Note, None) => bail!("a worker notes a job that it doesn't have"),
        })
    }

    // ---- Steps

    /// Whether another worker waits for its note. It does so for ten seconds and no longer, so
    /// nobody else does a step then.
    async fn another_notes(&mut self, worker: &str) -> Result<bool> {
        let rows = self.rows().await?;
        for other in WORKERS.into_iter().filter(|other| *other != worker) {
            if matches!(self.at(other, &rows).await?, At::Holds { noted: false, .. }) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Ten minutes pass for all jobs that pause, but for this one.
    async fn time_goes_on(&self, but_for: Option<&str>) -> Result<()> {
        sqlx::query(
            "UPDATE queue_jobs SET run_after = run_after - interval '10 minutes' \
             WHERE status IN ('pending', 'retry') AND run_after > clock_timestamp() \
             AND substr(id, 5) IS DISTINCT FROM $1",
        )
        .bind(but_for)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// One claim. It finds a job, or lets one pause, or finds nothing.
    async fn claim(&mut self, worker: &'static str) -> Result<bool> {
        let before = self.rows().await?;
        if !matches!(self.at(worker, &before).await?, At::Idle) {
            return Ok(false);
        }
        let claimed = self.go_on(worker, Then::Passes).await? != Place::Claim;
        let after = self.rows().await?;
        let paused = after
            .values()
            .find(|row| row.is_open() && row.pause > before[&row.name].pause);
        if !claimed && paused.is_none() {
            return Ok(false);
        }
        if let Some(row) = paused {
            // A process that has just started knows about those that died before it.
            let shown = self.shows_lost(worker, &row.name).await?;
            ensure!(
                shown == Some(row.pauses),
                "{worker} shows {shown:?} lost claims of {}, and not {}",
                row.name,
                row.pauses
            );
        }
        self.time_goes_on(paused.map(|row| row.name.as_str()))
            .await?;
        Ok(true)
    }

    /// How many lost claims of the job the worker shows on `/metrics`.
    async fn shows_lost(&self, worker: &str, job: &str) -> Result<Option<i32>> {
        let page = metrics_page(&self.workers[worker].proxy).await?;
        let series = format!(
            "bitmagnet_queue_worker_job_lost_claims{{job_id=\"job-{job}\",queue=\"{PROCESS_TORRENT}\"}} "
        );
        let shown = page.lines().find_map(|line| line.strip_prefix(&series));
        Ok(shown.map(str::parse).transpose()?)
    }

    /// Nothing is due. That is for the driver to say, as no worker takes part in this.
    async fn wait(&self) -> Result<bool> {
        let rows = self.rows().await?;
        let open = || rows.values().filter(|row| row.is_open());
        if open().any(|row| row.pause == 0 && row.owner.is_none()) {
            return Ok(false);
        }
        if open().all(|row| row.pause == 0) {
            return Ok(false);
        }
        self.time_goes_on(None).await?;
        Ok(true)
    }

    async fn note(&mut self, worker: &'static str) -> Result<bool> {
        let At::Holds { job, noted: false } = self.at(worker, &self.rows().await?).await? else {
            return Ok(false);
        };
        self.go_on(worker, Then::Passes).await?;
        if let Some(claim) = &self.rows().await?[&job].claim {
            self.writers.insert(claim.clone(), worker);
        }
        Ok(true)
    }

    /// The handler reads, and the job runs to its end.
    async fn finishes(&mut self, worker: &'static str, in_vain: bool) -> Result<bool> {
        let job = match self.at(worker, &self.rows().await?).await? {
            At::Holds { job, noted: true } if !in_vain => job,
            At::Runs { job } if in_vain => job,
            _ => return Ok(false),
        };
        if job == LOST {
            return Ok(false);
        }
        self.go_on(worker, Then::Passes).await?;
        if !in_vain {
            let shown = self.shows_lost(worker, &job).await?;
            ensure!(
                shown.is_none(),
                "{worker} has done {job}, and still shows lost claims"
            );
        }
        Ok(true)
    }

    async fn fails(&mut self, worker: &'static str) -> Result<bool> {
        let rows = self.rows().await?;
        let At::Holds { job, noted: true } = self.at(worker, &rows).await? else {
            return Ok(false);
        };
        if job == LOST || tries(&rows[&job]) == MAX_RETRIES || !self.may("failures") {
            return Ok(false);
        }
        self.go_on(worker, Then::Breaks).await?;
        // The model has no wait between two tries.
        sqlx::query("UPDATE queue_jobs SET run_after = clock_timestamp() WHERE id = $1")
            .bind(format!("job-{job}"))
            .execute(&self.pool)
            .await?;
        Ok(true)
    }

    async fn dies(&mut self, worker: &'static str) -> Result<bool> {
        let at = self.at(worker, &self.rows().await?).await?;
        if !matches!(at, At::Holds { .. }) || !self.may("deaths") {
            return Ok(false);
        }
        self.kill(worker).await?;
        Ok(true)
    }

    async fn dies_again(&mut self, worker: &'static str) -> Result<bool> {
        let at = self.at(worker, &self.rows().await?).await?;
        let (At::Holds { job, noted: true } | At::Runs { job }) = at else {
            return Ok(false);
        };
        if job != LOST {
            return Ok(false);
        }
        self.kill(worker).await?;
        Ok(true)
    }

    async fn starts_again(&mut self, worker: &'static str) -> Result<bool> {
        if self.worker(worker)?.process.is_some() {
            return Ok(false);
        }
        self.start(worker).await?;
        Ok(true)
    }

    /// `SIGTERM`. Another process takes its place.
    async fn stops(&mut self, worker: &'static str) -> Result<bool> {
        let at = self.at(worker, &self.rows().await?).await?;
        if !matches!(at, At::Holds { .. }) || !self.may("stops") {
            return Ok(false);
        }
        let process = self.worker(worker)?.process.as_ref().context("a process")?;
        let pid = process.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status()?;
        ensure!(sent.success(), "kill -TERM: {sent}");
        self.bury(worker).await?;
        self.start(worker).await?;
        Ok(true)
    }

    /// PostgreSQL ends the session that holds the row.
    async fn is_cut_off(&mut self, worker: &'static str) -> Result<bool> {
        let rows = self.rows().await?;
        let At::Holds { job, noted: true } = self.at(worker, &rows).await? else {
            return Ok(false);
        };
        if !self.may("cuts") {
            return Ok(false);
        }
        sqlx::query("SELECT pg_terminate_backend($1)")
            .bind(rows[&job].holder)
            .execute(&self.pool)
            .await?;
        let deadline = Instant::now() + TIMEOUT;
        while self.rows().await?[&job].holder.is_some() {
            ensure!(Instant::now() < deadline, "{job} stays locked");
            pause().await;
        }
        Ok(true)
    }
}

impl Drive for LostClaims {
    /// Three jobs, and two workers. Those that have none live on.
    async fn reset(&mut self) -> Result<()> {
        for worker in WORKERS {
            let rows = self.rows().await?;
            if !matches!(self.at(worker, &rows).await?, At::Idle) {
                self.kill(worker).await?;
            }
        }
        sqlx::raw_sql("TRUNCATE queue_jobs, queue_job_starts")
            .execute(&self.pool)
            .await?;
        for (job, digit) in JOBS {
            let options = QueueJobOptions::default()
                .with_max_retries(u32::try_from(MAX_RETRIES)?)
                // The worst order: the one that takes its process with it comes first.
                .with_priority(i32::from(job != LOST));
            let new = new_queue_job(PROCESS_TORRENT, &torrent_payload(digit), options)?;
            self.store.insert_job_idempotent(&new).await?;
            // The row says which job it is.
            sqlx::query("UPDATE queue_jobs SET id = $2 WHERE fingerprint = $1")
                .bind(&new.fingerprint)
                .bind(format!("job-{job}"))
                .execute(&self.pool)
                .await?;
        }
        self.counts.clear();
        self.writers.clear();
        for worker in WORKERS {
            self.starts_again(worker).await?;
        }
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<&'static str> {
        let worker = || {
            let worker = WORKERS.iter().find(|worker| args[0] == **worker);
            worker.copied().context("a worker")
        };
        if action != "wait" && self.another_notes(worker()?).await? {
            return Ok("refused");
        }
        let took = match action {
            "claim" => self.claim(worker()?).await?,
            "note" => self.note(worker()?).await?,
            "finishes" => self.finishes(worker()?, false).await?,
            "ends_in_vain" => self.finishes(worker()?, true).await?,
            "fails" => self.fails(worker()?).await?,
            "dies" => self.dies(worker()?).await?,
            "dies_again" => self.dies_again(worker()?).await?,
            "starts_again" => self.starts_again(worker()?).await?,
            "stops" => self.stops(worker()?).await?,
            "is_cut_off" => self.is_cut_off(worker()?).await?,
            "wait" => self.wait().await?,
            _ => return Ok("unsupported"),
        };
        Ok(if took { "took" } else { "refused" })
    }

    async fn state(&mut self) -> Result<Value> {
        let rows = self.rows().await?;
        let mut at = Vec::new();
        for worker in WORKERS {
            let place = match self.at(worker, &rows).await? {
                At::Idle => json!("Idle"),
                At::Holds { job, noted } => json!({ "Holds": { "job": job, "noted": noted } }),
                At::Runs { job } => json!({ "Runs": { "job": job } }),
                At::Dead => json!("Dead"),
            };
            at.push(json!([worker, place]));
        }
        let mut notes = Vec::new();
        for row in rows.values() {
            if let Some(claim) = &row.claim {
                let writer = self.writers.get(claim);
                let writer = writer.with_context(|| format!("who noted {}?", row.name))?;
                notes.push(json!([row.name, writer]));
            }
        }
        let with_status = |status: &str| -> Vec<&str> {
            let those = rows.values().filter(|row| row.status == status);
            those.map(|row| row.name.as_str()).collect()
        };
        let had_a_pause = rows.values().filter(|row| row.pauses > 0);
        // The next one, and not this one.
        let longer = had_a_pause.map(|row| (&row.name, (1 << row.pauses.min(8)).min(LONGEST)));
        let pausing = rows.values().filter(|row| row.is_open() && row.pause > 0);
        Ok(json!({
            "at": at,
            "done": with_status("processed"),
            "failed": with_status("failed"),
            "tries": rows.values().map(|row| (&row.name, tries(row))).collect::<Vec<_>>(),
            "notes": notes,
            "old": rows.values().filter(|row| row.old).map(|row| &row.name).collect::<Vec<_>>(),
            "longer": longer.collect::<Vec<_>>(),
            "pauses": pausing.map(|row| (&row.name, row.pause)).collect::<Vec<_>>(),
        }))
    }
}

/// The runs that count against the job's retries. The table counts retries, and starts one
/// when it claims a row that has failed.
fn tries(row: &Row) -> i32 {
    row.retries + i32::from(row.status == "retry")
}
