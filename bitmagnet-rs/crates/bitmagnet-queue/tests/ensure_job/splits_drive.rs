//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/job_splits.spock`. `drive-job-splits.sh` starts it.
//!
//! What is real: two workers from their claim to their commit, and the call with
//! which the crawler asks for the jobs of what it has saved. PostgreSQL stops each of
//! them before its next statement, also inside of the function that adds jobs.
//!
//! After each step the driver reads from PostgreSQL which jobs there are, who has
//! added, claimed, settled or held them, and where everybody has stopped. It knows
//! itself which jobs somebody wants, and who has ended.
//!
//! The model refuses an insert that would wait for somebody. So before it lets one go
//! on, the driver tries the same insert in a session of its own, and asks PostgreSQL
//! for whom that one waits.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_queue::{
    ensure_jobs_after_commit, AdmittedConsumeOutcome, ConsumeOutcome, JobVerdict,
    ProcessTorrentAdmission, QueueJob, QueueStore,
};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection as _, PgConnection};
use tokio::task::JoinHandle;

use super::caller::job;
use super::cases::numbered;
use super::database::{Database, Job};
use super::session::{Session, TIMEOUT};
use super::talk::{self, Steps};
use crate::consume::consume_process_torrent;

const DRIVE: &str = "SPOCK_DRIVE_JOB_SPLITS";

const WORKERS: [&str; 2] = ["one", "two"];
const CRAWLER: &str = "crawler";
/// More copies than a run can have at once.
const MOST_COPIES: usize = 9;

/// The model's name for a job: what it does, and its copy.
type Name = (usize, usize);

/// What a test in the spec passes:
/// `jobs=N copies=N [crawler] [settles-first | does-not-name-its-job | refuses-everything]`.
struct Settings {
    jobs: usize,
    copies: usize,
    has_crawler: bool,
    bug: Option<Bug>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Bug {
    /// The worker before migration 45: it settles its job, and asks for the others then.
    SettlesFirst,
    /// PostgreSQL doesn't hear which job the worker has claimed.
    DoesNotNameItsJob,
    RefusesEverything,
}

impl Settings {
    fn read(settings: &str) -> Result<Self> {
        let mut read = Self {
            jobs: 0,
            copies: 0,
            has_crawler: false,
            bug: None,
        };
        for setting in settings.split_whitespace() {
            match setting.split_once('=') {
                Some(("jobs", number)) => read.jobs = number.parse()?,
                Some(("copies", number)) => read.copies = number.parse()?,
                Some(_) => bail!("an unknown setting {setting}"),
                None if setting == CRAWLER => read.has_crawler = true,
                None => {
                    read.bug = Some(match setting {
                        "settles-first" => Bug::SettlesFirst,
                        "does-not-name-its-job" => Bug::DoesNotNameItsJob,
                        "refuses-everything" => Bug::RefusesEverything,
                        _ => bail!("an unknown setting {setting}"),
                    });
                }
            }
        }
        ensure!(read.jobs > 0 && read.copies > 0, "jobs=N copies=N");
        Ok(read)
    }
}

/// The statement before which somebody has stopped.
enum Next {
    /// The insert of a job with this fingerprint.
    Asks(String),
    Settles,
    Commits,
}

struct Running {
    session: Session,
    /// `false` if there was no such job.
    task: JoinHandle<Result<bool>>,
    wants: BTreeSet<usize>,
    /// The jobs that it has begun to ask for.
    begun: BTreeSet<usize>,
    next: Next,
}

/// A transaction. Each runs once.
enum Transaction {
    Runs(Box<Running>),
    Ended,
}

struct Drive {
    settings: Settings,
    database: Database,
    /// The model's jobs, by their numbers from one on. That is the order in which
    /// everybody asks for them.
    jobs: Vec<QueueJob>,
    /// Every job that can be active, by its fingerprint.
    names: BTreeMap<String, Name>,
    transactions: BTreeMap<&'static str, Transaction>,
}

/// Works in a copy of the database, so that others can use the original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-job-splits.sh"]
async fn drive() {
    let Some(settings) = talk::settings(DRIVE) else {
        return;
    };
    let settings = Settings::read(&settings).expect("the settings");
    let mut drive = Drive::start(settings).await;
    talk::answer(&mut drive).await;
    drive.end_all().await.expect("end what is open");
    drive.database.drop().await;
}

/// A rollback leaves the job free for the next worker. A lost process
/// and the pause after it are covered by `lost_claims.spock`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_rolled_back_split_can_be_claimed_again() -> Result<()> {
    let settings = Settings::read("jobs=2 copies=2 crawler")?;
    let mut drive = Drive::start(settings).await;
    drive.reset(62).await?;
    let waiting = drive.database.active_jobs().await;
    assert_eq!(waiting.len(), 1);
    let two = json!(["two", [1, 1], [2]]);
    assert!(drive.step("claims", &json!(["one", [1, 1], [2]])).await?);
    assert!(!drive.step("claims", &two).await?);

    // Check this even if the worker could reconnect in time to undo its note.
    let options = drive.database.options.clone().application_name("split one");
    let mut spare = PgConnection::connect_with(&options).await?;
    assert!(drive.step("rolls_back", &json!(["one"])).await?);
    spare
        .ping()
        .await
        .context("the other connection was lost")?;
    spare.close().await?;
    assert_eq!(drive.database.active_jobs().await, waiting);
    let noted: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM queue_job_starts WHERE job_id = $1 AND claim IS NOT NULL)",
    )
    .bind(&waiting[0].id)
    .fetch_one(&drive.database.pool)
    .await?;
    assert!(!noted);
    assert!(drive.step("claims", &two).await?);
    for action in ["asks", "settles", "commits"] {
        assert!(drive.step(action, &json!(["two"])).await?);
    }
    let left = drive.database.active_jobs().await;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].fingerprint, numbered(&drive.jobs[1], 1));
    drive.database.drop().await;
    Ok(())
}

/// The real worker claims the job that is due, and replaces it by `children`.
async fn split(options: PgConnectOptions, children: Vec<QueueJob>) -> Result<bool> {
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options)
        .await?;
    let store = QueueStore::new(pool.clone());
    let verdict = if children.is_empty() {
        JobVerdict::Complete
    } else {
        JobVerdict::Split(children)
    };
    let sole = ProcessTorrentAdmission::Sole;
    let outcome = consume_process_torrent(&store, sole, &[], |_| async { verdict }).await;
    pool.close().await;
    match outcome? {
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => Ok(false),
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. })
        | AdmittedConsumeOutcome::Split { .. } => Ok(true),
        other => bail!("the job ended as {other:?}"),
    }
}

/// The same with the statements in the order that they had before migration 45.
async fn split_as_before(
    options: PgConnectOptions,
    id: String,
    children: Vec<QueueJob>,
) -> Result<bool> {
    let mut connection = PgConnection::connect_with(&options).await?;
    let mut transaction = connection.begin().await?;
    let claimed = sqlx::query(
        "SELECT FROM queue_jobs WHERE id = $1 AND status IN ('pending', 'retry') \
         FOR UPDATE SKIP LOCKED",
    )
    .bind(&id)
    .fetch_optional(&mut *transaction)
    .await?;
    if claimed.is_none() {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE queue_jobs SET status = 'processed', ran_at = clock_timestamp() WHERE id = $1",
    )
    .bind(&id)
    .execute(&mut *transaction)
    .await?;
    ensure_jobs_after_commit(&mut transaction, &children).await?;
    transaction.commit().await?;
    connection.close().await?;
    Ok(true)
}

/// The crawler asks for jobs in the transaction that has saved their torrents.
async fn save(options: PgConnectOptions, jobs: Vec<QueueJob>) -> Result<bool> {
    let session = options.get_application_name().context("a name")?.to_owned();
    let mut connection = PgConnection::connect_with(&options).await?;
    let mut transaction = connection.begin().await?;
    ensure_jobs_after_commit(&mut transaction, &jobs).await?;
    // It has changed no job that could stop its commit.
    sqlx::query("SELECT test_stop($1, test_passed() + 1, 'commits -')")
        .bind(session)
        .execute(&mut *transaction)
        .await?;
    transaction.commit().await?;
    connection.close().await?;
    Ok(true)
}

/// Whose session this is.
fn owner(session: &str) -> Result<&'static str> {
    let name = session.strip_prefix("split ").and_then(known);
    name.with_context(|| format!("whose session is {session:?}?"))
}

fn known(name: &str) -> Option<&'static str> {
    let mut all = WORKERS.into_iter().chain([CRAWLER]);
    all.find(|known| *known == name)
}

/// How a transaction has locked a job.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lock {
    /// Others can hold it too, and nobody can claim it.
    Holds,
    Runs,
    /// The job has changed, and that is not committed.
    Settled,
}

fn locks(job: &Job) -> Result<Vec<(&'static str, Lock)>> {
    let mut locks = Vec::new();
    for (session, mode) in &job.locks {
        let lock = match mode.as_str() {
            // The second name is that of a lock that several hold.
            "For Share" | "Share" => Lock::Holds,
            "For Update" => Lock::Runs,
            "Update" | "No Key Update" => Lock::Settled,
            // The statement that is to settle the job has it while a trigger stops it. Whoever
            // has claimed the job has the stronger one, so this one has no claim any more.
            "For No Key Update" => continue,
            other => bail!("{session} has locked a job: {other}"),
        };
        locks.push((owner(session)?, lock));
    }
    Ok(locks)
}

impl Running {
    /// `false` if its transaction has ended.
    async fn runs_to_a_stop(&mut self, drive: &Named<'_>) -> Result<bool> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let has_ended = self.task.is_finished();
            if let Some(place) = self.session.place(drive.database).await? {
                if place.is_stopped {
                    self.next = match place.what.as_str() {
                        "asks" => {
                            let (fingerprint, name) = drive.name_of(&place.fingerprint)?;
                            self.begun.insert(name.0);
                            Next::Asks(fingerprint.to_owned())
                        }
                        "settles" => Next::Settles,
                        "commits" => Next::Commits,
                        other => bail!("{} stops where it {other}", self.session.name()),
                    };
                    return Ok(true);
                }
                ensure!(
                    !place.is_blocked,
                    "{} waits for somebody, and nobody waited in its place",
                    self.session.name()
                );
            }
            if has_ended {
                return Ok(false);
            }
            let name = self.session.name();
            ensure!(Instant::now() < deadline, "{name} does not stop");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// What it takes to read a job's name in PostgreSQL.
struct Named<'a> {
    database: &'a Database,
    names: &'a BTreeMap<String, Name>,
}

impl Named<'_> {
    /// The job whose fingerprint starts like this.
    fn name_of(&self, fingerprint: &str) -> Result<(&str, Name)> {
        let next = self.names.range(fingerprint.to_owned()..).next();
        next.filter(|(found, _)| found.starts_with(fingerprint))
            .map(|(found, name)| (found.as_str(), *name))
            .with_context(|| format!("an unusual job {fingerprint}"))
    }
}

impl Drive {
    async fn start(settings: Settings) -> Self {
        let database = Database::copy("splits_drive").await;
        if settings.bug == Some(Bug::DoesNotNameItsJob) {
            database
                .change_ensure_jobs("AND fingerprint IS DISTINCT FROM claimed_fingerprint", "")
                .await;
        }
        let mut jobs: Vec<_> = (1..=settings.jobs)
            .map(|digit| job(&[digit.to_string().repeat(40)]))
            .collect();
        jobs.sort_by(|one, other| one.fingerprint.cmp(&other.fingerprint));
        let mut names = BTreeMap::new();
        for (index, job) in jobs.iter().enumerate() {
            for copy in 1..=MOST_COPIES {
                names.insert(numbered(job, copy), (index + 1, copy));
            }
        }
        Self {
            settings,
            database,
            jobs,
            names,
            transactions: BTreeMap::new(),
        }
    }

    const fn named(&self) -> Named<'_> {
        Named {
            database: &self.database,
            names: &self.names,
        }
    }

    fn everybody(&self) -> impl Iterator<Item = &'static str> {
        let crawler = self.settings.has_crawler.then_some(CRAWLER);
        WORKERS.into_iter().chain(crawler)
    }

    async fn end_all(&mut self) -> Result<()> {
        for name in self.everybody() {
            self.kill(name).await?;
        }
        self.transactions.clear();
        Ok(())
    }

    /// `false` if it doesn't run.
    async fn kill(&mut self, name: &'static str) -> Result<bool> {
        if !matches!(self.transactions.get(name), Some(Transaction::Runs(_))) {
            return Ok(false);
        }
        let Some(Transaction::Runs(running)) = self.transactions.insert(name, Transaction::Ended)
        else {
            unreachable!("it runs");
        };
        running.session.kill_stopped(&self.database).await?;
        let ended = running.task.await?;
        ensure!(ended.is_err(), "{name} has ended before its connection did");
        Ok(true)
    }

    /// Starts a transaction, up to its first stop. A worker has claimed `job` by then,
    /// or there is none to claim.
    async fn begin(
        &mut self,
        name: &'static str,
        job: Option<Name>,
        wants: BTreeSet<usize>,
    ) -> Result<bool> {
        if self.transactions.contains_key(name) || job.is_none() != (name == CRAWLER) {
            return Ok(false);
        }
        let jobs = wants.iter().map(|number| self.jobs[number - 1].clone());
        let jobs: Vec<_> = jobs.collect();
        let session = Session::new(&self.database, format!("split {name}")).await?;
        let options = (self.database.options.clone()).application_name(session.name());
        let task = if let Some(job) = job {
            let active = self.database.active_jobs().await;
            let mut found = active.into_iter().filter(|active| {
                (self.names.get(&active.fingerprint)).is_some_and(|name| *name == job)
            });
            let Some(job) = found.next() else {
                return Ok(false);
            };
            if !self.make_due(&job.id).await? {
                return Ok(false);
            }
            if self.settings.bug == Some(Bug::SettlesFirst) {
                tokio::spawn(split_as_before(options, job.id, jobs))
            } else {
                tokio::spawn(split(options, jobs))
            }
        } else if jobs.is_empty() {
            return Ok(false);
        } else {
            tokio::spawn(save(options, jobs))
        };
        let mut running = Running {
            session,
            task,
            wants,
            begun: BTreeSet::new(),
            next: Next::Commits,
        };
        if !running.runs_to_a_stop(&self.named()).await? {
            ensure!(!running.task.await??, "{name} did not stop");
            return Ok(false);
        }
        let running = Transaction::Runs(Box::new(running));
        self.transactions.insert(name, running);
        Ok(true)
    }

    /// Lets it past its next statement, if that is one of these.
    async fn goes_on(
        &mut self,
        name: &'static str,
        is_expected: impl Fn(&Next) -> bool,
    ) -> Result<bool> {
        let Some(Transaction::Runs(running)) = self.transactions.get(name) else {
            return Ok(false);
        };
        if !is_expected(&running.next) {
            return Ok(false);
        }
        if let Next::Asks(fingerprint) = &running.next {
            let waits_for = self.whom_an_insert_waits_for(fingerprint).await?;
            if waits_for.is_some_and(|other| other != name) {
                return Ok(false);
            }
        }
        let is_last = matches!(running.next, Next::Commits);
        let Some(Transaction::Runs(mut running)) = self.transactions.remove(name) else {
            unreachable!("it runs");
        };
        running.session.pass(&self.database).await?;
        let has_stopped = running.runs_to_a_stop(&self.named()).await?;
        ensure!(has_stopped != is_last, "{name} ended at another statement");
        let transaction = if is_last {
            ensure!(running.task.await??, "{name} had no job");
            Transaction::Ended
        } else {
            Transaction::Runs(running)
        };
        self.transactions.insert(name, transaction);
        Ok(true)
    }

    /// Tries the insert, and takes it back.
    async fn whom_an_insert_waits_for(&self, fingerprint: &str) -> Result<Option<&'static str>> {
        let options = (self.database.options.clone()).application_name("probe");
        let mut connection = PgConnection::connect_with(&options).await?;
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut connection)
            .await?;
        let fingerprint = fingerprint.to_owned();
        let probe = tokio::spawn(async move {
            let mut transaction = connection.begin().await?;
            sqlx::query(
                "INSERT INTO queue_jobs (fingerprint, queue, status, payload, max_retries, \
                 run_after, archival_duration, created_at) \
                 VALUES ($1, 'process_torrent', 'pending', '{}', 0, now(), '7 days', now()) \
                 ON CONFLICT (fingerprint) WHERE status IN ('pending', 'retry') DO NOTHING",
            )
            .bind(fingerprint)
            .execute(&mut *transaction)
            .await?;
            transaction.rollback().await?;
            connection.close().await
        });
        let deadline = Instant::now() + TIMEOUT;
        while !probe.is_finished() {
            let session: Option<String> = sqlx::query_scalar(
                "SELECT split_part(application_name, ' #', 1) FROM pg_stat_activity \
                 WHERE pid = ANY (pg_blocking_pids($1))",
            )
            .bind(pid)
            .fetch_optional(&self.database.pool)
            .await?;
            if let Some(session) = session {
                sqlx::query("SELECT pg_terminate_backend($1, 10000)")
                    .bind(pid)
                    .execute(&self.database.pool)
                    .await?;
                ensure!(probe.await?.is_err(), "the insert went on");
                return owner(&session).map(Some);
            }
            ensure!(Instant::now() < deadline, "the insert does not end");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        probe.await??;
        Ok(None)
    }

    /// Of several copies that wait, a transaction holds the one that is due first. That is
    /// to be the first copy, as in the model. None is due before a worker is to claim it.
    async fn order_jobs(&self) -> Result<()> {
        let (fingerprints, copies): (Vec<_>, Vec<_>) = (self.names.iter())
            .map(|(fingerprint, (_, copy))| (fingerprint.clone(), i32::try_from(*copy)))
            .unzip();
        sqlx::query(
            "UPDATE queue_jobs SET run_after = timestamptz '2100-01-01Z' + copy * interval '1 hour' \
             FROM unnest($1::text[], $2::integer[]) AS name(of, copy) \
             WHERE fingerprint = of AND id IN ( \
               SELECT id FROM queue_jobs \
               WHERE status IN ('pending', 'retry') FOR UPDATE SKIP LOCKED)",
        )
        .bind(fingerprints)
        .bind(copies.into_iter().collect::<Result<Vec<_>, _>>()?)
        .execute(&self.database.pool)
        .await?;
        Ok(())
    }

    /// `false` if nobody can claim this job.
    async fn make_due(&self, id: &str) -> Result<bool> {
        let changed = sqlx::query(
            "UPDATE queue_jobs SET run_after = now() - interval '1 second' WHERE id IN ( \
               SELECT id FROM queue_jobs WHERE id = $1 FOR UPDATE SKIP LOCKED)",
        )
        .bind(id)
        .execute(&self.database.pool)
        .await?;
        Ok(changed.rows_affected() == 1)
    }

    async fn add_waiting(&self, (number, copy): Name) -> Result<()> {
        let job = &self.jobs[number - 1];
        sqlx::query(
            "INSERT INTO queue_jobs (fingerprint, queue, status, payload, max_retries, run_after, \
             archival_duration, created_at) \
             VALUES ($1, 'process_torrent', 'pending', $2::jsonb, 2, now(), '7 days', now())",
        )
        .bind(numbered(job, copy))
        .bind(&job.payload)
        .execute(&self.database.pool)
        .await?;
        Ok(())
    }
}

impl Steps for Drive {
    /// Every set of jobs can wait at the start. The seeds take them one after the other,
    /// beginning with all.
    async fn reset(&mut self, seed: u64) -> Result<()> {
        self.end_all().await?;
        self.database.empty().await;
        let copies = self.settings.copies;
        for bit in 0..self.settings.jobs * copies {
            if seed >> bit & 1 == 0 {
                self.add_waiting((bit / copies + 1, bit % copies + 1))
                    .await?;
            }
        }
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<bool> {
        if self.settings.bug == Some(Bug::RefusesEverything) {
            return Ok(false);
        }
        let name = args[0].as_str().and_then(known);
        let name = name.context("a transaction")?;
        self.order_jobs().await?;
        match action {
            "claims" => {
                let job = serde_json::from_value(args[1].clone())?;
                let wants = serde_json::from_value(args[2].clone())?;
                self.begin(name, Some(job), wants).await
            }
            "saves" => {
                let wants = serde_json::from_value(args[1].clone())?;
                self.begin(name, None, wants).await
            }
            "asks" => self.goes_on(name, |at| matches!(at, Next::Asks(_))).await,
            "settles" => self.goes_on(name, |at| matches!(at, Next::Settles)).await,
            "commits" => self.goes_on(name, |at| matches!(at, Next::Commits)).await,
            "rolls_back" => self.kill(name).await,
            other => bail!("the driver has no step {other}"),
        }
    }

    async fn state(&mut self) -> Result<Value> {
        let named = self.named();
        let mut rows = BTreeMap::new();
        let mut holds = BTreeMap::<_, BTreeSet<Name>>::new();
        let mut claimed = BTreeMap::new();
        for job in self.database.active_jobs().await {
            let (_, name) = named.name_of(&job.fingerprint)?;
            let mut row = json!("Waiting");
            for (by, lock) in locks(&job)? {
                match lock {
                    Lock::Holds => {
                        holds.entry(by).or_default().insert(name);
                        continue;
                    }
                    Lock::Runs => row = json!({ "Runs": { "by": by } }),
                    Lock::Settled => row = json!({ "Settled": { "by": by } }),
                }
                let before = claimed.insert(by, (name, lock));
                ensure!(before.is_none(), "{by} has claimed two jobs");
            }
            rows.insert(name, row);
        }
        // One that settles its job can add the same one again.
        for (session, added) in self.database.added().await {
            let by = owner(&session)?;
            for fingerprint in added {
                let (_, name) = named.name_of(&fingerprint)?;
                rows.insert(name, json!({ "Added": { "by": by } }));
            }
        }
        let mut transactions = Vec::new();
        for name in self.everybody() {
            let holds = holds.remove(name).unwrap_or_default();
            let claimed = claimed.remove(name);
            let running = match self.transactions.get(name) {
                Some(Transaction::Runs(running)) => running,
                other => {
                    ensure!(
                        holds.is_empty() && claimed.is_none(),
                        "{name} has locked a job without a transaction"
                    );
                    let ended = if other.is_some() { "Ended" } else { "Idle" };
                    transactions.push(json!([name, ended]));
                    continue;
                }
            };
            let mut todo: BTreeSet<_> = running.wants.difference(&running.begun).copied().collect();
            let mut copy = 1;
            if let Next::Asks(fingerprint) = &running.next {
                let (_, asks) = named.name_of(fingerprint)?;
                todo.insert(asks.0);
                copy = asks.1;
            }
            let own = claimed.map_or(
                json!("Nothing"),
                |(job, _)| json!({ "Claimed": { "job": job } }),
            );
            transactions.push(json!([name, { "Works": {
                "own": own,
                "settled": claimed.is_none_or(|(_, lock)| lock == Lock::Settled),
                "wants": running.wants,
                "todo": todo,
                "copy": copy,
                "holds": holds,
            } }]));
        }
        Ok(json!({
            "rows": rows.into_iter().collect::<Vec<_>>(),
            "tx": transactions,
        }))
    }
}
