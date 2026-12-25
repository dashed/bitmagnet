//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/job_due_now.spock`. `drive-job-due-now.sh` starts it.
//!
//! After each step it reads from PostgreSQL which jobs there are, which are due, who
//! has locked them and how, and which jobs an open transaction has added. The driver
//! knows itself which calls have ended, and which jobs were claimed since.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_queue::QueueJob;
use serde_json::{json, Value};

use super::caller::{job, Asks, Caller, Insert, Stop};
use super::cases::{list, numbered, A};
use super::database::Database;
use super::due_now::add_failed;
use super::worker::{End, Worker};

const DRIVE: &str = "SPOCK_DRIVE_JOB_DUE_NOW";
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";

const CRAWLER: &str = "crawler";
const CALLERS: [&str; 3] = [CRAWLER, "user", "other_user"];
/// More copies than a run can have at once.
const MOST_COPIES: usize = 8;

/// What a test in the spec passes: `failures=N [go-crawler]
/// [pulls-first | pulls-afterwards | does-not-pull | refuses]`.
struct Settings {
    /// The model's bound. The code has none, so the driver refuses what goes past it.
    failures: u64,
    crawler: Asks,
    user: Asks,
    refuses: bool,
}

impl Settings {
    fn read(settings: &str) -> Result<Self> {
        let mut read = Self {
            failures: 0,
            crawler: Asks::EnsuresJobs,
            user: Asks::EnsuresDueJobs,
            refuses: false,
        };
        for setting in settings.split_whitespace() {
            match setting {
                "go-crawler" => read.crawler = Asks::EnsuresJobsInGo,
                "pulls-first" => read.user = Asks::PullsThenEnsures,
                "pulls-afterwards" => read.user = Asks::EnsuresThenPulls,
                "does-not-pull" => read.user = Asks::EnsuresJobs,
                "refuses" => read.refuses = true,
                bound => {
                    let bound = bound.strip_prefix("failures=");
                    read.failures = bound.context("an unknown setting")?.parse()?;
                }
            }
        }
        Ok(read)
    }
}

/// Where a call is. One that is not there has not begun, or was rolled back.
enum Phase {
    Ready(Caller),
    Answered { served: bool },
}

/// An active row of `queue_jobs`, as everybody sees it.
struct Seen {
    id: String,
    is_due: bool,
    /// Who has locked it, and whether others may lock it too.
    locks: Vec<(String, bool)>,
}

/// The same as PostgreSQL has it. Each of the holders has the mode at its place.
#[derive(sqlx::FromRow)]
struct ActiveJob {
    id: String,
    fingerprint: String,
    is_due: bool,
    holders: Vec<String>,
    modes: Vec<String>,
}

impl Seen {
    fn runs(&self) -> bool {
        self.locks.iter().any(|(who, _)| !is_caller(who))
    }
}

fn is_caller(session: &str) -> bool {
    session.starts_with("caller ")
}

struct Drive {
    settings: Settings,
    database: Database,
    worker: Worker,
    job: QueueJob,
    callers: BTreeMap<&'static str, Phase>,
    failures: u64,
    busiest: usize,
}

/// Works in a copy of the database, so that others can use the original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-job-due-now.sh"]
async fn drive() {
    let Ok(settings) = std::env::var(DRIVE) else {
        println!("{DRIVE} is not set, run by spock test");
        return;
    };
    let replies = std::env::var_os(REPLIES).expect("the way back to spock");
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let mut drive = Drive {
        settings: Settings::read(&settings).expect("the settings"),
        database: Database::copy("due_drive").await,
        worker: Worker::rust(),
        job: job(&list(&[A])),
        callers: BTreeMap::new(),
        failures: 0,
        busiest: 0,
    };
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.expect("a request")).expect("JSON");
        let taken = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => drive.reset().await.map(|()| true),
            Some("step") => drive.step(&request).await,
            _ => panic!("unknown request {request}"),
        };
        let reply = match taken {
            Ok(took) => (drive.state().await).map(
                |state| json!({ "outcome": if took { "took" } else { "refused" }, "state": state }),
            ),
            Err(error) => Err(error),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        writeln!(replies, "{reply}").expect("answer spock");
    }
    drive.end_all().await.expect("end what is open");
    drop(drive.worker);
    drive.database.drop().await;
}

impl Drive {
    async fn end_all(&mut self) -> Result<()> {
        for phase in std::mem::take(&mut self.callers).into_values() {
            if let Phase::Ready(caller) = phase {
                caller.kill(&self.database).await?;
            }
        }
        self.worker.abandon().await
    }

    /// The job is there, and has failed.
    async fn reset(&mut self) -> Result<()> {
        self.end_all().await?;
        self.database.empty().await;
        add_failed(&self.database, &self.job, 1).await;
        self.failures = 0;
        self.busiest = 0;
        Ok(())
    }

    /// Takes spock's step. `false` if that isn't possible now.
    async fn step(&mut self, request: &Value) -> Result<bool> {
        if self.settings.refuses {
            return Ok(false);
        }
        let arg = &request["args"][0];
        let caller = || {
            (CALLERS.into_iter())
                .find(|name| arg == *name)
                .context("a caller")
        };
        let number = || -> Result<usize> { Ok(serde_json::from_value(arg.clone())?) };
        let action = request["action"].as_str().unwrap_or_default();
        match action.rsplit("::").next().unwrap_or_default() {
            "looks" => self.looks(caller()?).await,
            step @ ("commits" | "rolls_back") => {
                let name = caller()?;
                if !matches!(self.callers.get(name), Some(Phase::Ready(_))) {
                    return Ok(false);
                }
                let Some(Phase::Ready(caller)) = self.callers.remove(name) else {
                    unreachable!("it is ready");
                };
                if step == "commits" {
                    caller.commit().await?;
                    self.callers.insert(name, Phase::Answered { served: false });
                } else {
                    caller.kill(&self.database).await?;
                }
                Ok(true)
            }
            "claims" => self.claims(number()?).await,
            step @ ("ends" | "fails") => {
                let jobs = self.jobs().await?;
                let Some(job) = jobs.get(&number()?).filter(|job| job.runs()) else {
                    return Ok(false);
                };
                let end = if step == "ends" {
                    End::Done { left: Vec::new() }
                } else if self.failures < self.settings.failures {
                    self.failures += 1;
                    End::Failed
                } else {
                    return Ok(false);
                };
                self.worker.end(&self.database, &job.id, end).await?;
                Ok(true)
            }
            other => bail!("the driver has no step {other}"),
        }
    }

    /// The whole call. One that has to wait for another is taken back.
    async fn looks(&mut self, name: &'static str) -> Result<bool> {
        if self.callers.contains_key(name) {
            return Ok(false);
        }
        let asks = if name == CRAWLER {
            self.settings.crawler
        } else {
            self.settings.user
        };
        let mut caller = Caller::start(&self.database, name, asks, vec![list(&[A])]).await?;
        let mut stop = caller.stop(&self.database).await?;
        loop {
            match stop {
                Stop::Commits => break,
                Stop::Inserted {
                    result: Insert::Blocked,
                    ..
                } => {
                    caller.kill(&self.database).await?;
                    return Ok(false);
                }
                Stop::Inserted { .. } => stop = caller.go_on(&self.database).await?,
            }
        }
        self.callers.insert(name, Phase::Ready(caller));
        Ok(true)
    }

    /// The worker passes over all others, but takes this one only if it is due.
    async fn claims(&mut self, number: usize) -> Result<bool> {
        let mut jobs = self.jobs().await?;
        let Some(job) = jobs.remove(&number) else {
            return Ok(false);
        };
        let others = jobs.into_values().map(|job| job.id).collect();
        let took = (self.worker)
            .claim_as_it_is(&self.database, &job.id, others)
            .await?;
        if took {
            for phase in self.callers.values_mut() {
                if let Phase::Answered { served } = phase {
                    *served = true;
                }
            }
        }
        Ok(took)
    }

    /// The jobs that wait or run, by their numbers.
    async fn jobs(&self) -> Result<BTreeMap<usize, Seen>> {
        let rows: Vec<ActiveJob> = sqlx::query_as(
            "SELECT id, fingerprint, \
               status = 'pending' AND run_after <= clock_timestamp() AS is_due, \
               ARRAY(SELECT split_part(application_name, ' #', 1) \
                     FROM unnest(pids) WITH ORDINALITY AS holder(pid, place) \
                     LEFT JOIN pg_stat_activity USING (pid) ORDER BY place) AS holders, \
               coalesce(modes, '{}') AS modes \
             FROM queue_jobs \
             LEFT JOIN pgrowlocks('public.queue_jobs') ON locked_row = queue_jobs.ctid \
             WHERE status IN ('pending', 'retry')",
        )
        .fetch_all(&self.database.pool)
        .await?;
        let mut jobs = BTreeMap::new();
        for row in rows {
            let number = (1..=MOST_COPIES)
                .find(|number| numbered(&self.job, *number) == row.fingerprint)
                .with_context(|| format!("an unusual job {}", row.fingerprint))?;
            let locks = (row.holders.into_iter().zip(row.modes))
                .map(|(who, mode)| (who, mode.contains("Share")))
                .collect();
            let (id, is_due) = (row.id, row.is_due);
            jobs.insert(number, Seen { id, is_due, locks });
        }
        Ok(jobs)
    }

    async fn state(&mut self) -> Result<Value> {
        let jobs = self.jobs().await?;
        let busy = jobs.values().filter(|job| !job.locks.is_empty()).count();
        self.busiest = self.busiest.max(busy);
        let mut added = self.database.added().await;
        let mut callers = Vec::new();
        for name in CALLERS {
            let session = format!("caller {name}");
            // The rows that it has locked, by whether others can lock them too.
            let locked = |shared: bool| -> BTreeSet<usize> {
                (jobs.iter())
                    .filter(|(_, job)| job.locks.contains(&(session.clone(), shared)))
                    .map(|(number, _)| *number)
                    .collect()
            };
            let adds = (added.remove(&session).unwrap_or_default().iter())
                .map(|start| {
                    (1..=MOST_COPIES)
                        .find(|number| numbered(&self.job, *number).starts_with(start))
                        .with_context(|| format!("an unusual job {start}"))
                })
                .collect::<Result<BTreeSet<_>>>()?;
            let (due, shares) = (locked(false), locked(true));
            let phase = match self.callers.get(name) {
                Some(Phase::Ready(_)) => {
                    json!({ "Ready": { "due": due, "shares": shares, "adds": adds } })
                }
                other => {
                    ensure!(
                        due.is_empty() && shares.is_empty() && adds.is_empty(),
                        "{name} holds something without a transaction"
                    );
                    match other {
                        Some(Phase::Answered { served }) => {
                            json!({ "Answered": { "served": served } })
                        }
                        _ => json!("New"),
                    }
                }
            };
            callers.push(json!([name, phase]));
        }
        let jobs: Vec<_> = (jobs.iter())
            .map(|(number, job)| {
                let state = if job.runs() {
                    json!("Runs")
                } else {
                    json!({ "Waits": { "due": job.is_due } })
                };
                json!([number, state])
            })
            .collect();
        Ok(json!({
            "jobs": jobs,
            "caller": callers,
            "failures": self.failures,
            "busiest": self.busiest,
        }))
    }
}
