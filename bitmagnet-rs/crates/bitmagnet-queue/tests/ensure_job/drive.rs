//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/ensure_job.spock`. `drive-ensure-job.sh` starts it.
//!
//! After each step it reads from PostgreSQL what was changed, the active jobs, who
//! has locked them, and which jobs an open transaction has added. Where a caller
//! has stopped comes from PostgreSQL too. The driver knows itself what a caller
//! was asked to do, what a job has read, and how many steps of a kind it took.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};

use anyhow::{bail, ensure, Context as _, Result};
use serde_json::{json, Value};

use super::caller::{job, Asks, Caller, Insert, Stop};
use super::cases::numbered;
use super::database::{Changes, Database, Job};
use super::worker::{End, Go, Worker};

const DRIVE: &str = "SPOCK_DRIVE_ENSURE_JOB";
const GO_WORKER: &str = "SPOCK_DRIVE_GO_WORKER";
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";

const CALLERS: [&str; 2] = ["one", "two"];
/// More copies than a run can have at once.
const MOST_COPIES: usize = 6;

type Torrents = BTreeSet<String>;
/// The model's name for a job: its torrents, and its number.
type JobName = (Torrents, usize);

/// What a test in the spec passes:
/// `calls=N give-backs=N faults=N failures=N [splits] [go] [inserts-only | asks-for-nothing]`.
struct Settings {
    /// The model's bounds. The code has none, so the driver refuses what goes past them.
    most: BTreeMap<String, u64>,
    splits: bool,
    go: bool,
    asks: Asks,
}

impl Settings {
    fn read(settings: &str) -> Result<Self> {
        let mut read = Self {
            most: BTreeMap::new(),
            splits: false,
            go: false,
            asks: Asks::EnsuresJobs,
        };
        for setting in settings.split_whitespace() {
            match setting {
                "splits" => read.splits = true,
                "go" => read.go = true,
                "inserts-only" => read.asks = Asks::InsertsJobs,
                "asks-for-nothing" => read.asks = Asks::Nothing,
                bound => {
                    let (name, bound) = bound.split_once('=').context("an unknown setting")?;
                    read.most.insert(name.to_owned(), bound.parse()?);
                }
            }
        }
        for name in ["calls", "give-backs", "faults", "failures"] {
            ensure!(read.most.contains_key(name), "{name}=N not given");
        }
        Ok(read)
    }
}

struct Asking {
    caller: Caller,
    stop: Stop,
    changes: Torrents,
    /// The jobs that it has not begun to ask for.
    todo: BTreeSet<Torrents>,
}

struct Drive {
    settings: Settings,
    database: Database,
    worker: Worker,
    /// The model's torrents, and the info hash of each.
    torrents: BTreeMap<String, String>,
    /// Every job that can be active, by its fingerprint.
    names: BTreeMap<String, JobName>,
    callers: BTreeMap<&'static str, Asking>,
    /// What the jobs that run have read, by their IDs.
    running: BTreeMap<String, Changes>,
    /// The most that a job has read of each torrent and that ended well.
    read: Changes,
    taken: BTreeMap<&'static str, u64>,
}

/// Works in a copy of the database, so that others can use the original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-ensure-job.sh"]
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
    let settings = Settings::read(&settings).expect("the settings");
    let mut drive = Drive::start(settings).await.expect("start the driver");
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
    drive.reset().await.expect("end what is open");
    drop(drive.worker);
    drive.database.drop().await;
}

impl Drive {
    async fn start(settings: Settings) -> Result<Self> {
        let database = Database::copy("drive").await;
        let worker = if settings.go {
            Worker::Go(Go::start(&std::env::var(GO_WORKER)?, &database)?)
        } else {
            Worker::rust()
        };
        // The model says that the job of `a` is asked for first.
        let mut hashes = ["1", "2"].map(|digit| digit.repeat(40));
        hashes.sort_by_key(|hash| job(std::slice::from_ref(hash)).fingerprint);
        let torrents: BTreeMap<_, _> = ["a".to_owned(), "b".to_owned()]
            .into_iter()
            .zip(hashes)
            .collect();
        let mut names = BTreeMap::new();
        for named in [&["a"][..], &["b"], &["a", "b"]] {
            let named: Torrents = named.iter().map(|torrent| (*torrent).to_owned()).collect();
            let job = job(&listed(&torrents, &named));
            for number in 1..=MOST_COPIES {
                names.insert(numbered(&job, number), (named.clone(), number));
            }
        }
        Ok(Self {
            settings,
            database,
            worker,
            torrents,
            names,
            callers: BTreeMap::new(),
            running: BTreeMap::new(),
            read: Changes::new(),
            taken: BTreeMap::new(),
        })
    }

    async fn reset(&mut self) -> Result<()> {
        // One that waits for another goes last.
        let (blocked, others): (Vec<_>, Vec<_>) = std::mem::take(&mut self.callers)
            .into_values()
            .partition(Asking::is_blocked);
        for asking in others.into_iter().chain(blocked) {
            asking.caller.kill(&self.database).await?;
        }
        self.worker.abandon().await?;
        self.database.empty().await;
        self.running.clear();
        self.read.clear();
        self.taken.clear();
        Ok(())
    }

    /// Takes one more of these, if the model allows it.
    fn takes(&mut self, name: &'static str) -> bool {
        let taken = self.taken.entry(name).or_default();
        let is_left = *taken < self.settings.most[name];
        *taken += u64::from(is_left);
        is_left
    }

    /// The model's name for the job whose fingerprint starts like this.
    fn name_of(&self, fingerprint: &str) -> Result<&JobName> {
        let next = self.names.range(fingerprint.to_owned()..).next();
        next.filter(|(found, _)| found.starts_with(fingerprint))
            .map(|(_, name)| name)
            .with_context(|| format!("an unusual job {fingerprint}"))
    }

    async fn active_job(&self, name: &JobName) -> Result<Option<Job>> {
        for job in self.database.active_jobs().await {
            if self.name_of(&job.fingerprint)? == name {
                return Ok(Some(job));
            }
        }
        Ok(None)
    }

    /// Takes spock's step. `false` if that isn't possible now.
    async fn step(&mut self, request: &Value) -> Result<bool> {
        let args = &request["args"];
        let action = request["action"].as_str().unwrap_or_default();
        let caller = || {
            (CALLERS.into_iter())
                .find(|name| args[0] == **name)
                .context("a caller")
        };
        let torrents = || -> Result<Torrents> { Ok(serde_json::from_value(args[1].clone())?) };
        match action.rsplit("::").next().unwrap_or_default() {
            "calls" => self.call(caller()?, torrents()?).await,
            "goes_on" => {
                let Some(asking) = self.callers.get_mut(caller()?) else {
                    return Ok(false);
                };
                if asking.is_blocked() || asking.stop == Stop::Commits {
                    return Ok(false);
                }
                asking.stop = asking.caller.go_on(&self.database).await?;
                self.has_begun(caller()?)?;
                Ok(true)
            }
            "commit" => {
                let name = caller()?;
                match self.callers.remove(name) {
                    Some(asking) if asking.stop == Stop::Commits => asking.caller.commit().await?,
                    Some(asking) => {
                        self.callers.insert(name, asking);
                        return Ok(false);
                    }
                    None => return Ok(false),
                }
                self.let_others_go_on().await?;
                Ok(true)
            }
            "roll_back" => {
                let name = caller()?;
                let is_open = self.callers.get(name).is_some_and(|it| !it.is_blocked());
                if !is_open || !self.takes("faults") {
                    return Ok(false);
                }
                let asking = self.callers.remove(name).expect("it is open");
                asking.caller.kill(&self.database).await?;
                self.let_others_go_on().await?;
                Ok(true)
            }
            "claim" => {
                let Some(job) = self
                    .active_job(&serde_json::from_value(args[0].clone())?)
                    .await?
                else {
                    return Ok(false);
                };
                if !self.worker.claim(&self.database, &job.id).await? {
                    return Ok(false);
                }
                // The job runs now, and reads its torrents.
                let changes = self.database.changes().await;
                self.running.insert(job.id, changes);
                Ok(true)
            }
            "finish" => {
                self.finish(serde_json::from_value(args[0].clone())?, torrents()?)
                    .await
            }
            "fail" => {
                let job = self
                    .active_job(&serde_json::from_value(args[0].clone())?)
                    .await?;
                let Some(job) = job.filter(|job| self.running.contains_key(&job.id)) else {
                    return Ok(false);
                };
                if !self.takes("failures") {
                    return Ok(false);
                }
                self.running.remove(&job.id);
                self.worker
                    .end(&self.database, &job.id, End::Failed)
                    .await?;
                Ok(true)
            }
            other => bail!("the driver has no step {other}"),
        }
    }

    async fn call(&mut self, name: &'static str, changes: Torrents) -> Result<bool> {
        if self.callers.contains_key(name) || changes.is_empty() || !self.takes("calls") {
            return Ok(false);
        }
        let todo: BTreeSet<Torrents> = if self.settings.splits {
            changes
                .iter()
                .map(|torrent| Torrents::from([torrent.clone()]))
                .collect()
        } else {
            BTreeSet::from([changes.clone()])
        };
        let mut jobs: Vec<_> = todo.iter().map(|job| listed(&self.torrents, job)).collect();
        // They don't ask in the same order. That must not matter.
        if name == "two" {
            jobs.reverse();
        }
        let mut caller = Caller::start(&self.database, name, self.settings.asks, jobs).await?;
        let stop = caller.stop(&self.database).await?;
        self.callers.insert(
            name,
            Asking {
                caller,
                stop,
                changes,
                todo,
            },
        );
        self.has_begun(name)?;
        Ok(true)
    }

    /// Takes note of the job that a caller has asked for last.
    fn has_begun(&mut self, name: &str) -> Result<()> {
        let Stop::Inserted { fingerprint, .. } = &self.callers[name].stop else {
            return Ok(());
        };
        let (torrents, number) = self.name_of(fingerprint)?.clone();
        if number == 1 {
            let asking = self.callers.get_mut(name).expect("a caller");
            asking.todo.remove(&torrents);
        }
        Ok(())
    }

    async fn let_others_go_on(&mut self) -> Result<()> {
        for asking in self
            .callers
            .values_mut()
            .filter(|asking| asking.is_blocked())
        {
            asking.stop = asking.caller.stop(&self.database).await?;
        }
        Ok(())
    }

    async fn finish(&mut self, name: JobName, left: Torrents) -> Result<bool> {
        let job = self.active_job(&name).await?;
        let Some(job) = job.filter(|job| self.running.contains_key(&job.id)) else {
            return Ok(false);
        };
        if !left.is_empty() {
            // It would wait for the transaction that has added the same job.
            for fingerprint in self.database.added().await.into_values().flatten() {
                if self.name_of(&fingerprint)?.0 == left {
                    return Ok(false);
                }
            }
            if !left.is_subset(&name.0) || !self.takes("give-backs") {
                return Ok(false);
            }
        }
        let read = self.running.remove(&job.id).expect("it runs");
        for torrent in name.0.difference(&left) {
            let hash = &self.torrents[torrent];
            let newest = self.read.entry(hash.clone()).or_default();
            *newest = (*newest).max(read.get(hash).copied().unwrap_or(0));
        }
        let left = listed(&self.torrents, &left);
        self.worker
            .end(&self.database, &job.id, End::Done { left })
            .await?;
        Ok(true)
    }

    async fn state(&self) -> Result<Value> {
        let of_each = |torrents: &mut dyn Iterator<Item = &String>, count: &Changes| -> Value {
            torrents
                .map(|name| json!([name, count.get(&self.torrents[name]).copied().unwrap_or(0)]))
                .collect()
        };
        let mut jobs = Vec::new();
        let mut held = BTreeMap::<String, Vec<&JobName>>::new();
        for job in self.database.active_jobs().await {
            let name = self.name_of(&job.fingerprint)?;
            for caller in job.held_by {
                held.entry(caller).or_default().push(name);
            }
            let read = self.running.get(&job.id);
            ensure!(read.is_some() == job.is_claimed, "who has locked {name:?}?");
            let state = read.map_or(
                json!("Waiting"),
                |read| json!({ "Running": { "read": of_each(&mut name.0.iter(), read) } }),
            );
            jobs.push(json!([name, state]));
        }
        let mut added = self.database.added().await;
        let mut callers = Vec::new();
        for name in CALLERS {
            let Some(asking) = self.callers.get(name) else {
                callers.push(json!([name, "Idle"]));
                continue;
            };
            let session = format!("caller {name}");
            let holds = held.remove(&session).unwrap_or_default();
            let adds = (added.remove(&session).unwrap_or_default().iter())
                .map(|fingerprint| self.name_of(fingerprint))
                .collect::<Result<Vec<_>>>()?;
            let changes = &asking.changes;
            let phase = match &asking.stop {
                Stop::Commits => {
                    json!({ "Commits": { "changes": changes, "adds": adds, "holds": holds } })
                }
                Stop::Inserted {
                    fingerprint,
                    result,
                } => json!({ "Asks": {
                    "changes": changes,
                    "todo": asking.todo,
                    "adds": adds,
                    "holds": holds,
                    "at": self.name_of(fingerprint)?,
                    "insert": match result {
                        Insert::Added => "Added",
                        Insert::Refused => "Refused",
                        Insert::Blocked => "Blocked",
                    },
                } }),
            };
            callers.push(json!([name, phase]));
        }
        ensure!(
            held.is_empty() && added.is_empty(),
            "whose are {held:?} and {added:?}?"
        );
        let taken = |name: &str| self.taken.get(name).copied().unwrap_or(0);
        Ok(json!({
            "changed": of_each(&mut self.torrents.keys(), &self.database.changes().await),
            "read": of_each(&mut self.torrents.keys(), &self.read),
            "jobs": jobs,
            "caller": callers,
            "calls": taken("calls"),
            "give_backs": taken("give-backs"),
            "faults": taken("faults"),
            "failures": taken("failures"),
        }))
    }
}

impl Asking {
    fn is_blocked(&self) -> bool {
        matches!(
            self.stop,
            Stop::Inserted {
                result: Insert::Blocked,
                ..
            }
        )
    }
}

/// The info hashes of these torrents, always in the same order.
fn listed(hashes: &BTreeMap<String, String>, torrents: &Torrents) -> Vec<String> {
    torrents
        .iter()
        .map(|torrent| hashes[torrent].clone())
        .collect()
}
