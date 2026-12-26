//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/crawler_save.spock`, with the real crawler and
//! the queue's real claim. `drive-crawler-save.sh` starts it.
//!
//! After each step it reads from PostgreSQL which torrents are saved and how
//! often, the active jobs, which of their rows are locked, and which job an open
//! transaction has added. What has become of its torrents, and whether a batch was
//! halved, comes from the crawler's counters. The driver knows itself which batch a
//! crawler has, how its tries have ended, what the stand-in for a worker has read,
//! and how many steps of a kind it took.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_dht_crawler::{DhtPersistTorrentRequest, DHT_TORRENT_CLASSIFIER_BATCH_LIMIT};
use bitmagnet_queue::{fingerprint, JobVerdict};
use serde_json::{json, Value};
use sqlx::Row as _;

use super::commit_proxy::Fate;
use super::crawler::{hashes, torrent, Counted, Crawler, Stop};
use super::database::{Database, STAGES};
use super::worker::{self, Read, Running};

const DRIVE: &str = "SPOCK_DRIVE_CRAWLER_SAVE";
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";

/// The model's torrents.
const TORRENTS: [&str; 2] = ["a", "b"];
const CRAWLERS: [&str; 2] = ["one", "two"];
/// What a save writes next to each torrent: files, summary, source and pieces.
const PARTS: [i64; 4] = [2, 1, 1, 1];

type Batch = BTreeSet<String>;
/// The model's name for a job: its torrents, and how many other jobs were active
/// for them when it was added.
type JobName = (Batch, usize);
/// More jobs than a run can have at once.
const MOST_JOBS: usize = 6;

/// What a test in the spec passes: `saves=N requests=N faults=N failures=N [splits] [bug]`.
struct Settings {
    /// The model's bounds. The crawler has none, so the driver refuses what goes past them.
    most: BTreeMap<String, u64>,
    /// How many torrents stand for each of the model's: one, or as many as a job names.
    size: usize,
    bug: Option<String>,
}

impl Settings {
    fn read(settings: &str) -> Result<Self> {
        let (mut most, mut size, mut bug) = (BTreeMap::new(), 1, None);
        for setting in settings.split_whitespace() {
            match setting.split_once('=') {
                Some((name, bound)) => {
                    most.insert(name.to_owned(), bound.parse()?);
                }
                None if setting == "splits" => size = DHT_TORRENT_CLASSIFIER_BATCH_LIMIT,
                None => bug = Some(setting.to_owned()),
            }
        }
        for name in ["saves", "requests", "faults", "failures"] {
            ensure!(most.contains_key(name), "{name}=N not given");
        }
        Ok(Self { most, size, bug })
    }
}

enum Phase {
    Idle,
    Asks(Batch),
    Waits(Batch),
    Commits(Batch),
    Rests(Batch),
}

/// The model's struct of that name: the tries that have failed to save the same torrents.
#[derive(Clone, Copy, Default)]
struct Failed {
    times: u64,
    unheard: bool,
}

impl Failed {
    /// Nobody has tried to save these torrents by themselves.
    fn none(unheard: bool) -> Self {
        Self { times: 0, unheard }
    }
}

struct Driven {
    crawler: Crawler,
    /// How many torrents stand for each of the model's.
    size: usize,
    phase: Phase,
    failed: Failed,
    /// The other half of its batch, and whether a `COMMIT` for the whole got no reply.
    later: (Batch, bool),
    /// What it has counted when it stopped last.
    counted: Counted,
    answer: BTreeMap<String, &'static str>,
    saved: Batch,
}

/// Why a try is to fail, and whether PostgreSQL can save nothing from then on.
struct Fault {
    cause: String,
    sticks: bool,
}

impl Fault {
    /// The model's `Cause`, as PostgreSQL says it.
    fn code(&self) -> Result<&'static str> {
        Ok(match self.cause.as_str() {
            // Somebody keeps a lock.
            "IsBusy" => "55P03",
            // A character that a name can't have.
            "IsRefused" => "22021",
            "TakesTooLong" => "57014",
            // The disk fails, once.
            "Breaks" => "58030",
            other => bail!("unknown cause {other:?}"),
        })
    }
}

struct Drive {
    settings: Settings,
    database: Database,
    /// Sets the torrents of a run apart from those before.
    run: u64,
    requests: BTreeMap<&'static str, Vec<DhtPersistTorrentRequest>>,
    /// The jobs that a run can have, by their fingerprints and by the locks of `drive_added`.
    jobs: BTreeMap<String, JobName>,
    locks: BTreeMap<i64, JobName>,
    crawlers: BTreeMap<&'static str, Driven>,
    running: Vec<Running>,
    is_stuck: bool,
    /// The newest version of each torrent that a job has read that ended well.
    read: Read,
    taken: BTreeMap<&'static str, u64>,
}

/// Works in a copy of the database, so that others can use the original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-crawler-save.sh"]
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
    drive.stop().await;
}

impl Drive {
    async fn start(settings: Settings) -> Result<Self> {
        let database = Database::copy("drive").await;
        database.install_faults().await;
        // Of several jobs that wait for the same torrents, the first is due first: that is the one
        // that a save holds. Which one it is makes no difference to the model. A job that is held
        // can't be changed, so it gets its time when it is added.
        //
        // A job that a crawler adds takes a lock that others can see before it commits.
        sqlx::raw_sql(
            "CREATE TABLE public.drive_jobs (fingerprint text PRIMARY KEY, number integer NOT NULL); \
             CREATE FUNCTION public.drive_due(text) RETURNS timestamptz LANGUAGE sql AS $$ \
               SELECT clock_timestamp() + number * interval '1 hour' \
               FROM public.drive_jobs WHERE fingerprint = $1 \
             $$; \
             CREATE FUNCTION public.drive_adds() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               NEW.run_after := coalesce(public.drive_due(NEW.fingerprint), NEW.run_after); \
               RETURN NEW; \
             END $$; \
             CREATE TRIGGER drive_adds BEFORE INSERT ON public.queue_jobs \
               FOR EACH ROW EXECUTE FUNCTION public.drive_adds(); \
             CREATE FUNCTION public.drive_added() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF current_setting('application_name') LIKE 'crawler %' THEN \
                 PERFORM pg_advisory_xact_lock(1, hashtext(NEW.fingerprint)); \
               END IF; \
               RETURN NULL; \
             END $$; \
             CREATE TRIGGER drive_added AFTER INSERT ON public.queue_jobs \
               FOR EACH ROW EXECUTE FUNCTION public.drive_added()",
        )
        .execute(&database.pool)
        .await
        .context("install the order and the lock")?;
        match settings.bug.as_deref() {
            None
            | Some(
                "takes-silence-for-success"
                | "takes-success-for-silence"
                | "goes-on-without-an-answer",
            ) => {}
            // One active job costs a crawler its batch, as in Go.
            Some("fails-the-batch") => {
                sqlx::raw_sql(
                    "CREATE FUNCTION public.drive_strict() RETURNS trigger LANGUAGE plpgsql AS $$ \
                     BEGIN \
                       IF current_setting('application_name') LIKE 'crawler %' \
                         AND EXISTS (SELECT FROM public.queue_jobs \
                           WHERE fingerprint = NEW.fingerprint AND status IN ('pending', 'retry')) \
                       THEN \
                         RAISE unique_violation; \
                       END IF; \
                       RETURN NEW; \
                     END $$; \
                     CREATE TRIGGER drive_strict BEFORE INSERT ON public.queue_jobs \
                       FOR EACH ROW EXECUTE FUNCTION public.drive_strict()",
                )
                .execute(&database.pool)
                .await?;
            }
            // Every save fails, and says so.
            Some("saves-nothing") => {
                database.set_fault("crawler %", STAGES[0], "22021").await;
            }
            Some(other) => bail!("unknown bug {other:?}"),
        }
        Ok(Self {
            settings,
            database,
            run: 0,
            requests: BTreeMap::new(),
            jobs: BTreeMap::new(),
            locks: BTreeMap::new(),
            crawlers: BTreeMap::new(),
            running: Vec::new(),
            is_stuck: false,
            read: Read::new(),
            taken: BTreeMap::new(),
        })
    }

    async fn reset(&mut self) -> Result<()> {
        for job in std::mem::take(&mut self.running) {
            job.abandon().await;
        }
        // One that has an open transaction goes first: another may wait for it.
        for commits in [true, false] {
            for name in CRAWLERS {
                let ends = |driven: &Driven| match driven.phase {
                    Phase::Commits(_) => commits,
                    Phase::Asks(_) | Phase::Waits(_) | Phase::Rests(_) => !commits,
                    Phase::Idle => false,
                };
                if self.crawlers.get(name).is_none_or(ends) {
                    self.replace(name).await;
                }
            }
        }
        for driven in self.crawlers.values_mut() {
            driven.forgets();
        }
        self.set_stuck(false).await;
        self.database.empty().await;
        self.run += 1;
        self.requests = (TORRENTS.iter())
            .map(|name| {
                let requests = (0..self.settings.size)
                    .map(|n| torrent(&format!("{} {name} {n}", self.run)))
                    .collect();
                (*name, requests)
            })
            .collect();
        self.name_jobs().await?;
        self.read.clear();
        self.taken.clear();
        Ok(())
    }

    async fn replace(&mut self, name: &'static str) {
        let mut saved = Batch::new();
        if let Some(old) = self.crawlers.remove(name) {
            saved = old.saved;
            old.crawler.kill(&self.database).await;
        }
        let driven = Driven {
            crawler: self.start_crawler(name).await,
            size: self.settings.size,
            phase: Phase::Idle,
            failed: Failed::default(),
            later: Default::default(),
            counted: Counted::default(),
            answer: BTreeMap::new(),
            saved,
        };
        self.crawlers.insert(name, driven);
    }

    async fn start_crawler(&self, name: &str) -> Crawler {
        let batch_limit = TORRENTS.len() * self.settings.size;
        if self.settings.bug.as_deref() == Some("goes-on-without-an-answer") {
            return Crawler::start_that_goes_on(&self.database, name, batch_limit).await;
        }
        Crawler::start(&self.database, name, batch_limit).await
    }

    async fn name_jobs(&mut self) -> Result<()> {
        self.jobs.clear();
        for mask in 1..1_usize << TORRENTS.len() {
            let batch: Batch = (TORRENTS.iter().enumerate())
                .filter(|(index, _)| mask >> index & 1 == 1)
                .map(|(_, torrent)| (*torrent).to_owned())
                .collect();
            let job = worker::job(&self.hashes(batch.iter().map(String::as_str)));
            self.jobs.insert(job.fingerprint, (batch.clone(), 0));
            for nth in 1..MOST_JOBS {
                let copy = fingerprint(&job.queue, &format!("{}#{}", job.payload, nth + 1));
                self.jobs.insert(copy, (batch.clone(), nth));
            }
        }
        let (fingerprints, names): (Vec<_>, Vec<_>) = self.jobs.clone().into_iter().unzip();
        let numbers = names.iter().map(|(_, nth)| Ok(i32::try_from(nth + 1)?));
        sqlx::raw_sql("DELETE FROM drive_jobs")
            .execute(&self.database.pool)
            .await?;
        sqlx::query("INSERT INTO drive_jobs SELECT * FROM unnest($1::text[], $2::integer[])")
            .bind(&fingerprints)
            .bind(numbers.collect::<Result<Vec<_>>>()?)
            .execute(&self.database.pool)
            .await?;
        let locks: Vec<i64> = sqlx::query_scalar(
            "SELECT hashtext(fingerprint)::bit(32)::bigint \
             FROM unnest($1::text[]) WITH ORDINALITY AS job(fingerprint, nth) ORDER BY nth",
        )
        .bind(fingerprints)
        .fetch_all(&self.database.pool)
        .await?;
        self.locks = locks.into_iter().zip(names).collect();
        Ok(())
    }

    /// Whether the model allows one more of these.
    fn is_left(&self, name: &'static str) -> bool {
        self.taken.get(name).copied().unwrap_or(0) < self.settings.most[name]
    }

    fn took(&mut self, name: &'static str) {
        *self.taken.entry(name).or_default() += 1;
    }

    /// The info hashes of these torrents, always in the same order, as their
    /// order is part of a job's fingerprint.
    fn hashes<'a>(&self, batch: impl IntoIterator<Item = &'a str>) -> Vec<String> {
        (batch.into_iter())
            .flat_map(|torrent| hashes(&self.requests[torrent]))
            .collect()
    }

    /// The model's torrent that this one stands for.
    fn torrent(&self, hash: &str) -> Result<&'static str> {
        (TORRENTS.into_iter())
            .find(|torrent| self.hashes([*torrent]).iter().any(|own| own == hash))
            .with_context(|| format!("{hash} is no torrent of this run"))
    }

    /// The version of a torrent of the model. All that stand for it have the same.
    fn version_in(&self, versions: &Read, torrent: &str) -> Result<u64> {
        let found: BTreeSet<u64> = (self.hashes([torrent]).iter())
            .map(|hash| versions.get(hash).copied().unwrap_or(0))
            .collect();
        ensure!(found.len() == 1, "{torrent} is there in part: {found:?}");
        Ok(*found.first().expect("a version"))
    }

    /// Takes spock's step. `false` if that isn't possible now.
    async fn step(&mut self, request: &Value) -> Result<bool> {
        let args = &request["args"];
        let action = request["action"].as_str().unwrap_or_default();
        let crawler = || {
            (CRAWLERS.into_iter())
                .find(|name| args[0] == **name)
                .context("a crawler")
        };
        let job = || -> Result<JobName> { Ok(serde_json::from_value(args[0].clone())?) };
        let fault = |at: usize| -> Result<Fault> {
            Ok(Fault {
                cause: serde_json::from_value(args[at].clone())?,
                sticks: args[at + 1] == true,
            })
        };
        self.order_jobs().await?;
        match action.rsplit("::").next().unwrap_or_default() {
            "save" => {
                let batch = serde_json::from_value(args[1].clone())?;
                self.save(crawler()?, batch, None).await
            }
            "save_fails" => {
                let batch: Batch = serde_json::from_value(args[1].clone())?;
                let fault = fault(2)?;
                if !self.may_fail(&batch, &fault) {
                    return Ok(false);
                }
                self.save(crawler()?, batch, Some(fault)).await
            }
            "save_unanswered" => {
                let batch = serde_json::from_value(args[1].clone())?;
                self.save_unanswered(crawler()?, batch).await
            }
            "answered" => self.answered(crawler()?).await,
            "again" => self.again(crawler()?, None).await,
            "again_fails" => {
                let (name, fault) = (crawler()?, fault(1)?);
                let Phase::Rests(batch) = &self.crawlers[name].phase else {
                    return Ok(false);
                };
                if !self.may_fail(batch, &fault) {
                    return Ok(false);
                }
                self.again(name, Some(fault)).await
            }
            "recovers" => {
                let was_stuck = self.is_stuck;
                self.set_stuck(false).await;
                Ok(was_stuck)
            }
            "commit" => self.commit(crawler()?, Fate::Acknowledged).await,
            "commit_fails" => self.commit(crawler()?, Fate::RolledBack).await,
            "commit_goes_unheard" => self.commit(crawler()?, Fate::ReplyLost).await,
            "crash" => {
                let name = crawler()?;
                let phase = &self.crawlers[name].phase;
                let is_at_work =
                    matches!(phase, Phase::Asks(_) | Phase::Commits(_) | Phase::Rests(_));
                if !is_at_work || !self.is_left("faults") {
                    return Ok(false);
                }
                self.replace(name).await;
                self.took("faults");
                self.let_others_go_on().await?;
                Ok(true)
            }
            "ask" => {
                let batch: Batch = serde_json::from_value(args[0].clone())?;
                // It would wait for the transaction that has added the same job.
                let is_added =
                    (self.added().await?.values()).any(|jobs| jobs.contains(&(batch.clone(), 0)));
                if batch.is_empty() || !self.is_left("requests") || is_added {
                    return Ok(false);
                }
                let hashes = self.hashes(batch.iter().map(String::as_str));
                worker::request(&self.database, &hashes).await;
                self.took("requests");
                Ok(true)
            }
            "claim" => {
                let wanted = job()?;
                let active = self.active_jobs().await?;
                let Some(id) = active.get(&wanted) else {
                    return Ok(false);
                };
                match worker::claim(&self.database, id).await {
                    Some(running) => {
                        self.running.push(running);
                        Ok(true)
                    }
                    None => Ok(false),
                }
            }
            "finish" => {
                let Some(running) = self.take_running(&job()?).await? else {
                    return Ok(false);
                };
                for (hash, version) in &running.read {
                    let newest = self.read.entry(hash.clone()).or_default();
                    *newest = (*newest).max(*version);
                }
                running.end(JobVerdict::Complete).await;
                Ok(true)
            }
            "fail" => {
                if !self.is_left("failures") {
                    return Ok(false);
                }
                let Some(running) = self.take_running(&job()?).await? else {
                    return Ok(false);
                };
                running.end(JobVerdict::Fail("drive".to_owned())).await;
                self.took("failures");
                Ok(true)
            }
            other => bail!("the driver has no step {other}"),
        }
    }

    async fn set_stuck(&mut self, is_stuck: bool) {
        if self.is_stuck != is_stuck {
            self.database.set_stuck("crawler %", is_stuck).await;
            self.is_stuck = is_stuck;
        }
    }

    /// The model's condition for a try that fails.
    fn may_fail(&self, batch: &Batch, fault: &Fault) -> bool {
        let is_left = if self.is_stuck {
            !fault.sticks
        } else {
            self.is_left("faults")
        };
        let is_refused = fault.cause == "IsRefused" && (fault.sticks || self.is_stuck);
        // Where 100 torrents stand for one, the crawler halves those, and the model doesn't know that.
        let is_a_cause = self.settings.size == 1 || fault.cause == "IsBusy";
        is_a_cause && is_left && !is_refused && !self.is_open(batch)
    }

    async fn save(
        &mut self,
        name: &'static str,
        batch: Batch,
        fault: Option<Fault>,
    ) -> Result<bool> {
        let is_idle = matches!(self.crawlers[name].phase, Phase::Idle);
        let is_stuck = self.is_stuck && fault.is_none();
        if !is_idle || is_stuck || batch.is_empty() || !self.is_left("saves") {
            return Ok(false);
        }
        self.took("saves");
        let requests = self.requests(&batch);
        self.set_fault(name, fault.as_ref()).await?;
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        driven.forgets();
        let stop = driven.crawler.save(&self.database, &requests).await;
        self.stops(name, stop, batch, fault).await
    }

    fn requests(&self, batch: &Batch) -> Vec<DhtPersistTorrentRequest> {
        (batch.iter())
            .flat_map(|torrent| self.requests[torrent.as_str()].clone())
            .collect()
    }

    async fn save_unanswered(&mut self, name: &'static str, batch: Batch) -> Result<bool> {
        let is_idle = matches!(self.crawlers[name].phase, Phase::Idle);
        let is_left = self.is_left("saves") && self.is_left("faults");
        if !is_idle || batch.is_empty() || !is_left {
            return Ok(false);
        }
        self.took("saves");
        self.took("faults");
        let requests = self.requests(&batch);
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        driven.forgets();
        driven.phase = if driven.crawler.save_unanswered(&requests).await {
            Phase::Asks(batch)
        } else {
            Phase::Rests(batch)
        };
        Ok(true)
    }

    async fn answered(&mut self, name: &'static str) -> Result<bool> {
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        let Phase::Asks(batch) = &driven.phase else {
            return Ok(false);
        };
        if self.is_stuck {
            return Ok(false);
        }
        let batch = batch.clone();
        let stop = driven.crawler.answered(&self.database).await;
        driven.stops(stop, batch)?;
        Ok(true)
    }

    async fn again(&mut self, name: &'static str, fault: Option<Fault>) -> Result<bool> {
        let Phase::Rests(batch) = &self.crawlers[name].phase else {
            return Ok(false);
        };
        if self.is_stuck && fault.is_none() {
            return Ok(false);
        }
        let batch = batch.clone();
        self.set_fault(name, fault.as_ref()).await?;
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        let stop = driven.crawler.again(&self.database).await;
        self.stops(name, stop, batch, fault).await
    }

    async fn set_fault(&mut self, name: &str, fault: Option<&Fault>) -> Result<()> {
        let Some(fault) = fault else {
            return Ok(());
        };
        if !self.is_stuck {
            self.took("faults");
        }
        self.set_stuck(self.is_stuck || fault.sticks).await;
        let stage = STAGES[usize::try_from(self.run)? % STAGES.len()];
        let program = &self.crawlers[name].crawler.name;
        self.database.set_fault(program, stage, fault.code()?).await;
        Ok(())
    }

    async fn stops(
        &mut self,
        name: &'static str,
        stop: Stop,
        batch: Batch,
        fault: Option<Fault>,
    ) -> Result<bool> {
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        if fault.is_some() {
            ensure!(
                matches!(stop, Stop::Rests | Stop::Ended),
                "a statement failed, and the crawler goes on"
            );
            self.database.clear_fault(&driven.crawler.name).await;
        }
        driven.stops(stop, batch)?;
        Ok(true)
    }

    async fn commit(&mut self, name: &'static str, fate: Fate) -> Result<bool> {
        let is_fault = fate != Fate::Acknowledged;
        if is_fault && !self.is_left("faults") || !is_fault && self.is_stuck {
            return Ok(false);
        }
        let is_saved = matches!(fate, Fate::Acknowledged | Fate::ReplyLost);
        let fate = match (self.settings.bug.as_deref(), fate) {
            (Some("takes-silence-for-success"), Fate::RolledBack) => Fate::FalselyAcknowledged,
            (Some("takes-silence-for-success"), _) => Fate::Acknowledged,
            (Some("takes-success-for-silence"), Fate::Acknowledged) => Fate::ReplyLost,
            (_, fate) => fate,
        };
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        let Phase::Commits(batch) = &driven.phase else {
            return Ok(false);
        };
        let batch = batch.clone();
        if is_saved {
            driven.saved.extend(batch.iter().cloned());
        }
        driven.failed.unheard |= is_fault;
        let stop = driven.crawler.end(&self.database, fate).await;
        driven.stops(stop, batch)?;
        if is_fault {
            self.took("faults");
        }
        self.let_others_go_on().await?;
        Ok(true)
    }

    async fn let_others_go_on(&mut self) -> Result<()> {
        for driven in self.crawlers.values_mut() {
            if let Phase::Waits(batch) = &driven.phase {
                let batch = batch.clone();
                let stop = driven.crawler.go_on(&self.database).await;
                driven.stops(stop, batch)?;
            }
        }
        Ok(())
    }

    /// Whether an open transaction has written one of these torrents.
    fn is_open(&self, batch: &Batch) -> bool {
        (self.crawlers.values()).any(|driven| match &driven.phase {
            Phase::Commits(other) => !other.is_disjoint(batch),
            Phase::Idle | Phase::Asks(_) | Phase::Waits(_) | Phase::Rests(_) => false,
        })
    }

    async fn take_running(&mut self, job: &JobName) -> Result<Option<Running>> {
        let active = self.active_jobs().await?;
        let running =
            (self.running.iter()).position(|running| active.get(job) == Some(&running.id));
        Ok(running.map(|index| self.running.swap_remove(index)))
    }

    /// A worker has changed when some jobs are due.
    async fn order_jobs(&self) -> Result<()> {
        sqlx::query(
            "UPDATE queue_jobs SET run_after = public.drive_due(fingerprint) \
             WHERE id IN (SELECT id FROM queue_jobs \
                          WHERE status IN ('pending', 'retry') FOR UPDATE SKIP LOCKED)",
        )
        .execute(&self.database.pool)
        .await?;
        Ok(())
    }

    async fn active_jobs(&self) -> Result<BTreeMap<JobName, String>> {
        let mut active = BTreeMap::new();
        for job in self.database.jobs().await {
            if job.is_active() {
                let name = (self.jobs.get(&job.fingerprint))
                    .with_context(|| format!("an unusual job: {job:?}"))?;
                ensure!(
                    active.insert(name.clone(), job.id).is_none(),
                    "two active jobs {name:?}"
                );
            }
        }
        Ok(active)
    }

    /// The jobs that the crawlers have added in transactions that are still open.
    async fn added(&self) -> Result<BTreeMap<String, BTreeSet<JobName>>> {
        let locks = sqlx::query(
            "SELECT activity.application_name, locks.objid::bigint AS key FROM pg_locks AS locks \
             JOIN pg_stat_activity AS activity USING (pid) \
             WHERE locks.locktype = 'advisory' AND locks.classid = 1 \
             AND activity.datname = current_database()",
        )
        .fetch_all(&self.database.pool)
        .await?;
        let mut added = BTreeMap::<_, BTreeSet<_>>::new();
        for lock in locks {
            let crawler: String = lock.try_get("application_name")?;
            let crawler = crawler.trim_start_matches("crawler ").to_owned();
            let name = (self.locks.get(&lock.try_get("key")?))
                .context("a crawler has added an unusual job")?;
            added.entry(crawler).or_default().insert(name.clone());
        }
        Ok(added)
    }

    async fn state(&self) -> Result<Value> {
        let (torrents, active, locked, mut added) = (
            self.database.torrents().await,
            self.active_jobs().await?,
            self.database.locked_jobs().await,
            self.added().await?,
        );
        for (hash, torrent) in &torrents {
            ensure!(
                torrent.parts == PARTS,
                "{} is saved in part: {torrent:?}",
                self.torrent(hash)?
            );
        }
        let versions: Read = (torrents.into_iter())
            .map(|(hash, torrent)| (hash, torrent.version))
            .collect();
        let mut jobs = Vec::new();
        let mut held = BTreeSet::new();
        for (name, id) in &active {
            let is_locked = locked.contains(id);
            let state = match self.running.iter().find(|running| running.id == *id) {
                Some(running) => {
                    ensure!(is_locked, "a worker runs {name:?}, whose row is free");
                    let read = (name.0.iter())
                        .map(|torrent| {
                            Ok(json!([torrent, self.version_in(&running.read, torrent)?]))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    json!({ "Running": { "read": read } })
                }
                None => {
                    if is_locked {
                        held.insert(name);
                    }
                    json!("Waiting")
                }
            };
            jobs.push(json!([name, state]));
        }
        let mut crawlers = Vec::new();
        for (name, driven) in &self.crawlers {
            let Failed { times, unheard } = driven.failed;
            let failed = json!({ "times": times, "unheard": unheard });
            let phase = match &driven.phase {
                Phase::Idle => json!("Idle"),
                Phase::Asks(batch) => json!({ "Asks": { "batch": batch } }),
                Phase::Waits(batch) => json!({ "Waits": { "batch": batch, "failed": failed } }),
                Phase::Rests(batch) => json!({ "Rests": { "batch": batch, "failed": failed } }),
                Phase::Commits(batch) => {
                    // Two open transactions never have a torrent in common.
                    let own: Vec<_> = held.extract_if(.., |job| job.0.is_subset(batch)).collect();
                    json!({ "Commits": {
                        "batch": batch,
                        "failed": failed,
                        "adds": added.remove(*name).unwrap_or_default(),
                        "holds": own,
                    } })
                }
            };
            crawlers.push(json!([name, phase]));
        }
        ensure!(added.is_empty(), "who has added {added:?}?");
        ensure!(held.is_empty(), "who holds {held:?}?");
        let of_each = |versions: &Read| {
            (TORRENTS.iter())
                .map(|torrent| Ok(json!([torrent, self.version_in(versions, torrent)?])))
                .collect::<Result<Vec<_>>>()
        };
        let of_each_crawler = |what: &dyn Fn(&Driven) -> Value| -> Vec<_> {
            (self.crawlers.iter())
                .map(|(name, driven)| json!([name, what(driven)]))
                .collect()
        };
        let answers = of_each_crawler(&|driven| {
            let answer = |torrent| driven.answer.get(torrent).copied().unwrap_or("Nothing");
            TORRENTS
                .map(|torrent| json!([torrent, answer(torrent)]))
                .into()
        });
        let taken = |name: &str| self.taken.get(name).copied().unwrap_or(0);
        Ok(json!({
            "version": of_each(&versions)?,
            "read": of_each(&self.read)?,
            "jobs": jobs,
            "crawler": crawlers,
            "later": of_each_crawler(&|driven| json!(driven.later)),
            "answer": answers,
            "saved": of_each_crawler(&|driven| json!(driven.saved)),
            "is_stuck": self.is_stuck,
            "saves": taken("saves"),
            "requests": taken("requests"),
            "faults": taken("faults"),
            "failures": taken("failures"),
        }))
    }

    async fn stop(mut self) {
        for job in std::mem::take(&mut self.running) {
            job.abandon().await;
        }
        let (open, others): (Vec<_>, Vec<_>) = (std::mem::take(&mut self.crawlers).into_values())
            .partition(|driven| matches!(driven.phase, Phase::Commits(_)));
        for driven in open.into_iter().chain(others) {
            driven.crawler.kill(&self.database).await;
        }
        self.database.drop().await;
    }
}

impl Driven {
    /// It has nothing to do with its last batch any more.
    fn forgets(&mut self) {
        self.answer.clear();
        self.saved.clear();
        self.counted = Counted::default();
    }

    /// Its try for `batch` is over, or has got to where it waits.
    fn stops(&mut self, stop: Stop, batch: Batch) -> Result<()> {
        let is_going_on = match stop {
            Stop::Commits => Some(Phase::Commits(batch.clone())),
            Stop::Waits => Some(Phase::Waits(batch.clone())),
            Stop::Rests | Stop::Ended => None,
        };
        let now = self.crawler.counted();
        let new = now.since(self.counted);
        self.counted = now;
        if let Some(phase) = is_going_on {
            ensure!(
                new == Counted::default(),
                "it counts before it is over: {new:?}"
            );
            self.phase = phase;
            return Ok(());
        }
        let answers = [
            ("Saved", new.saved),
            ("Rejected", new.rejected),
            ("GivenUp", new.given_up),
            ("Unknown", new.unknown),
        ];
        let mut next = batch.clone();
        if let Some((answer, torrents)) = answers.into_iter().find(|(_, torrents)| *torrents > 0) {
            ensure!(
                torrents == batch.len() * self.size && new.ended() == torrents,
                "{new:?} for {batch:?}"
            );
            let each = batch.iter().map(|torrent| (torrent.clone(), answer));
            self.answer.extend(each);
            let unheard;
            (next, unheard) = std::mem::take(&mut self.later);
            self.failed = Failed::none(unheard);
        } else if new.halved > 0 {
            ensure!(new.halved == 1 && batch.len() == 2, "{new:?} for {batch:?}");
            let unheard = self.failed.unheard;
            self.failed = Failed::none(unheard);
            let second = next.last().expect("two").clone();
            self.later = (next.split_off(&second), unheard);
        } else if new.busy == 0 {
            self.failed.times += 1;
        }
        self.phase = if next.is_empty() {
            Phase::Idle
        } else {
            Phase::Rests(next)
        };
        ensure!(
            matches!(self.phase, Phase::Idle) == (stop == Stop::Ended),
            "it stops with {stop:?} after {new:?} for {batch:?}"
        );
        Ok(())
    }
}
