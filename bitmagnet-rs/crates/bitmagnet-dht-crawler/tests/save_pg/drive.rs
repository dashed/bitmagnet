//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/crawler_save.spock`, with the real crawler and
//! the queue's real claim. `drive-crawler-save.sh` starts it.
//!
//! After each step it reads from PostgreSQL which torrents are saved and how
//! often, the active jobs, which of their rows are locked, and which job an open
//! transaction has added. Only what a crawler counted comes from the crawler. The
//! driver knows itself which batch a crawler has, how its attempts have ended, what
//! the stand-in for a worker has read, and how many steps of a kind it took.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_dht_crawler::{DhtPersistTorrentRequest, DHT_TORRENT_CLASSIFIER_BATCH_LIMIT};
use bitmagnet_queue::{fingerprint, JobVerdict};
use serde_json::{json, Value};
use sqlx::Row as _;

use super::commit_proxy::Fate;
use super::crawler::{hashes, torrent, Answer, Crawler, Stop};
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
    Waits(Batch),
    Commits(Batch),
    Rests(Batch),
}

/// The model's struct of that name: the attempts that have failed to save a batch.
#[derive(Clone, Copy, Default)]
struct Failed {
    times: u64,
    unheard: bool,
}

struct Driven {
    crawler: Crawler,
    phase: Phase,
    failed: Failed,
    answer: &'static str,
    is_saved: bool,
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
        // A job that a crawler adds takes a lock that others can see before it commits.
        sqlx::raw_sql(
            "CREATE FUNCTION public.drive_added() RETURNS trigger LANGUAGE plpgsql AS $$ \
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
        .context("install the lock")?;
        match settings.bug.as_deref() {
            None | Some("takes-silence-for-success" | "takes-success-for-silence") => {}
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
                database.set_fault("crawler %", STAGES[0], false).await;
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
                    Phase::Waits(_) | Phase::Rests(_) => !commits,
                    Phase::Idle => false,
                };
                if self.crawlers.get(name).is_none_or(ends) {
                    self.replace(name).await;
                }
            }
        }
        for driven in self.crawlers.values_mut() {
            driven.answer = "Nothing";
            driven.is_saved = false;
        }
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
        let mut is_saved = false;
        if let Some(old) = self.crawlers.remove(name) {
            is_saved = old.is_saved;
            old.crawler.kill(&self.database).await;
        }
        let driven = Driven {
            crawler: Crawler::start(&self.database, name, TORRENTS.len() * self.settings.size)
                .await,
            phase: Phase::Idle,
            failed: Failed::default(),
            answer: "Nothing",
            is_saved,
        };
        self.crawlers.insert(name, driven);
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
        self.order_jobs().await?;
        match action.rsplit("::").next().unwrap_or_default() {
            "save" => {
                let batch = serde_json::from_value(args[1].clone())?;
                self.save(crawler()?, batch, None).await
            }
            "save_fails" => {
                let batch: Batch = serde_json::from_value(args[1].clone())?;
                if !self.is_left("faults") || self.is_open(&batch) {
                    return Ok(false);
                }
                let took = self.save(crawler()?, batch, Some(args[2] == true)).await?;
                if took {
                    self.took("faults");
                }
                Ok(took)
            }
            "again" => self.again(crawler()?, None).await,
            "again_fails" => {
                let name = crawler()?;
                let Phase::Rests(batch) = &self.crawlers[name].phase else {
                    return Ok(false);
                };
                if !self.is_left("faults") || self.is_open(batch) {
                    return Ok(false);
                }
                self.took("faults");
                self.again(name, Some(args[1] == true)).await
            }
            "commit" => self.commit(crawler()?, Fate::Acknowledged).await,
            "commit_fails" => self.commit(crawler()?, Fate::RolledBack).await,
            "commit_goes_unheard" => self.commit(crawler()?, Fate::ReplyLost).await,
            "crash" => {
                let name = crawler()?;
                let phase = &self.crawlers[name].phase;
                if !matches!(phase, Phase::Commits(_) | Phase::Rests(_)) || !self.is_left("faults")
                {
                    return Ok(false);
                }
                self.replace(name).await;
                self.took("faults");
                self.let_others_go_on().await;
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

    /// If one of the statements is to fail, `fails` says whether the error may pass.
    async fn save(
        &mut self,
        name: &'static str,
        batch: Batch,
        fails: Option<bool>,
    ) -> Result<bool> {
        let is_idle = matches!(self.crawlers[name].phase, Phase::Idle);
        if !is_idle || batch.is_empty() || !self.is_left("saves") {
            return Ok(false);
        }
        self.took("saves");
        self.set_fault(name, fails).await?;
        let requests: Vec<_> = (batch.iter())
            .flat_map(|torrent| self.requests[torrent.as_str()].clone())
            .collect();
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        (driven.answer, driven.is_saved) = ("Nothing", false);
        let stop = driven.crawler.save(&self.database, &requests).await;
        self.stops(name, stop, batch, fails).await
    }

    async fn again(&mut self, name: &'static str, fails: Option<bool>) -> Result<bool> {
        let Phase::Rests(batch) = &self.crawlers[name].phase else {
            return Ok(false);
        };
        let batch = batch.clone();
        self.set_fault(name, fails).await?;
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        let stop = driven.crawler.again(&self.database).await;
        self.stops(name, stop, batch, fails).await
    }

    async fn set_fault(&self, name: &str, fails: Option<bool>) -> Result<()> {
        if let Some(passes) = fails {
            let stage = STAGES[usize::try_from(self.run)? % STAGES.len()];
            let program = &self.crawlers[name].crawler.name;
            self.database.set_fault(program, stage, passes).await;
        }
        Ok(())
    }

    async fn stops(
        &mut self,
        name: &'static str,
        stop: Stop,
        batch: Batch,
        fails: Option<bool>,
    ) -> Result<bool> {
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        if fails.is_some() {
            ensure!(
                matches!(stop, Stop::Rests | Stop::Ended(_)),
                "a statement failed, and the crawler goes on"
            );
            driven.failed.times += 1;
            self.database.clear_fault(&driven.crawler.name).await;
        }
        driven.stops(stop, batch);
        Ok(true)
    }

    async fn commit(&mut self, name: &'static str, fate: Fate) -> Result<bool> {
        let is_fault = fate != Fate::Acknowledged;
        if is_fault && !self.is_left("faults") {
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
        driven.is_saved |= is_saved;
        if is_fault {
            driven.failed.times += 1;
            driven.failed.unheard = true;
        }
        let stop = driven.crawler.end(&self.database, fate).await;
        driven.stops(stop, batch);
        if is_fault {
            self.took("faults");
        }
        self.let_others_go_on().await;
        Ok(true)
    }

    async fn let_others_go_on(&mut self) {
        for driven in self.crawlers.values_mut() {
            if let Phase::Waits(batch) = &driven.phase {
                let batch = batch.clone();
                let stop = driven.crawler.go_on(&self.database).await;
                driven.stops(stop, batch);
            }
        }
    }

    /// Whether an open transaction has written one of these torrents.
    fn is_open(&self, batch: &Batch) -> bool {
        (self.crawlers.values()).any(|driven| match &driven.phase {
            Phase::Commits(other) => !other.is_disjoint(batch),
            Phase::Idle | Phase::Waits(_) | Phase::Rests(_) => false,
        })
    }

    async fn take_running(&mut self, job: &JobName) -> Result<Option<Running>> {
        let active = self.active_jobs().await?;
        let running =
            (self.running.iter()).position(|running| active.get(job) == Some(&running.id));
        Ok(running.map(|index| self.running.swap_remove(index)))
    }

    /// Of several jobs that wait for the same torrents, the first is due first: that is the one
    /// that a save holds. Which one it is makes no difference to the model.
    async fn order_jobs(&self) -> Result<()> {
        for (id, nth) in (self.active_jobs().await?.iter()).map(|((_, nth), id)| (id, *nth)) {
            sqlx::query(
                "UPDATE queue_jobs SET run_after = clock_timestamp() + $2 * interval '1 hour' \
                 WHERE id = (SELECT id FROM queue_jobs WHERE id = $1 FOR UPDATE SKIP LOCKED)",
            )
            .bind(id)
            .bind(i32::try_from(nth + 1)?)
            .execute(&self.database.pool)
            .await?;
        }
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
        let answers: Vec<_> = (self.crawlers.iter())
            .map(|(name, driven)| json!([name, driven.answer]))
            .collect();
        let is_saved: Vec<_> = (self.crawlers.iter())
            .map(|(name, driven)| json!([name, driven.is_saved]))
            .collect();
        let taken = |name: &str| self.taken.get(name).copied().unwrap_or(0);
        Ok(json!({
            "version": of_each(&versions)?,
            "read": of_each(&self.read)?,
            "jobs": jobs,
            "crawler": crawlers,
            "answer": answers,
            "is_saved": is_saved,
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
    fn stops(&mut self, stop: Stop, batch: Batch) {
        self.phase = match stop {
            Stop::Commits => Phase::Commits(batch),
            Stop::Waits => Phase::Waits(batch),
            Stop::Rests => Phase::Rests(batch),
            Stop::Ended(answer) => {
                self.failed = Failed::default();
                self.answer = match answer {
                    Answer::Saved => "Saved",
                    Answer::Rejected => "Rejected",
                    Answer::Unknown => "Unknown",
                };
                Phase::Idle
            }
        };
    }
}
