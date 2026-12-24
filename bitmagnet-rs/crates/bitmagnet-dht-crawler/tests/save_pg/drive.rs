//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/crawler_save.spock`, with the real crawler and
//! the queue's real claim. `drive-crawler-save.sh` starts it.
//!
//! After each step it reads from PostgreSQL which torrents are saved and how
//! often, the active jobs, which of their rows are locked, and which job an open
//! transaction has added. Only what a crawler counted comes from the crawler. The
//! driver knows itself which batch a crawler has, what the stand-in for a worker
//! has read, and how many steps of a kind it took.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_dht_crawler::{DhtPersistTorrentRequest, DHT_TORRENT_CLASSIFIER_BATCH_LIMIT};
use bitmagnet_queue::JobVerdict;
use serde_json::{json, Value};
use sqlx::Row as _;

use super::commit_proxy::Fate;
use super::crawler::{hashes, torrent, Answer, Crawler, Stop};
use super::database::Database;
use super::worker::{self, Read, Running};

const DRIVE: &str = "SPOCK_DRIVE_CRAWLER_SAVE";
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";

/// The model's torrents.
const TORRENTS: [&str; 2] = ["a", "b"];
const CRAWLERS: [&str; 2] = ["one", "two"];
/// The tables that a save writes, in its order. One of them fails in `save_fails`.
const STAGES: [&str; 6] = [
    "torrents",
    "torrent_files",
    "torrent_file_summary",
    "torrents_torrent_sources",
    "torrent_pieces",
    "queue_jobs",
];
/// What a save writes next to each torrent: files, summary, source and pieces.
const PARTS: [i64; 4] = [2, 1, 1, 1];

type Batch = BTreeSet<String>;
/// The model's name for a job: its torrents, and how many other jobs were active
/// for them when it was added. See [`listing`].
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
}

struct Driven {
    crawler: Crawler,
    phase: Phase,
    answer: &'static str,
}

struct Drive {
    settings: Settings,
    database: Database,
    /// Sets the torrents of a run apart from those before.
    run: u64,
    requests: BTreeMap<&'static str, Vec<DhtPersistTorrentRequest>>,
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
        // `save_fails` names a table in `drive_fault`. A job that a crawler adds
        // takes a lock that others can see before it commits.
        let triggers: String = (STAGES.iter())
            .map(|table| {
                format!(
                    "CREATE TRIGGER drive_fault BEFORE INSERT ON public.{table} \
                     FOR EACH STATEMENT EXECUTE FUNCTION public.drive_fault();"
                )
            })
            .collect();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE public.drive_fault (stage text NOT NULL); \
             CREATE FUNCTION public.drive_fault() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF EXISTS (SELECT FROM public.drive_fault WHERE stage = TG_TABLE_NAME) THEN \
                 RAISE EXCEPTION 'drive: this statement fails'; \
               END IF; \
               RETURN NULL; \
             END $$; \
             {triggers} \
             CREATE FUNCTION public.drive_added() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF current_setting('application_name') LIKE 'crawler %' THEN \
                 PERFORM pg_advisory_xact_lock(1, hashtext(NEW.payload ->> 'InfoHashes')); \
               END IF; \
               RETURN NULL; \
             END $$; \
             CREATE TRIGGER drive_added AFTER INSERT ON public.queue_jobs \
               FOR EACH ROW EXECUTE FUNCTION public.drive_added()"
        )))
        .execute(&database.pool)
        .await
        .context("install the fault and the lock")?;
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
                sqlx::raw_sql("INSERT INTO drive_fault VALUES ('torrents')")
                    .execute(&database.pool)
                    .await?;
            }
            Some(other) => bail!("unknown bug {other:?}"),
        }
        Ok(Self {
            settings,
            database,
            run: 0,
            requests: BTreeMap::new(),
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
                    Phase::Waits(_) => !commits,
                    Phase::Idle => false,
                };
                if self.crawlers.get(name).is_none_or(ends) {
                    self.replace(name).await;
                }
            }
        }
        for driven in self.crawlers.values_mut() {
            driven.answer = "Nothing";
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
        self.read.clear();
        self.taken.clear();
        Ok(())
    }

    async fn replace(&mut self, name: &'static str) {
        if let Some(old) = self.crawlers.remove(name) {
            old.crawler.kill(&self.database).await;
        }
        let driven = Driven {
            crawler: Crawler::start(&self.database, name, TORRENTS.len() * self.settings.size)
                .await,
            phase: Phase::Idle,
            answer: "Nothing",
        };
        self.crawlers.insert(name, driven);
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
                let stage = STAGES[usize::try_from(self.run)? % STAGES.len()];
                let took = self.save(crawler()?, batch, Some(stage)).await?;
                if took {
                    self.took("faults");
                }
                Ok(took)
            }
            "commit" => self.commit(crawler()?, Fate::Acknowledged).await,
            "commit_fails" => self.commit(crawler()?, Fate::RolledBack).await,
            "commit_goes_unheard" => self.commit(crawler()?, Fate::ReplyLost).await,
            "crash" => {
                let name = crawler()?;
                if !matches!(self.crawlers[name].phase, Phase::Commits(_))
                    || !self.is_left("faults")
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

    async fn save(
        &mut self,
        name: &'static str,
        batch: Batch,
        fails_at: Option<&str>,
    ) -> Result<bool> {
        let is_idle = matches!(self.crawlers[name].phase, Phase::Idle);
        if !is_idle || batch.is_empty() || !self.is_left("saves") {
            return Ok(false);
        }
        self.took("saves");
        if let Some(stage) = fails_at {
            sqlx::query("INSERT INTO drive_fault VALUES ($1)")
                .bind(stage)
                .execute(&self.database.pool)
                .await?;
        }
        let requests: Vec<_> = (batch.iter())
            .flat_map(|torrent| self.requests[torrent.as_str()].clone())
            .collect();
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        driven.answer = "Nothing";
        let stop = driven.crawler.save(&self.database, &requests).await;
        driven.stops(stop, batch);
        if let Some(stage) = fails_at {
            ensure!(
                driven.answer == "Rejected",
                "{stage} failed, and the crawler says {}",
                driven.answer
            );
            sqlx::query("DELETE FROM drive_fault WHERE stage = $1")
                .bind(stage)
                .execute(&self.database.pool)
                .await?;
        }
        Ok(true)
    }

    async fn commit(&mut self, name: &'static str, fate: Fate) -> Result<bool> {
        let is_fault = fate != Fate::Acknowledged;
        if is_fault && !self.is_left("faults") {
            return Ok(false);
        }
        let fate = match (self.settings.bug.as_deref(), fate) {
            (Some("takes-silence-for-success"), Fate::RolledBack) => Fate::FalselyAcknowledged,
            (Some("takes-silence-for-success"), _) => Fate::Acknowledged,
            (Some("takes-success-for-silence"), Fate::Acknowledged) => Fate::ReplyLost,
            (_, fate) => fate,
        };
        let driven = self.crawlers.get_mut(name).expect("a crawler");
        if !matches!(driven.phase, Phase::Commits(_)) {
            return Ok(false);
        }
        let answer = driven.crawler.end(&self.database, fate).await;
        driven.stops(Stop::Ended(answer), Batch::new());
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
            Phase::Idle | Phase::Waits(_) => false,
        })
    }

    async fn take_running(&mut self, job: &JobName) -> Result<Option<Running>> {
        let active = self.active_jobs().await?;
        let running =
            (self.running.iter()).position(|running| active.get(job) == Some(&running.id));
        Ok(running.map(|index| self.running.swap_remove(index)))
    }

    fn job_name(&self, named: &[String]) -> Result<JobName> {
        let batch = (named.iter())
            .map(|hash| self.torrent(hash).map(str::to_owned))
            .collect::<Result<Batch>>()?;
        let hashes = self.hashes(batch.iter().map(String::as_str));
        let nth = (0..MOST_JOBS)
            .find(|nth| listing(&hashes, *nth) == named)
            .with_context(|| format!("an unusual job for {batch:?}: {named:?}"))?;
        Ok((batch, nth))
    }

    async fn active_jobs(&self) -> Result<BTreeMap<JobName, String>> {
        let mut active = BTreeMap::new();
        for job in self.database.jobs().await {
            if job.is_active() {
                let name = self.job_name(&job.names)?;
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
            let name = self.named_by(lock.try_get("key")?).await?;
            added.entry(crawler).or_default().insert(name);
        }
        Ok(added)
    }

    /// The job whose list of info hashes has this hash.
    async fn named_by(&self, key: i64) -> Result<JobName> {
        for mask in 1..1_usize << TORRENTS.len() {
            let batch: Batch = (TORRENTS.iter().enumerate())
                .filter(|(index, _)| mask >> index & 1 == 1)
                .map(|(_, torrent)| (*torrent).to_owned())
                .collect();
            let hashes = self.hashes(batch.iter().map(String::as_str));
            for nth in 0..MOST_JOBS {
                let found: i64 = sqlx::query_scalar(
                    "SELECT hashtext($1::text)::bit(32)::bigint FROM (SELECT) AS one",
                )
                .bind(format!("[\"{}\"]", listing(&hashes, nth).join("\", \"")))
                .fetch_one(&self.database.pool)
                .await?;
                if found == key {
                    return Ok((batch, nth));
                }
            }
        }
        bail!("a crawler has added an unusual job")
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
            let phase = match &driven.phase {
                Phase::Idle => json!("Idle"),
                Phase::Waits(batch) => json!({ "Waits": { "batch": batch } }),
                Phase::Commits(batch) => {
                    // Two open transactions never have a torrent in common.
                    let own: Vec<_> = held.extract_if(.., |job| job.0.is_subset(batch)).collect();
                    json!({ "Commits": {
                        "batch": batch,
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
        let taken = |name: &str| self.taken.get(name).copied().unwrap_or(0);
        Ok(json!({
            "version": of_each(&versions)?,
            "read": of_each(&self.read)?,
            "jobs": jobs,
            "crawler": crawlers,
            "answer": answers,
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
            Stop::Ended(answer) => {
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

/// How a job lists these torrents if so many others are active for them. The
/// queue takes no second active job with the same payload, and the workers take
/// at most 100 hashes, in any order and also twice: so it turns the list, and
/// names the first torrent again once the list is back where it was.
fn listing(hashes: &[String], nth: usize) -> Vec<String> {
    let mut listing = hashes.to_vec();
    listing.rotate_left(nth % hashes.len());
    listing.extend(vec![listing[0].clone(); nth / hashes.len()]);
    listing
}
