//! Generated histories: two crawlers whose batches overlap, two workers and others
//! who ask for jobs, all at once, with failing statements, lost replies and kills.
//!
//! What each crawler must count follows from what goes wrong with its batch. An
//! attempt that fails for another reason, such as a deadlock, is an error. At the
//! end the rows are read over a new connection: the torrents are those of the
//! commits that PostgreSQL got, each whole, and a job has read the last change of
//! each. These are the rules of `crawler_save.spock`, whose steps the driver takes
//! one by one.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal};
use bitmagnet_dht_crawler::DhtPersistTorrentRequest;
use bitmagnet_queue::{
    AdmittedConsumeOutcome, ConsumeOutcome, JobVerdict, ProcessTorrentAdmission, QueueStore,
};

use super::cases::PARTS;
use super::commit_proxy::Fate;
use super::consume::consume_process_torrent;
use super::crawler::{hashes, torrent, Answer, Crawler, Stop};
use super::database::{Database, STAGES};
use super::worker::{self, Read};

const CRAWLERS: [&str; 2] = ["one", "two"];
/// Batches are made of these many groups of torrents, so most have more than the
/// 100 that fit in a statement and in a job.
const GROUPS: usize = 4;
const GROUP: usize = 45;
const ATTEMPTS: usize = 3;

/// How an attempt to save a batch ends, unless it succeeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trouble {
    /// The first insert into this table fails. With `true`, the error may pass.
    Statement(usize, bool),
    CommitFails,
    ReplyLost,
    /// The crawler is killed when it commits.
    Killed,
}

#[derive(Debug, Clone, PartialEq)]
struct Save {
    groups: BTreeSet<usize>,
    /// The torrents come in the opposite order.
    is_reversed: bool,
    /// The first attempts.
    troubles: Vec<Trouble>,
    /// How many milliseconds pass before each commit.
    pause: u64,
}

/// What happens to a job that a worker has claimed, after some milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Run {
    Ends,
    /// Only a job that has not failed yet.
    Fails,
    /// The worker is killed.
    Killed,
}

#[derive(Debug, Clone, PartialEq)]
struct History {
    saves: [Vec<Save>; 2],
    /// Someone else asks for a job for these groups, after some milliseconds.
    requests: Vec<(u64, BTreeSet<usize>)>,
    runs: [Vec<(u64, Run)>; 2],
}

fn history(g: &mut Source) -> History {
    let groups = || {
        gens::vec(gens::int(0..=GROUPS - 1))
            .len(1..=GROUPS)
            .map(|groups| groups.into_iter().collect::<BTreeSet<_>>())
    };
    let trouble = || {
        let statement = (gens::int(0..=STAGES.len() - 1), gens::int(0..=3));
        gens::frequency(vec![
            (
                3,
                BoxGen::new(statement.map(|(stage, n)| Trouble::Statement(stage, n > 0))),
            ),
            (2, BoxGen::new(gens::constant(Trouble::CommitFails))),
            (3, BoxGen::new(gens::constant(Trouble::ReplyLost))),
            (1, BoxGen::new(gens::constant(Trouble::Killed))),
        ])
    };
    let run = || {
        gens::frequency(vec![
            (4, BoxGen::new(gens::constant(Run::Ends))),
            (1, BoxGen::new(gens::constant(Run::Fails))),
            (1, BoxGen::new(gens::constant(Run::Killed))),
        ])
    };
    let mut saves = || {
        let batches = g.draw(&gens::int(1..=3usize));
        (0..batches)
            .map(|_| Save {
                groups: g.draw(&groups()),
                is_reversed: g.draw(&gens::bool()),
                troubles: if g.draw(&gens::bool()) {
                    g.draw(&gens::vec(trouble()).len(1..=ATTEMPTS))
                } else {
                    Vec::new()
                },
                pause: g.draw(&gens::int(0..=20u64)),
            })
            .collect()
    };
    let saves = [saves(), saves()];
    let runs = || gens::vec((gens::int(0..=30u64), run())).len(0..=6);
    History {
        saves,
        requests: g.draw(&gens::vec((gens::int(0..=60u64), groups())).len(0..=3)),
        runs: [g.draw(&runs()), g.draw(&runs())],
    }
}

/// Drop a batch, a request or a run, or take one trouble away.
fn shrink(history: &History, visit: &mut dyn FnMut(History) -> ControlFlow<()>) -> ControlFlow<()> {
    for at in 0..history.requests.len() {
        let mut shorter = history.clone();
        shorter.requests.remove(at);
        visit(shorter)?;
    }
    for side in 0..2 {
        for at in 0..history.saves[side].len() {
            let mut shorter = history.clone();
            shorter.saves[side].remove(at);
            visit(shorter)?;
            for trouble in 0..history.saves[side][at].troubles.len() {
                let mut calmer = history.clone();
                calmer.saves[side][at].troubles.remove(trouble);
                visit(calmer)?;
            }
        }
        for at in 0..history.runs[side].len() {
            let mut shorter = history.clone();
            shorter.runs[side].remove(at);
            visit(shorter)?;
        }
    }
    ControlFlow::Continue(())
}

/// What the test knows of a history that has run.
#[derive(Default)]
struct Seen {
    /// The commits that PostgreSQL got, for each group.
    commits: BTreeMap<usize, u64>,
    waited: bool,
    answers: BTreeSet<&'static str>,
}

struct Stage {
    database: Database,
    /// Of each group.
    torrents: Vec<Vec<DhtPersistTorrentRequest>>,
}

impl Stage {
    /// The torrents of these groups, always in the same order.
    fn batch(&self, groups: &BTreeSet<usize>) -> Vec<DhtPersistTorrentRequest> {
        (groups.iter())
            .flat_map(|group| self.torrents[*group].clone())
            .collect()
    }

    /// Runs one crawler's batches, one after the other.
    async fn crawl(&self, name: &str, saves: &[Save], seen: &Mutex<Seen>) -> Result<(), Refusal> {
        let limit = GROUPS * GROUP;
        let mut crawler = Crawler::start(&self.database, name, limit).await;
        for save in saves {
            let answer = self.save(&mut crawler, save, seen).await?;
            let answer = match answer {
                Some(Answer::Saved) => "a batch is saved",
                Some(Answer::Rejected) => "a batch is rejected",
                Some(Answer::Unknown) => "an unknown outcome",
                None => {
                    crawler.kill(&self.database).await;
                    crawler = Crawler::start(&self.database, name, limit).await;
                    "a crawler is killed"
                }
            };
            seen.lock().expect("seen").answers.insert(answer);
        }
        crawler.kill(&self.database).await;
        Ok(())
    }

    /// Saves one batch. `None` if the crawler has to be killed.
    async fn save(
        &self,
        crawler: &mut Crawler,
        save: &Save,
        seen: &Mutex<Seen>,
    ) -> Result<Option<Answer>, Refusal> {
        let database = &self.database;
        let mut batch = self.batch(&save.groups);
        if save.is_reversed {
            batch.reverse();
        }
        let mut unheard = false;
        for attempt in 1..=ATTEMPTS {
            let trouble = save.troubles.get(attempt - 1).copied();
            if let Some(Trouble::Statement(stage, passes)) = trouble {
                let stage = STAGES[stage];
                database.set_fault(&crawler.name, stage, passes).await;
            }
            let mut stop = if attempt == 1 {
                crawler.save(database, &batch).await
            } else {
                crawler.again(database).await
            };
            while stop == Stop::Waits {
                seen.lock().expect("seen").waited = true;
                stop = crawler.go_on(database).await;
            }
            database.clear_fault(&crawler.name).await;

            let mut is_last = attempt == ATTEMPTS;
            if let Some(Trouble::Statement(_, passes)) = trouble {
                is_last |= !passes;
            } else {
                if stop != Stop::Commits {
                    let shown = format!("attempt {attempt} of {save:?} ends with {stop:?}");
                    return Err(Refusal::new("a save does not get to its commit", shown));
                }
                tokio::time::sleep(Duration::from_millis(save.pause)).await;
                let fate = match trouble {
                    Some(Trouble::Killed) => return Ok(None),
                    Some(Trouble::CommitFails) => Fate::RolledBack,
                    Some(Trouble::ReplyLost) => Fate::ReplyLost,
                    None | Some(Trouble::Statement(..)) => Fate::Acknowledged,
                };
                if fate != Fate::RolledBack {
                    let mut seen = seen.lock().expect("seen");
                    for group in &save.groups {
                        *seen.commits.entry(*group).or_default() += 1;
                    }
                }
                stop = crawler.end(database, fate).await;
                if fate == Fate::Acknowledged {
                    return if stop == Stop::Ended(Answer::Saved) {
                        Ok(Some(Answer::Saved))
                    } else {
                        let shown = format!("a commit of {save:?} ends with {stop:?}");
                        Err(Refusal::new("a commit ends otherwise", shown))
                    };
                }
                unheard = true;
            }
            let expected = match (is_last, unheard) {
                (false, _) => Stop::Rests,
                (true, false) => Stop::Ended(Answer::Rejected),
                (true, true) => Stop::Ended(Answer::Unknown),
            };
            if stop != expected {
                let shown = format!(
                    "attempt {attempt} of {save:?} ends with {stop:?} and not with {expected:?}"
                );
                return Err(Refusal::new("an attempt ends otherwise", shown));
            }
            if let Stop::Ended(answer) = stop {
                return Ok(Some(answer));
            }
        }
        unreachable!("the last attempt ends the batch")
    }

    /// Runs jobs until the crawlers have ended and none is left.
    async fn work(&self, runs: &[(u64, Run)], read: &Mutex<Read>, is_over: &AtomicBool) {
        let store = QueueStore::new(self.database.pool.clone());
        let mut runs = runs.iter().copied();
        loop {
            let was_over = is_over.load(Ordering::Acquire);
            worker::make_all_due(&self.database).await;
            let (pause, run) = runs.next().unwrap_or((0, Run::Ends));
            let found = Mutex::new(Read::new());
            let consumed =
                consume_process_torrent(&store, ProcessTorrentAdmission::Sole, &[], |job| {
                    let found = &found;
                    async move {
                        let torrents =
                            worker::read_torrents(&self.database.pool, &job.payload).await;
                        *found.lock().expect("read") = torrents;
                        tokio::time::sleep(Duration::from_millis(pause)).await;
                        match run {
                            Run::Fails if job.retries == 0 => JobVerdict::Fail("test".to_owned()),
                            Run::Killed => std::future::pending().await,
                            Run::Ends | Run::Fails => JobVerdict::Complete,
                        }
                    }
                });
            // One that is killed leaves its transaction open, and goes.
            let outcome = if run == Run::Killed {
                let pause = Duration::from_millis(pause + 10);
                match tokio::time::timeout(pause, consumed).await {
                    Ok(outcome) => outcome,
                    Err(_) => continue,
                }
            } else {
                consumed.await
            };
            match outcome.expect("consume a job") {
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. }) => {
                    let mut read = read.lock().expect("read");
                    for (hash, version) in found.into_inner().expect("read") {
                        let newest = read.entry(hash).or_default();
                        *newest = (*newest).max(version);
                    }
                }
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => {
                    let jobs = self.database.jobs().await;
                    if was_over && !jobs.iter().any(|job| job.is_active()) {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                _ => {}
            }
        }
    }

    async fn run(&self, history: &History) -> Result<Seen, Refusal> {
        self.database.empty().await;
        let (seen, read) = (Mutex::new(Seen::default()), Mutex::new(Read::new()));
        let is_over = AtomicBool::new(false);
        let crawls = async {
            let asks = async {
                for (pause, groups) in &history.requests {
                    tokio::time::sleep(Duration::from_millis(*pause)).await;
                    worker::request(&self.database, &hashes(&self.batch(groups))).await;
                }
                Ok(())
            };
            let ended = tokio::join!(
                self.crawl(CRAWLERS[0], &history.saves[0], &seen),
                self.crawl(CRAWLERS[1], &history.saves[1], &seen),
                asks,
            );
            is_over.store(true, Ordering::Release);
            ended.0.and(ended.1).and(ended.2)
        };
        let (crawled, (), ()) = tokio::join!(
            crawls,
            self.work(&history.runs[0], &read, &is_over),
            self.work(&history.runs[1], &read, &is_over),
        );
        crawled?;
        let (seen, read) = (
            seen.into_inner().expect("seen"),
            read.into_inner().expect("read"),
        );
        self.check(&seen, &read).await?;
        Ok(seen)
    }

    async fn check(&self, seen: &Seen, read: &Read) -> Result<(), Refusal> {
        let torrents = self.database.reconnected().await.torrents().await;
        let saved: usize = seen.commits.len() * GROUP;
        if torrents.len() != saved {
            let shown = format!("{} torrents are there, not {saved}", torrents.len());
            return Err(Refusal::new("another number of torrents is there", shown));
        }
        for (group, commits) in &seen.commits {
            for hash in hashes(&self.torrents[*group]) {
                let Some(torrent) = torrents.get(&hash) else {
                    return Err(Refusal::new("a torrent is not saved", hash));
                };
                if torrent.version != *commits || torrent.parts != PARTS {
                    let shown = format!("{commits} commits, and {hash} is {torrent:?}");
                    return Err(Refusal::new(
                        "a torrent is not as its commits left it",
                        shown,
                    ));
                }
                let newest = read.get(&hash).copied().unwrap_or(0);
                if newest != *commits {
                    let shown = format!("version {newest} of {hash}, which has {commits}");
                    return Err(Refusal::new("no job has read the last version", shown));
                }
            }
        }
        Ok(())
    }
}

#[test]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
fn every_change_is_read_in_the_end() {
    let histories = std::env::var("BITMAGNET_SAVE_HISTORIES")
        .map_or(60, |number| number.parse().expect("a number of histories"));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let stage = runtime.block_on(async {
        let database = Database::copy("histories").await;
        database.install_faults().await;
        let torrents = (0..GROUPS)
            .map(|group| {
                (0..GROUP)
                    .map(|n| torrent(&format!("{group} {n}")))
                    .collect()
            })
            .collect();
        Arc::new(Stage { database, torrents })
    });
    let config = Config::default()
        .name("crawler_saves")
        .seed(20_261_224)
        .tests(histories)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let report =
        bitmagnet_campaign::run(&config, history.with_shrink(shrink), |history: History| {
            let seen = runtime.block_on(stage.run(&history))?;
            let mut labels = bitmagnet_campaign::Seen::from_iter(seen.answers);
            labels.mark(seen.waited, "a crawler waits for the other");
            Ok(labels)
        });
    let labels = [
        "a crawler waits for the other",
        "a batch is saved",
        "a batch is rejected",
        "an unknown outcome",
        "a crawler is killed",
    ];
    assert_seen(&report, labels.map(|label| (label, 1)));
    let stage = Arc::into_inner(stage).expect("nothing uses it any more");
    runtime.block_on(stage.database.drop());
}
