//! Generated histories: two crawlers whose batches overlap, two workers and others
//! who ask for jobs, all at once, with failing statements, lost replies and kills.
//!
//! Some torrents were deleted and blocked before, and what comes with them is saved
//! without them.
//!
//! What each crawler must do and count follows from what goes wrong with its tries
//! ([`Part::ends`]). One that fails for another reason, such as a deadlock, is an
//! error. At the end the rows are read over a new connection: the torrents are those
//! of the commits that PostgreSQL got, each whole, and a job has read the last change
//! of each. These are the rules of `crawler_save.spock`, whose steps the driver takes
//! one by one.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bitmagnet_blocking::{delete_and_block, Doomed};
use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal};
use bitmagnet_dht_crawler::DhtPersistTorrentRequest;
use bitmagnet_model::InfoHash;
use bitmagnet_queue::{
    AdmittedConsumeOutcome, ConsumeOutcome, JobVerdict, ProcessTorrentAdmission, QueueStore,
};

use super::cases::PARTS;
use super::commit_proxy::Fate;
use super::consume::consume_process_torrent;
use super::crawler::{hashes, torrent, Counted, Crawler, Stop};
use super::database::{Database, STAGES};
use super::worker::{self, Read};

const CRAWLERS: [&str; 2] = ["one", "two"];
/// Batches are made of these many groups of torrents, so most have more than the
/// 100 that fit in a statement and in a job.
const GROUPS: usize = 4;
const GROUP: usize = 45;
/// How often the same torrents fail before they are to blame.
const TRIES: usize = 3;

/// What PostgreSQL says when a statement fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Says {
    Busy,
    TooMuch,
    /// The disk fails.
    Little,
    /// The same, and it can save nothing else either.
    LittleAndStuck,
}

/// How a try to save torrents ends, unless it succeeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trouble {
    /// The first insert into this table fails.
    Statement(usize, Says),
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
    /// The batch is only the first of them. No other one gets so small that it can end as unknown.
    is_one: bool,
    /// The first tries, whichever part of the batch they are about.
    troubles: Vec<Trouble>,
    /// How many milliseconds pass before each commit.
    pause: u64,
}

/// Torrents that are saved together, and their tries so far.
struct Part {
    torrents: Vec<DhtPersistTorrentRequest>,
    failed: usize,
    unheard: bool,
}

/// What becomes of a part after a try.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Again,
    Halved,
    Saved,
    Rejected,
    GivenUp,
    Unknown,
}

impl Part {
    fn new(torrents: &[DhtPersistTorrentRequest]) -> Self {
        Self {
            torrents: torrents.to_vec(),
            failed: 0,
            unheard: false,
        }
    }

    /// The rules, for a try that has failed. `None`: PostgreSQL refuses a torrent.
    fn ends(&mut self, says: Option<Says>) -> End {
        let alone = match says {
            Some(Says::Busy | Says::LittleAndStuck) => return End::Again,
            None => End::Rejected,
            Some(Says::TooMuch) => End::GivenUp,
            Some(Says::Little) => {
                self.failed += 1;
                if self.failed < TRIES {
                    return End::Again;
                }
                End::Rejected
            }
        };
        match (self.torrents.len(), self.unheard) {
            (1, false) => alone,
            (1, true) => End::Unknown,
            _ => End::Halved,
        }
    }

    /// The two halves, and each may be saved if the whole may be.
    fn halves(&self) -> [Self; 2] {
        let (first, second) = self.torrents.split_at(self.torrents.len() / 2);
        [first, second].map(|half| Self {
            unheard: self.unheard,
            ..Self::new(half)
        })
    }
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
    /// PostgreSQL refuses these, each a place in a group.
    refused: BTreeSet<(usize, usize)>,
    /// Somebody has blocked these, under their other hash if it is `true`.
    blocked: BTreeSet<(usize, usize, bool)>,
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
    let says = || {
        gens::frequency(vec![
            (2, BoxGen::new(gens::constant(Says::Busy))),
            (2, BoxGen::new(gens::constant(Says::TooMuch))),
            (4, BoxGen::new(gens::constant(Says::Little))),
            (1, BoxGen::new(gens::constant(Says::LittleAndStuck))),
        ])
    };
    let trouble = || {
        let statement = (gens::int(0..=STAGES.len() - 1), says());
        gens::frequency(vec![
            (
                5,
                BoxGen::new(statement.map(|(stage, says)| Trouble::Statement(stage, says))),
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
                is_one: g.draw(&gens::int(0..=3)) == 0,
                troubles: if g.draw(&gens::bool()) {
                    g.draw(&gens::vec(trouble()).len(1..=5))
                } else {
                    Vec::new()
                },
                pause: g.draw(&gens::int(0..=20u64)),
            })
            .collect()
    };
    let saves = [saves(), saves()];
    let runs = || gens::vec((gens::int(0..=30u64), run())).len(0..=6);
    let place = (gens::int(0..=GROUPS - 1), gens::int(0..=GROUP - 1));
    // Each costs a batch about 15 tries.
    let refused = gens::frequency(vec![
        (2, BoxGen::new(gens::constant(Vec::new()))),
        (1, BoxGen::new(gens::vec(place).len(1..=2))),
    ]);
    let blocked = (
        gens::int(0..=GROUPS - 1),
        gens::int(0..=GROUP - 1),
        gens::bool(),
    );
    let blocked = gens::frequency(vec![
        (1, BoxGen::new(gens::constant(Vec::new()))),
        (1, BoxGen::new(gens::vec(blocked).len(1..=3))),
    ]);
    History {
        refused: g.draw(&refused).into_iter().collect(),
        saves,
        requests: g.draw(&gens::vec((gens::int(0..=60u64), groups())).len(0..=3)),
        runs: [g.draw(&runs()), g.draw(&runs())],
        blocked: g.draw(&blocked).into_iter().collect(),
    }
}

/// Drop a batch, a request or a run, or take one trouble, refusal or block away.
fn shrink(history: &History, visit: &mut dyn FnMut(History) -> ControlFlow<()>) -> ControlFlow<()> {
    for place in &history.refused {
        let mut calmer = history.clone();
        calmer.refused.remove(place);
        visit(calmer)?;
    }
    for place in &history.blocked {
        let mut calmer = history.clone();
        calmer.blocked.remove(place);
        visit(calmer)?;
    }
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
    /// The commits that PostgreSQL got, for each torrent.
    commits: BTreeMap<String, u64>,
    waited: bool,
    happened: BTreeSet<&'static str>,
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
    async fn crawl(
        &self,
        name: &str,
        history: &History,
        saves: &[Save],
        seen: &Mutex<Seen>,
    ) -> Result<(), Refusal> {
        let limit = GROUPS * GROUP;
        let (refused, blocked) = (self.refused(history), self.blocked(history));
        let mut crawler = Crawler::start(&self.database, name, limit).await;
        for save in saves {
            let saves = self.save(&mut crawler, save, &refused, &blocked, seen);
            if !saves.await? {
                crawler.kill(&self.database).await;
                crawler = Crawler::start(&self.database, name, limit).await;
                seen.lock()
                    .expect("seen")
                    .happened
                    .insert("a crawler is killed");
            }
        }
        crawler.kill(&self.database).await;
        Ok(())
    }

    fn refused(&self, history: &History) -> BTreeSet<String> {
        (history.refused.iter())
            .flat_map(|(group, place)| hashes(&self.torrents[*group][*place..=*place]))
            .collect()
    }

    fn blocked(&self, history: &History) -> BTreeSet<String> {
        (history.blocked.iter())
            .flat_map(|(group, place, _)| hashes(&self.torrents[*group][*place..=*place]))
            .collect()
    }

    /// Somebody deletes and blocks them, each under one of its hashes.
    async fn block(&self, history: &History) {
        self.database.forget_the_filter(false).await;
        let hashes = (history.blocked.iter()).map(|(group, place, under_other)| {
            let torrent = &self.torrents[*group][*place];
            let v2 = torrent.meta_info.info_hash_v2().expect("a hybrid");
            match under_other {
                true => InfoHash::from_slice(&v2[..20]).expect("20 bytes"),
                false => InfoHash::new(*torrent.info_hash.as_bytes()),
            }
        });
        let hashes: Vec<_> = hashes.collect();
        if !hashes.is_empty() {
            let deletion =
                delete_and_block(&self.database.crawler_pool, Doomed::CrawlerBlock(&hashes));
            deletion.await.expect("block them");
        }
    }

    /// Lets it try the batch, or go on with it, up to where it stops of itself.
    async fn runs(
        &self,
        crawler: &mut Crawler,
        batch: Option<&[DhtPersistTorrentRequest]>,
        seen: &Mutex<Seen>,
    ) -> Stop {
        let mut stop = match batch {
            Some(batch) => crawler.save(&self.database, batch).await,
            None => crawler.again(&self.database).await,
        };
        while stop == Stop::Waits {
            seen.lock().expect("seen").waited = true;
            stop = crawler.go_on(&self.database).await;
        }
        stop
    }

    /// Saves one batch. `false` if the crawler has to be killed.
    async fn save(
        &self,
        crawler: &mut Crawler,
        save: &Save,
        refused: &BTreeSet<String>,
        blocked: &BTreeSet<String>,
        seen: &Mutex<Seen>,
    ) -> Result<bool, Refusal> {
        let database = &self.database;
        let happened = |what| {
            seen.lock().expect("seen").happened.insert(what);
        };
        let mut batch = self.batch(&save.groups);
        if save.is_reversed {
            batch.reverse();
        }
        if save.is_one {
            batch.truncate(1);
        }
        let mut troubles = save.troubles.iter().copied();
        let mut expected = Counted::default();
        // The next one is the last.
        let mut parts = vec![Part::new(&batch)];
        let mut is_first = true;
        while let Some(mut part) = parts.pop() {
            let trouble = troubles.next();
            if let Some(Trouble::Statement(stage, says)) = trouble {
                let code = match says {
                    Says::Busy => "55P03",
                    Says::TooMuch => "57014",
                    Says::Little | Says::LittleAndStuck => "58030",
                };
                database.set_fault(&crawler.name, STAGES[stage], code).await;
                let is_stuck = says == Says::LittleAndStuck;
                database.set_stuck(&crawler.name, is_stuck).await;
            }
            let all = hashes(&part.torrents);
            let is_refused = all.iter().any(|hash| refused.contains(hash));
            let (left_out, torrents): (Vec<_>, Vec<_>) =
                all.into_iter().partition(|hash| blocked.contains(hash));
            // It asks once all torrents are written, and the jobs come later.
            let asks = match trouble {
                Some(Trouble::Statement(stage, _)) => !is_refused && STAGES[stage] == "queue_jobs",
                _ => !is_refused,
            };
            let first = std::mem::take(&mut is_first).then_some(&batch[..]);
            let mut stop = self.runs(crawler, first, seen).await;
            if asks && !left_out.is_empty() && !torrents.is_empty() {
                if stop != Stop::Rests {
                    let shown = format!("{left_out:?} of {save:?} ends with {stop:?}");
                    return Err(Refusal::new("a blocked torrent is not left out", shown));
                }
                // Now the others.
                stop = self.runs(crawler, None, seen).await;
            }
            database.clear_fault(&crawler.name).await;
            database.set_stuck(&crawler.name, false).await;

            let end = match trouble {
                // Nothing is left to be saved.
                _ if asks && torrents.is_empty() => End::Saved,
                // The torrents are the first that a try writes.
                Some(Trouble::Statement(stage, says)) if stage == 0 || !is_refused => {
                    part.ends(Some(says))
                }
                _ if is_refused => part.ends(None),
                _ => {
                    if stop != Stop::Commits {
                        let shown = format!("a try of {save:?} ends with {stop:?}");
                        return Err(Refusal::new("a save does not get to its commit", shown));
                    }
                    tokio::time::sleep(Duration::from_millis(save.pause)).await;
                    let fate = match trouble {
                        Some(Trouble::Killed) => return Ok(false),
                        Some(Trouble::CommitFails) => Fate::RolledBack,
                        Some(Trouble::ReplyLost) => Fate::ReplyLost,
                        None | Some(Trouble::Statement(..)) => Fate::Acknowledged,
                    };
                    if fate != Fate::RolledBack {
                        let mut seen = seen.lock().expect("seen");
                        for hash in &torrents {
                            *seen.commits.entry(hash.clone()).or_default() += 1;
                        }
                    }
                    stop = crawler.end(database, fate).await;
                    if fate == Fate::Acknowledged {
                        End::Saved
                    } else {
                        part.unheard = true;
                        part.ends(Some(Says::Little))
                    }
                }
            };
            let count = part.torrents.len();
            match end {
                End::Again => parts.push(part),
                End::Halved => {
                    happened("a batch is halved");
                    if part.unheard {
                        happened("a batch in doubt is halved");
                    }
                    expected.halved += 1;
                    // The first one is next.
                    parts.extend(part.halves().into_iter().rev());
                }
                End::Saved => {
                    happened(if left_out.is_empty() {
                        "a batch is saved"
                    } else {
                        "a batch is saved without a blocked torrent"
                    });
                    expected.saved += torrents.len();
                    expected.left_out += left_out.len();
                }
                End::Rejected => {
                    happened("a torrent is refused");
                    expected.rejected += count;
                }
                End::GivenUp => expected.given_up += count,
                End::Unknown => {
                    happened("an unknown outcome");
                    expected.unknown += count;
                }
            }
            let next = if parts.is_empty() {
                Stop::Ended
            } else {
                Stop::Rests
            };
            // The rest of the test does not depend on how often it was busy.
            let counted = Counted {
                busy: 0,
                ..crawler.counted()
            };
            if (stop, counted) != (next, expected) {
                let shown = format!(
                    "{trouble:?} of {save:?} should end with {end:?}, {next:?} and {expected:?}, \
                     and not with {stop:?} and {counted:?}"
                );
                return Err(Refusal::new("a try ends otherwise", shown));
            }
        }
        Ok(true)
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
        let refused: Vec<_> = self.refused(history).into_iter().collect();
        self.database.refuse(&refused).await;
        self.block(history).await;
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
                self.crawl(CRAWLERS[0], history, &history.saves[0], &seen),
                self.crawl(CRAWLERS[1], history, &history.saves[1], &seen),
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
        if torrents.len() != seen.commits.len() {
            let (there, saved) = (torrents.len(), seen.commits.len());
            let shown = format!("{there} torrents are there, not {saved}");
            return Err(Refusal::new("another number of torrents is there", shown));
        }
        for (hash, commits) in &seen.commits {
            let Some(torrent) = torrents.get(hash) else {
                return Err(Refusal::new("a torrent is not saved", hash));
            };
            if torrent.version != *commits || torrent.parts != PARTS {
                let shown = format!("{commits} commits, and {hash} is {torrent:?}");
                return Err(Refusal::new(
                    "a torrent is not as its commits left it",
                    shown,
                ));
            }
            let newest = read.get(hash).copied().unwrap_or(0);
            if newest != *commits {
                let shown = format!("version {newest} of {hash}, which has {commits}");
                return Err(Refusal::new("no job has read the last version", shown));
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
        .timeout(Duration::from_secs(600))
        .no_regressions();
    let report =
        bitmagnet_campaign::run(&config, history.with_shrink(shrink), |history: History| {
            let seen = runtime.block_on(stage.run(&history))?;
            let mut labels = bitmagnet_campaign::Seen::from_iter(seen.happened);
            labels.mark(seen.waited, "a crawler waits for the other");
            Ok(labels)
        });
    let labels = [
        "a crawler waits for the other",
        "a batch is saved",
        "a batch is saved without a blocked torrent",
        "a batch is halved",
        "a batch in doubt is halved",
        "a torrent is refused",
        "an unknown outcome",
        "a crawler is killed",
    ];
    assert_seen(&report, labels.map(|label| (label, 1)));
    let stage = Arc::into_inner(stage).expect("nothing uses it any more");
    runtime.block_on(stage.database.drop());
}
