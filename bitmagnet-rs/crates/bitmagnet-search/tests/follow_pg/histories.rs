//! Generated histories: changes with equal times, ticks, errors, lost answers, kills
//! and restarts, on PostgreSQL and two indexes on disk.
//!
//! After every tick, each torrent whose last change is not later than the watermark
//! must be in the index as PostgreSQL has it. At the end, once the errors are over,
//! the index must be equal to one that the real backfill builds from nothing. Only if a
//! deletion was pruned that the follower had not read, it must stay where it is instead.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::process::Command;
use std::time::Duration;

use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_db::DeletionsAfter;
use bitmagnet_model::InfoHash;
use bitmagnet_search::follow::FollowConfig;
use bitmagnet_search::pathsearch::PathSearchServer;
use bitmagnet_search::SearchServer;
use sqlx::PgPool;

use super::disk::{self, Disk};
use super::fixture::*;
use super::lane::*;

/// A history's clock starts here, in epoch seconds.
const BEGIN: i64 = 1_700_000_000;
const TORRENTS: u32 = 5;
const TYPES: [Option<&str>; 3] = [None, Some("movie"), Some("tv_show")];

#[derive(Debug, Clone, PartialEq)]
enum Op {
    Put(u32),
    /// With one of [`TYPES`].
    Classify(u32, usize),
    /// One transaction, so one time for all of them.
    Delete(BTreeSet<u32>),
    PassTime(i64),
    /// The deletions that are at least this old go from `deleted_torrents`.
    Prune(i64),
    /// This many seconds later.
    Tick(i64, Trouble),
    /// The process is killed between two ticks, and starts again.
    Restart,
    /// The same, and what was not synced is lost. With `true`, a file that was synced may
    /// be missing in Tantivy's list.
    CutPower(bool),
}

#[derive(Debug, Clone, PartialEq)]
struct History {
    batch_size: usize,
    key_page_size: i64,
    max_window_secs: i64,
    ops: Vec<Op>,
}

fn history(g: &mut Source) -> History {
    let torrent = || gens::int(1..=TORRENTS);
    let failure = gens::pick_from(vec![
        Failure::BeforeCommit,
        Failure::AtTheRename,
        Failure::SyncFails,
        Failure::AnswerLost,
        Failure::Killed,
    ]);
    let table = gens::pick_from(vec!["deleted_torrents", "torrents", "torrent_contents"]);
    let trouble = gens::frequency(vec![
        (3, BoxGen::new(gens::constant(Trouble::None))),
        (
            6,
            BoxGen::new(
                (gens::int(0..=2u32), failure).map(|(at, failure)| Trouble::Refresh(at, failure)),
            ),
        ),
        (1, BoxGen::new(table.map(Trouble::NoTable))),
        (1, BoxGen::new(gens::constant(Trouble::NoSave))),
    ]);
    let content = (torrent(), gens::int(0..=2usize));
    let delete = gens::vec(torrent()).len(1..=5);
    let op = gens::frequency(vec![
        (6, BoxGen::new(torrent().map(Op::Put))),
        (
            4,
            BoxGen::new(content.map(|(number, kind)| Op::Classify(number, kind))),
        ),
        (
            3,
            BoxGen::new(delete.map(|numbers| Op::Delete(numbers.into_iter().collect()))),
        ),
        (2, BoxGen::new(gens::int(1..=3i64).map(Op::PassTime))),
        (1, BoxGen::new(gens::int(0..=4i64).map(Op::Prune))),
        (
            8,
            BoxGen::new((gens::int(0..=3i64), trouble).map(|(later, how)| Op::Tick(later, how))),
        ),
        (1, BoxGen::new(gens::constant(Op::Restart))),
        (2, BoxGen::new(gens::bool().map(Op::CutPower))),
    ]);
    History {
        batch_size: g.draw(&gens::int(1..=3usize)),
        key_page_size: g.draw(&gens::int(1..=3i64)),
        max_window_secs: g.draw(&gens::pick_from(vec![1, 2, 3600])),
        ops: g.draw(&gens::vec(op).len(4..=24)),
    }
}

/// Drop one operation, or make one tick go well.
fn shrink(history: &History, visit: &mut dyn FnMut(History) -> ControlFlow<()>) -> ControlFlow<()> {
    for at in 0..history.ops.len() {
        let mut shorter = history.clone();
        shorter.ops.remove(at);
        visit(shorter)?;
        if let Op::Tick(later, trouble) = history.ops[at] {
            if trouble != Trouble::None {
                let mut calmer = history.clone();
                calmer.ops[at] = Op::Tick(later, Trouble::None);
                visit(calmer)?;
            }
        }
    }
    ControlFlow::Continue(())
}

/// Every change up to the watermark is in the index.
async fn check_promise<I: Subject>(
    lane: &Lane<I>,
    changed: &BTreeMap<u32, i64>,
    torrents: &Truth,
) -> Result<(), Refusal> {
    let saved = lane.watermark();
    let (finds, wants) = (lane.index().finds(torrents).await, I::wants(torrents));
    for (number, at) in changed {
        let hash = hash(*number);
        if *at <= saved && finds.get(&hash) != wants.get(&hash) {
            let shown = format!(
                "torrent {number} changed at {}, the watermark is {}, a search finds {:?}, \
                 and PostgreSQL has {:?}",
                at - BEGIN,
                saved - BEGIN,
                finds.get(&hash),
                wants.get(&hash)
            );
            let reason = format!("{}: a change before the watermark is missing", I::NAME);
            return Err(Refusal::new(reason, shown));
        }
    }
    Ok(())
}

fn wrong<I: Subject, T>(what: &str, shown: String) -> Result<T, Refusal> {
    Err(Refusal::new(format!("{}: {what}", I::NAME), shown))
}

/// Without more errors, the backlog ends, and the index is what a backfill builds.
///
/// If a deletion after the watermark was `pruned`, the follower stays there and says why, and
/// the backfill is what helps. Returns whether that was so, and what each tick did.
async fn check_end<I: Subject>(
    lane: &mut Lane<I>,
    now: i64,
    torrents: &Truth,
    pruned: Option<i64>,
) -> Result<(bool, Vec<Vec<Event>>), Refusal> {
    let before = lane.watermark();
    if pruned.is_some_and(|newest| newest > before) {
        let events = lane.tick(now, Trouble::None).await;
        let said = lane.deletions();
        if lane.watermark() != before || !matches!(said, Some(DeletionsAfter::Pruned { .. })) {
            return wrong::<I, _>("goes on without a deletion", format!("it says {said:?}"));
        }
        let rebuilt = rebuild::<I>(lane, torrents).await?;
        let wants = I::wants(torrents);
        if rebuilt != wants {
            let shown = format!("finds {rebuilt:?}, wants {wants:?}");
            return wrong::<I, _>("a new index is not as PostgreSQL", shown);
        }
        return Ok((true, vec![events]));
    }

    let mut ticks = Vec::new();
    while lane.watermark() != now - LAG {
        if ticks.len() >= 200 {
            return wrong::<I, _>("the backlog does not end", format!("{} ticks", ticks.len()));
        }
        ticks.push(lane.tick(now, Trouble::None).await);
    }
    let (finds, wants) = (lane.index().finds(torrents).await, I::wants(torrents));
    if finds != wants {
        let shown = format!("finds {finds:?}, wants {wants:?}");
        return wrong::<I, _>("the index is not as PostgreSQL in the end", shown);
    }
    let rebuilt = rebuild::<I>(lane, torrents).await?;
    if finds != rebuilt {
        let shown = format!("finds {finds:?}, a clean one {rebuilt:?}");
        return wrong::<I, _>("the index is not a clean one in the end", shown);
    }
    Ok((false, ticks))
}

/// What a search finds in an index that the real backfill builds from nothing.
async fn rebuild<I: Subject>(
    lane: &Lane<I>,
    torrents: &Truth,
) -> Result<BTreeMap<Vec<u8>, String>, Refusal> {
    let clean = lane.dir.path().join("clean");
    let index = clean.join("index");
    let output = Command::new(I::BACKFILL)
        .args(["--postgres-dsn", &database_url(), "--index-path"])
        .arg(&index)
        .arg("--watermark-file")
        .arg(clean.join("watermark"))
        .output()
        .expect("run the backfill");
    if !output.status.success() {
        return wrong::<I, _>("the backfill fails", format!("{output:?}"));
    }
    let clean = Disk::open(&clean).expect("the clean index");
    Ok(I::open(clean).finds(torrents).await)
}

/// A history's two followers, each with its own index and watermark.
struct Lanes {
    main: Lane<SearchServer>,
    path: Lane<PathSearchServer>,
}

impl Lanes {
    async fn check(&self, pool: &PgPool, changed: &BTreeMap<u32, i64>) -> Result<(), Refusal> {
        let torrents = truth(pool).await;
        check_promise(&self.main, changed, &torrents).await?;
        check_promise(&self.path, changed, &torrents).await
    }
}

fn pages(events: &[Event]) -> impl Iterator<Item = &Vec<InfoHash>> {
    events.iter().filter_map(|event| match event {
        Event::Page(page) | Event::PageUnanswered(page) => Some(page),
        _ => None,
    })
}

/// Whether one follower took several pages in one tick for a deletion that does not fit in one.
fn takes_several_pages(deletions: &[Vec<InfoHash>], tick: &[Event], batch_size: usize) -> bool {
    deletions.iter().any(|gone| {
        let has_some = |page: &&Vec<InfoHash>| gone.iter().any(|hash| page.contains(hash));
        gone.len() > batch_size && pages(tick).filter(has_some).count() > 1
    })
}

/// Runs a history, and returns what the followers did.
async fn run(history: &History) -> Result<Seen, Refusal> {
    let pool = empty_database().await;
    let config = FollowConfig {
        max_window_secs: history.max_window_secs,
        batch_size: history.batch_size,
        key_page_size: history.key_page_size,
        ..FollowConfig::default()
    };
    let mut lanes = Lanes {
        main: Lane::new(&pool, BEGIN, config.clone()),
        path: Lane::new(&pool, BEGIN, config),
    };
    let mut events = Vec::new();
    // What each deletion took away and nobody has put back.
    let mut deletions: Vec<Vec<InfoHash>> = Vec::new();
    let mut seen = Seen::nothing();
    let mut now = BEGIN + 1;
    let mut version = 0;
    // When each torrent last changed, and which exist.
    let mut changed: BTreeMap<u32, i64> = BTreeMap::new();
    let mut live: BTreeSet<u32> = BTreeSet::new();
    // The times in `deleted_torrents`, and the newest of those that were pruned.
    let mut deleted: BTreeMap<u32, i64> = BTreeMap::new();
    let mut pruned: Option<i64> = None;

    for op in &history.ops {
        match op {
            Op::Put(number) => {
                version += 1;
                put_torrent(&pool, *number, &format!("ver{version}x"), now).await;
                live.insert(*number);
                changed.insert(*number, now);
                for gone in &mut deletions {
                    gone.retain(|back| back.as_slice() != hash(*number));
                }
            }
            Op::Classify(number, kind) => {
                if live.contains(number) {
                    set_content_type(&pool, *number, TYPES[*kind], now).await;
                    changed.insert(*number, now);
                }
            }
            Op::Delete(numbers) => {
                let gone: Vec<u32> = numbers.intersection(&live).copied().collect();
                delete(&pool, &gone, now).await;
                let hashes = gone
                    .iter()
                    .map(|number| InfoHash::from_slice(&hash(*number)));
                deletions.push(hashes.collect::<Result<Vec<_>, _>>().expect("20 bytes"));
                for number in gone {
                    live.remove(&number);
                    changed.insert(number, now);
                    deleted.insert(number, now);
                }
            }
            Op::PassTime(seconds) => now += seconds,
            Op::Prune(age) => {
                let upto = now - age;
                let done = bitmagnet_db::prune_deleted_torrents(&pool, upto).await;
                let gone = done.expect("prune the deletions");
                seen.mark(gone > 0, "deletions are pruned");
                let newest = deleted.values().copied().filter(|at| *at <= upto).max();
                pruned = pruned.max(newest);
                deleted.retain(|_, at| *at > upto);
            }
            Op::Tick(later, trouble) => {
                now += later;
                for mut events_of_tick in [
                    lanes.main.tick(now, *trouble).await,
                    lanes.path.tick(now, *trouble).await,
                ] {
                    seen.mark(
                        takes_several_pages(&deletions, &events_of_tick, history.batch_size),
                        "a deletion takes several pages",
                    );
                    events.append(&mut events_of_tick);
                }
                lanes.main.start_if_down();
                lanes.path.start_if_down();
                lanes.check(&pool, &changed).await?;
            }
            Op::Restart => {
                lanes.main.start();
                lanes.path.start();
                lanes.check(&pool, &changed).await?;
            }
            Op::CutPower(forgets) => {
                let dirs = [lanes.main.dir.path(), lanes.path.dir.path()];
                seen.mark(
                    dirs.into_iter().any(disk::has_an_unsynced_commit),
                    "a power cut takes back a commit",
                );
                lanes.main.cut_power(*forgets);
                lanes.path.cut_power(*forgets);
                lanes.check(&pool, &changed).await?;
            }
        }
    }

    now += LAG + 1;
    let torrents = truth(&pool).await;
    let (main, ticks_of_main) = check_end(&mut lanes.main, now, &torrents, pruned).await?;
    let (path, ticks_of_path) = check_end(&mut lanes.path, now, &torrents, pruned).await?;
    seen.mark(main || path, "an index that missed a deletion");
    for mut events_of_tick in ticks_of_main.into_iter().chain(ticks_of_path) {
        seen.mark(
            takes_several_pages(&deletions, &events_of_tick, history.batch_size),
            "a deletion takes several pages",
        );
        events.append(&mut events_of_tick);
    }

    // Memory is bounded by a page, whatever the window holds.
    assert!(pages(&events).all(|page| page.len() <= history.batch_size));
    let saw = |wanted: fn(&Event) -> bool| events.iter().any(wanted);
    seen.mark(saw(|event| *event == Event::Killed), "killed in a tick");
    seen.mark(saw(|event| *event == Event::PageFailed), "a failed page");
    seen.mark(
        saw(|event| matches!(event, Event::PageUnanswered(_))),
        "a lost answer",
    );
    Ok(seen)
}

#[test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
fn every_history_ends_in_a_clean_rebuild() {
    let histories = std::env::var("BITMAGNET_SEARCH_HISTORIES")
        .map_or(80, |number| number.parse().expect("a number of histories"));
    let config = Config::default()
        .name("index_follow_histories")
        .seed(20_261_223)
        .tests(histories)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let report =
        bitmagnet_campaign::run(&config, history.with_shrink(shrink), |history: History| {
            block_on(run(&history))
        });
    let labels = [
        "a deletion takes several pages",
        "a power cut takes back a commit",
        "deletions are pruned",
        "an index that missed a deletion",
        "killed in a tick",
        "a failed page",
        "a lost answer",
    ];
    assert_seen(&report, labels.map(|label| (label, 1)));
}
