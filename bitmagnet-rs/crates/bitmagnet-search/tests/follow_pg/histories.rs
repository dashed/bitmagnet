//! Generated histories: changes with equal times, ticks, errors, lost answers, kills
//! and restarts, on PostgreSQL and two indexes on disk.
//!
//! After every tick, each torrent whose last change is not later than the watermark
//! must be in the index as PostgreSQL has it. At the end, once the errors are over,
//! the index must be equal to one that the real backfill builds from nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::process::Command;
use std::time::Duration;

use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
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

/// Without more errors, the backlog ends, and the index is what a backfill builds.
async fn check_end<I: Subject>(
    lane: &mut Lane<I>,
    now: i64,
    torrents: &Truth,
) -> Result<(), Refusal> {
    let wrong = |what: &str, shown: String| {
        let reason = format!("{}: {what}", I::NAME);
        Err(Refusal::new(reason, shown))
    };
    let mut ticks = 0;
    while lane.watermark() != now - LAG {
        ticks += 1;
        if ticks > 200 {
            return wrong("the backlog does not end", format!("{ticks} ticks"));
        }
        lane.tick(now, Trouble::None).await;
    }
    let (finds, wants) = (lane.index().finds(torrents).await, I::wants(torrents));
    if finds != wants {
        let shown = format!("finds {finds:?}, wants {wants:?}");
        return wrong("the index is not as PostgreSQL in the end", shown);
    }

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
        return wrong("the backfill fails", format!("{output:?}"));
    }
    let clean = Disk::open(&clean).expect("the clean index");
    let rebuilt = I::open(clean).finds(torrents).await;
    if finds != rebuilt {
        let shown = format!("finds {finds:?}, a clean one {rebuilt:?}");
        return wrong("the index is not a clean one in the end", shown);
    }
    Ok(())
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
    let mut deletions: Vec<Vec<InfoHash>> = Vec::new();
    let mut seen = Seen::nothing();
    let mut now = BEGIN + 1;
    let mut version = 0;
    // When each torrent last changed, and which exist.
    let mut changed: BTreeMap<u32, i64> = BTreeMap::new();
    let mut live: BTreeSet<u32> = BTreeSet::new();

    for op in &history.ops {
        match op {
            Op::Put(number) => {
                version += 1;
                put_torrent(&pool, *number, &format!("ver{version}x"), now).await;
                live.insert(*number);
                changed.insert(*number, now);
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
                }
            }
            Op::PassTime(seconds) => now += seconds,
            Op::Tick(later, trouble) => {
                now += later;
                for mut events_of_tick in [
                    lanes.main.tick(now, *trouble).await,
                    lanes.path.tick(now, *trouble).await,
                ] {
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
    check_end(&mut lanes.main, now, &torrents).await?;
    check_end(&mut lanes.path, now, &torrents).await?;

    // Memory is bounded by a page, whatever the window holds.
    let pages = events.iter().filter_map(|event| match event {
        Event::Page(page) | Event::PageUnanswered(page) => Some(page),
        _ => None,
    });
    let pages: Vec<&Vec<InfoHash>> = pages.collect();
    assert!(pages.iter().all(|page| page.len() <= history.batch_size));
    let has_some = |page: &[InfoHash], of: &[InfoHash]| of.iter().any(|hash| page.contains(hash));
    let takes_pages =
        |gone: &Vec<InfoHash>| pages.iter().filter(|page| has_some(page, gone)).count() > 1;
    seen.mark(
        deletions.iter().any(takes_pages),
        "a deletion takes several pages",
    );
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
        "killed in a tick",
        "a failed page",
        "a lost answer",
    ];
    assert_seen(&report, labels.map(|label| (label, 1)));
}
