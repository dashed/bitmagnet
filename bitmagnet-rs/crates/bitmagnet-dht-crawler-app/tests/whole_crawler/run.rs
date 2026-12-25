//! Lets both programs crawl the same worlds, and compares what they have saved.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use bitmagnet_crawler_network::{At, Fate, Info, World};

use super::crawlers::Program;
use super::database::{Database, Everything, Saved};
use super::enclosed::Enclosed;
use super::network::{Network, Seen};
use super::support::Running;
use super::{in_the_namespace, runtime};

/// The longest wait of a crawler for a full batch is 60 seconds. After that, nothing more comes.
const QUIET: Duration = Duration::from_secs(70);
/// It waits for three batches, one after the other: 20, 60 and 60 seconds.
const PATIENCE: Duration = Duration::from_secs(300);

/// What one program made of one world.
pub(crate) struct Outcome {
    pub(crate) saved: Everything,
    pub(crate) seen: Seen,
}

struct Run {
    names: BTreeMap<String, String>,
    database: Database,
    network: Network,
    crawler: Running,
}

/// What a crawler makes of a torrent that it finds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wanted {
    Saved,
    /// If it hears of it from the right node.
    Perhaps,
    Never,
}

/// The rules of both crawlers: a name of 8 bytes that is text, and 1024 bytes of content.
fn is_welcome(info: &Info) -> bool {
    let is_text = |name: &[u8]| std::str::from_utf8(name).is_ok() && !name.contains(&0);
    info.name.len() >= 8 && is_text(&info.name) && info.size() >= 1024
}

pub(crate) fn wanted(world: &World, torrent: usize) -> Wanted {
    let is = &world.torrents[torrent];
    if is.at != At::New || !is_welcome(&is.info) {
        return Wanted::Never;
    }
    match world.fate_of(torrent) {
        Fate::Found => Wanted::Saved,
        Fate::Either => Wanted::Perhaps,
        Fate::Lost => Wanted::Never,
    }
}

/// Runs both programs on each world, all at the same time, until they have nothing more to do. Each
/// run has a network and a database of its own. The outcomes are in the order of [`Program::BOTH`].
pub(crate) fn crawl(worlds: &[World]) -> Vec<[Outcome; 2]> {
    let enclosed = Enclosed::check();
    let runtime = runtime();
    let mut runs: Vec<(&World, Run)> = Vec::new();
    for world in worlds {
        for program in Program::BOTH {
            let number = u16::try_from(runs.len()).expect("a few");
            let database = runtime.block_on(Database::copy(&number.to_string()));
            let network = Network::start(world.clone(), in_the_namespace(6_881 + number));
            let network = runtime.block_on(network).expect("the network");
            let first_node = network.first_node();
            let run = Run {
                names: names(world),
                crawler: program.start(&enclosed, &database, first_node, 3_334 + number),
                database,
                network,
            };
            runs.push((world, run));
        }
    }

    let began = Instant::now();
    let (mut saved, mut quiet_since) = (Vec::new(), Instant::now());
    loop {
        let next = Instant::now() + Duration::from_secs(1);
        for (_, run) in &mut runs {
            run.crawler
                .runs_until("a second is over", || Instant::now() >= next);
        }
        let now: Vec<_> = (runs.iter())
            .map(|(_, run)| runtime.block_on(run.database.everything(&run.names)))
            .collect();
        if now != saved {
            (saved, quiet_since) = (now, Instant::now());
        }
        let mut missing =
            (runs.iter().zip(&saved)).map(|((world, _), saved)| missing(world, saved));
        let is_done = missing.all(|missing| missing.is_empty()) && quiet_since.elapsed() > QUIET;
        // What is missing then, the comparison says.
        if is_done || began.elapsed() > PATIENCE + QUIET {
            break;
        }
    }
    println!("All is quiet after {} seconds.", began.elapsed().as_secs());
    enclosed.nobody_tried_to_leave();

    let mut outcomes = (runs.into_iter().zip(saved)).map(|((_, run), saved)| {
        let seen = run.network.seen();
        run.crawler.terminate();
        run.crawler.ends_with(0);
        runtime.block_on(run.database.drop());
        Outcome { saved, seen }
    });
    let mut pairs = Vec::new();
    while let (Some(go), Some(rust)) = (outcomes.next(), outcomes.next()) {
        pairs.push([go, rust]);
    }
    pairs
}

/// What a crawler still has to do.
fn missing(world: &World, saved: &Everything) -> BTreeSet<String> {
    let mut missing = BTreeSet::new();
    for number in 0..world.torrents.len() {
        let name = name(number);
        let is = saved.get(&name);
        if wanted(world, number) == Wanted::Saved {
            if !is.is_some_and(Saved::is_there) {
                missing.insert(name);
            } else if world.fate_of_counts(number) == Fate::Found
                && !is.is_some_and(Saved::is_counted)
            {
                missing.insert(format!("the counts of {name}"));
            }
        }
    }
    missing
}

/// Whether both programs did what this world wants of them, and the same.
pub(crate) fn compare(world: &World, outcomes: &[Outcome; 2]) -> Result<(), String> {
    for (program, Outcome { saved, seen }) in Program::BOTH.iter().zip(outcomes) {
        let missing = missing(world, saved);
        if !missing.is_empty() {
            return Err(format!("{program:?} has not saved {missing:?}"));
        }
        if !seen.strange.is_empty() {
            return Err(format!("{program:?} has sent {:?}", seen.strange));
        }
        for (name, saved) in saved {
            if !saved.is_there() || saved.jobs.len() != 1 {
                return Err(format!("{program:?} has {name} like this: {saved:?}"));
            }
        }
        for number in 0..world.torrents.len() {
            let name = name(number);
            if wanted(world, number) == Wanted::Never && saved.contains_key(&name) {
                return Err(format!("{program:?} has saved {name}"));
            }
        }
    }
    let [go, rust] = outcomes;
    for number in 0..world.torrents.len() {
        let name = name(number);
        // If only one of them was lucky, there is nothing to compare.
        let (Some(go), Some(rust)) = (go.saved.get(&name), rust.saved.get(&name)) else {
            continue;
        };
        let (mut go, mut rust) = (go.clone(), rust.clone());
        if world.fate_of_counts(number) == Fate::Either {
            for saved in [&mut go, &mut rust] {
                for row in saved
                    .rows
                    .get_mut("torrents_torrent_sources")
                    .into_iter()
                    .flatten()
                {
                    row["seeders"].take();
                    row["leechers"].take();
                }
            }
        }
        if go != rust {
            return Err(format!("{name}\nGo:   {go:?}\nRust: {rust:?}"));
        }
    }
    Ok(())
}

/// What to call each hash of a world, in the way that the database writes it.
fn names(world: &World) -> BTreeMap<String, String> {
    let hashes = (world.torrents.iter().enumerate()).flat_map(|(number, torrent)| {
        let hashes = torrent.info.hashes().into_iter();
        hashes.map(move |hash| (hex(&hash), name(number)))
    });
    hashes.collect()
}

fn name(torrent: usize) -> String {
    format!("torrent {torrent}")
}

fn hex(hash: &[u8]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}
