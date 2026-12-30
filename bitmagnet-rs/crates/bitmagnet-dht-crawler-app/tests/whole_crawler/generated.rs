//! Generated worlds, with a little of everything that goes wrong on a network and in a database.
//!
//! A crawler waits for minutes until it saves a small batch. So one test runs all worlds at the same
//! time. Which kinds of trouble a crawler met is counted, and a
//! kind that it never met fails the campaign: then the run says nothing about that kind.

use std::collections::BTreeSet;
use std::time::Duration;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_crawler_network::{
    At, Content, HashOf, Info, PeerDoes, Shape, Speaks, Torrent, Version, World,
};

use super::crawlers::Program;
use super::network::{Asks, Event};
use super::run::{self, is_welcome, Case, Outcome, Trouble, SCALING_FACTOR};
use super::{alone, Answer};

/// How many nodes hear of each hash.
const COPIES: usize = 2;
const WORLDS: usize = 12;
/// The worlds for this one have all of [`KINDS`]. `new-seeds.yml` takes another one each week.
const SEED: u64 = 20_261_225;
/// When a node is asked for hashes a second time.
const AGAIN: Duration = Duration::from_secs(60);

fn one_in(g: &mut Source, count: u32) -> bool {
    g.draw(&gens::int(1..=count)) == 1
}

fn info(g: &mut Source, number: usize) -> Info {
    let word = gens::pick_from(vec![
        "Synthetic",
        "Story",
        "S01E02",
        "1080p",
        "ünïcode",
        "日本語",
        "🎬",
    ]);
    let words = g.draw(&gens::vec(word).len(1..=3)).join(" ");
    let extension = g.draw(&gens::pick_from(vec![
        "", ".mkv", ".MP4", ".srt", ".tar.gz",
    ]));
    let version = g.draw(&gens::pick_from(vec![
        Version::One,
        Version::Two,
        Version::Hybrid,
    ]));
    let size = gens::frequency(vec![
        (
            1,
            BoxGen::new(gens::pick_from(vec![0, 1, 1_023, 1_024, 5_000_000_000])),
        ),
        (6, BoxGen::new(gens::int(2_000..=2_000_000_000u64))),
    ]);
    let content = if g.draw(&gens::bool()) {
        Content::Single(g.draw(&size))
    } else {
        // At the limit of files that are saved, and on both sides of it.
        let count = g.draw(&gens::pick_from(vec![1, 2, 3, 99, 100, 101, 130]));
        let has_directories = g.draw(&gens::bool());
        let path = |n: usize| -> Vec<Vec<u8>> {
            let directory = has_directories.then(|| format!("directory {}", n % 3).into_bytes());
            let file = format!("file {n:03}{extension}").into_bytes();
            directory.into_iter().chain([file]).collect()
        };
        Content::Files((0..count).map(|n| (path(n), g.draw(&size))).collect())
    };
    // The number makes it another torrent than all others.
    let mut info = Info::new(&format!("{words} {number:04}{extension}"), version, content);
    match g.draw(&gens::int(0..=11)) {
        0 => info.name = format!("{number}").into_bytes(),
        1 => info.name.push(0xff),
        2 => info.name.push(0),
        _ => {}
    }
    info.is_private = g.draw(&gens::option(gens::bool()));
    info.pieces = g.draw(&gens::pick_from(vec![1, 1, 1, 900]));
    info
}

fn torrent(g: &mut Source, number: usize, appear_within: u64) -> Torrent {
    let info = info(g, number);
    let at = if info.version == Version::Hybrid {
        // What the database knows of it would be under one of its two hashes.
        At::New
    } else {
        g.draw(&gens::pick_from(vec![
            At::New,
            At::New,
            At::New,
            At::New,
            At::New,
            At::Known,
            At::Old,
            At::Blocked,
        ]))
    };
    let trouble = gens::pick_from(vec![
        PeerDoes::Nothing,
        PeerDoes::Refuses,
        PeerDoes::Closes,
        PeerDoes::Silent,
        PeerDoes::Breaks,
        PeerDoes::Lies,
        PeerDoes::HasAnother,
        PeerDoes::Rejects,
        PeerDoes::Exaggerates,
    ]);
    let mut peers = g.draw(&gens::vec(trouble).len(0..=3));
    if !one_in(g, 5) {
        // The good one comes last, so that a crawler that goes by the order meets the others.
        peers.push(PeerDoes::Gives);
    }
    Torrent {
        info,
        at,
        appears_at: Duration::from_secs(g.draw(&gens::int(0..=appear_within))),
        peers,
        seeders: g.draw(&gens::int(0..=60u8)),
        leechers: g.draw(&gens::int(0..=60u8)),
    }
}

fn world(g: &mut Source) -> World {
    let mut world = Shape {
        seed: g.draw(&gens::int(0..=u64::MAX)),
        nodes: g.draw(&gens::int(8..=14usize)),
        torrents: 0,
        ..Shape::default()
    }
    .world();
    // The first one stays good, or a crawler would find nobody.
    for node in world.nodes.iter_mut().skip(1) {
        node.speaks = g.draw(&gens::frequency(vec![
            (12, BoxGen::new(gens::constant(Speaks::InTime))),
            (1, BoxGen::new(gens::constant(Speaks::Late))),
            (1, BoxGen::new(gens::constant(Speaks::Never))),
            (1, BoxGen::new(gens::constant(Speaks::Fails))),
            (1, BoxGen::new(gens::constant(Speaks::Garbles))),
        ]));
        if one_in(g, 8) {
            node.leaves_at = Some(Duration::from_secs(g.draw(&gens::int(1..=90u64))));
        }
        node.is_forgetful = one_in(g, 8);
        node.is_plain = one_in(g, 8);
        node.asks_too = g.draw(&gens::bool());
    }
    // All at once, or one after the other until the nodes are asked again.
    world.interval = AGAIN;
    let appear_within = g.draw(&gens::pick_from(vec![0, AGAIN.as_secs() - 10]));
    let count = g.draw(&gens::int(8..=16usize));
    world.torrents = (0..count)
        .map(|number| torrent(g, number, appear_within))
        .collect();
    world.spread(COPIES);
    world
}

fn case(g: &mut Source) -> Case {
    Case {
        world: world(g),
        trouble: g.draw(&gens::pick_from(vec![
            Trouble::None,
            Trouble::Slow,
            Trouble::RollsBack,
            Trouble::LosesReply,
        ])),
        scaling_factor: SCALING_FACTOR,
    }
}

/// Every kind of trouble. With [`SEED`] the campaign fails for each one that not both programs have met.
const KINDS: [&str; 31] = [
    "a node that never answers",
    "a node that answers late",
    "a node that says that something went wrong",
    "a node that sends no message",
    "a node that has left",
    "a node without the peers of a hash that it named",
    "a node without counts",
    "a node that asks the crawler",
    "a peer where nobody is",
    "a peer that refuses",
    "a peer that closes at once",
    "a peer that says nothing",
    "a peer that breaks off",
    "a peer that lies",
    "a peer with another torrent",
    "a peer that rejects",
    "a peer with too much",
    "a torrent that is known",
    "a torrent with old counts",
    "a torrent that is blocked",
    "a torrent that is unwelcome",
    "a torrent with too many files",
    "a torrent with metadata in two parts",
    "a torrent of version 2",
    "a hybrid under both hashes",
    "a hash from two nodes",
    "a sudden load",
    "a torrent that appears later",
    "a slow database",
    "a commit that is rolled back",
    "a commit whose reply is lost",
];

/// The kinds of trouble that this program met in this world.
fn met(case: &Case, outcome: &Outcome) -> BTreeSet<&'static str> {
    let Case { world, trouble, .. } = case;
    let mut met = BTreeSet::new();
    let mut add = |kind: &'static str| {
        assert!(KINDS.contains(&kind), "{kind}");
        met.insert(kind);
    };
    let (mut named_by, mut asked) = (BTreeSet::new(), BTreeSet::new());
    for (at, event) in &outcome.seen.events {
        match *event {
            Event::Asked(asks, node, about) => {
                let is = &world.nodes[node];
                if is.leaves_at.is_some_and(|leaves| leaves <= *at) {
                    add("a node that has left");
                    continue;
                }
                match is.speaks {
                    Speaks::InTime => {}
                    Speaks::Never => add("a node that never answers"),
                    Speaks::Late => add("a node that answers late"),
                    Speaks::Fails => add("a node that says that something went wrong"),
                    Speaks::Garbles => add("a node that sends no message"),
                }
                if is.speaks != Speaks::InTime {
                    continue;
                }
                match (asks, about) {
                    (Asks::Sample, _) => {
                        let there = |torrent: usize| world.torrents[torrent].appears_at <= *at;
                        let names = is.names.iter().filter(|name| there(name.torrent));
                        named_by.extend(names.map(|name| (*name, node)));
                    }
                    (Asks::GetPeers, Some(_)) if is.is_forgetful => {
                        add("a node without the peers of a hash that it named");
                    }
                    (Asks::GetPeers, Some(hash)) => drop(asked.insert(hash)),
                    (Asks::Scrape, _) if is.is_plain => add("a node without counts"),
                    _ => {}
                }
            }
            Event::Answers(_) => add("a node that asks the crawler"),
            Event::Connects(torrent, peer) => match world.torrents[torrent].peers[peer] {
                PeerDoes::Closes => add("a peer that closes at once"),
                PeerDoes::Silent => add("a peer that says nothing"),
                PeerDoes::Breaks => add("a peer that breaks off"),
                PeerDoes::Lies => add("a peer that lies"),
                PeerDoes::HasAnother => add("a peer with another torrent"),
                PeerDoes::Rejects => add("a peer that rejects"),
                PeerDoes::Exaggerates => add("a peer with too much"),
                PeerDoes::Gives | PeerDoes::Nothing | PeerDoes::Refuses => {}
            },
            Event::Gave(torrent, _) => {
                let info = &world.torrents[torrent].info;
                if !is_welcome(info) {
                    add("a torrent that is unwelcome");
                    continue;
                }
                if info.encode().len() > 16 * 1024 {
                    add("a torrent with metadata in two parts");
                }
                if info.version == Version::Two {
                    add("a torrent of version 2");
                }
                if matches!(&info.content, Content::Files(files) if files.len() > 100) {
                    add("a torrent with too many files");
                }
            }
        }
    }
    for hash in &asked {
        let torrent = &world.torrents[hash.torrent];
        if hash.is_second && asked.contains(&HashOf::first(hash.torrent)) {
            add("a hybrid under both hashes");
        }
        // Nobody sees who isn't there. But if nobody gives it, the crawler tries all of them.
        if !torrent.peers.contains(&PeerDoes::Gives) {
            for peer in &torrent.peers {
                match peer {
                    PeerDoes::Nothing => add("a peer where nobody is"),
                    PeerDoes::Refuses => add("a peer that refuses"),
                    _ => {}
                }
            }
        }
    }
    for (hash, node) in &named_by {
        if !world.torrents[hash.torrent].appears_at.is_zero() {
            add("a torrent that appears later");
        }
        match world.torrents[hash.torrent].at {
            At::New => {}
            At::Known => add("a torrent that is known"),
            At::Old => add("a torrent with old counts"),
            At::Blocked => add("a torrent that is blocked"),
        }
        if named_by
            .iter()
            .any(|(other, by)| other == hash && by != node)
        {
            add("a hash from two nodes");
        }
    }
    if world
        .torrents
        .iter()
        .all(|torrent| torrent.appears_at.is_zero())
    {
        add("a sudden load");
    }
    if outcome.troubled > 0 {
        match trouble {
            Trouble::None => {}
            Trouble::Slow => add("a slow database"),
            Trouble::RollsBack => add("a commit that is rolled back"),
            Trouble::LosesReply => add("a commit whose reply is lost"),
        }
    }
    met
}

/// Which kinds of trouble both crawlers met, or what is wrong with what they save.
fn judge(cases: &[Case]) -> Result<Seen, Refusal> {
    let outcomes = run::crawl(cases);
    let mut wrong = Vec::new();
    let mut met_by = Program::BOTH.map(|program| (program, BTreeSet::new()));
    for (index, (case, outcomes)) in cases.iter().zip(&outcomes).enumerate() {
        let position = index + 1;
        for ((program, kinds), outcome) in met_by.iter_mut().zip(outcomes) {
            for number in 0..case.world.torrents.len() {
                if run::wanted(&case.world, number) == run::Wanted::Saved {
                    let trace = outcome.trace(number);
                    println!("world {position} {program:?} torrent {number} {trace}");
                }
            }
            kinds.extend(met(case, outcome));
        }
        if let Err(why) = run::compare(case, outcomes) {
            wrong.push(
                Refusal::from_message(why)
                    .with(format!("world {position} of {}: {case:?}", cases.len())),
            );
        }
    }
    Refusal::of(wrong)?;
    let mut seen = Seen::nothing();
    for kind in KINDS {
        let never = met_by.iter().filter(|(_, kinds)| !kinds.contains(kind));
        let never: Vec<_> = never.map(|(program, _)| program).collect();
        if !never.is_empty() {
            println!("{never:?} never met this: {kind}");
        }
        seen.mark(never.is_empty(), kind);
    }
    Ok(seen)
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8. `rust.yml` makes one.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn both_crawlers_save_the_same_of_generated_worlds() {
    let _alone = alone();
    let config = Config::default()
        .name("whole_crawler")
        .seed(SEED)
        .tests(1)
        // A smaller world takes as long as a large one: minutes.
        .no_shrink()
        .timeout(Duration::from_secs(1_800))
        .no_regressions();
    let cases = |g: &mut Source| (0..WORLDS).map(|_| case(g)).collect::<Vec<Case>>();
    let answer = Answer::default();
    let report = bitmagnet_campaign::run(&config, cases, |cases: Vec<Case>| {
        answer.of(|| judge(&cases))
    });
    if report.seed == SEED {
        assert_seen(&report, KINDS.map(|kind| (kind, 1)));
    } else {
        println!("{report}");
        report.assert_passed();
    }
}
