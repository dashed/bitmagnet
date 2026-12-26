//! How many torrents a crawler saves in a second, in a world that always has more of them.
//!
//! One crawler runs at a time. The first minutes don't count: both programs fill their table of nodes,
//! and wait for a full batch. After that the rows are counted from one save to another, because
//! nothing is saved in between.
//!
//! The network, PostgreSQL and the crawler share the machine. So what the machine had left is a part of
//! the result: if that is nothing, the run says how fast the machine is, and not the crawler.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use bitmagnet_crawler_network::{Shape, World};

use super::crawlers::Program;
use super::database::Database;
use super::enclosed::Enclosed;
use super::network::{Asks, Event, Network, Seen};
use super::run::SCALING_FACTOR;
use super::{alone, in_the_namespace, runtime};

const WARM_UP: Duration = Duration::from_secs(150);
const MEASURED: Duration = Duration::from_secs(240);
const BETWEEN_LOOKS: Duration = Duration::from_secs(1);
/// The kernel counts processor time in hundredths of a second.
const TICKS: f64 = 100.0;

/// What one run has shown, all of it between the first and the last save that count.
struct Speed {
    program: Program,
    saved: usize,
    seconds: f64,
    crawler: Times,
    postgres: Times,
    network: Times,
    /// The share of the machine's processors that nobody used.
    idle: f64,
    /// Peers that gave a torrent's metadata.
    given: usize,
    questions: Questions,
}

impl Speed {
    fn show(&self) {
        let Self {
            program, questions, ..
        } = self;
        let saved = self.saved as f64;
        println!(
            "{program:?}: {:.1} torrents a second, {} in {:.0} s. Peers gave {}. The machine was idle for {:.0} %.",
            saved / self.seconds,
            self.saved,
            self.seconds,
            self.given,
            self.idle * 100.0,
        );
        for (who, times) in [
            ("the crawler", self.crawler),
            ("PostgreSQL", self.postgres),
            ("the network", self.network),
        ] {
            println!(
                "    For each torrent {who} ran for {:.2} ms, and waited {:.2} ms for a processor.",
                times.ran * 1_000.0 / saved,
                times.waited * 1_000.0 / saved
            );
        }
        for (asks, rate) in &questions.rates {
            println!("    {asks:?}: {rate:.1} a second");
        }
        println!(
            "    From a name to the question for peers: half within {:.1} s, nine of ten within {:.1} s. \
             {:.0} % came a second after another question to the same node.",
            questions.half,
            questions.most,
            questions.held_back * 100.0
        );
    }
}

/// What the network has heard, for both programs alike.
struct Questions {
    /// Of each kind, in a second.
    rates: Vec<(Asks, f64)>,
    /// From the first time that a node names a hash until somebody is asked for its peers, in seconds:
    /// for half of them it is not longer than this, and for nine out of ten.
    half: f64,
    most: f64,
    /// The share of the questions for peers that came a second after another one to the same node. That is
    /// the limit of both programs, so these have waited for it.
    held_back: f64,
}

/// How much later than its turn a question may arrive.
const ON_TIME: Duration = Duration::from_millis(50);

impl Questions {
    fn within(seen: &Seen, from: Duration, to: Duration) -> Self {
        let mut last = HashMap::new();
        let (mut waits, mut held_back) = (Vec::<f64>::new(), 0);
        let mut counts = [
            Asks::Ping,
            Asks::FindNode,
            Asks::Sample,
            Asks::GetPeers,
            Asks::Scrape,
        ]
        .map(|asks| (asks, 0));
        for (at, event) in &seen.events {
            let Event::Asked(asks, node, about) = event else {
                continue;
            };
            let before = last.insert(*node, *at);
            if !(from..to).contains(at) {
                continue;
            }
            for (kind, count) in &mut counts {
                *count += usize::from(kind == asks);
            }
            let Some(hash) = about.filter(|_| *asks == Asks::GetPeers) else {
                continue;
            };
            waits.push(at.saturating_sub(seen.named[&hash]).as_secs_f64());
            let since = before.map(|before| at.saturating_sub(before));
            let second = Duration::from_secs(1);
            let turn = second.saturating_sub(ON_TIME)..second + ON_TIME;
            held_back += usize::from(since.is_some_and(|since| turn.contains(&since)));
        }
        waits.sort_by(f64::total_cmp);
        assert!(!waits.is_empty(), "nobody was asked for peers");
        let seconds = (to - from).as_secs_f64();
        Self {
            rates: counts
                .map(|(asks, count)| (asks, count as f64 / seconds))
                .into(),
            half: waits[waits.len() / 2],
            most: waits[waits.len() * 9 / 10],
            held_back: held_back as f64 / waits.len() as f64,
        }
    }
}

/// What a run asks for: `NOBODY MUTE SEED`, such as `50 25 1`.
const WANTED: &str = "BITMAGNET_CRAWLER_SPEED";

/// A world with several kinds of torrents and nodes. The shares are round numbers that this test has picked.
/// They say nothing about the real network.
#[derive(Clone, Copy, Debug)]
struct Kinds {
    /// Of 100 torrents, so many have no peer.
    nobody: usize,
    /// Of 100 nodes, so many don't answer questions about a hash.
    mute: usize,
    seed: u64,
}

impl Kinds {
    fn wanted() -> Self {
        let wanted = std::env::var(WANTED).unwrap_or_else(|_| panic!("set {WANTED}"));
        let numbers: Vec<u64> = (wanted.split_whitespace())
            .map(|number| number.parse().expect("a number"))
            .collect();
        let [nobody, mute, seed] = numbers[..] else {
            panic!("{WANTED} has three numbers, and not {wanted:?}");
        };
        assert!(nobody <= 100 && mute <= 100, "{wanted:?} has shares of 100");
        let share = |number| usize::try_from(number).expect("at most 100");
        Self {
            nobody: share(nobody),
            mute: share(mute),
            seed,
        }
    }

    /// A node names ten hashes at once, and five of them are others after ten seconds.
    fn world(self) -> World {
        let mut world = Shape {
            seed: self.seed,
            nodes: 6_000,
            torrents: 600_000,
            copies: 1,
            peers: 1,
            interval: Duration::from_secs(10),
            ..Shape::default()
        }
        .world();
        // Spread over all of them, and exactly so many of each hundred.
        let is_one = |number: usize, share: usize| number * 37 % 100 < share;
        for (number, torrent) in world.torrents.iter_mut().enumerate() {
            if is_one(number, self.nobody) {
                torrent.peers.clear();
            }
        }
        for (number, node) in world.nodes.iter_mut().enumerate() {
            node.is_mute = number > 0 && is_one(number, self.mute);
        }
        (world.names_at_once, world.new_at_once) = (10, 5);
        world.hosts = NonZeroUsize::new(400);
        world.node_takes = Duration::from_millis(100);
        world.peer_takes = Duration::from_secs(1);
        world
    }
}

/// A node that has answered isn't asked for hashes for so long. Both programs do that.
const AFTER_AN_ANSWER: Duration = Duration::from_secs(5);

/// The nodes that have named hashes by `now`, and those of them that may be asked for others: their interval
/// is over, and they haven't just answered something. The network knows that, for both programs alike. It
/// doesn't know whether the crawler has forgotten some of them.
fn due(seen: &Seen, world: &World, now: Duration) -> (usize, usize) {
    let (mut named, mut answered) = (HashMap::new(), HashMap::new());
    for (at, event) in seen.events.iter().take_while(|(at, _)| *at <= now) {
        let Event::Asked(asks, node, about) = event else {
            continue;
        };
        if about.is_some() && world.nodes[*node].is_mute {
            continue;
        }
        answered.insert(node, *at);
        if *asks == Asks::Sample {
            named.insert(node, *at);
        }
    }
    let is_due = |(node, at): &(&&usize, &Duration)| {
        now.saturating_sub(**at) >= world.interval
            && now.saturating_sub(answered[**node]) > AFTER_AN_ANSWER
    };
    (named.len(), named.iter().filter(is_due).count())
}

/// How many places of a stage are free now, as ours says.
fn free_places(metrics: &str, stage: &str) -> String {
    let name = format!("bitmagnet_dht_crawler_free_places{{stage=\"{stage}\"}} ");
    let line = metrics.lines().find_map(|line| line.strip_prefix(&name));
    line.unwrap_or_else(|| panic!("no {name}")).to_owned()
}

/// The processor time of some programs, and how long their threads were ready to run and had no processor.
/// Both in seconds.
#[derive(Clone, Copy, Debug, Default)]
struct Times {
    ran: f64,
    waited: f64,
}

impl Times {
    fn since(self, before: Self) -> Self {
        Self {
            ran: self.ran - before.ran,
            waited: self.waited - before.waited,
        }
    }
}

/// The program that this test has started, all of PostgreSQL, and the network, which is this test.
fn times() -> [Times; 3] {
    let own = std::process::id();
    let mut all = [Times::default(); 3];
    for process in std::fs::read_dir("/proc").expect("processes").flatten() {
        // One that ends in the meantime has no file any more.
        let Ok(stat) = std::fs::read_to_string(process.path().join("stat")) else {
            continue;
        };
        // The name comes in brackets, and may have spaces.
        let Some((name, rest)) = stat.rsplit_once(')') else {
            continue;
        };
        let fields: Vec<_> = rest.split_whitespace().collect();
        let whose = if fields[1] == own.to_string() {
            0
        } else if name.ends_with("(postgres") {
            1
        } else if name.starts_with(&format!("{own} ")) {
            2
        } else {
            continue;
        };
        let ticks = [11, 12].map(|field| fields[field].parse::<u32>().expect("a count of ticks"));
        all[whose].ran += f64::from(ticks[0] + ticks[1]) / TICKS;
        let threads = std::fs::read_dir(process.path().join("task"));
        for thread in threads.into_iter().flatten().flatten() {
            let Ok(times) = std::fs::read_to_string(thread.path().join("schedstat")) else {
                continue;
            };
            let nanoseconds = times.split_whitespace().nth(1);
            let waited: f64 = nanoseconds.map_or(0.0, |time| time.parse().expect("a time"));
            all[whose].waited += waited / 1e9;
        }
    }
    all
}

/// The time that all processors were idle, and all of their time, in ticks.
fn machine() -> (f64, f64) {
    let stat = std::fs::read_to_string("/proc/stat").expect("the machine's times");
    let times: Vec<f64> = (stat.lines().next().expect("a line for all processors"))
        .split_whitespace()
        // The last two are in the first two already.
        .skip(1)
        .take(8)
        .map(|time| time.parse().expect("a time"))
        .collect();
    (times[3] + times[4], times.iter().sum())
}

fn measure(enclosed: &Enclosed, world: &World, program: Program) -> Speed {
    let runtime = runtime();
    let network = Network::start(world.clone(), in_the_namespace(6_881));
    let network = runtime.block_on(network).expect("the network");
    let database = runtime.block_on(Database::copy("speed"));
    let address = database.address(database.server());
    let first_node = network.first_node();
    let mut crawler = program.start(enclosed, &address, first_node, 3_334, SCALING_FACTOR);
    let began = Instant::now();
    let look = |saved| (Instant::now(), saved, times(), machine(), network.age());
    let (mut before, mut saves) = (0, Vec::new());
    let mut stages = Vec::new();
    while began.elapsed() < WARM_UP + MEASURED {
        if stages.is_empty() && began.elapsed() >= WARM_UP + MEASURED / 2 {
            stages.push((network.age(), crawler.metrics().expect("the metrics")));
        }
        let next = Instant::now() + BETWEEN_LOOKS;
        (crawler.running).runs_until("it is time to look", || Instant::now() >= next);
        let saved = runtime.block_on(database.torrents());
        if saved != before && began.elapsed() >= WARM_UP {
            saves.push(look(saved));
        }
        before = saved;
    }
    stages.push((network.age(), crawler.metrics().expect("the metrics")));
    crawler.running.terminate();
    crawler.running.ends_with(0);
    let seen = network.seen();
    assert_eq!(seen.strange, [""; 0], "{program:?}");
    runtime.block_on(database.drop());
    for (when, (now, metrics)) in ["in the middle", "at the end"].into_iter().zip(&stages) {
        let (named, due) = due(&seen, world, *now);
        println!("    {program:?} {when}: {named} nodes have named hashes, and {due} are due.");
        // Go doesn't say what its places do.
        if program == Program::Rust {
            for stage in ["get_peers", "request_meta_info", "scrape"] {
                let free = free_places(metrics, stage);
                println!("        {stage}: {free} places are free.");
            }
        }
    }
    let [first, .., last] = &saves[..] else {
        panic!("{program:?} has saved less than twice");
    };
    let within = first.4..last.4;
    let questions = Questions::within(&seen, first.4, last.4);
    let given = (seen.events.iter())
        .filter(|(at, event)| within.contains(at) && matches!(event, Event::Gave(..)))
        .count();
    Speed {
        program,
        saved: last.1 - first.1,
        seconds: (last.0 - first.0).as_secs_f64(),
        crawler: last.2[0].since(first.2[0]),
        postgres: last.2[1].since(first.2[1]),
        network: last.2[2].since(first.2[2]),
        idle: (last.3 .0 - first.3 .0) / (last.3 .1 - first.3 .1),
        given,
        questions,
    }
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8, and a machine for itself.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn how_fast_the_crawlers_are() {
    let _alone = alone();
    let (enclosed, kinds) = (Enclosed::check(), Kinds::wanted());
    let world = kinds.world();
    for program in Program::BOTH {
        println!("{kinds:?}");
        measure(&enclosed, &world, program).show();
    }
    enclosed.nobody_had_a_way_out();
}
