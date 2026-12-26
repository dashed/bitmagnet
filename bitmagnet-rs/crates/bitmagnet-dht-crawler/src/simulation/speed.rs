//! How many new torrents an hour of the crawler brings, for several ways to share out its places.
//!
//! It says which way is faster in a network with these shares. It says nothing about how fast the
//! crawler is in the real one.

use std::collections::{HashMap, VecDeque};

use super::network::{Asks, Event};
use super::*;

/// The one below, with other numbers for what `BITMAGNET_CRAWLER_NETWORK` names, like
/// `nodes=1000 silent_nodes=300`. Times are in milliseconds.
fn network(seed: u64) -> Around {
    let mut around = this_network(seed);
    let wanted = std::env::var("BITMAGNET_CRAWLER_NETWORK").unwrap_or_default();
    for part in wanted.split_whitespace() {
        let shape = &mut around.shape;
        let (name, number) = part.split_once('=').expect("a name and a number");
        let number: u64 = number.parse().expect("a number");
        let time = Duration::from_millis(number);
        let share = u32::try_from(number).expect("a small number");
        match name {
            "nodes" => shape.nodes = number as usize,
            "torrents" => shape.torrents = number as usize,
            "copies" => shape.copies = number as usize,
            "peers" => shape.peers = number as usize,
            "interval" => shape.interval = time,
            "silent_nodes" => shape.silent_nodes = share,
            "late_nodes" => shape.late_nodes = share,
            "leaving_nodes" => shape.leaving_nodes = share,
            "forgetful_nodes" => shape.forgetful_nodes = share,
            "plain_nodes" => shape.plain_nodes = share,
            "dead_peers" => shape.dead_peers = share,
            "closing_peers" => shape.closing_peers = share,
            "silent_peers" => shape.silent_peers = share,
            "lying_peers" => shape.lying_peers = share,
            "known_torrents" => shape.known_torrents = share,
            "old_torrents" => shape.old_torrents = share,
            "appear_within" => shape.appear_within = time,
            "answer_within" => around.answer_within = time,
            "database_takes" => around.database_takes = time,
            _ => panic!("a network has no {name}"),
        }
    }
    around
}

fn this_network(seed: u64) -> Around {
    let shape = Shape {
        seed,
        nodes: 4_000,
        torrents: 150_000,
        copies: 8,
        silent_nodes: 500,
        late_nodes: 50,
        leaving_nodes: 200,
        forgetful_nodes: 300,
        plain_nodes: 300,
        interval: Duration::from_secs(300),
        peers: 5,
        dead_peers: 700,
        closing_peers: 100,
        silent_peers: 100,
        hybrids: 20,
        known_torrents: 300,
        old_torrents: 100,
        banned_torrents: 10,
        appear_within: Duration::from_secs(7_200),
        ..Shape::default()
    };
    Around {
        answer_within: Duration::from_millis(600),
        database_takes: Duration::from_millis(400),
        ..shape.into()
    }
}

/// The places of the stages that ask nodes for peers, peers for metadata, and nodes for counts, and
/// of the maintenance that asks nodes for hashes.
#[derive(Clone, Copy, Debug)]
struct Split {
    name: &'static str,
    get_peers: usize,
    meta_info: usize,
    scrape: usize,
    samples: usize,
    /// The program's factor for the size of everything. Here it is only for the queues and the
    /// other parts of the maintenance.
    scale: usize,
}

const TODAY: Split = Split {
    name: "as it is",
    get_peers: 200,
    meta_info: 400,
    scrape: 200,
    samples: 100,
    scale: 10,
};
const SPLITS: [Split; 5] = [
    TODAY,
    Split {
        name: "twice for peers",
        meta_info: 800,
        ..TODAY
    },
    Split {
        name: "half for peers",
        meta_info: 200,
        ..TODAY
    },
    Split {
        name: "twice for nodes",
        get_peers: 400,
        ..TODAY
    },
    Split {
        name: "twice for hashes",
        samples: 200,
        ..TODAY
    },
];

/// The ones above, or those in `BITMAGNET_CRAWLER_SPLITS`: the five numbers of each, with commas in
/// between, and a space before the next.
fn splits() -> Vec<Split> {
    let Ok(wanted) = std::env::var("BITMAGNET_CRAWLER_SPLITS") else {
        return SPLITS.to_vec();
    };
    let split = |numbers: &str| {
        let numbers: Vec<_> = numbers.split(',').map(str::parse).collect();
        let [Ok(get_peers), Ok(meta_info), Ok(scrape), Ok(samples), Ok(scale)] = numbers[..] else {
            panic!("a split has five numbers: get-peers, metadata, scrape, samples and scale");
        };
        Split {
            name: "asked for",
            get_peers,
            meta_info,
            scrape,
            samples,
            scale,
        }
    };
    wanted.split_whitespace().map(split).collect()
}

fn settings(split: Split) -> Settings {
    let count = |count| NonZeroUsize::new(count).expect("at least one");
    let mut settings = Settings::default();
    let room = count(10 * split.scale);
    let downstream = &mut settings.downstream;
    downstream.root_triage_capacity = room;
    downstream.get_peers_lane = lane(room, DhtStagePlaces::new(count(split.get_peers)));
    downstream.request_meta_info_lane = lane(room, DhtStagePlaces::new(count(split.meta_info)));
    downstream.scrape_lane = lane(room, count(split.scrape));
    settings.runtime.discovery_capacity = count(100 * split.scale);
    settings.maintenance.ping_capacity = count(split.scale);
    settings.maintenance.find_node_capacity = room;
    settings.maintenance.sample_infohashes_capacity = room;
    settings.maintenance.sample_infohashes_places = DhtStagePlaces::new(count(split.samples));
    settings
}

/// What the crawler has asked nodes for one thing.
#[derive(Default)]
struct Questions {
    asked: usize,
    answered: usize,
    /// On their way, on average.
    on_the_way: f64,
}

fn questions(run: &Outcome, asks: Asks, warm_up: Duration, time: Duration) -> Questions {
    let mut open: HashMap<usize, VecDeque<Duration>> = HashMap::new();
    let mut questions = Questions::default();
    let mut waited = Duration::ZERO;
    let gives_up = settings(TODAY).runtime.query_timeout;
    let of_the_time = |(at, _): &&(Duration, _)| (warm_up..=time).contains(at);
    for (at, event) in run.seen.events.iter().filter(of_the_time) {
        match event {
            Event::Asked(what, node) if *what == asks => {
                questions.asked += 1;
                open.entry(*node).or_default().push_back(*at);
            }
            Event::Answered(what, node) if *what == asks => {
                let asked = open.get_mut(node).and_then(VecDeque::pop_front);
                if let Some(took) = asked
                    .map(|asked| *at - asked)
                    .filter(|took| *took < gives_up)
                {
                    questions.answered += 1;
                    waited += took;
                }
            }
            _ => {}
        }
    }
    let silent = (questions.asked - questions.answered) as f64;
    questions.on_the_way =
        (waited.as_secs_f64() + silent * gives_up.as_secs_f64()) / (time - warm_up).as_secs_f64();
    questions
}

#[test]
#[ignore = "a measurement, for --release"]
fn how_many_torrents_an_hour_brings() {
    let number = |name, otherwise| {
        std::env::var(name).map_or(otherwise, |number| number.parse().expect("a number"))
    };
    let time = Duration::from_secs(60 * number("BITMAGNET_CRAWLER_MINUTES", 60));
    assert_eq!(
        settings(TODAY),
        Settings::default(),
        "that is no longer how it is"
    );
    let warm_up = Duration::from_secs(60 * number("BITMAGNET_CRAWLER_WARM_UP", 20));
    let measured = time
        .checked_sub(warm_up)
        .filter(|left| !left.is_zero())
        .expect("more time than it takes to warm up");
    let hours = measured.as_secs_f64() / 3_600.0;
    for split in splits() {
        println!("{split:?}");
        for seed in 0..number("BITMAGNET_CRAWLER_SEEDS", 2) {
            let took = std::time::Instant::now();
            let settings = Settings {
                warm_up,
                ..settings(split)
            };
            let run = simulate(&network(seed), &settings, time, Ends::Stopped);
            assert_eq!(run.broken(), Vec::<Broken>::new());
            let new = run.saved.values().filter(|at| **at >= warm_up).count() as f64;
            let warm_events = (run.seen.events.iter()).filter(|(at, _)| *at >= warm_up);
            let (mut queries, mut connections) = (0_u64, 0_u64);
            for (_, event) in warm_events {
                match event {
                    Event::Asked(..) => queries += 1,
                    Event::Connects(_) => connections += 1,
                    _ => {}
                }
            }
            println!(
                "{:18} seed {seed}: {:6.0} torrents an hour, each for {:5.1} queries and {:4.1} \
                 connections ({:.0} s)",
                split.name,
                new / hours,
                queries as f64 / new,
                connections as f64 / new,
                took.elapsed().as_secs_f64(),
            );
            let again = run.seen.asked_again.iter().filter(|at| **at >= warm_up);
            println!(
                "    {:.0} lookups an hour are for a hash that was looked up before",
                again.count() as f64 / hours,
            );
            for asks in [Asks::Sample, Asks::GetPeers, Asks::Scrape, Asks::FindNode] {
                let of = questions(&run, asks, warm_up, time);
                let asked = of.asked.max(1) as f64;
                println!(
                    "    {asks:?}: {:.0} an hour, {:.0} on their way, {:.0} % get no answer",
                    of.asked as f64 / hours,
                    of.on_the_way,
                    100.0 * (1.0 - of.answered as f64 / asked),
                );
            }
            println!(
                "    {:.0} places of the samplers are in use",
                run.samplers_busy
            );
            let warm = run.warm.downstream.places.by_stage();
            let stages = run.before.downstream.places.by_stage();
            for ((stage, places), (_, warm)) in stages.into_iter().zip(warm) {
                let limit = places.all() as f64;
                let all = limit * measured.as_secs_f64();
                let works_ended = places.works_ended - warm.works_ended;
                let work_time = places.work_time.saturating_sub(warm.work_time);
                let held_back_time = places.held_back_time.saturating_sub(warm.held_back_time);
                let hand_on_time = places.hand_on_time.saturating_sub(warm.hand_on_time);
                println!(
                    "    {stage:18} {:5.0} ms for each work, works {:3.0} %, is held back {:3.0} %, \
                     hands on {:3.0} %",
                    1e3 * work_time.as_secs_f64() / works_ended.max(1) as f64,
                    100.0 * work_time.as_secs_f64() / all,
                    100.0 * held_back_time.as_secs_f64() / all,
                    100.0 * hand_on_time.as_secs_f64() / all,
                );
            }
        }
    }
}
