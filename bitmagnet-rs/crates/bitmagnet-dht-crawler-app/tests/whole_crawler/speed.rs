//! How many torrents a crawler saves in a second, in a world that always has more of them.
//!
//! One crawler runs at a time. The first minutes don't count: both programs fill their table of nodes,
//! and wait for a full batch. After that the rows are counted from one save to another, because
//! nothing is saved in between.
//!
//! The network, PostgreSQL and the crawler share the machine. So what the machine had left is a part of
//! the result: if that is nothing, the run says how fast the machine is, and not the crawler.

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use bitmagnet_crawler_network::{Shape, World};

use super::crawlers::Program;
use super::database::Database;
use super::enclosed::Enclosed;
use super::network::{Event, Network};
use super::run::SCALING_FACTOR;
use super::{in_the_namespace, runtime};

const WARM_UP: Duration = Duration::from_secs(150);
const MEASURED: Duration = Duration::from_secs(240);
const BETWEEN_LOOKS: Duration = Duration::from_secs(1);
/// The kernel counts processor time in hundredths of a second.
const TICKS: f64 = 100.0;

/// What one run has shown, all of it between the first and the last save that count.
#[derive(Debug)]
struct Speed {
    program: Program,
    saved: usize,
    seconds: f64,
    /// Of the crawler alone.
    processor_seconds: f64,
    /// The share of the machine's processors that nobody used.
    idle: f64,
    /// Peers that gave a torrent's metadata.
    given: usize,
}

fn world() -> World {
    let mut world = Shape {
        seed: 20_261_228,
        nodes: 1_200,
        torrents: 200_000,
        copies: 1,
        peers: 1,
        interval: Duration::from_secs(60),
        ..Shape::default()
    }
    .world();
    world.hosts = NonZeroUsize::new(400);
    world.node_takes = Duration::from_millis(100);
    world.peer_takes = Duration::from_secs(1);
    world
}

/// The processor time of the program that this test has started, in seconds.
fn processor_time() -> f64 {
    let parent = std::process::id().to_string();
    let mut ticks = 0;
    for process in std::fs::read_dir("/proc").expect("processes").flatten() {
        // One that ends in the meantime has no file any more.
        let Ok(stat) = std::fs::read_to_string(process.path().join("stat")) else {
            continue;
        };
        // The name comes in brackets, and may have spaces.
        let fields: Vec<_> = stat[stat.rfind(')').map_or(0, |end| end + 1)..]
            .split_whitespace()
            .collect();
        if fields.get(1) == Some(&&*parent) {
            ticks += [11, 12]
                .map(|field| fields[field].parse::<u32>().expect("a count of ticks"))
                .iter()
                .sum::<u32>();
        }
    }
    f64::from(ticks) / TICKS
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
    let look = |saved| {
        (
            Instant::now(),
            saved,
            processor_time(),
            machine(),
            network.age(),
        )
    };
    let (mut before, mut saves) = (0, Vec::new());
    while began.elapsed() < WARM_UP + MEASURED {
        let next = Instant::now() + BETWEEN_LOOKS;
        (crawler.running).runs_until("it is time to look", || Instant::now() >= next);
        let saved = runtime.block_on(database.torrents());
        if saved != before && began.elapsed() >= WARM_UP {
            saves.push(look(saved));
        }
        before = saved;
    }
    crawler.running.terminate();
    crawler.running.ends_with(0);
    let seen = network.seen();
    assert_eq!(seen.strange, [""; 0], "{program:?}");
    runtime.block_on(database.drop());
    let [first, .., last] = &saves[..] else {
        panic!("{program:?} has saved less than twice");
    };
    let within = first.4..last.4;
    let given = (seen.events.iter())
        .filter(|(at, event)| within.contains(at) && matches!(event, Event::Gave(..)))
        .count();
    Speed {
        program,
        saved: last.1 - first.1,
        seconds: (last.0 - first.0).as_secs_f64(),
        processor_seconds: last.2 - first.2,
        idle: (last.3 .0 - first.3 .0) / (last.3 .1 - first.3 .1),
        given,
    }
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8, and a machine for itself.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn how_fast_the_crawlers_are() {
    let (enclosed, world) = (Enclosed::check(), world());
    for program in Program::BOTH {
        let speed = measure(&enclosed, &world, program);
        println!(
            "{:?}: {:.1} torrents a second, {:.2} ms of processor time for each, the machine was idle for {:.0} %\n    {speed:?}",
            speed.program,
            speed.saved as f64 / speed.seconds,
            speed.processor_seconds * 1_000.0 / speed.saved as f64,
            speed.idle * 100.0,
        );
    }
    enclosed.nobody_had_a_way_out();
}
