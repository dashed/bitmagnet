//! Whether Go's crawler saves torrents again once a database that was gone for long is back.
//!
//! It does so in one run and not in another, so it depends on what it is doing when the database goes. Many
//! crawlers lose theirs here, each at another moment. If one saves nothing more, it has to say where all of
//! its goroutines stand. Then it is started again, with the same database.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bitmagnet_crawler_network::{Shape, World};
use tokio::runtime::Runtime;

use super::commit_proxy::{CommitProxy, Fate};
use super::crawlers::{Crawler, Program};
use super::database::Database;
use super::door::Door;
use super::enclosed::Enclosed;
use super::network::{Asks, Event, Network};
use super::run::{is_a_save, SCALING_FACTOR};
use super::support::get;
use super::{in_the_namespace, runtime, what_it_said};

const LIVES: u16 = 12;
/// From here on each life loses its database a second and a half later than the one before.
const FIRST: Duration = Duration::from_secs(38);
const APART: Duration = Duration::from_millis(1_500);
const GONE: Duration = Duration::from_secs(167);
/// A new torrent waits for batches of 20 and of 60 seconds. There is one every few seconds.
const PATIENCE: Duration = Duration::from_secs(180);
const BETWEEN_LOOKS: Duration = Duration::from_millis(500);

/// Takes two seconds for each save, as in the test of the restarts.
async fn slow_saves(mut proxy: CommitProxy) {
    loop {
        let held = proxy.held().await;
        if is_a_save(&held.statements) {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        held.end(Fate::Acknowledged).await;
    }
}

struct Life<'a> {
    enclosed: &'a Enclosed,
    runtime: &'a Runtime,
    number: u16,
    network: Network,
    database: Database,
    door: Door,
}

impl Life<'_> {
    fn start(&self) -> Crawler {
        let address = self.database.address(self.door.address);
        let port = 3_334 + self.number;
        let first_node = self.network.first_node();
        Program::Go.start(self.enclosed, &address, first_node, port, SCALING_FACTOR)
    }

    fn has(&self) -> usize {
        self.runtime.block_on(self.database.torrents())
    }

    /// How long it takes until there are more torrents than `had`.
    fn saves(&self, crawler: &mut Crawler, had: usize) -> Option<Duration> {
        let began = Instant::now();
        while began.elapsed() < PATIENCE {
            wait(crawler, BETWEEN_LOOKS);
            if self.has() > had {
                return Some(began.elapsed());
            }
        }
        None
    }
}

fn wait(crawler: &mut Crawler, time: Duration) {
    let until = Instant::now() + time;
    while Instant::now() < until {
        let next = (Instant::now() + BETWEEN_LOOKS).min(until);
        (crawler.running).runs_until("it is time to look", || Instant::now() >= next);
    }
}

/// The longest time between two questions for hashes to the same node, and until when that was. All nodes
/// here answer in time, want a pause of 60 seconds, and always have a new hash.
fn longest_pause(network: &Network) -> Option<(Duration, Duration)> {
    let mut last = BTreeMap::new();
    let seen = network.seen();
    let samples = seen.events.iter().filter_map(|(at, event)| match event {
        Event::Asked(Asks::Sample, node, _) => Some((*at, *node)),
        _ => None,
    });
    samples
        .filter_map(|(at, node)| Some((at - last.insert(node, at)?, at)))
        .max()
}

/// What became of it, and whether it saved again by itself.
fn lose_the_database(life: &Life<'_>, after: Duration, is_watched: bool) -> (String, bool) {
    let mut told = format!(
        "Life {}, database gone after {:.1} s, {}: ",
        life.number,
        after.as_secs_f64(),
        if is_watched { "watched" } else { "not watched" },
    );
    let mut crawler = life.start();
    let (metrics, is_over) = (crawler.metrics, AtomicBool::new(false));
    let is_back = std::thread::scope(|scope| {
        // A monitor asks for the metrics all the time, and those ask the database.
        scope.spawn(|| {
            while is_watched && !is_over.load(Ordering::Relaxed) {
                // This may wait for as long as the database does.
                let _ = std::panic::catch_unwind(|| get(metrics, "/metrics"));
                std::thread::sleep(BETWEEN_LOOKS);
            }
        });
        wait(&mut crawler, after);
        life.door.shut();
        wait(&mut crawler, GONE);
        let had = life.has();
        life.door.open();
        let is_back = life.saves(&mut crawler, had);
        is_over.store(true, Ordering::Relaxed);
        is_back
    });
    if let Some(time) = is_back {
        let _ = write!(told, "saves again after {} s", time.as_secs());
        return (told, true);
    }
    crawler.running.signal("QUIT");
    let said = crawler.running.ends_with(2);
    let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("stacks");
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join(format!("life-{}.txt", life.number)), said).unwrap();
    let _ = write!(told, "saves nothing for {} s", PATIENCE.as_secs());

    let had = life.has();
    let mut crawler = life.start();
    let again = life
        .saves(&mut crawler, had)
        .map_or("nothing".to_owned(), |time| {
            format!("again after {} s", time.as_secs())
        });
    let _ = write!(told, ". Started anew, it saves {again}");
    (told, false)
}

fn live(enclosed: &Enclosed, runtime: &Runtime, number: u16, world: &World) -> (String, bool) {
    let network = Network::start(world.clone(), in_the_namespace(6_881 + number));
    let network = runtime.block_on(network).expect("the network");
    let database = runtime.block_on(Database::copy(&format!("outage_{number}")));
    let door = runtime.block_on(async {
        let proxy = CommitProxy::before(database.server()).await;
        let door = Door::before(proxy.address).await;
        tokio::spawn(slow_saves(proxy));
        door
    });
    let life = Life {
        enclosed,
        runtime,
        number,
        network,
        database,
        door,
    };
    let after = FIRST + APART * u32::from(number);
    let mut outcome = lose_the_database(&life, after, number.is_multiple_of(2));
    assert_eq!(life.network.seen().strange, [""; 0]);
    runtime.block_on(life.database.drop());
    if let Some((pause, at)) = longest_pause(&life.network) {
        let _ = write!(
            outcome.0,
            ". Longest pause of a node: {} s, until second {}",
            pause.as_secs(),
            at.as_secs()
        );
    }
    println!("{}", outcome.0);
    outcome
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8. `rust.yml` makes one.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn go_saves_again_after_an_outage() {
    let (enclosed, runtime) = (Enclosed::check(), runtime());
    let mut world = Shape {
        seed: 20_261_230,
        nodes: 14,
        torrents: 200,
        appear_within: Duration::from_secs(700),
        interval: Duration::from_secs(60),
        ..Shape::default()
    }
    .world();
    for torrent in world.torrents.iter_mut().step_by(10) {
        torrent.appears_at = Duration::ZERO;
    }
    let lives: Vec<_> = std::thread::scope(|scope| {
        let (enclosed, runtime, world) = (&enclosed, &runtime, &world);
        let lives: Vec<_> = (0..LIVES)
            .map(|number| scope.spawn(move || live(enclosed, runtime, number, world)))
            .collect();
        (lives.into_iter())
            .map(|life| {
                life.join()
                    .unwrap_or_else(|panic| (what_it_said(panic), false))
            })
            .collect()
    });
    enclosed.nobody_had_a_way_out();
    let stuck: Vec<_> = lives.iter().filter(|(_, is_back)| !is_back).collect();
    let told: Vec<_> = stuck.iter().map(|(told, _)| told.as_str()).collect();
    assert!(stuck.is_empty(), "\n{}", told.join("\n"));
}
