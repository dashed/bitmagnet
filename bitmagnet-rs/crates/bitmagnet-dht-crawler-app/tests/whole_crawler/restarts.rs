//! Crawlers that are stopped and killed on the way, and then started again.
//!
//! A crawler says in its metrics how many torrents it has saved. Whatever happens to it afterwards,
//! they must be in the database, each with its job. So what it says is read all the time, and after
//! each reading the rows, in a session that nobody has used before. A save takes seconds here, so
//! that a crawler that speaks too early is caught.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use bitmagnet_crawler_network::{Shape, World};
use ephyra::prelude::*;
use ephyra::{gens, Source, TestResult};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;

use super::commit_proxy::{CommitProxy, Fate, Held};
use super::crawlers::{Crawler, Program};
use super::database::{Database, Everything, Saved};
use super::door::Door;
use super::enclosed::Enclosed;
use super::network::{Event, Network};
use super::run::{is_welcome, missing, name, names};
use super::{in_the_namespace, runtime};

const BETWEEN_LOOKS: Duration = Duration::from_millis(500);
const A_SAVE_TAKES: Duration = Duration::from_secs(2);
/// For how long the database goes away. Both crawlers try a save three times within a few seconds, so
/// what they want to save in this time is lost to them.
const AWAY: Duration = Duration::from_secs(25);
/// A crawler waits for three batches, one after the other: 20, 60 and 60 seconds.
const PATIENCE: Duration = Duration::from_secs(300);

/// How a life of a crawler ends. The last one ends when all is saved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// It is asked to stop after this time.
    Stops(Duration),
    Killed(Duration),
    /// It is killed during its first save, and the server never gets the commit.
    KilledBeforeCommit,
    /// The server commits, and nobody is left who could hear that.
    KilledAfterCommit,
    /// After this time the database goes away for a while. The crawler has to save something again once
    /// it is back, and is killed then.
    LosesDatabase(Duration),
}

/// What a crawler has said, beside what the database has.
struct Books<'a> {
    program: Program,
    runtime: &'a Runtime,
    database: Database,
    names: BTreeMap<String, String>,
    /// How many it said that it saved in its earlier lives, and in this one.
    earlier: u64,
    now: u64,
}

impl Books<'_> {
    /// First what it says, then what is there.
    fn look(&mut self, crawler: Option<&Crawler>) -> Everything {
        if let Some(says) = crawler.and_then(Crawler::says_it_saved) {
            assert!(
                says >= self.now,
                "{:?} takes back what it said",
                self.program
            );
            self.now = says;
        }
        let all = (self.runtime).block_on(self.database.everything(&self.names));
        for (name, saved) in &all {
            assert!(
                saved.is_there() && saved.jobs.len() == 1,
                "{:?} has {name} like this: {saved:?}",
                self.program
            );
        }
        let says = self.earlier + self.now;
        assert!(
            all.len() as u64 >= says,
            "{:?} says that it saved {says}, and the database has {}",
            self.program,
            all.len()
        );
        all
    }
}

/// The torrents that a crawler must save, of those that somebody has given it since then, but more than
/// a second ago.
fn given(network: &Network, world: &World, since: Duration) -> Vec<String> {
    let seen = network.seen();
    let before = network.age().saturating_sub(Duration::from_secs(1));
    let mut given: Vec<_> = (seen.events.iter())
        .filter(|(at, _)| (since..before).contains(at))
        .filter_map(|(_, event)| match event {
            Event::Gave(torrent, _) if is_welcome(&world.torrents[*torrent].info) => {
                Some(name(*torrent))
            }
            _ => None,
        })
        .collect();
    given.sort();
    given.dedup();
    given
}

/// Makes each save last, and hands over the first one if somebody wants it.
async fn slow_saves(mut proxy: CommitProxy, mut first: Option<oneshot::Sender<Held>>) {
    loop {
        let held = proxy.held().await;
        if held.statements.iter().any(|sql| sql.contains("queue_jobs")) {
            if let Some(first) = first.take() {
                let _ = first.send(held);
                continue;
            }
            tokio::time::sleep(A_SAVE_TAKES).await;
        }
        held.end(Fate::Acknowledged).await;
    }
}

/// Lets one program live as often as it takes, always with the same database.
fn live(enclosed: &Enclosed, runtime: &Runtime, program: Program, world: &World, ends: &[End]) {
    let number = Program::BOTH.iter().position(|is| *is == program);
    let number = u16::try_from(number.expect("one of both")).expect("a few");
    let network = Network::start(world.clone(), in_the_namespace(6_881 + number));
    let network = runtime.block_on(network).expect("the network");
    let mut books = Books {
        program,
        runtime,
        database: runtime.block_on(Database::copy(&format!("life_{number}"))),
        names: names(world),
        earlier: 0,
        now: 0,
    };
    for end in ends.iter().copied().map(Some).chain([None]) {
        let (sender, mut first_save) = oneshot::channel();
        let wants_it = matches!(end, Some(End::KilledBeforeCommit | End::KilledAfterCommit));
        let door = runtime.block_on(async {
            let proxy = CommitProxy::before(books.database.server()).await;
            let door = Door::before(proxy.address).await;
            tokio::spawn(slow_saves(proxy, wants_it.then_some(sender)));
            door
        });
        let address = books.database.address(door.address);
        // How many torrents there were when the database came back.
        let mut had = None;
        let (began, born) = (Instant::now(), network.age());
        let mut crawler = program.start(enclosed, &address, network.first_node(), 3_334 + number);
        loop {
            let next = Instant::now() + BETWEEN_LOOKS;
            (crawler.running).runs_until("it is time to look", || Instant::now() >= next);
            let all = books.look(Some(&crawler));
            let is_missing = |torrent: &String| !all.get(torrent).is_some_and(Saved::is_there);
            let at_stake = given(&network, world, born)
                .iter()
                .filter(|torrent| is_missing(torrent))
                .count();
            match end {
                Some(End::Stops(after)) if began.elapsed() >= after => {
                    assert_ne!(at_stake, 0, "{program:?} stops with nothing to lose");
                    let given = given(&network, world, born);
                    crawler.running.terminate();
                    crawler.running.ends_with(0);
                    // Go gives up what it has. Ours saves all that it was given.
                    if program == Program::Rust {
                        let all = books.look(None);
                        for torrent in given {
                            assert!(all.contains_key(&torrent), "a stop has lost {torrent}");
                        }
                    }
                    break;
                }
                Some(End::Killed(after)) if began.elapsed() >= after => {
                    assert_ne!(at_stake, 0, "{program:?} is killed with nothing to lose");
                    drop(crawler);
                    break;
                }
                Some(End::KilledBeforeCommit | End::KilledAfterCommit) => {
                    if let Ok(held) = first_save.try_recv() {
                        // It has the time to say that it saved them, and must not.
                        for _ in 0..4 {
                            std::thread::sleep(BETWEEN_LOOKS);
                            books.look(Some(&crawler));
                        }
                        drop(crawler);
                        let is_after = end == Some(End::KilledAfterCommit);
                        let fate = if is_after {
                            Fate::ReplyLost
                        } else {
                            Fate::RolledBack
                        };
                        runtime.block_on(held.end(fate));
                        let grew = books.look(None).len() > all.len();
                        assert_eq!(grew, is_after, "{program:?}: the commit ended otherwise");
                        break;
                    }
                }
                Some(End::LosesDatabase(after)) if began.elapsed() >= after + AWAY => match had {
                    None => {
                        door.open();
                        had = Some(all.len());
                    }
                    Some(had) if all.len() > had => {
                        drop(crawler);
                        break;
                    }
                    Some(_) => {}
                },
                Some(End::LosesDatabase(after)) if began.elapsed() >= after => door.shut(),
                None if missing(world, &all).is_empty() => {
                    crawler.running.terminate();
                    crawler.running.ends_with(0);
                    break;
                }
                _ => {}
            }
            assert!(
                began.elapsed() < PATIENCE,
                "{program:?} has not come to {end:?}, and has not saved {:?}",
                missing(world, &all)
            );
        }
        let all = books.look(None);
        println!(
            "{program:?} said that it saved {} and has {}. It ended after {} seconds: {end:?}",
            books.now,
            all.len(),
            began.elapsed().as_secs(),
        );
        books.earlier += books.now;
        books.now = 0;
    }
    assert_eq!(network.seen().strange, [""; 0], "{program:?}");
    assert_ne!(
        books.earlier, 0,
        "{program:?} never said that it saved anything"
    );
    runtime.block_on(books.database.drop());
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8. `rust.yml` makes one.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn what_a_crawler_says_it_saved_outlives_it() {
    let config = Config::default()
        .name("crawler_lives")
        .seed(20_261_226)
        .tests(1)
        .no_shrink()
        .timeout(Duration::from_secs(1_800))
        .no_regressions();
    let lives = |g: &mut Source| {
        let shape = Shape {
            seed: g.draw(&gens::int(0..=u64::MAX)),
            nodes: 14,
            torrents: 60,
            hybrids: 200,
            asking_nodes: 300,
            // As long as the lives take together, so that there is something new in each.
            appear_within: Duration::from_secs(300),
            interval: Duration::from_secs(60),
            ..Shape::default()
        };
        // By then a crawler has found some torrents, and waits for more before it saves them. Go does
        // that every 60 seconds.
        let after = Duration::from_secs(g.draw(&gens::int(43..=54)));
        let mut left = vec![
            End::Stops(after),
            End::Killed(after),
            End::KilledBeforeCommit,
            End::KilledAfterCommit,
            End::LosesDatabase(after),
        ];
        let mut ends = Vec::new();
        while !left.is_empty() {
            ends.push(left.remove(g.draw(&gens::int(0..=left.len() - 1))));
        }
        (shape, ends)
    };
    let report = check(&config, lives, |(shape, ends): (Shape, Vec<End>)| {
        println!("{ends:?} in {shape:?}");
        let (enclosed, runtime, mut world) = (Enclosed::check(), runtime(), shape.world());
        // A node that names nothing new is left alone for five minutes, so there is something from the
        // start.
        for torrent in world.torrents.iter_mut().step_by(3) {
            torrent.appears_at = Duration::ZERO;
        }
        std::thread::scope(|scope| {
            for program in Program::BOTH {
                let (enclosed, runtime, world, ends) = (&enclosed, &runtime, &world, &ends);
                scope.spawn(move || live(enclosed, runtime, program, world, ends));
            }
        });
        enclosed.nobody_had_a_way_out();
        TestResult::Pass
    });
    println!("{report}");
    report.assert_passed();
}
