//! Crawlers that are stopped and killed on the way, and then started again.
//!
//! A crawler says in its metrics how many torrents it has saved. Whatever happens to it afterwards,
//! they must be in the database, each with its job. So what it says is read all the time, and after
//! each reading the rows, in a session that nobody has used before. A save takes seconds here, so
//! that a crawler that speaks too early is caught. In the end every commit of all lives together has to
//! be a step of the model of what a crawler saves.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_commit_trace::reader::Verdict;
use bitmagnet_crawler_network::{Shape, World};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;

use super::commit_proxy::{CommitProxy, Fate, Held};
use super::commits::{self, WHOLE_CRAWLER};
use super::crawlers::{Crawler, Program};
use super::database::{Database, Everything, Saved};
use super::door::Door;
use super::enclosed::Enclosed;
use super::network::{Event, Network};
use super::run::{is_a_save, is_welcome, missing, name, names, story, SCALING_FACTOR};
use super::{alone, in_the_namespace, runtime, what_it_said, Answer};

const BETWEEN_LOOKS: Duration = Duration::from_millis(500);
const A_SAVE_TAKES: Duration = Duration::from_secs(2);
/// A crawler waits for at most a minute until it saves what it was given. If the database refuses the
/// connection, Go gives that up within seconds.
const SHORT: Duration = Duration::from_secs(75);
/// Long enough for several tries of ours.
const LONG: Duration = Duration::from_secs(190);
/// How long ours has to say in the long outage that it can't save. It tries for 30 seconds each time, and
/// waits for one second and then for two in between. So by then it has failed three times. A crawler that
/// gives up does so by then, as Go does.
const CANNOT_SAVE: Duration = Duration::from_secs(70);
/// Something may be on its way for so long.
const JUST_NOW: Duration = Duration::from_secs(1);
/// A crawler waits for three batches, one after the other: 20, 60 and 60 seconds. The longest wait is
/// that for a database that comes back late.
const PATIENCE: Duration = Duration::from_secs(420);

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
    /// `after` this time the database goes away, until it has something `overdue`: a torrent that the
    /// crawler was given so long ago. In the [`LONG`] one, ours has also said for [`CANNOT_SAVE`] that it
    /// can't save. Once the database is back, the crawler has to save something, and is killed then.
    LosesDatabase {
        after: Duration,
        overdue: Duration,
    },
}

/// What a crawler has done if a life has come to this end. If it hasn't, the life has failed.
fn done(program: Program, end: Option<End>) -> String {
    let outage = |overdue| match overdue {
        LONG => "a long outage",
        _ => "a short outage",
    };
    let what = match (end, program) {
        (Some(End::Stops(_)), Program::Go) => "stopped with torrents that were not saved".into(),
        (Some(End::Stops(_)), Program::Rust) => "saved what it had before it stopped".into(),
        (Some(End::Killed(_)), _) => "was killed with torrents that were not saved".into(),
        (Some(End::KilledBeforeCommit), _) => "was killed before a commit".into(),
        (Some(End::KilledAfterCommit), _) => "was killed before it heard of its commit".into(),
        (Some(End::LosesDatabase { overdue, .. }), Program::Go) => {
            format!(
                "saved again after {} that had cost it torrents",
                outage(overdue)
            )
        }
        (Some(End::LosesDatabase { overdue, .. }), Program::Rust) => {
            format!("lost nothing in {}", outage(overdue))
        }
        (None, _) => "saved the rest in its last life".into(),
    };
    format!("{program:?} {what}")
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

/// The torrents that a crawler must save, of those that somebody has given it since then, but at least so
/// long ago.
pub(super) fn given(
    network: &Network,
    world: &World,
    since: Duration,
    ago: Duration,
) -> Vec<String> {
    let seen = network.seen();
    let before = network.age().saturating_sub(ago);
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
        if is_a_save(&held.statements) {
            if let Some(first) = first.take() {
                let _ = first.send(held);
                continue;
            }
            tokio::time::sleep(A_SAVE_TAKES).await;
        }
        held.end(Fate::Acknowledged).await;
    }
}

/// Lets one program live as often as it takes, always with the same database, and says what it has done.
/// `number` is its own.
fn live(
    enclosed: &Enclosed,
    runtime: &Runtime,
    number: u16,
    program: Program,
    world: &World,
    ends: &[End],
) -> Vec<String> {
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
    let mut observer = runtime.block_on(books.database.observe(&commits::TABLES));
    let mut has_done = Vec::new();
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
        // What the crawler has to save once the database is back, and how many torrents there were.
        let mut owes = None;
        let (began, born) = (Instant::now(), network.age());
        let mut crawler = program.start(
            enclosed,
            &address,
            network.first_node(),
            3_334 + number,
            SCALING_FACTOR,
            None,
        );
        loop {
            let next = Instant::now() + BETWEEN_LOOKS;
            (crawler.running).runs_until("it is time to look", || Instant::now() >= next);
            let all = books.look(Some(&crawler));
            let is_missing = |torrent: &String| !all.get(torrent).is_some_and(Saved::is_there);
            let lacks = |ago| given(&network, world, born, ago).iter().any(is_missing);
            match end {
                Some(End::Stops(after)) if began.elapsed() >= after => {
                    assert!(lacks(JUST_NOW), "{program:?} stops with nothing to lose");
                    let given = given(&network, world, born, JUST_NOW);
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
                    assert!(
                        lacks(JUST_NOW),
                        "{program:?} is killed with nothing to lose"
                    );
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
                Some(End::LosesDatabase { after, overdue }) if began.elapsed() >= after => {
                    let has_failed = || {
                        program == Program::Go
                            || overdue == SHORT
                            || crawler.cannot_save_for() >= CANNOT_SAVE
                    };
                    match &owes {
                        None if lacks(overdue) && has_failed() => {
                            // Ours keeps all of them. Go has given up those that it has had for so long.
                            let ago = match program {
                                Program::Go => overdue,
                                Program::Rust => JUST_NOW,
                            };
                            let given = given(&network, world, born, ago);
                            door.open();
                            println!(
                                "{program:?} has its database back after {} seconds.",
                                began.elapsed().as_secs()
                            );
                            owes = Some((given, all.len()));
                        }
                        None => door.shut(),
                        Some((given, had)) if all.len() > *had => {
                            let lost = given.iter().filter(|torrent| is_missing(torrent)).count();
                            if program == Program::Rust {
                                // It may take several saves until it has saved all of them.
                                if lost > 0 && began.elapsed() < PATIENCE {
                                    continue;
                                }
                                assert_eq!(lost, 0, "an outage has cost {program:?} torrents");
                            } else {
                                // Or this life doesn't show that Go saves again after a loss.
                                assert_ne!(lost, 0, "the outage has cost {program:?} nothing");
                            }
                            println!(
                                "{program:?} had {} torrents, and the outage has cost it {lost}.",
                                given.len()
                            );
                            drop(crawler);
                            break;
                        }
                        Some(_) => {}
                    }
                }
                None if missing(world, &all).is_empty() => {
                    crawler.running.terminate();
                    crawler.running.ends_with(0);
                    break;
                }
                _ => {}
            }
            if began.elapsed() >= PATIENCE {
                let (missing, seen) = (missing(world, &all), network.seen());
                let stories: String = (missing.iter().take(5))
                    .map(|(number, what)| format!("\n{what}{}", story(&seen, world, *number)))
                    .collect();
                panic!(
                    "{program:?} has not come to {end:?} in the life that began after {} s. \
                     It has not saved {} torrents:{stories}",
                    born.as_secs(),
                    missing.len()
                );
            }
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
        has_done.push(done(program, end));
    }
    assert_eq!(network.seen().strange, [""; 0], "{program:?}");
    assert_ne!(
        books.earlier, 0,
        "{program:?} never said that it saved anything"
    );
    let history = (runtime.block_on(observer.history())).expect("all commits, and nothing else");
    let verdict = WHOLE_CRAWLER.read(&commits::recording(&history));
    assert!(
        matches!(verdict, Verdict::Conforms(_)),
        "the model does not allow what {program:?} committed: {verdict}"
    );
    println!(
        "The model allows the {} commits of {program:?}.",
        history.commits.len()
    );
    runtime.block_on(books.database.drop());
    has_done
}

/// What the crawlers have done in all these lives, or what is wrong with what is left of them.
fn judge(shape: &Shape, lives: &[Vec<End>]) -> Result<Seen, Refusal> {
    println!("{lives:?} in {shape:?}");
    let (enclosed, runtime, mut world) = (Enclosed::check(), runtime(), shape.world());
    // The first life has to find some before it ends.
    for torrent in world.torrents.iter_mut().step_by(3) {
        torrent.appears_at = Duration::ZERO;
    }
    let lives: Vec<_> = std::thread::scope(|scope| {
        let (enclosed, runtime, world) = (&enclosed, &runtime, &world);
        let all = (lives.iter()).flat_map(|ends| Program::BOTH.map(|program| (program, ends)));
        let lives: Vec<_> = (0..)
            .zip(all)
            .map(|(number, (program, ends))| {
                scope.spawn(move || live(enclosed, runtime, number, program, world, ends))
            })
            .collect();
        // All of them come to their end, also if one fails.
        (lives.into_iter())
            .map(|life| life.join().map_err(what_it_said))
            .collect()
    });
    enclosed.nobody_had_a_way_out();
    let (mut seen, mut wrong) = (Seen::nothing(), Vec::new());
    for life in lives {
        match life {
            Ok(has_done) => (has_done.into_iter()).for_each(|what| seen.mark(true, what)),
            Err(words) => wrong.push(Refusal::from_message(words)),
        }
    }
    Refusal::of(wrong).map(|()| seen)
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8. `rust.yml` makes one.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn what_a_crawler_says_it_saved_outlives_it() {
    let _alone = alone();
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
            // With only a few, both crawlers may take minutes until they ask a node for hashes again.
            nodes: 70,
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
        ];
        let mut ends = Vec::new();
        while !left.is_empty() {
            ends.push(left.remove(g.draw(&gens::int(0..=left.len() - 1))));
        }
        let outages = [SHORT, LONG].map(|overdue| vec![End::LosesDatabase { after, overdue }]);
        (shape, [vec![ends], outages.to_vec()].concat())
    };
    let answer = Answer::default();
    let judge = |(shape, lives): (Shape, Vec<Vec<End>>)| answer.of(|| judge(&shape, &lives));
    let report = bitmagnet_campaign::run(&config, lives, judge);
    let after = Duration::ZERO;
    let all_ends = [
        Some(End::Stops(after)),
        Some(End::Killed(after)),
        Some(End::KilledBeforeCommit),
        Some(End::KilledAfterCommit),
        Some(End::LosesDatabase {
            after,
            overdue: SHORT,
        }),
        Some(End::LosesDatabase {
            after,
            overdue: LONG,
        }),
        None,
    ];
    let all = Program::BOTH.map(|program| all_ends.map(|end| (done(program, end), 1)));
    assert_seen(&report, all.into_iter().flatten());
}
