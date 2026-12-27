//! What a crawler does if its database no longer answers.
//!
//! If a database refuses a connection, the crawler gets an error at once. Silence is none: the
//! connection looks open, the question is sent, and nothing comes back. A limit that PostgreSQL keeps
//! doesn't help there, because PostgreSQL is the one that is silent.
//!
//! Each life falls silent once, at a moment that the test picks, and for longer than every limit of our
//! crawler. Then the database answers again, and the crawler must save torrents again by itself.

use std::fmt::{self, Display, Formatter};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bitmagnet_crawler_network::{Shape, World};
use tokio::runtime::Runtime;

use super::commit_proxy::{CommitProxy, Fate};
use super::crawlers::{Crawler, Program};
use super::database::{Database, Saved};
use super::door::Door;
use super::enclosed::{connected_to, Enclosed};
use super::network::{Event, Network};
use super::restarts::given;
use super::run::{complaints, is_a_save, names, SCALING_FACTOR};
use super::{alone, in_the_namespace, runtime, what_it_said};

const BETWEEN_LOOKS: Duration = Duration::from_millis(500);
/// Our crawler gives the statements of a batch 300 seconds, and the answer 30 more. Go gives each question 600
/// seconds.
const SILENCE: Duration = Duration::from_secs(450);
/// Go tells PostgreSQL to end a transaction in which it says nothing for 900 seconds. Until then nobody else can save
/// the torrents of the save that was interrupted.
const SAVES_WITHIN: Duration = Duration::from_secs(700);
/// The kernel repeats 15 times what nobody acknowledges, and gives up after about 15 minutes.
const GIVEN_UP: Duration = Duration::from_secs(1_300);
/// Let the crawler connect before looking for a quiet send queue.
const WARM_UP: Duration = Duration::from_secs(43);
/// A crawler asks each node again after a minute, and waits for three batches: 20, 60 and 60 seconds.
const PATIENCE: Duration = Duration::from_secs(420);

/// The node that asks the crawler all the time whether it is there, and how often.
const ASKER: usize = 1;
const ASKS_EVERY: Duration = Duration::from_secs(5);

const TRIAGE: &[&str] = &["LEFT JOIN torrents_torrent_sources"];
const BATCH: &[&str] = &["INSERT INTO torrents ("];
/// Both insert the torrents first. So by now PostgreSQL has some that nobody has committed.
const AMID_THE_BATCH: &[&str] = &[
    "INSERT INTO torrents (",
    "INSERT INTO torrents_torrent_sources",
];

/// Once it has the answer to its `COMMIT`, our program asks whether the connection is still good, and gives it
/// back to the others. That question is only the message with which the protocol ends one.
const GIVES_BACK: &[&str] = &["INSERT INTO torrents (", "COMMIT", "S\0\0\0\u{4}"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Silence {
    /// Somebody between the two keeps the connections open and passes nothing on, as a proxy does that
    /// hangs. The old connections never answer again. While the triage asks:
    Triage,
    /// While a batch is written. PostgreSQL hears nothing more of it, so it keeps the torrents that it has,
    /// and their locks.
    Batch,
    /// Once the `COMMIT` has been sent. The database commits.
    Commit,
    /// Once the answer to the `COMMIT` has come. This crawler has a single connection, and gives it back.
    /// Go doesn't ask anything then.
    GivesBack,
    /// All packets get lost while the crawler waits for an answer about its batch.
    CutInTheMiddle,
    /// All packets get lost after the client has sent everything it had queued.
    CutBefore,
}

impl Silence {
    const ALL: [Self; 6] = [
        Self::Triage,
        Self::Batch,
        Self::Commit,
        Self::GivesBack,
        Self::CutInTheMiddle,
        Self::CutBefore,
    ];

    /// The question at which it begins.
    const fn words(self) -> Option<&'static [&'static str]> {
        match self {
            Self::Triage => Some(TRIAGE),
            Self::Batch => Some(AMID_THE_BATCH),
            Self::GivesBack => Some(GIVES_BACK),
            Self::Commit | Self::CutInTheMiddle => Some(BATCH),
            Self::CutBefore => None,
        }
    }

    const fn is_a_cut(self) -> bool {
        matches!(self, Self::CutInTheMiddle | Self::CutBefore)
    }

    /// Check the interruption before a successful retry can hide what happened.
    fn check_interruption(
        self,
        interrupted: usize,
        saved: usize,
        noticed: Option<Duration>,
        closed: Option<u64>,
    ) -> Result<(), &'static str> {
        match self {
            Self::Batch | Self::CutInTheMiddle if interrupted == 0 => {
                Err("no torrent was waiting to be saved")
            }
            Self::Commit | Self::GivesBack if saved == 0 => Err("the first save never committed"),
            Self::GivesBack if noticed.is_none() => Err("the silent connection is still open"),
            Self::GivesBack if closed.unwrap_or(0) == 0 => {
                Err("the pool counted no silent connection")
            }
            _ => Ok(()),
        }
    }
}

#[test]
fn the_interruption_itself_needs_evidence() {
    let observed = Some(Duration::ZERO);
    let check = |when: Silence, pending, saved| when.check_interruption(pending, saved, None, None);
    for when in [Silence::Batch, Silence::CutInTheMiddle] {
        assert!(check(when, 0, 0).is_err());
        assert!(check(when, 1, 0).is_ok());
    }
    assert!(check(Silence::Commit, 0, 0).is_err());
    assert!(check(Silence::Commit, 0, 1).is_ok());

    let returned = |rows, noticed, closed| {
        Silence::GivesBack.check_interruption(0, rows, noticed, Some(closed))
    };
    assert!(returned(0, observed, 1).is_err());
    assert!(returned(1, None, 1).is_err());
    assert!(returned(1, observed, 0).is_err());
    assert!(returned(1, observed, 1).is_ok());
}

/// What became of one crawler.
struct Outcome {
    program: Program,
    silence: Silence,
    lasted: Duration,
    /// How many connections it had when the silence began.
    connections: usize,
    /// The most bytes on the connection on which it waited that nobody has acknowledged. Only if there are
    /// some does the kernel notice by itself that nobody is there.
    unacknowledged: u64,
    /// How often a node asked it during the silence whether it is there, and how often it answered.
    pings: (usize, usize),
    /// How long after the beginning of the silence it closed the connection on which it waited.
    noticed: Option<Duration>,
    /// How long after the end of the silence the database had more torrents.
    saved_again: Option<Duration>,
    /// How many torrents peers had given it that were not saved when the silence began, and how many of them
    /// were there at its first save after the silence, and in the end.
    interrupted: (usize, usize, usize),
    /// How many batches it calls neither saved nor lost, how many torrents it has saved by its own account,
    /// and how many the database had just before. Go isn't asked.
    counts: Option<(u64, u64, u64)>,
    /// What it complained of, if packets got lost and it saves again.
    complaints: String,
}

impl Display for Outcome {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let after = |time: Option<Duration>| {
            time.map_or("never".to_owned(), |time| format!("{} s", time.as_secs()))
        };
        write!(
            f,
            "{:?}, {:?}: silent for {} s. Closed the connection after: {}. Saved again after: {}. \
             Batches with an unknown end, torrents saved by its own account, and torrents that were \
             there: {:?}. It had {} connections, and at most {} bytes were not acknowledged. It answered \
             {} of {} pings. Of {} torrents that it had and that were not saved when the silence began, {} \
             were there after its first save, and {} in the end.{}",
            self.program,
            self.silence,
            self.lasted.as_secs(),
            after(self.noticed),
            after(self.saved_again),
            self.counts,
            self.connections,
            self.unacknowledged,
            self.pings.1,
            self.pings.0,
            self.interrupted.0,
            self.interrupted.1,
            self.interrupted.2,
            self.complaints,
        )
    }
}

impl Outcome {
    fn complaint(&self) -> Option<&'static str> {
        if self.saved_again.is_none() {
            return Some("it saves nothing after the database is back");
        }
        let (asked, answered) = self.pings;
        if asked == 0 || answered * 10 < asked * 9 {
            return Some("it doesn't answer other nodes while its database is silent");
        }
        // Go gives a batch up after three tries.
        if self.program == Program::Rust && self.interrupted.2 < self.interrupted.0 {
            return Some("the silence has cost it torrents");
        }
        // If it saves the batch again, and that works, it's saved. But what the database has must never
        // count as lost.
        let is_uncounted = |(unknown, says, had)| unknown == 0 && says < had;
        (self.silence == Silence::Commit && self.counts.is_some_and(is_uncounted))
            .then_some("a commit without a reply counts neither as saved nor as unknown")
    }
}

/// Lets every commit through. If the silence begins with a commit, the reply to the first save is the
/// first thing that doesn't arrive.
async fn commits(mut proxy: CommitProxy, door: Arc<Door>, mut falls_silent: bool) {
    loop {
        let held = proxy.held().await;
        if falls_silent && is_a_save(&held.statements) {
            falls_silent = false;
            door.fall_silent();
            // Until all connections know.
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        held.end(Fate::Acknowledged).await;
    }
}

/// `number` is its own.
fn outlast(
    enclosed: &Enclosed,
    runtime: &Runtime,
    number: u16,
    program: Program,
    world: &World,
    silence: Silence,
) -> Outcome {
    let network = Network::start(world.clone(), in_the_namespace(6_881 + number));
    let network = runtime.block_on(network).expect("the network");
    let database = runtime.block_on(Database::copy(&format!("silence_{number}")));
    let door = runtime.block_on(async {
        let proxy = CommitProxy::before(database.server()).await;
        let door = Arc::new(match silence.words() {
            Some(words) => Door::listening(proxy.address, words).await,
            None => Door::before(proxy.address).await,
        });
        tokio::spawn(commits(proxy, door.clone(), silence == Silence::Commit));
        door
    });
    let port = door.address.port();
    let address = database.address(door.address);
    let first_node = network.first_node();
    let mut crawler = program.start(
        enclosed,
        &address,
        first_node,
        3_334 + number,
        SCALING_FACTOR,
        (silence == Silence::GivesBack).then_some(1),
    );
    let (start, mut asked, mut next_ping) = (Instant::now(), Vec::new(), Instant::now());
    let mut look = |crawler: &mut Crawler| {
        let next = Instant::now() + BETWEEN_LOOKS;
        (crawler.running).runs_until("it is time to look", || Instant::now() >= next);
        if next_ping <= next && runtime.block_on(network.ping(ASKER)) {
            asked.push(network.age());
            next_ping = next + ASKS_EVERY;
        }
    };

    let mut cut = None;
    // The connection on which it waits. If nobody knows which one that is, any of those that it has.
    let waits_on = loop {
        look(&mut crawler);
        match (silence, door.heard()) {
            (Silence::Triage | Silence::Batch | Silence::GivesBack, Some(port)) => {
                door.fall_silent();
                break vec![port];
            }
            (Silence::Commit, Some(port)) => {
                door.go_on();
                if door.is_silent() {
                    break vec![port];
                }
            }
            // Once its question has been acknowledged. Otherwise its kernel would send it again, and
            // notice by itself that nobody is there.
            (Silence::CutInTheMiddle, Some(client))
                if connected_to(port).get(&client) == Some(&0) =>
            {
                cut = Some(enclosed.cut(port));
                door.go_on();
                break vec![client];
            }
            (Silence::CutBefore, _) if start.elapsed() >= WARM_UP => {
                let clients = connected_to(port);
                // Everything sent was acknowledged. A reply can still be on its way.
                if !clients.is_empty() && clients.values().all(|bytes| *bytes == 0) {
                    cut = Some(enclosed.cut(port));
                    break clients.into_keys().collect();
                }
            }
            _ => {}
        }
        assert!(
            start.elapsed() < PATIENCE,
            "{program:?} has not come to {silence:?}"
        );
    };

    let names = names(world);
    let there = || runtime.block_on(database.everything(&names));
    let before = there();
    let interrupted: Vec<_> = given(&network, world, Duration::ZERO, Duration::ZERO)
        .into_iter()
        .filter(|torrent| !before.contains_key(torrent))
        .collect();
    let kept = || {
        let now = there();
        (interrupted.iter())
            .filter(|torrent| now.contains_key(*torrent))
            .count()
    };
    let (began, silent_from) = (Instant::now(), network.age());
    let connections = connected_to(port).len();
    let (mut noticed, mut unacknowledged) = (None, 0);
    while began.elapsed() < SILENCE
        || (silence.is_a_cut() && noticed.is_none() && began.elapsed() < GIVEN_UP)
    {
        look(&mut crawler);
        let connected = connected_to(port);
        let waits: Vec<_> = (waits_on.iter())
            .filter_map(|port| connected.get(port))
            .collect();
        unacknowledged = waits
            .iter()
            .fold(unacknowledged, |most, bytes| most.max(**bytes));
        if noticed.is_none() && waits.len() < waits_on.len() {
            noticed = Some(began.elapsed());
        }
    }
    let silent_to = network.age();
    let had = runtime.block_on(database.torrents());
    let is_ours = program == Program::Rust;
    // Go asks its database for metrics. Ours keeps its own counts.
    let closed = is_ours.then(|| crawler.says_it_closed().expect("the metrics"));
    println!(
        "{program:?}, {silence:?}: before reopening, {had} torrents, \
         silent connections closed by the pool: {closed:?}."
    );
    let interruption = silence.check_interruption(interrupted.len(), had, noticed, closed);
    door.open();
    drop(cut);

    let (back, lasted) = (Instant::now(), began.elapsed());
    let (mut saved_again, mut kept_first) = (None, 0);
    while saved_again.is_none() && back.elapsed() < SAVES_WITHIN {
        look(&mut crawler);
        if runtime.block_on(database.torrents()) > had {
            saved_again = Some(back.elapsed());
            kept_first = kept();
        }
    }
    // What had not come into a batch yet comes with a later one.
    while is_ours && kept() < interrupted.len() && back.elapsed() < SAVES_WITHIN {
        look(&mut crawler);
    }
    let kept_last = kept();
    let had = runtime.block_on(database.torrents()) as u64;
    // A batch counts only after its commit.
    look(&mut crawler);
    // A batch whose commit went unanswered can still be retried until recovery.
    let counts = is_ours.then(|| {
        let says = crawler.says_it_saved().expect("the metrics");
        let has = runtime.block_on(database.torrents()) as u64;
        assert!(has >= says, "it says that it saved {says}, and has {has}");
        let unknown = crawler.says_it_does_not_know().expect("the metrics");
        (unknown, says, had)
    });
    let during = |at: &Duration| (silent_from..silent_to).contains(at);
    let is_answer = |(at, event): &&(Duration, Event)| {
        during(at) && matches!(event, Event::Answers(node) if *node == ASKER)
    };
    let pings = (
        asked.iter().filter(|at| during(at)).count(),
        network.seen().events.iter().filter(is_answer).count(),
    );
    let mut said = String::new();
    if silence.is_a_cut() && saved_again.is_some() {
        // Whether it can stop in time while it still dials is no question for this test.
        crawler.running.signal("KILL");
        said = complaints(&crawler.running.ends_with(None));
    } else {
        // It may still wait for an answer that never comes.
        drop(crawler);
    }
    let all = there();
    for (name, saved) in &all {
        let is_right = Saved::is_there(saved) && saved.jobs.len() == 1;
        assert!(is_right, "{program:?} has {name} like this: {saved:?}");
    }
    assert_eq!(network.seen().strange, [""; 0], "{program:?}");
    runtime.block_on(database.drop());
    let outcome = Outcome {
        program,
        silence,
        lasted,
        connections,
        unacknowledged,
        pings,
        noticed,
        saved_again,
        interrupted: (interrupted.len(), kept_first, kept_last),
        counts,
        complaints: said,
    };
    println!("{outcome}");
    if let Err(why) = interruption {
        panic!("{program:?}, {silence:?}: {why}");
    }
    outcome
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8, and `sudo` in it.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn both_crawlers_save_again_after_a_silence() {
    let _alone = alone();
    let (enclosed, runtime) = (Enclosed::check(), runtime());
    // Some torrents are there at the start, and the others come one after the other. So there is
    // something new whenever the silence ends.
    let mut world = Shape {
        seed: 20_261_229,
        nodes: 70,
        torrents: 240,
        appear_within: Duration::from_secs(2_400),
        interval: Duration::from_secs(60),
        ..Shape::default()
    }
    .world();
    for torrent in world.torrents.iter_mut().step_by(6) {
        torrent.appears_at = Duration::ZERO;
    }
    world.nodes[ASKER].asks_too = true;
    let all = Program::BOTH.map(|program| Silence::ALL.map(|silence| (program, silence)));
    let all =
        (all.as_flattened().iter()).filter(|life| **life != (Program::Go, Silence::GivesBack));
    let outcomes: Vec<_> = std::thread::scope(|scope| {
        let (enclosed, runtime, world) = (&enclosed, &runtime, &world);
        let lives: Vec<_> = (0..)
            .zip(all)
            .map(|(number, &(program, silence))| {
                scope.spawn(move || outlast(enclosed, runtime, number, program, world, silence))
            })
            .collect();
        // All of them come to their end, also if one fails.
        (lives.into_iter())
            .map(|life| life.join().map_err(what_it_said))
            .collect()
    });
    enclosed.nobody_had_a_way_out();
    let wrong: Vec<_> = (outcomes.iter())
        .filter_map(|outcome| match outcome {
            Ok(outcome) => Some(format!("{outcome}\n    {}", outcome.complaint()?)),
            Err(said) => Some(said.clone()),
        })
        .collect();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
