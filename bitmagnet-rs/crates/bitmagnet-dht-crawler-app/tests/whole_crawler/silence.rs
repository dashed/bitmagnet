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
use super::crawlers::Program;
use super::database::{Database, Saved};
use super::door::Door;
use super::enclosed::{connected_to, Enclosed};
use super::network::Network;
use super::run::{is_a_save, names, SCALING_FACTOR};
use super::{in_the_namespace, runtime};

const BETWEEN_LOOKS: Duration = Duration::from_millis(500);
/// Our crawler gives the statements of a batch 300 seconds, and the answer 30 more.
const SILENCE: Duration = Duration::from_secs(450);
/// The kernel repeats 15 times what nobody acknowledges, and gives up after about 15 minutes.
const GIVEN_UP: Duration = Duration::from_secs(1_300);
/// After this time a crawler is connected to the database and waits for its next batch.
const IDLE: Duration = Duration::from_secs(43);
/// A crawler asks each node again after a minute, and waits for three batches: 20, 60 and 60 seconds.
const PATIENCE: Duration = Duration::from_secs(420);

const TRIAGE: &str = "LEFT JOIN torrents_torrent_sources";
const BATCH: &str = "INSERT INTO torrents (";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Silence {
    /// Somebody between the two keeps the connections open and passes nothing on, as a proxy does that
    /// hangs. The old connections never answer again. While the triage asks:
    Triage,
    /// While a batch is written.
    Batch,
    /// Once the `COMMIT` has been sent. The database commits.
    Commit,
    /// All packets get lost while the crawler waits for an answer about its batch.
    CutInTheMiddle,
    /// All packets get lost while no question is open. So the next one never arrives.
    CutBefore,
}

impl Silence {
    const ALL: [Self; 5] = [
        Self::Triage,
        Self::Batch,
        Self::Commit,
        Self::CutInTheMiddle,
        Self::CutBefore,
    ];

    /// The question at which it begins.
    const fn words(self) -> Option<&'static str> {
        match self {
            Self::Triage => Some(TRIAGE),
            Self::Batch | Self::Commit | Self::CutInTheMiddle => Some(BATCH),
            Self::CutBefore => None,
        }
    }

    const fn is_a_cut(self) -> bool {
        matches!(self, Self::CutInTheMiddle | Self::CutBefore)
    }
}

/// What became of one crawler.
struct Outcome {
    program: Program,
    silence: Silence,
    lasted: Duration,
    /// How long after the beginning of the silence it closed the connection on which it waited.
    noticed: Option<Duration>,
    /// How long after the end of the silence the database had more torrents.
    saved_again: Option<Duration>,
    /// How many batches it calls neither saved nor lost. Go doesn't say.
    unknown: Option<u64>,
}

impl Display for Outcome {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let after = |time: Option<Duration>| {
            time.map_or("never".to_owned(), |time| format!("{} s", time.as_secs()))
        };
        write!(
            f,
            "{:?}, {:?}: silent for {} s. Closed the connection after: {}. Saved again after: {}. \
             Batches with an unknown end: {:?}",
            self.program,
            self.silence,
            self.lasted.as_secs(),
            after(self.noticed),
            after(self.saved_again),
            self.unknown,
        )
    }
}

impl Outcome {
    fn complaint(&self) -> Option<&'static str> {
        if self.saved_again.is_none() {
            return Some("it saves nothing after the database is back");
        }
        let is_unknown = self.unknown.is_none_or(|unknown| unknown > 0);
        (self.silence == Silence::Commit && !is_unknown)
            .then_some("a commit without a reply is not counted as unknown")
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
    );
    let mut look = || {
        let next = Instant::now() + BETWEEN_LOOKS;
        (crawler.running).runs_until("it is time to look", || Instant::now() >= next);
    };

    let start = Instant::now();
    let mut cut = None;
    // The connection on which it waits. If nobody knows which one that is, any of those that it has.
    let waits_on = loop {
        look();
        match (silence, door.heard()) {
            (Silence::Triage | Silence::Batch, Some(port)) => {
                door.fall_silent();
                break [port].into();
            }
            (Silence::Commit, Some(port)) => {
                door.go_on();
                if door.is_silent() {
                    break [port].into();
                }
            }
            (Silence::CutInTheMiddle, Some(client)) => {
                cut = Some(enclosed.cut(port));
                door.go_on();
                break [client].into();
            }
            (Silence::CutBefore, _) if start.elapsed() >= IDLE => {
                let clients = connected_to(port);
                assert!(!clients.is_empty(), "{program:?} has no connection");
                cut = Some(enclosed.cut(port));
                break clients;
            }
            _ => {}
        }
        assert!(
            start.elapsed() < PATIENCE,
            "{program:?} has not come to {silence:?}"
        );
    };

    let began = Instant::now();
    let mut noticed = None;
    while began.elapsed() < SILENCE
        || (silence.is_a_cut() && noticed.is_none() && began.elapsed() < GIVEN_UP)
    {
        look();
        if noticed.is_none() && !waits_on.is_subset(&connected_to(port)) {
            noticed = Some(began.elapsed());
        }
    }
    let had = runtime.block_on(database.torrents());
    door.open();
    drop(cut);

    let (back, lasted) = (Instant::now(), began.elapsed());
    let mut saved_again = None;
    while saved_again.is_none() && back.elapsed() < PATIENCE {
        look();
        if runtime.block_on(database.torrents()) > had {
            saved_again = Some(back.elapsed());
        }
    }
    // Go would ask the database for its metrics, and that may still wait for an answer.
    let is_ours = program == Program::Rust;
    let unknown = is_ours.then(|| crawler.says_it_does_not_know().expect("the metrics"));
    if is_ours {
        let says = crawler.says_it_saved().expect("the metrics");
        let has = runtime.block_on(database.torrents()) as u64;
        assert!(has >= says, "it says that it saved {says}, and has {has}");
    }
    drop(crawler);
    let all = runtime.block_on(database.everything(&names(world)));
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
        noticed,
        saved_again,
        unknown,
    };
    println!("{outcome}");
    outcome
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8, and `sudo` in it.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn both_crawlers_save_again_after_a_silence() {
    let (enclosed, runtime) = (Enclosed::check(), runtime());
    // Some torrents are there at the start, and the others come one after the other. So there is
    // something new whenever the silence ends.
    let mut world = Shape {
        seed: 20_261_229,
        nodes: 14,
        torrents: 180,
        appear_within: Duration::from_secs(1_800),
        interval: Duration::from_secs(60),
        ..Shape::default()
    }
    .world();
    for torrent in world.torrents.iter_mut().step_by(6) {
        torrent.appears_at = Duration::ZERO;
    }
    let all = Program::BOTH.map(|program| Silence::ALL.map(|silence| (program, silence)));
    let outcomes: Vec<_> = std::thread::scope(|scope| {
        let (enclosed, runtime, world) = (&enclosed, &runtime, &world);
        let lives: Vec<_> = (0..)
            .zip(all.as_flattened())
            .map(|(number, &(program, silence))| {
                scope.spawn(move || outlast(enclosed, runtime, number, program, world, silence))
            })
            .collect();
        // All of them come to their end, also if one fails.
        lives.into_iter().map(|life| life.join()).collect()
    });
    enclosed.nobody_had_a_way_out();
    let wrong: Vec<_> = (outcomes.iter())
        .map(|outcome| outcome.as_ref().expect("a life without a panic"))
        .filter_map(|outcome| Some(format!("{outcome}\n    {}", outcome.complaint()?)))
        .collect();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
