//! The whole crawler of each program, on a made-up DHT with real sockets.
//!
//! `network` plays a world of `bitmagnet-crawler-network`, `client` tries it out, and both crawlers
//! then find the same torrents in it. What they save is compared.

#![cfg(target_os = "linux")]

mod client;
#[path = "../../../bitmagnet-processor/tests/worker_pg/commit_proxy.rs"]
#[allow(dead_code)] // Its other users need more of it.
mod commit_proxy;
mod commits;
mod crawlers;
mod crowded;
mod database;
mod door;
mod enclosed;
mod generated;
mod lost_client;
mod network;
mod peer;
mod questions;
mod replies;
mod restarts;
mod run;
mod silence;
mod small;
#[allow(dead_code)] // Other programs' tests ask over HTTP.
#[path = "../../../bitmagnet-program/tests/support/mod.rs"]
mod support;
mod visits;

use std::any::Any;
use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::net::Ipv4Addr;
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bitmagnet_campaign::{Refusal, Seen};
use bitmagnet_crawler_network::{
    Content, HashOf, Info, Node, PeerDoes, Range, Speaks, Value, Version, World,
};
use crawlers::Program;
use network::{Asks, Event, Network, Places};
use run::{Case, Trouble, Wanted, SCALING_FACTOR};
use tokio::runtime::Runtime;

/// The words of a panic in another thread. Without them the test would only say that there was one.
fn what_it_said(panic: Box<dyn Any + Send>) -> String {
    match panic.downcast::<String>() {
        Ok(said) => *said,
        Err(panic) => (panic.downcast_ref::<&str>())
            .map_or("no words", |said| *said)
            .to_owned(),
    }
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// Whoever starts crawlers holds this. Side by side, the tests would take each other's addresses, and
/// one after the other because of `--test-threads=1`, they print in a way that `campaigns.py` can't read.
fn alone() -> MutexGuard<'static, ()> {
    static ALONE: Mutex<()> = Mutex::new(());
    // It guards nothing that a test that failed could have left broken.
    ALONE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a campaign says of its input. Ephyra runs an input that has failed again, to see whether it fails
/// in the same way. With whole crawlers that takes minutes, and they never do the same twice. So it hears
/// the first answer again.
#[derive(Default)]
struct Answer(OnceLock<[String; 2]>);

impl Answer {
    fn of(&self, judge: impl FnOnce() -> Result<Seen, Refusal>) -> Result<Seen, Refusal> {
        if let Some([reason, shown]) = self.0.get() {
            return Err(Refusal::new(reason, shown));
        }
        judge().inspect_err(|refusal| {
            let first = [refusal.reason(), refusal.shown()].map(str::to_owned);
            self.0.set(first).expect("the first answer");
        })
    }
}

/// Addresses for tests that don't leave this machine. No crawler would take them.
fn on_loopback(port: u16) -> Places {
    let range = |second| Range {
        first: Ipv4Addr::new(127, second, 0, 1),
        port,
    };
    Places {
        nodes: range(81),
        peers: range(82),
        nothing: range(83),
    }
}

/// Addresses as on the real network. They exist only in the namespace that `rust.yml` makes, and
/// there, what is sent to the last range is dropped.
fn in_the_namespace(port: u16) -> Places {
    let range = |second| Range {
        first: Ipv4Addr::new(45, second, 0, 1),
        port,
    };
    Places {
        nodes: range(1),
        peers: range(2),
        nothing: range(200),
    }
}

#[test]
fn a_node_tells_what_it_knows() {
    runtime().block_on(async {
        let (world, _) = small::world();
        let network = Network::start(world, on_loopback(16_881)).await.unwrap();
        let first = network.first_node();
        let target = || ("target", Value::bytes([5; 20]));

        let answer = client::ask(first, "find_node", &[target()]).await.unwrap();
        let nodes = answer.get("r").unwrap().get("nodes").unwrap();
        assert_eq!(nodes.as_bytes().unwrap().len(), 8 * 26);

        // By asking everybody it hears of, somebody finds all torrents and all their peers.
        let (mut asked, mut to_ask) = (BTreeSet::new(), vec![first]);
        let mut hashes = BTreeSet::new();
        while let Some(node) = to_ask.pop() {
            if !asked.insert(node) {
                continue;
            }
            let answer = client::ask(node, "sample_infohashes", &[target()])
                .await
                .unwrap();
            let answer = answer.get("r").unwrap();
            let bytes = |key| answer.get(key).unwrap().as_bytes().unwrap();
            let (nodes, _) = bytes("nodes").as_chunks::<26>();
            to_ask.extend(nodes.iter().flat_map(|node| client::addresses(&node[20..])));
            for &hash in bytes("samples").as_chunks::<20>().0 {
                let about = [
                    ("info_hash", Value::bytes(hash)),
                    ("scrape", Value::Number(1)),
                ];
                let answer = client::ask(node, "get_peers", &about[..1]).await.unwrap();
                let answer = answer.get("r").unwrap();
                if network::is_a_rumour(&hash) {
                    assert!(answer.get("values").is_none());
                    continue;
                }
                let Some(Value::List(peers)) = answer.get("values") else {
                    panic!("no peers");
                };
                let torrent = network.played.directory.find(&hash).unwrap().torrent;
                assert_eq!(
                    peers.len(),
                    network.played.world.torrents[torrent].peers.len()
                );
                let counts = client::ask(node, "get_peers", &about).await.unwrap();
                let filter = counts.get("r").unwrap().get("BFsd").unwrap();
                assert_eq!(filter.as_bytes().unwrap().len(), 256);
                hashes.insert(hash);
            }
        }
        let own_nodes = small::world().0.nodes.len();
        assert_eq!(asked.len(), own_nodes + network::COMPANY);
        // Only what the nodes of the world were asked is written down.
        let samples = |event: &Event| matches!(event, Event::Asked(Asks::Sample, ..));
        assert_eq!(network.seen().count(samples), own_nodes);
        let all = (network.played.world.torrents.iter()).flat_map(|torrent| torrent.info.hashes());
        assert_eq!(hashes, all.collect());

        assert_eq!(network.seen().strange, [""; 0]);
        // A question about a hash that nobody has is written down, and so is what is no message.
        let about = [("info_hash", Value::bytes([0; 20]))];
        assert_eq!(client::ask(first, "get_peers", &about).await, None);
        assert_eq!(network.seen().strange.len(), 1);
    });
}

#[test]
fn a_node_does_what_its_world_says() {
    runtime().block_on(async {
        let node = |number, speaks| Node {
            speaks,
            ..Node::good([number; 20], vec![HashOf::first(0)])
        };
        let mut nodes = vec![
            node(1, Speaks::InTime),
            node(2, Speaks::Never),
            node(3, Speaks::Late),
            node(4, Speaks::Fails),
            node(5, Speaks::Garbles),
            node(6, Speaks::InTime),
            node(7, Speaks::InTime),
        ];
        nodes[5].leaves_at = Some(Duration::ZERO);
        nodes[6].is_forgetful = true;
        nodes[6].is_plain = true;
        let mut torrent = small::torrent(Info::new("a name", Version::One, Content::Single(1)));
        torrent.appears_at = Duration::from_secs(1);
        let world = World {
            nodes,
            torrents: vec![torrent],
            ..World::default()
        };
        let hash = world.torrents[0].info.hashes()[0];
        let places = on_loopback(16_882);
        let network = Network::start(world, places).await.unwrap();
        let ping = async |node| client::ask(places.nodes.address(node), "ping", &[]).await;

        let answer = ping(0).await.unwrap();
        let id = answer.get("r").and_then(|r| r.get("id"));
        assert_eq!(id.and_then(Value::as_bytes), Some(&[1; 20][..]));
        for says_nothing in [1, 2, 4, 5] {
            assert_eq!(ping(says_nothing).await, None, "{says_nothing}");
        }
        let error = ping(3).await.unwrap();
        assert_eq!(error.get("y").and_then(Value::as_bytes), Some(&b"e"[..]));

        let about = [
            ("info_hash", Value::bytes(hash)),
            ("scrape", Value::Number(1)),
        ];
        let forgets = client::ask(places.nodes.address(6), "get_peers", &about)
            .await
            .unwrap();
        let forgets = forgets.get("r").unwrap();
        assert!(forgets.get("values").is_none() && forgets.get("BFsd").is_none());

        let seen = network.seen();
        assert_eq!(
            seen.count(|event| matches!(event, Event::Asked(Asks::Ping, ..))),
            6
        );
        assert_eq!(seen.asked_about(0, Asks::Scrape), 1);
        assert_eq!(seen.strange, [""; 0]);
    });
}

#[test]
fn a_torrent_appears_at_its_time() {
    runtime().block_on(async {
        let mut torrent = small::torrent(Info::new("a name", Version::One, Content::Single(1)));
        torrent.appears_at = Duration::from_millis(1_500);
        let world = World {
            nodes: vec![Node::good([1; 20], vec![HashOf::first(0)])],
            torrents: vec![torrent],
            ..World::default()
        };
        let network = Network::start(world, on_loopback(16_883)).await.unwrap();
        let samples = async || {
            let target = [("target", Value::bytes([5; 20]))];
            let answer = client::ask(network.first_node(), "sample_infohashes", &target).await;
            let answer = answer.unwrap().get("r").unwrap().get("samples").cloned();
            let samples = answer
                .unwrap()
                .as_bytes()
                .unwrap()
                .as_chunks::<20>()
                .0
                .to_vec();
            let (rumours, there): (Vec<_>, Vec<_>) =
                samples.into_iter().partition(network::is_a_rumour);
            assert_eq!(rumours.len(), 1);
            (rumours[0], there.len())
        };
        let (first, there) = samples().await;
        assert_eq!(there, 0);
        tokio::time::sleep(Duration::from_secs(2)).await;
        let (second, there) = samples().await;
        assert_eq!(there, 1);
        // Each answer has something new.
        assert_ne!(first, second);
    });
}

/// A crawler takes 20 new hashes from one answer, and asks a node for its neighbours in between.
#[test]
fn a_node_with_many_torrents_names_all_of_them_in_a_few_answers() {
    runtime().block_on(async {
        let many = 50;
        let torrent = |n| Info::new(&format!("torrent {n}"), Version::One, Content::Single(1));
        let world = World {
            nodes: vec![Node::good([1; 20], (0..many).map(HashOf::first).collect())],
            torrents: (0..many).map(|n| small::torrent(torrent(n))).collect(),
            ..World::default()
        };
        let network = Network::start(world, on_loopback(16_885)).await.unwrap();
        let target = [("target", Value::bytes([5; 20]))];
        let mut named = BTreeSet::new();
        for number in 1..=3 {
            let answer = client::ask(network.first_node(), "sample_infohashes", &target).await;
            let answer = answer.unwrap().get("r").unwrap().get("samples").cloned();
            let samples = answer
                .unwrap()
                .as_bytes()
                .unwrap()
                .as_chunks::<20>()
                .0
                .to_vec();
            assert_eq!(samples.len(), 20);
            named.extend(samples);
            let rumours = named.iter().filter(|hash| network::is_a_rumour(hash));
            assert_eq!(rumours.count(), number, "each answer has something new");
            for _ in 0..number {
                (client::ask(network.first_node(), "find_node", &target).await).unwrap();
            }
        }
        assert_eq!(named.len(), many + 3);
    });
}

#[test]
fn a_peer_does_what_its_world_says() {
    runtime().block_on(async {
        let mut info = Info::new("a long one", Version::One, Content::Single(1));
        info.pieces = 2_000;
        let (hash, right) = (info.hashes()[0], info.encode());
        let mut torrent = small::torrent(info);
        let expected = [
            (PeerDoes::Gives, None),
            (PeerDoes::Lies, None),
            (PeerDoes::Refuses, Some(ErrorKind::ConnectionRefused)),
            (PeerDoes::Closes, Some(ErrorKind::UnexpectedEof)),
            (PeerDoes::Silent, Some(ErrorKind::TimedOut)),
            (PeerDoes::Breaks, Some(ErrorKind::UnexpectedEof)),
            (PeerDoes::HasAnother, Some(ErrorKind::InvalidData)),
            (PeerDoes::Rejects, Some(ErrorKind::PermissionDenied)),
        ];
        torrent.peers = expected.iter().map(|(does, _)| *does).collect();
        let world = World {
            nodes: Vec::new(),
            torrents: vec![torrent],
            ..World::default()
        };
        let places = on_loopback(16_884);
        let network = Network::start(world, places).await.unwrap();
        for (number, (does, error)) in expected.into_iter().enumerate() {
            let given = client::metadata(places.peers.address(number), &hash).await;
            match (given, error) {
                (Ok(given), None) => {
                    assert_eq!(given.len(), right.len());
                    assert_eq!(given == right, does == PeerDoes::Gives, "{does:?}");
                }
                // A connection that ends with something unread ends hard.
                (Err(is), Some(ErrorKind::UnexpectedEof))
                    if is.kind() == ErrorKind::ConnectionReset => {}
                (Err(is), Some(error)) => assert_eq!(is.kind(), error, "{does:?}"),
                (given, _) => panic!("{does:?}: {given:?}"),
            }
        }
        // The peer notices the end of the connection a moment later.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let seen = network.seen();
        assert_eq!(seen.count(|event| *event == Event::Gave(0, 0)), 1);
        assert_eq!(seen.count(|event| matches!(event, Event::Gave(..))), 1);
        assert_eq!(seen.count(|event| matches!(event, Event::Connects(..))), 7);
        assert_eq!(seen.strange, [""; 0]);
    });
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8. `rust.yml` makes one.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn both_crawlers_save_the_same_torrents() {
    let _alone = alone();
    let (world, welcome) = small::world();
    // What is expected of a world is worked out from it. Here it's written by hand as well.
    for number in 0..world.torrents.len() {
        let is_welcome = welcome.contains(&number);
        assert_eq!(
            run::wanted(&world, number) == Wanted::Saved,
            is_welcome,
            "{number}"
        );
    }
    let small = Case {
        world,
        trouble: Trouble::None,
        scaling_factor: SCALING_FACTOR,
        read_after_exit: true,
    };
    let cases = [small, crowded::case()];
    let outcomes = run::crawl(&cases);
    for (case, outcomes) in cases.iter().zip(&outcomes) {
        run::compare(case, outcomes).unwrap();
    }
    for (program, outcome) in Program::BOTH.iter().zip(&outcomes[1]) {
        let met = outcome.seen.count(crowded::is_silent);
        println!("{program:?} connected to {met} silent peers.");
        assert!(met > crowded::PLACES, "{program:?}");
    }
    assert!(
        !welcome.is_empty(),
        "the small world must require real saves"
    );
    for (program, outcome) in Program::BOTH.iter().zip(&outcomes[0]) {
        assert_eq!(outcome.saved.len(), welcome.len(), "{program:?}");
        // The last batch may settle during shutdown. Scrape counts can change.
        let at_exit = outcome
            .at_exit
            .as_ref()
            .expect("the small world after exit");
        assert_eq!(at_exit.len(), welcome.len(), "{program:?} after exit");
        for &number in &welcome {
            let name = run::name(number);
            let saved = at_exit
                .get(&name)
                .map(|row| (row.is_there(), row.jobs.len()));
            assert_eq!(
                saved,
                Some((true, 1)),
                "{program:?} row and jobs for {name} after exit"
            );
        }
        println!(
            "{program:?} saved {} torrents and their jobs in the small world.",
            outcome.saved.len()
        );
        let gave = outcome.seen.count(|event| matches!(event, Event::Gave(..)));
        let connected = outcome
            .seen
            .count(|event| matches!(event, Event::Connects(..)));
        println!("{program:?} connected to {connected} peers, and {gave} gave it metadata.");
        // Lies and dead ends are part of the world, so somebody must have run into them.
        assert!(connected > gave && gave >= welcome.len(), "{program:?}");
    }
}
