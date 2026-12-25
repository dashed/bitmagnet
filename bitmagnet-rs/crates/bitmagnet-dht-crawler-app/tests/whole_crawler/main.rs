//! The whole crawler of each program, on a made-up DHT with real sockets.
//!
//! `network` plays a world of `bitmagnet-crawler-network`, `client` tries it out, and both crawlers
//! then find the same torrents in it. What they save is compared.

#![cfg(target_os = "linux")]

mod client;
mod crawlers;
mod database;
mod enclosed;
mod network;
mod peer;
mod small;
#[allow(dead_code)] // Other programs' tests ask over HTTP.
#[path = "../../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::net::Ipv4Addr;
use std::time::{Duration, Instant};

use bitmagnet_crawler_network::{
    Content, Fate, HashOf, Info, Node, PeerDoes, Range, Speaks, Value, Version, World,
};
use crawlers::Program;
use database::{Database, Rows};
use enclosed::Enclosed;
use network::{Asks, Event, Network, Places};
use tokio::runtime::Runtime;

/// The longest wait of a crawler for a full batch is 60 seconds. After that, nothing more comes.
const QUIET: Duration = Duration::from_secs(70);
/// It waits for three batches, one after the other: 20, 60 and 60 seconds.
const PATIENCE: Duration = Duration::from_secs(300);

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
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
            let nodes = bytes("nodes").chunks_exact(26);
            to_ask.extend(nodes.flat_map(|node| client::addresses(&node[20..])));
            for hash in bytes("samples").chunks_exact(20) {
                let hash: [u8; 20] = hash.try_into().unwrap();
                let about = [
                    ("info_hash", Value::bytes(hash)),
                    ("scrape", Value::Number(1)),
                ];
                let answer = client::ask(node, "get_peers", &about[..1]).await.unwrap();
                let answer = answer.get("r").unwrap();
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
        assert_eq!(asked.len(), network.played.world.nodes.len());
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
        };
        let network = Network::start(world, on_loopback(16_883)).await.unwrap();
        let samples = async || {
            let target = [("target", Value::bytes([5; 20]))];
            let answer = client::ask(network.first_node(), "sample_infohashes", &target).await;
            let answer = answer.unwrap().get("r").unwrap().get("samples").cloned();
            answer.unwrap().as_bytes().unwrap().len()
        };
        assert_eq!(samples().await, 0);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(samples().await, 20);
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

/// What to call each hash of a world, in the way that the database writes it.
fn names(world: &World) -> BTreeMap<String, String> {
    let hashes = (world.torrents.iter().enumerate()).flat_map(|(number, torrent)| {
        let hashes = torrent.info.hashes().into_iter();
        hashes.map(move |hash| (hex(&hash), name(number)))
    });
    hashes.collect()
}

fn name(torrent: usize) -> String {
    format!("torrent {torrent}")
}

fn hex(hash: &[u8]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// It needs a namespace without a way out, with addresses in 45.0.0.0/8. `rust.yml` makes one.
#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn both_crawlers_save_the_same_torrents() {
    let enclosed = Enclosed::check();
    let runtime = runtime();
    let (world, welcome) = small::world();
    for number in 0..world.torrents.len() {
        let is_welcome = welcome.contains(&number);
        assert!(
            !is_welcome || world.fate_of(number) == Fate::Found,
            "{number}"
        );
    }
    let names = names(&world);
    let welcome: BTreeSet<String> = welcome.into_iter().map(name).collect();

    let mut runs = Vec::new();
    for (program, network_port, port) in
        [(Program::Go, 6_881, 3_334), (Program::Rust, 6_882, 3_335)]
    {
        let purpose = format!("{program:?}").to_lowercase();
        let database = runtime.block_on(Database::copy(&purpose));
        let places = in_the_namespace(network_port);
        let network = runtime
            .block_on(Network::start(world.clone(), places))
            .unwrap();
        let crawler = program.start(&enclosed, &database, network.first_node(), port);
        runs.push((program, database, network, crawler));
    }

    let began = Instant::now();
    let (mut before, mut quiet_since) = (Vec::<Rows>::new(), Instant::now());
    loop {
        for (.., crawler) in &mut runs {
            let second = Instant::now() + Duration::from_secs(1);
            crawler.runs_until("a second is over", || Instant::now() >= second);
        }
        let now: Vec<Rows> = (runs.iter())
            .map(|(_, database, ..)| runtime.block_on(database.rows(&names)))
            .collect();
        if now != before {
            (before, quiet_since) = (now, Instant::now());
        }
        let is_done = |rows: &Rows| rows.counted().is_superset(&welcome);
        if before.iter().all(is_done) && quiet_since.elapsed() > QUIET {
            break;
        }
        if began.elapsed() > PATIENCE + QUIET {
            for ((program, ..), rows) in runs.iter().zip(&before) {
                let missing: Vec<_> = welcome.difference(&rows.counted()).cloned().collect();
                eprintln!("{program:?} has no counts for {missing:?}");
            }
            break;
        }
    }
    enclosed.nobody_tried_to_leave();

    for ((program, _, network, _), rows) in runs.iter().zip(&before) {
        let seen = network.seen();
        println!(
            "{program:?} saved {} torrents. The nodes were asked {} times, and peers {} times.",
            rows.torrents().len(),
            seen.count(|event| matches!(event, Event::Asked(..))),
            seen.count(|event| matches!(event, Event::Connects(..))),
        );
        assert_eq!(seen.strange, [""; 0], "{program:?}");
        assert_eq!(rows.torrents(), welcome, "{program:?}");
        assert_eq!(rows.counted(), welcome, "{program:?}");
        for (torrent, jobs) in &rows.jobs {
            assert_eq!(jobs.len(), 1, "{program:?}: the jobs of {torrent}");
        }
        assert!(
            rows.jobs.keys().eq(&welcome),
            "{program:?}: each has its job"
        );
        // Lies and dead ends are part of the world, so somebody must have run into them.
        let gave = seen.count(|event| matches!(event, Event::Gave(..)));
        let connected = seen.count(|event| matches!(event, Event::Connects(..)));
        assert!(gave >= welcome.len() && connected > gave, "{program:?}");
    }
    let [go, rust] = &before[..] else {
        unreachable!("two programs");
    };
    for (table, theirs) in &go.rows {
        let ours = &rust.rows[table];
        for (theirs, ours) in theirs.iter().zip(ours) {
            assert_eq!(ours, theirs, "{table}: Rust, and then Go");
        }
        assert_eq!(ours.len(), theirs.len(), "{table}");
    }
    assert_eq!(rust.jobs, go.jobs);

    for (_, database, _, crawler) in runs {
        crawler.terminate();
        crawler.ends_with(0);
        runtime.block_on(database.drop());
    }
}
