//! The crawler keeps the same limits as Go's, on generated replies and queries.
//!
//! Needs Go, so every test is ignored by default:
//!
//! ```sh
//! go test -c -o /tmp/limitsoracle ./internal/dhtcrawler
//! BITMAGNET_LIMITS_ORACLE=/tmp/limitsoracle \
//!   cargo test -p bitmagnet-live-parity --test crawler_limits -- --ignored
//! ```
//!
//! Go has a third limit, the time for one hash. That one runs on the real clock there, so here are
//! only tests of its own.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::{ready, Future};
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use bitmagnet_dht::{
    ByteString, CompactAddr, CryptoTransactionIdIssuer, DatagramSender, DeliveryOutcome,
    DhtAddressBusy, DhtClient, DhtOutboundRateLimiter, Id20, KrpcMessage, MessageReturn,
    TransactionRegistry,
};
use bitmagnet_live_parity::oracle::GoProcess;
use ephyra::prelude::*;
use ephyra::{gens, TestResult};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::runtime::{Builder, Runtime};
use tokio::time::{sleep_until, Instant};

/// Panics when Go can't answer: a comparison must never pass because Go was missing.
fn go<T: DeserializeOwned>(request: &impl Serialize) -> T {
    static ORACLE: OnceLock<Mutex<GoProcess>> = OnceLock::new();
    let oracle = ORACLE.get_or_init(|| {
        let serve = ("BITMAGNET_LIMITS_ORACLE_SERVE", "1");
        let package = "./internal/dhtcrawler";
        let test = "TestLimitsOracle";
        let oracle = GoProcess::start("BITMAGNET_LIMITS_ORACLE", package, test, serve);
        Mutex::new(oracle.expect("start Go"))
    });
    let request = serde_json::to_string(request).expect("a request");
    let mut oracle = oracle.lock().expect("Go failed earlier in this run");
    oracle.ask(&request).expect("an answer from Go")
}

fn paused() -> Runtime {
    Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("a runtime")
}

fn config(name: &str, tests: usize) -> Config {
    Config::default()
        .name(name)
        .seed(20_261_225)
        .tests(tests)
        .no_regressions()
}

/// The answer to every query names these peers.
struct Node {
    registry: TransactionRegistry<CryptoTransactionIdIssuer>,
    peers: Vec<SocketAddr>,
}

impl DatagramSender for Node {
    type Error = Infallible;

    fn send<'a>(
        &'a mut self,
        destination: SocketAddr,
        datagram: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<(), Infallible>> + Send + 'a>> {
        let query = KrpcMessage::decode_inbound(datagram).expect("a query");
        let peers = self.peers.iter().map(|peer| CompactAddr {
            ip: peer.ip(),
            port: peer.port(),
        });
        let answer = KrpcMessage {
            message_type: ByteString::new(b"r"),
            query: ByteString::default(),
            args: None,
            response: Some(MessageReturn {
                id: Id20::ZERO,
                nodes: None,
                nodes6: None,
                token: None,
                values: Some(peers.collect()),
                interval: None,
                num: None,
                samples: None,
                seeders_bloom: None,
                peers_bloom: None,
            }),
            ..query
        };
        let delivered = self.registry.deliver(destination, answer);
        assert_eq!(delivered, DeliveryOutcome::Delivered);
        Box::pin(ready(Ok(())))
    }
}

fn peers_of_a_reply(peers: Vec<SocketAddr>) -> Vec<SocketAddr> {
    let registry = TransactionRegistry::default();
    let client = DhtClient::new(Id20::ZERO, &registry, Duration::from_secs(4));
    let mut node = Node { registry, peers };
    let somewhere = (Ipv4Addr::new(192, 0, 2, 1), 6_881).into();
    let reply = paused().block_on(client.get_peers(&mut node, somewhere, Id20::ZERO));
    reply.expect("the node answers").values
}

/// How often the crawler takes each peer, if it takes none more often than the reply names it.
fn times_taken(named: &[SocketAddr], taken: &[SocketAddr]) -> Option<BTreeMap<SocketAddr, usize>> {
    let count = |peers: &[SocketAddr]| {
        let mut times = BTreeMap::new();
        for peer in peers {
            *times.entry(*peer).or_default() += 1;
        }
        times
    };
    let (named, taken) = (count(named), count(taken));
    let is_named = |(peer, times): (&SocketAddr, &usize)| named.get(peer) >= Some(times);
    taken.iter().all(is_named).then_some(taken)
}

#[test]
#[ignore = "needs BITMAGNET_LIMITS_ORACLE"]
fn both_take_the_same_number_of_peers_from_a_reply() {
    #[derive(Serialize)]
    struct Request {
        peers: Vec<SocketAddr>,
    }
    let around_the_limit = gens::int(195..=205usize);
    let peers = gens::frequency(vec![
        (1, BoxGen::new(gens::pick_from(vec![0, 1, 199, 200, 201]))),
        (2, BoxGen::new(around_the_limit)),
        (1, BoxGen::new(gens::int(0..=8_000usize))),
    ]);
    // Of 100 peers in the reply, this many are different ones.
    let different = gens::pick_from(vec![100, 100, 100, 50, 1]);
    let report = check(
        &config("peers_of_a_reply", 1_000),
        (peers, different),
        |(peers, different): (usize, usize)| {
            let different = (peers * different).div_ceil(100).max(1);
            let named: Vec<SocketAddr> = (0..peers)
                .map(|peer| {
                    let [.., high, low] = (peer % different).to_be_bytes();
                    (Ipv4Addr::new(10, 0, high, low), 1).into()
                })
                .collect();
            let request = Request { peers: named };
            let go: Vec<SocketAddr> = go(&request);
            let named = request.peers;
            let rust = peers_of_a_reply(named.clone());
            classify(peers > 200, "more than 200");
            classify(peers <= 200, "200 at most");
            classify(different < peers, "some twice");
            let (of_go, of_rust) = (times_taken(&named, &go), times_taken(&named, &rust));
            // Chance decides which ones, unless both take all of them.
            let same = go.len() == rust.len() && (peers > 200 || of_go == of_rust);
            TestResult::check(
                same && of_go.is_some() && of_rust.is_some(),
                format!("{peers} peers: Go takes {}, Rust {}", go.len(), rust.len()),
            )
        },
    );
    assert_agreed(&report, &["more than 200", "200 at most", "some twice"]);
}

/// The policy for queries to DHT nodes, in milliseconds. The recorded defaults of Go have the same
/// numbers, which `dht_rate_limit_parity.rs` compares.
const INTERVAL: u64 = 1_000;
const BURST: u64 = 4;
const LONGEST_WAIT: u64 = 20_000;

/// How long each waits for its turn to ask one address, in milliseconds, or that it is refused.
/// They ask at these times.
fn waits(asks_at: &[u64]) -> Vec<Option<u64>> {
    let address = (Ipv4Addr::new(192, 0, 2, 1), 6_881).into();
    paused().block_on(async {
        let limiter = DhtOutboundRateLimiter::new();
        let start = Instant::now();
        let mut asks = Vec::new();
        for at in asks_at {
            let at = start + Duration::from_millis(*at);
            let limiter = limiter.clone();
            asks.push(tokio::spawn(async move {
                sleep_until(at).await;
                match limiter.wait(address).await {
                    Ok(()) => Some(at.elapsed().as_millis().try_into().expect("no years")),
                    Err(DhtAddressBusy) => {
                        assert!(at.elapsed() < Duration::from_millis(2), "it had to wait");
                        None
                    }
                }
            }));
        }
        let mut waits = Vec::new();
        for ask in asks {
            waits.push(ask.await.expect("it ends"));
        }
        waits
    })
}

#[test]
#[ignore = "needs BITMAGNET_LIMITS_ORACLE"]
fn both_refuse_the_same_queries() {
    #[derive(Serialize)]
    struct Request {
        asks_at: Vec<u64>,
        interval: u64,
        burst: u64,
        longest_wait: u64,
    }
    // Most of them in the first seconds, so that the line gets long. After 20 seconds, the limiter
    // forgets an address, and that needs Go's real clock.
    let at = gens::frequency(vec![
        (
            3,
            BoxGen::new(gens::int(0..=3u64).map(|second| second * 1_000)),
        ),
        (3, BoxGen::new(gens::int(0..=2_000u64))),
        (1, BoxGen::new(gens::int(0..=19_999u64))),
    ]);
    let report = check(
        &config("turns_to_ask", 1_000),
        gens::vec(at).len(1..=60),
        |mut asks_at: Vec<u64>| {
            asks_at.sort_unstable();
            let request = Request {
                asks_at,
                interval: INTERVAL,
                burst: BURST,
                longest_wait: LONGEST_WAIT,
            };
            let go: Vec<Option<u64>> = go(&request);
            let mut go: Vec<_> = (go.into_iter())
                .map(|wait| wait.map(|nanos| nanos.div_ceil(1_000_000)))
                .zip(&request.asks_at)
                .collect();
            let mut rust: Vec<_> = (waits(&request.asks_at).into_iter())
                .zip(&request.asks_at)
                .collect();
            // Of those that ask at the same time, it doesn't matter who comes first.
            go.sort_unstable_by_key(|(wait, at)| (**at, wait.is_none(), *wait));
            rust.sort_unstable_by_key(|(wait, at)| (**at, wait.is_none(), *wait));
            let waits_nearly_too_long = |(wait, _): &(Option<u64>, _)| {
                wait.is_some_and(|wait| wait + INTERVAL > LONGEST_WAIT)
            };
            classify(go.iter().any(|(wait, _)| wait.is_none()), "refused");
            classify(go.iter().any(waits_nearly_too_long), "nearly refused");
            classify(go.iter().any(|(wait, _)| *wait == Some(0)), "at once");
            // Tokio's clock goes in steps of a millisecond.
            let same = go
                .iter()
                .zip(&rust)
                .all(|((go, _), (rust, _))| match (go, rust) {
                    (Some(go), Some(rust)) => go.abs_diff(*rust) <= 1,
                    (go, rust) => go == rust,
                });
            TestResult::check(same, format!("go:   {go:?}\nrust: {rust:?}"))
        },
    );
    assert_agreed(&report, &["refused", "nearly refused", "at once"]);
}

/// Agreement on inputs that never reach the limits shows nothing: each `label` must have come up in
/// at least one test in twenty.
fn assert_agreed(report: &ephyra::Report, labels: &[&str]) {
    println!("{report}");
    report.assert_passed();
    for label in labels {
        let seen = report.labels.get(*label).copied().unwrap_or_default();
        assert!(
            seen * 20 >= report.tests,
            "{label}: {seen} of {} tests",
            report.tests
        );
    }
}
