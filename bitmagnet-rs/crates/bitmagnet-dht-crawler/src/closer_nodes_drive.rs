//! One real lookup of the get-peers stage, whose nodes answer when a step says so.
//!
//! [`drive`] takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/dht_closer_nodes.spock`. `drive-closer-nodes-rust.sh` starts it. The
//! other tests here say what the model leaves out: how long a node has, what the routing table
//! learns, how `Lookups` hears of the end, and where the nodes go that were named.
//!
//! The clock is tokio's, paused, and only a step moves it.

use std::collections::BTreeSet;
use std::io::{BufRead as _, Write as _};
use std::sync::Mutex;
use std::time::Duration;

use bitmagnet_dht::{
    dht_discovery_channel, dht_get_peers_channel, DhtAddressBusy, DhtDiscoveryReceiver,
    DhtTriedInfoHashes, DhtWhichHashesRest, NodeId,
};
use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::sleep;

use super::*;
use crate::node_query::CLOSER_NODE_TIMEOUT;
use crate::search::SearchEnd;
use crate::{dht_request_meta_info_channel, DhtRequestMetaInfoReceiver};

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_CLOSER_NODES";
/// FIRST in the model `driven`.
const FIRST: u8 = 3;
const NODES: [(&str, &str); 3] = [
    ("a", "192.0.2.1:1"),
    ("b", "192.0.2.2:1"),
    ("c", "192.0.2.3:1"),
];
const NEVER: Duration = Duration::from_secs(3_600);

fn addr(name: &str) -> SocketAddr {
    let (_, addr) = NODES.iter().find(|(its, _)| *its == name).expect(name);
    addr.parse().unwrap()
}

fn name(addr: SocketAddr) -> &'static str {
    let node = NODES.iter().find(|(_, its)| *its == addr.to_string());
    node.expect("one of the nodes").0
}

fn hash_zero() -> InfoHash {
    InfoHash::from([0; 20])
}

/// The ID of a node that is so far from the hash, which is 20 zeros.
fn at(distance: u8) -> NodeId {
    let mut bytes = [0; 20];
    bytes[19] = distance;
    NodeId::from(bytes)
}

/// The peers that a node has, so that one can see whose they are.
fn peers_of(node: SocketAddr) -> Vec<SocketAddr> {
    vec![SocketAddr::new(node.ip(), 7_000)]
}

/// What becomes of a question.
struct Reply {
    /// How long it waits for its turn at the address.
    turn: Duration,
    is_busy: bool,
    /// How long the node takes then.
    takes: Duration,
    answer: Option<GetPeersResult>,
}

impl Default for Reply {
    fn default() -> Self {
        Self {
            turn: Duration::ZERO,
            is_busy: false,
            takes: Duration::ZERO,
            answer: None,
        }
    }
}

impl Reply {
    fn names(distance: u8, named: &[(u8, &str)]) -> Self {
        let nodes = named.iter().map(|&(distance, name)| RoutingNode {
            id: at(distance),
            addr: addr(name),
        });
        Self {
            answer: Some(GetPeersResult {
                id: at(distance),
                values: vec![],
                nodes: nodes.collect(),
            }),
            ..Self::default()
        }
    }

    fn has_peers(node: SocketAddr) -> Self {
        let mut reply = Self::names(1, &[]);
        reply.answer.as_mut().unwrap().values = peers_of(node);
        reply
    }

    async fn come(self) -> Result<BoxFuture<Option<GetPeersResult>>, DhtAddressBusy> {
        if !self.turn.is_zero() {
            sleep(self.turn).await;
        }
        if self.is_busy {
            return Err(DhtAddressBusy);
        }
        Ok(Box::pin(async move {
            if !self.takes.is_zero() {
                sleep(self.takes).await;
            }
            self.answer
        }))
    }
}

struct Asked {
    addr: SocketAddr,
    reply: Option<oneshot::Sender<Reply>>,
}

struct Lookup {
    runtime: Runtime,
    /// All questions so far. The lookup waits for the last one, if nobody has replied to that yet.
    asked: Arc<Mutex<Vec<Asked>>>,
    stats: DhtGetPeersWorkerStatsHandle,
    table: KTable,
    requests: DhtRequestMetaInfoReceiver,
    way_back: DhtDiscoveryReceiver,
    search: SearchEnd,
    time_is_up: Option<oneshot::Sender<()>>,
    worker: JoinHandle<DhtGetPeersWorkerExit>,
    found: Option<DhtMetaInfoRequest>,
}

impl Lookup {
    fn begin(more: usize, first: &str) -> Self {
        Self::begin_with_lookups(more, first, Lookups::ignored())
    }

    fn begin_with_lookups(more: usize, first: &str, lookups: Lookups) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let (input, receiver) = dht_get_peers_channel();
        let (meta_info, requests) = dht_request_meta_info_channel();
        let (discovery, way_back) = dht_discovery_channel(NonZeroUsize::new(100).unwrap());
        let (search, search_end) = Search::new();
        let table = KTable::new(at(250));
        let stats = DhtGetPeersWorkerStatsHandle::default();
        let one = NonZeroUsize::MIN;
        let mut core = DhtGetPeersWorkerCore::new(
            receiver,
            table.clone(),
            meta_info,
            discovery,
            one,
            stats.clone(),
        )
        .asking_more(DhtGetPeersMoreNodes::new(more))
        .searching(search);

        let asked = Arc::new(Mutex::new(Vec::new()));
        let questions = Arc::clone(&asked);
        let question: Question<GetPeersResult> = Box::new(move |addr, _| {
            let (reply, comes) = oneshot::channel::<Reply>();
            let reply = Some(reply);
            questions.lock().unwrap().push(Asked { addr, reply });
            Box::pin(async move { comes.await.expect("a step replies").come().await })
        });
        let first = addr(first);
        let (time_is_up, is_up) = oneshot::channel();
        let worker = runtime.spawn(async move {
            input
                .send(DhtInfoHashTriageRequest {
                    info_hash: hash_zero(),
                    source_node_addr: first,
                })
                .await
                .unwrap();
            let is_up = stage::test_stage_stop(async { is_up.await.unwrap_or_default() });
            core.run(is_up, lookups, question, Probes::default(), None)
                .await
        });
        let mut lookup = Self {
            runtime,
            asked,
            stats,
            table,
            requests,
            way_back,
            search: search_end,
            time_is_up: Some(time_is_up),
            worker,
            found: None,
        };
        lookup.settle();
        lookup
    }

    /// Until the lookup waits for somebody.
    fn settle(&mut self) {
        self.runtime.block_on(async {
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
        });
        if let Ok(request) = self.requests.try_recv() {
            let last = self.asked.lock().unwrap().last().unwrap().addr;
            assert_eq!(request.info_hash, hash_zero());
            assert_eq!(request.peers, peers_of(last), "the peers of who has them");
            assert!(self.found.replace(request).is_none(), "found twice");
        }
    }

    fn pass(&mut self, time: Duration) {
        self.runtime.block_on(tokio::time::advance(time));
        self.settle();
    }

    /// Whom the lookup waits for.
    fn open(&self) -> Option<SocketAddr> {
        let asked = self.asked.lock().unwrap();
        let last = asked.last().expect("the first is asked");
        let is_open = last.reply.as_ref().is_some_and(|reply| !reply.is_closed());
        is_open.then_some(last.addr)
    }

    fn reply(&mut self, reply: Reply) {
        assert!(self.open().is_some(), "nobody is asked");
        let sender = self.asked.lock().unwrap().last_mut().unwrap().reply.take();
        assert!(sender.unwrap().send(reply).is_ok(), "it listens");
        self.settle();
    }

    fn asked(&self) -> Vec<&'static str> {
        let asked = self.asked.lock().unwrap();
        asked.iter().map(|asked| name(asked.addr)).collect()
    }

    /// The names in the order in which their nodes went back to the maintenance.
    fn went_back(&mut self) -> Vec<&'static str> {
        std::iter::from_fn(|| self.way_back.try_recv().ok())
            .map(|node| name(node.addr))
            .collect()
    }

    /// The model's status.
    fn status(&self) -> Value {
        if let Some(open) = self.open() {
            return json!({ "Asks": { "address": name(open) } });
        }
        let stats = self.stats.snapshot();
        if stats.queries_stopped + stats.closer_queries_stopped > 0 {
            assert!(self.found.is_none(), "found after a stop");
            json!("Stopped")
        } else if let Some(found) = &self.found {
            json!({ "Found": { "at": name(found.source_node_addr) } })
        } else if stats.queries_not_sent > 0 {
            json!("NotAsked")
        } else {
            assert_eq!(stats.tasks_completed, 1, "it neither goes on nor ends");
            json!("Nobody")
        }
    }
}

/// A lookup as `spock test` drives it.
struct Drive {
    lookup: Lookup,
    names: Value,
    /// How often a closer node was no help.
    helpless: usize,
    mistake: Option<String>,
}

impl Drive {
    fn begin(setup: &str, run: usize) -> Self {
        let (more, mistake) = setup.split_once(' ').unwrap_or((setup, ""));
        let more = more.strip_prefix("more=").expect("more=N");
        assert!(
            ["", "distances-from-the-first", "never-asks"].contains(&mistake),
            "{mistake} is no mistake"
        );
        let (first, _) = NODES[run % NODES.len()];
        Self {
            lookup: Lookup::begin(more.parse().expect("a number"), first),
            names: json!([]),
            helpless: 0,
            mistake: (!mistake.is_empty()).then(|| mistake.to_owned()),
        }
    }

    fn makes(&self, mistake: &str) -> bool {
        self.mistake.as_deref() == Some(mistake)
    }

    /// Takes a step. `false` if there is no question that it could be about.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        let Some(open) = self.lookup.open() else {
            return false;
        };
        let is_first = self.lookup.asked().len() == 1;
        if self.makes("never-asks")
            || action.starts_with("first_") && !is_first
            || action == "next_is_no_help" && is_first
        {
            return false;
        }
        match action {
            "first_is_not_asked" => self.lookup.reply(Reply {
                is_busy: true,
                ..Reply::default()
            }),
            "first_is_silent" => self.lookup.reply(Reply::default()),
            "first_names_nodes" => {
                self.names = args[0].clone();
                let named: Vec<(u8, String)> = serde_json::from_value(args[0].clone()).unwrap();
                let is_wrong = self.makes("distances-from-the-first");
                let named: Vec<_> = named
                    .iter()
                    .map(|(distance, name)| {
                        let distance = if is_wrong {
                            distance ^ FIRST
                        } else {
                            *distance
                        };
                        (distance, name.as_str())
                    })
                    .collect();
                self.lookup.reply(Reply::names(FIRST, &named));
            }
            "next_is_no_help" => {
                self.helpless += 1;
                match self.helpless % 4 {
                    0 => self.lookup.reply(Reply {
                        is_busy: true,
                        ..Reply::default()
                    }),
                    1 => self
                        .lookup
                        .reply(Reply::names(2, &[(1, "a"), (1, "b"), (1, "c")])),
                    // It is silent, or its turn doesn't come.
                    silent => {
                        let (turn, takes) = if silent == 2 {
                            (Duration::ZERO, NEVER)
                        } else {
                            (NEVER, Duration::ZERO)
                        };
                        self.lookup.reply(Reply {
                            turn,
                            takes,
                            ..Reply::default()
                        });
                        self.lookup.pass(CLOSER_NODE_TIMEOUT + TICK);
                    }
                }
            }
            "has_peers" => self.lookup.reply(Reply::has_peers(open)),
            "stop" => {
                self.lookup.search.end();
                self.lookup.settle();
            }
            other => panic!("{other} is no action"),
        }
        true
    }

    fn state(&self) -> Value {
        let asked = self.lookup.asked();
        json!({
            "status": self.lookup.status(),
            "asked": asked.iter().collect::<BTreeSet<_>>(),
            "questions": asked.len(),
            "names": self.names,
        })
    }
}

/// Tokio's timers may be so much late.
const TICK: Duration = Duration::from_millis(1);

/// Answers `spock test`. Without it there is nothing to do here.
#[test]
fn drive() {
    let Some(replies) = std::env::var_os(REPLIES) else {
        println!("{REPLIES} is not set, run by spock test");
        return;
    };
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let setup = std::env::var(SETUP).expect("the model's constants");
    let mut runs = 0;
    let mut drive = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                let drive = drive.insert(Drive::begin(&setup, runs));
                runs += 1;
                json!({ "state": drive.state() })
            }
            "step" => {
                let drive = drive.as_mut().expect("a reset");
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = drive.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": drive.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}

#[test]
fn it_goes_on_with_the_closest_until_one_has_peers() {
    let mut lookup = Lookup::begin(7, "a");
    assert_eq!(lookup.asked(), ["a"]);
    lookup.reply(Reply::names(FIRST, &[(2, "b"), (1, "c"), (4, "a")]));
    assert_eq!(lookup.asked(), ["a", "c"]);
    lookup.reply(Reply::names(1, &[(0, "a")]));
    assert_eq!(lookup.asked(), ["a", "c", "b"]);
    lookup.reply(Reply::has_peers(addr("b")));
    assert_eq!(lookup.status(), json!({ "Found": { "at": "b" } }));

    assert_eq!(lookup.went_back(), ["b", "c", "a", "a"], "of all answers");
    assert_eq!(
        lookup.stats.snapshot(),
        DhtGetPeersWorkerStats {
            dequeued: 1,
            queries_started: 1,
            queries_succeeded: 1,
            closer_queries_started: 2,
            closer_queries_succeeded: 2,
            tasks_completed: 1,
            put_node_commands: 3,
            recursive_nodes: 4,
            recursive_nodes_queued: 4,
            responses_without_peers: 2,
            responses_with_peers: 1,
            peer_values: 1,
            put_hash_commands: 1,
            meta_info_queued: 1,
            ..Default::default()
        }
    );
}

#[test]
fn without_the_setting_it_ends_with_the_first() {
    let mut lookup = Lookup::begin(0, "a");
    lookup.reply(Reply::names(FIRST, &[(1, "b"), (2, "c")]));
    assert_eq!(lookup.asked(), ["a"]);
    assert_eq!(lookup.status(), json!("Nobody"));
    assert_eq!(lookup.went_back(), ["b", "c"]);
}

#[test]
fn it_asks_as_many_as_it_may() {
    let mut lookup = Lookup::begin(1, "a");
    lookup.reply(Reply::names(FIRST, &[(1, "b"), (2, "c")]));
    lookup.reply(Reply::names(1, &[]));
    assert_eq!(lookup.asked(), ["a", "b"]);
    assert_eq!(lookup.status(), json!("Nobody"));
}

/// The first is waited for as long as the client allows, and each other one for a second.
#[test]
fn a_closer_node_has_a_second_with_its_turn() {
    let long = Duration::from_millis(600);
    let short = Duration::from_millis(399);
    for (turn, takes, is_heard) in [(long, short, true), (long, long, false)] {
        let mut lookup = Lookup::begin(7, "a");
        lookup.reply(Reply {
            turn: long,
            takes: long,
            ..Reply::names(FIRST, &[(1, "b"), (2, "c")])
        });
        lookup.pass(long + TICK);
        lookup.pass(long + TICK);
        assert_eq!(lookup.open(), Some(addr("b")), "the first has its time");

        lookup.reply(Reply {
            turn,
            takes,
            ..Reply::has_peers(addr("b"))
        });
        lookup.pass(turn);
        lookup.pass(Duration::from_millis(399));
        assert_eq!(lookup.found.is_some(), is_heard);
        assert_eq!(lookup.open(), None, "it waits for b, or it has ended");
        lookup.pass(TICK * 2);
        let next = (!is_heard).then(|| addr("c"));
        assert_eq!(lookup.open(), next, "after a second it goes on");
        let stats = lookup.stats.snapshot();
        assert_eq!(stats.closer_queries_failed, u64::from(!is_heard));
        assert_eq!(stats.closer_queries_not_sent, 0);
    }
}

#[test]
fn a_question_whose_turn_does_not_come_was_not_sent() {
    let mut lookup = Lookup::begin(7, "a");
    lookup.reply(Reply::names(FIRST, &[(1, "b"), (2, "c")]));
    lookup.reply(Reply {
        turn: NEVER,
        ..Reply::has_peers(addr("b"))
    });
    lookup.pass(CLOSER_NODE_TIMEOUT + TICK);
    lookup.reply(Reply {
        is_busy: true,
        ..Reply::default()
    });
    assert_eq!(lookup.asked(), ["a", "b", "c"]);
    assert_eq!(lookup.status(), json!("Nobody"));
    let stats = lookup.stats.snapshot();
    assert_eq!(stats.closer_queries_not_sent, 2);
    assert_eq!(stats.closer_queries_failed, 0);
}

/// To be silent for a second says little about a node. That the first is silent says more.
#[test]
fn a_silent_closer_node_stays_in_the_table() {
    let mut lookup = Lookup::begin(7, "a");
    for (distance, name) in [(1, "b"), (2, "c")] {
        let node = RoutingNode {
            id: at(distance),
            addr: addr(name),
        };
        let _ = lookup.table.put_node(node);
    }
    lookup.reply(Reply::names(FIRST, &[(1, "b"), (2, "c")]));
    lookup.reply(Reply {
        takes: NEVER,
        ..Reply::default()
    });
    lookup.pass(CLOSER_NODE_TIMEOUT + TICK);
    lookup.reply(Reply::default());
    assert_eq!(lookup.status(), json!("Nobody"));
    let stats = lookup.stats.snapshot();
    assert_eq!(stats.closer_queries_failed, 2);
    assert_eq!(stats.drop_addr_commands, 0);
    for distance in [1, 2] {
        assert!(lookup.table.node_handle(at(distance)).is_some());
    }
}

/// The nodes that it knows already are counted, however it ends.
#[test]
fn a_stop_ends_it_at_a_closer_node() {
    let mut lookup = Lookup::begin(7, "a");
    lookup.reply(Reply::names(FIRST, &[(1, "b"), (2, "c")]));
    lookup.search.end();
    lookup.settle();
    assert_eq!(lookup.asked(), ["a", "b"]);
    assert_eq!(lookup.status(), json!("Stopped"));
    assert_eq!(lookup.went_back(), ["b", "c"]);
    let stats = lookup.stats.snapshot();
    assert_eq!(stats.closer_queries_stopped, 1);
    assert_eq!(stats.recursive_nodes_queued, 2);
    assert!(!lookup.worker.is_finished(), "the stage goes on");
}

#[test]
fn a_lookup_that_is_dropped_at_a_closer_node_counts_its_nodes() {
    let mut lookup = Lookup::begin(7, "a");
    lookup.reply(Reply::names(FIRST, &[(1, "b"), (2, "c")]));
    let time_is_up = lookup.time_is_up.take().unwrap();
    time_is_up.send(()).unwrap();
    lookup.settle();
    assert_eq!(
        lookup.runtime.block_on(&mut lookup.worker).unwrap(),
        DhtGetPeersWorkerExit::Shutdown {
            queued_dropped: 0,
            tasks_cancelled: 1,
            recursive_nodes_dropped: 2,
            meta_info_requests_dropped: 0,
        }
    );
    let stats = lookup.stats.snapshot();
    assert_eq!(stats.recursive_nodes, 2);
    assert_eq!(stats.shutdown_recursive_nodes_dropped, 2);
    assert!(lookup.went_back().is_empty());
}

#[test]
fn lookups_hears_of_closer_node_outcomes() {
    let recorded = |tried: &DhtTriedInfoHashes| -> Vec<([&'static str; 3], u64)> {
        tried
            .counts()
            .lookups
            .into_iter()
            .filter(|(_, count)| *count > 0)
            .collect()
    };

    // When a closer node finds peers, the lookup hands on and is not failed.
    let tried = DhtTriedInfoHashes::new(Some(DhtWhichHashesRest::Count));
    assert!(tried.goes_on(hash_zero(), addr("a").ip()));
    let mut lookup = Lookup::begin_with_lookups(7, "a", Lookups::heard_by(tried.clone()));
    lookup.reply(Reply::names(FIRST, &[(1, "b")]));
    lookup.reply(Reply::has_peers(addr("b")));
    assert_eq!(lookup.status(), json!({ "Found": { "at": "b" } }));
    assert_eq!(recorded(&tried), []);

    // When every closer node is no help, the lookup fails and the hash rests.
    let tried = DhtTriedInfoHashes::new(Some(DhtWhichHashesRest::Count));
    assert!(tried.goes_on(hash_zero(), addr("a").ip()));
    let mut lookup = Lookup::begin_with_lookups(7, "a", Lookups::heard_by(tried.clone()));
    lookup.reply(Reply::names(FIRST, &[(1, "b")]));
    lookup.reply(Reply::default());
    assert_eq!(lookup.status(), json!("Nobody"));
    assert_eq!(recorded(&tried), [(["as_before", "0", "failed"], 1)]);

    // When stopped at a closer node, the lookup is given up and does not rest as failed.
    let tried = DhtTriedInfoHashes::new(Some(DhtWhichHashesRest::Count));
    assert!(tried.goes_on(hash_zero(), addr("a").ip()));
    let mut lookup = Lookup::begin_with_lookups(7, "a", Lookups::heard_by(tried.clone()));
    lookup.reply(Reply::names(FIRST, &[(1, "b")]));
    lookup.search.end();
    lookup.settle();
    assert_eq!(lookup.status(), json!("Stopped"));
    assert_eq!(recorded(&tried), []);
}
