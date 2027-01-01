//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/one_question.spock` with the real
//! lanes, their three workers and a real [`KTable`]. `drive-rust-one-question.sh` starts it.
//!
//! What is not real: the clock, and the network. A question goes on until a step says how it ends. Each
//! node has a port of its own, so a question tells which node is meant.
//!
//! Nobody can look into a queue from outside. So what is reported as queued is each node that went into a
//! lane, is not asked and does not wait for room, as long as the lane still has a permit for its address.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{BufRead as _, Write as _};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::dht_discovered_node_find_worker::DhtDiscoveredNodeFindWorkerCore;
use crate::dht_discovered_node_ping_worker::DhtDiscoveredNodePingWorkerCore;
use crate::dht_sample_infohashes_worker::DhtSampleInfoHashesWorkerCore;
use crate::node_lanes::{NodeLane, NodeLanes, NodeToAsk};
use crate::one_each::NotQueued;
use crate::{
    dht_discovery_channel, dht_info_hash_triage_channel, DhtAsked, DhtDiscoveredNodeRouteInput,
    FindNodeResult, KTable, KTableClock, KTableCommand, KTableNodeHandle, KTableNodeOption, NodeId,
    PingResult, RoutingNode, SampleInfoHashesResult,
};

/// How often everybody gets a turn before the driver looks. No chain of wake-ups is as long.
const TURNS: usize = 100;
const HOUR: Duration = Duration::from_secs(60 * 60);

/// The nodes of the model, and where they are at first.
const HOME: [(char, char); 4] = [('m', 'a'), ('n', 'a'), ('o', 'b'), ('p', 'c')];
const ADDRS: [(char, &str); 3] = [('a', "192.0.2.1"), ('b', "192.0.2.2"), ('c', "2001:db8::3")];
const LANES: [(&str, NodeLane); 3] = [
    ("pings", NodeLane::Ping),
    ("finds", NodeLane::FindNode),
    ("samples", NodeLane::SampleInfoHashes),
];

#[derive(Clone, Debug, Default)]
struct Setup {
    workers: usize,
    takes: usize,
    bug: Option<String>,
}

impl Setup {
    fn parse(words: &str) -> Self {
        let mut setup = Self::default();
        for word in words.split_whitespace() {
            let (name, value) = word.split_once('=').expect("NAME=VALUE");
            let number = || value.parse::<usize>().expect("a number");
            match name {
                "workers" => setup.workers = number(),
                "takes" => setup.takes = number(),
                "bug" => setup.bug = Some(value.to_owned()),
                _ => panic!("{name} is no setting"),
            }
        }
        setup
    }

    fn has_bug(&self, name: &str) -> bool {
        self.bug.as_deref() == Some(name)
    }
}

/// Stands still, unless a step says something about another time.
struct Clock(Mutex<Instant>);

impl Clock {
    fn is(&self) -> MutexGuard<'_, Instant> {
        self.0.lock().unwrap()
    }
}

impl KTableClock for Clock {
    fn now(&self) -> Instant {
        *self.is()
    }
}

fn id(node: char) -> NodeId {
    let mut id = [0; 20];
    id[19] = u8::try_from(node).unwrap();
    NodeId::from(id)
}

fn address(node: char, at: char) -> SocketAddr {
    let (_, ip) = ADDRS
        .iter()
        .find(|(name, _)| *name == at)
        .expect("an address");
    SocketAddr::new(ip.parse().unwrap(), u16::try_from(u32::from(node)).unwrap())
}

fn place(addr: SocketAddr) -> char {
    let ip = addr.ip().to_string();
    let known = ADDRS.iter().find(|(_, known)| *known == ip);
    known.expect("a known address").0
}

fn name(value: &Value) -> char {
    value.as_str().unwrap().chars().next().unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Question {
    node: char,
    to: char,
}

impl Question {
    fn at(addr: SocketAddr) -> Self {
        Self {
            node: char::from(u8::try_from(addr.port()).unwrap()),
            to: place(addr),
        }
    }

    fn json(self) -> Value {
        json!({ "node": self.node, "to": self.to })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Answers,
    Silent,
    NotSent,
}

impl End {
    fn with<T>(self, answer: T) -> DhtAsked<T, ()> {
        match self {
            Self::Answers => DhtAsked::Answer(answer),
            Self::Silent => DhtAsked::NoAnswer(()),
            Self::NotSent => DhtAsked::NotSent,
        }
    }
}

struct Asking {
    lane: NodeLane,
    question: Question,
    end: Option<oneshot::Sender<End>>,
}

/// The questions that go on now.
#[derive(Clone, Default)]
struct Network(Arc<Mutex<Vec<Asking>>>);

impl Network {
    fn see(&self) -> MutexGuard<'_, Vec<Asking>> {
        self.0.lock().unwrap()
    }

    /// Asks, and waits until a step says how that ends.
    async fn ask(self, lane: NodeLane, addr: SocketAddr) -> End {
        let (end, ended) = oneshot::channel();
        let asking = Asking {
            lane,
            question: Question::at(addr),
            end: Some(end),
        };
        // The worker can also stop, and drop this.
        struct Gone(Network, NodeLane, Question);
        impl Drop for Gone {
            fn drop(&mut self) {
                let mut asking = self.0.see();
                let this = asking
                    .iter()
                    .position(|other| other.lane == self.1 && other.question == self.2);
                asking.remove(this.expect("it was there"));
            }
        }
        let _gone = Gone(self.clone(), lane, asking.question);
        self.see().push(asking);
        ended.await.expect("the driver is there")
    }
}

type Answer = Result<NodeLane, NotQueued>;

struct Offer {
    question: Question,
    to: Vec<NodeLane>,
    task: JoinHandle<Answer>,
}

struct Crawler {
    setup: Setup,
    rng: fastrand::Rng,
    runtime: Runtime,
    clock: Arc<Clock>,
    table: KTable,
    lanes: Arc<NodeLanes>,
    network: Network,
    stop: watch::Sender<bool>,
    workers: Vec<JoinHandle<()>>,

    nodes: BTreeMap<char, KTableNodeHandle>,
    waiting: Vec<Offer>,
    /// In the order in which they came.
    queued: Vec<(NodeLane, Question)>,
    answer: Value,
}

impl Crawler {
    fn start(setup: Setup, seed: u64) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let clock = Arc::new(Clock(Mutex::new(Instant::now())));
        let table = KTable::with_clock(NodeId::from([0xff; 20]), clock.clone());
        let (lanes, receivers) = NodeLanes::new([NonZeroUsize::MIN; 3]);
        let (stop, stopped) = watch::channel(false);
        let mut crawler = Self {
            setup,
            rng: fastrand::Rng::with_seed(seed),
            runtime,
            clock,
            table,
            lanes: Arc::new(lanes),
            network: Network::default(),
            stop,
            workers: Vec::new(),
            nodes: BTreeMap::new(),
            waiting: Vec::new(),
            queued: Vec::new(),
            answer: json!("Nothing"),
        };
        for (node, at) in HOME {
            crawler.put(node, at);
        }
        let stopped = || {
            let mut stopped = stopped.clone();
            async move {
                stopped
                    .wait_for(|stopped| *stopped)
                    .await
                    .expect("the driver is there");
            }
        };
        let shutdowns = [stopped(), stopped(), stopped()];
        crawler.start_workers(receivers, shutdowns);
        crawler.settle();
        crawler
    }

    fn start_workers(
        &mut self,
        [pings, finds, samples]: [crate::DhtDiscoveredNodeRouteReceiver; 3],
        [no_pings, no_finds, no_samples]: [impl Future<Output = ()> + Send + 'static; 3],
    ) {
        let most = NonZeroUsize::new(self.setup.workers).expect("a worker");
        let (discovery, mut discovered) = dht_discovery_channel(NonZeroUsize::MIN);
        let (triage, mut hashes) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        // Nobody finds anything here.
        self.workers.push(self.runtime.spawn(async move {
            assert!(discovered.recv().await.is_none(), "a node");
            assert!(hashes.recv().await.is_none(), "a hash");
        }));

        let network = self.network.clone();
        let table = self.table.clone();
        let mut worker =
            DhtDiscoveredNodePingWorkerCore::new(pings, table, most, Default::default());
        self.workers.push(self.runtime.spawn(async move {
            let query = move |addr| {
                let asked = network.clone().ask(NodeLane::Ping, addr);
                async move {
                    // Nobody is dropped because no ping comes back, but because another node answers there.
                    let (end, node) = match asked.await {
                        End::Silent => (End::Answers, '?'),
                        end => (end, Question::at(addr).node),
                    };
                    end.with(PingResult { id: id(node) })
                }
            };
            worker.run_with_query(no_pings, query).await;
        }));

        let network = self.network.clone();
        let table = self.table.clone();
        let mut worker = DhtDiscoveredNodeFindWorkerCore::new(
            finds,
            table,
            discovery.clone(),
            most,
            Default::default(),
        );
        self.workers.push(self.runtime.spawn(async move {
            let query = move |addr, _target| {
                let asked = network.clone().ask(NodeLane::FindNode, addr);
                async move {
                    let nodes = Vec::new();
                    let id = id(Question::at(addr).node);
                    asked.await.with(FindNodeResult { id, nodes })
                }
            };
            worker
                .run_with_query(no_finds, || NodeId::ZERO, query)
                .await;
        }));

        let network = self.network.clone();
        let clock = self.clock.clone();
        let mut worker = DhtSampleInfoHashesWorkerCore::new(
            samples,
            self.table.clone(),
            triage,
            discovery,
            most,
            Default::default(),
        );
        self.workers.push(self.runtime.spawn(async move {
            let query = move |addr, _target| {
                let asked = network.clone().ask(NodeLane::SampleInfoHashes, addr);
                async move {
                    let result = SampleInfoHashesResult {
                        id: id(Question::at(addr).node),
                        samples: Some(Vec::new()),
                        nodes: Vec::new(),
                        num: 0,
                        interval: 0,
                    };
                    asked.await.with(result)
                }
            };
            worker
                .run_with(
                    no_samples,
                    || NodeId::ZERO,
                    query,
                    |_, _| true,
                    move || clock.now(),
                    tokio::time::Instant::now,
                    |_, _| {},
                    |_, _| {},
                )
                .await;
        }));
    }

    /// Lets everybody go on until all of them wait. Time stands still, as this never waits.
    fn settle(&mut self) {
        for _ in 0..TURNS {
            self.runtime.block_on(tokio::task::yield_now());
        }
        for handle in self.handles() {
            let node = char::from(handle.id().as_bytes()[19]);
            self.nodes.insert(node, handle);
        }
        let mut waiting = Vec::new();
        for offer in std::mem::take(&mut self.waiting) {
            if !offer.task.is_finished() {
                waiting.push(offer);
                continue;
            }
            // One that has waited says nothing any more, so this is only for the last.
            let answer = self
                .runtime
                .block_on(offer.task)
                .expect("it does not panic");
            self.answer = match answer {
                Ok(lane) => {
                    self.queued.push((lane, offer.question));
                    json!("Queued")
                }
                Err(NotQueued::AlreadyThere) => {
                    json!({ "AlreadyAsked": { "to": offer.question.to } })
                }
                Err(NotQueued::Closed) => json!("Stopped"),
            };
        }
        self.waiting = waiting;
        let left = std::mem::take(&mut self.queued).into_iter();
        self.queued = left
            .filter(|(lane, question)| {
                let waits =
                    |offer: &Offer| offer.to.contains(lane) && offer.question.to == question.to;
                self.permits(*lane).contains(&question.to)
                    && !self.asking(*lane).contains(question)
                    && !self.waiting.iter().any(waits)
            })
            .collect();
    }

    /// Those that the table has.
    fn handles(&self) -> Vec<KTableNodeHandle> {
        let late = *self.clock.is() + HOUR;
        self.table.get_oldest_nodes(late, None, |_| false)
    }

    fn input(&self, lane: NodeLane) -> DhtDiscoveredNodeRouteInput {
        let input = self.lanes.input(lane);
        if self.setup.has_bug("no-permits") {
            input.without_permits()
        } else {
            input
        }
    }

    fn permits(&self, lane: NodeLane) -> Vec<char> {
        let is_asked = self.lanes.input(lane).already_asked();
        let addrs = ADDRS.iter().map(|(at, _)| *at);
        addrs.filter(|at| is_asked(address('m', *at))).collect()
    }

    fn asking(&self, lane: NodeLane) -> Vec<Question> {
        let asking = self.network.see();
        let here = asking.iter().filter(|asking| asking.lane == lane);
        here.map(|asking| asking.question).collect()
    }

    fn put(&mut self, node: char, at: char) {
        self.command(KTableCommand::PutNode {
            node: RoutingNode {
                id: id(node),
                addr: address(node, at),
            },
            options: Vec::new(),
        });
    }

    fn command(&self, command: KTableCommand) {
        self.table.batch_command(&[command]);
    }

    fn state(&self) -> Value {
        let there = self.handles().into_iter();
        let there: Vec<_> = there
            .map(|node| char::from(node.id().as_bytes()[19]))
            .collect();
        let nodes = self.nodes.iter();
        let at: Vec<_> = nodes
            .map(|(name, node)| (*name, place(node.addr())))
            .collect();
        let nodes = self.nodes.iter();
        let due = nodes.filter(|(_, node)| node.is_sample_infohashes_candidate());
        let due: Vec<_> = due.map(|(name, _)| *name).collect();
        let by_lane = |what: &dyn Fn(NodeLane) -> Value| {
            LANES
                .iter()
                .map(|(name, lane)| json!([name, what(*lane)]))
                .collect::<Value>()
        };
        let asking =
            |lane| -> Value { self.asking(lane).into_iter().map(Question::json).collect() };
        let queued = |lane| -> Value {
            let here = self.queued.iter().filter(|(at, _)| *at == lane);
            here.map(|(_, question)| question.json()).collect()
        };
        let waiting = self.waiting.iter().map(|offer| {
            let stages = LANES.iter().filter(|(_, lane)| offer.to.contains(lane));
            let stages: Vec<_> = stages.map(|(name, _)| *name).collect();
            json!({ "question": offer.question.json(), "stages": stages })
        });
        json!({
            "there": there,
            "at": at,
            "due": due,
            "waiting": waiting.collect::<Value>(),
            "queue": by_lane(&queued),
            "asking": by_lane(&asking),
            "busy": by_lane(&|lane| json!(self.asking(lane).len())),
            "permits": by_lane(&|lane| json!(self.permits(lane))),
            "stopped": *self.stop.borrow(),
            "answer": self.answer,
        })
    }

    /// Does what the step says, or refuses it if there is nobody to do it.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        let mut answer = json!("Nothing");
        self.answer = json!("Nothing");
        let took = match action {
            "producer_looks" => {
                let is_asked = self.input(NodeLane::SampleInfoHashes).already_asked();
                let again = self.setup.has_bug("takes-the-same-again");
                let takes = NonZeroUsize::new(self.setup.takes).expect("a node");
                let nodes = self.table.get_nodes_for_sample_infohashes(
                    takes,
                    |addr| !again && is_asked(addr),
                    |left| self.rng.usize(..left),
                );
                let nodes = nodes
                    .iter()
                    .map(|node| char::from(node.id().as_bytes()[19]));
                answer = json!({ "Found": { "nodes": nodes.collect::<Vec<_>>() } });
                true
            }
            "offer" => {
                self.offer(name(&args[0]), args[1].as_array().unwrap());
                self.settle();
                if self
                    .waiting
                    .last()
                    .is_some_and(|offer| offer.question.node == name(&args[0]))
                    && self.answer == json!("Nothing")
                {
                    self.answer = json!("Waits");
                }
                return true;
            }
            "offer_gives_up" => {
                let number = usize::try_from(args[0].as_u64().unwrap()).unwrap();
                if number >= self.waiting.len() {
                    return false;
                }
                let offer = self.waiting.remove(number);
                offer.task.abort();
                self.runtime
                    .block_on(offer.task)
                    .expect_err("it was waiting");
                true
            }
            "node_answers" => self.end(args, End::Answers),
            "node_is_silent" => self.end(args, End::Silent),
            "question_is_not_sent" => self.end(args, End::NotSent),
            "node_is_due_again" => {
                self.make_due(name(&args[0]));
                true
            }
            "node_is_dropped" => {
                self.command(KTableCommand::DropNode {
                    id: id(name(&args[0])),
                });
                true
            }
            "node_comes_back" => {
                let node = name(&args[0]);
                self.put(node, place(self.nodes[&node].addr()));
                true
            }
            "node_moves" => {
                self.put(name(&args[0]), name(&args[1]));
                true
            }
            "stop" => {
                self.stop.send_replace(true);
                self.settle();
                assert!(
                    self.workers.iter().all(JoinHandle::is_finished),
                    "all have stopped"
                );
                true
            }
            _ => panic!("{action} is no step"),
        };
        self.settle();
        self.answer = answer;
        took
    }

    fn offer(&mut self, node: char, stages: &[Value]) {
        let handle = self.nodes[&node].clone();
        let question = Question::at(handle.addr());
        if self.setup.has_bug("refuses-everything") {
            self.answer = json!({ "AlreadyAsked": { "to": question.to } });
            return;
        }
        let what = if self.setup.has_bug("asks-who-is-gone") {
            NodeToAsk::from(handle.routing_node())
        } else {
            NodeToAsk::from(handle)
        };
        let to = LANES
            .iter()
            .filter(|(name, _)| stages.contains(&json!(name)));
        let to: Vec<_> = to.map(|(_, lane)| *lane).collect();
        let task = if let [lane] = to[..] {
            let input = self.input(lane);
            self.runtime
                .spawn(async move { input.send(what).await.map(|()| lane) })
        } else {
            let lanes = Arc::clone(&self.lanes);
            self.runtime
                .spawn(async move { lanes.offer_to_any(what).await })
        };
        self.waiting.push(Offer { question, to, task });
    }

    fn end(&mut self, args: &[Value], how: End) -> bool {
        let stage = args[0].as_str().unwrap();
        let (_, lane) = LANES
            .iter()
            .find(|(name, _)| *name == stage)
            .expect("a stage");
        let question = Question {
            node: name(&args[1]["node"]),
            to: name(&args[1]["to"]),
        };
        let end = {
            let mut asking = self.network.see();
            let this = asking
                .iter_mut()
                .find(|asking| asking.lane == *lane && asking.question == question);
            this.and_then(|asking| asking.end.take())
        };
        let Some(end) = end else { return false };
        end.send(how).expect("the worker is there");
        if how == End::Silent && self.setup.has_bug("keeps-the-permit-after-silence") {
            self.settle();
            // Whoever has the permit now never gives it back.
            let input = self.lanes.input(*lane);
            let node = RoutingNode {
                id: id(question.node),
                addr: address(question.node, question.to),
            };
            self.runtime
                .spawn(async move { input.reserve(node).await.map(std::mem::forget) });
        }
        true
    }

    /// It has told us of hashes, but that was long ago.
    fn make_due(&self, node: char) {
        let now = *self.clock.is();
        *self.clock.is() = now - HOUR;
        self.command(KTableCommand::PutNode {
            node: self.nodes[&node].routing_node(),
            options: vec![
                KTableNodeOption::Responded,
                KTableNodeOption::SampleInfoHashesResponse {
                    discovered_num: 1,
                    total_num: 0,
                    next_sample_at: now - HOUR,
                },
            ],
        });
        *self.clock.is() = now;
    }
}

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_ONE_QUESTION";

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
    let setup = Setup::parse(&std::env::var(SETUP).expect("the model's constants"));
    let mut crawler = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                crawler = None;
                let seed = request["seed"].as_u64().expect("a seed");
                let crawler = crawler.insert(Crawler::start(setup.clone(), seed));
                json!({ "state": crawler.state() })
            }
            "step" => {
                let crawler = crawler.as_mut().expect("a reset");
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = crawler.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": crawler.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}
