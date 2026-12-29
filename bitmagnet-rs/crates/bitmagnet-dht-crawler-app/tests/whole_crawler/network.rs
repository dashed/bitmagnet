//! Plays a world on real sockets, and writes down what arrives.
//!
//! Each node and peer has an address of its own, because a crawler limits how often it asks one
//! address. No socket is bound to all addresses, and nothing is sent to somebody who has not asked
//! first.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::{SocketAddr, SocketAddrV4};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bitmagnet_crawler_network::{
    filter_of, Directory, Hash, HashOf, PeerDoes, Range, Shape, Speaks, Value, World,
};
use tokio::net::{TcpListener, UdpSocket};
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

use super::peer;

/// How many hashes a node names at once, besides [`a_rumour`]. With that they are 20, and a crawler takes no more
/// new ones from one answer.
const NAMES: usize = 19;
const NODES: usize = 8;
/// A crawler waits for four seconds.
const LATE: Duration = Duration::from_secs(6);

/// How many nodes there are besides those of the world. They answer in time, and know of no torrent.
///
/// Both crawlers ask a node for hashes only if it has answered nothing for five seconds. By the same rule they
/// ask for its neighbours, ten nodes a second, those first that have answered nothing for the longest time. Among
/// a few nodes that question can come first every time. Then nobody is asked for hashes again, for minutes. With
/// so many it comes to each node only every seven seconds, so there is time for the other one.
pub(crate) const COMPANY: usize = 70;
// Five seconds, and one until a crawler looks again.
const _: () = assert!(COMPANY / 10 > 5 + 1);

/// What a hash that nobody has starts with.
const RUMOUR: [u8; 12] = *b"nobody has: ";

/// A hash that no node has named before, and that no peer has. It is in every answer about hashes, because both
/// crawlers leave a node alone for five minutes longer after one without a new hash. What appears in that time
/// would be found late, or after the end of the test.
fn a_rumour(node: usize, nth: usize) -> Hash {
    let mut hash = [0; 20];
    hash[..12].copy_from_slice(&RUMOUR);
    let number = |number| u32::try_from(number).expect("a small number").to_be_bytes();
    hash[12..16].copy_from_slice(&number(node));
    hash[16..].copy_from_slice(&number(nth));
    hash
}

pub(crate) fn is_a_rumour(hash: &Hash) -> bool {
    hash.starts_with(&RUMOUR)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Asks {
    Ping,
    FindNode,
    Sample,
    GetPeers,
    Scrape,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Event {
    /// The crawler has asked this node, about this hash if it named one.
    Asked(Asks, usize, Option<HashOf>),
    /// It has answered the question of this node.
    Answers(usize),
    /// It has connected to this peer of this torrent.
    Connects(usize, usize),
    /// This peer of this torrent has sent all of the metadata.
    Gave(usize, usize),
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Seen {
    pub(crate) events: Vec<(Duration, Event)>,
    /// What no crawler may send. A run in which something is here has failed.
    pub(crate) strange: Vec<String>,
    /// Each name in a sample successfully sent by an in-time node, including repeats.
    /// This does not say that the crawler received the reply.
    pub(crate) sent: BTreeMap<HashOf, usize>,
    /// Who has asked the nodes.
    pub(crate) askers: BTreeSet<SocketAddr>,
}

impl Seen {
    fn sample_sent(&mut self, names: &[HashOf], bytes: usize, sent: io::Result<usize>) {
        if matches!(sent, Ok(n) if n == bytes) {
            for name in names {
                *self.sent.entry(*name).or_default() += 1;
            }
        }
    }

    pub(crate) fn count(&self, is_so: impl Fn(&Event) -> bool) -> usize {
        self.events.iter().filter(|(_, event)| is_so(event)).count()
    }

    pub(crate) fn asked_about(&self, torrent: usize, asks: Asks) -> usize {
        self.count(|event| {
            matches!(event, Event::Asked(what, _, Some(hash))
                if *what == asks && hash.torrent == torrent)
        })
    }
}

#[test]
fn only_successful_samples_count_for_the_names_they_carry() {
    let a = HashOf::first(3);
    let b = HashOf {
        is_second: true,
        ..a
    };
    let other = HashOf::first(2);
    let mut seen = Seen::default();
    seen.sample_sent(&[a, b], 80, Err(io::ErrorKind::Interrupted.into()));
    seen.sample_sent(&[a, b], 80, Ok(60));
    seen.sample_sent(&[other], 60, Ok(60));
    assert_eq!(
        seen.sent,
        BTreeMap::from([(other, 1)]),
        "only a complete send counts"
    );
    seen.sample_sent(&[a, b], 80, Ok(80));
    seen.sample_sent(&[a], 60, Ok(60));
    assert_eq!(
        seen.sent,
        BTreeMap::from([(a, 2), (b, 1), (other, 1)]),
        "each name and repeat counts"
    );
}

/// Where the nodes and the peers are.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Places {
    pub(crate) nodes: Range,
    pub(crate) peers: Range,
    /// Where packets vanish.
    pub(crate) nothing: Range,
}

pub(crate) struct Played {
    /// With the [`COMPANY`], which comes last.
    pub(crate) world: World,
    /// How many nodes the world has without it.
    own_nodes: usize,
    pub(crate) directory: Directory,
    places: Places,
    began: Instant,
    /// How often each node was asked for hashes.
    samples: Vec<AtomicUsize>,
    seen: Mutex<Seen>,
}

pub(crate) struct Network {
    pub(crate) played: Arc<Played>,
    /// Those of the nodes, by their numbers.
    sockets: Vec<Arc<UdpSocket>>,
    /// They end with the network.
    _tasks: JoinSet<()>,
}

impl Network {
    /// Everybody listens when this returns.
    pub(crate) async fn start(mut world: World, places: Places) -> io::Result<Self> {
        let own_nodes = world.nodes.len();
        let company = Shape {
            // No world has it, so the IDs are others.
            seed: 70_070,
            nodes: COMPANY,
            torrents: 0,
            ..Shape::default()
        };
        world.nodes.extend(company.world().nodes);
        let played = Arc::new(Played {
            directory: Directory::of(&world),
            samples: world.nodes.iter().map(|_| AtomicUsize::new(0)).collect(),
            world,
            own_nodes,
            places,
            began: Instant::now(),
            seen: Mutex::default(),
        });
        let (mut tasks, mut sockets) = (JoinSet::new(), Vec::new());
        for number in 0..played.world.nodes.len() {
            let socket = Arc::new(UdpSocket::bind(places.nodes.address(number)).await?);
            tasks.spawn(node(played.clone(), number, socket.clone()));
            sockets.push(socket);
        }
        for (torrent, is) in played.world.torrents.iter().enumerate() {
            for (number, does) in is.peers.iter().enumerate() {
                if matches!(does, PeerDoes::Refuses | PeerDoes::Nothing) {
                    continue;
                }
                let listener = TcpListener::bind(played.address_of(torrent, number)).await?;
                tasks.spawn(listen(played.clone(), torrent, number, listener));
            }
        }
        Ok(Self {
            played,
            sockets,
            _tasks: tasks,
        })
    }

    pub(crate) fn first_node(&self) -> SocketAddrV4 {
        self.played.places.nodes.address(0)
    }

    /// This node asks the crawler whether it is there. The answer is an [`Event::Answers`]. Before a
    /// crawler has asked anybody, nobody knows where it is, and nothing happens.
    pub(crate) async fn ping(&self, node: usize) -> bool {
        let is = &self.played.world.nodes[node];
        assert!(is.asks_too, "its network takes no answers for node {node}");
        let crawler = self.played.seen.lock().unwrap().askers.first().copied();
        let Some(crawler) = crawler else {
            return false;
        };
        (self.sockets[node].send_to(&a_ping(&is.id), crawler).await).is_ok()
    }

    /// How long it has been there. The times in [`Seen`] count from the same moment.
    pub(crate) fn age(&self) -> Duration {
        self.played.began.elapsed()
    }

    /// How long ago the crawler last did something about a torrent of this world. Nothing means never.
    pub(crate) fn idle_for(&self) -> Option<Duration> {
        let is_about_one = |event: &Event| match event {
            Event::Asked(_, _, about) => about.is_some(),
            Event::Answers(_) => false,
            Event::Connects(..) | Event::Gave(..) => true,
        };
        let seen = self.played.seen.lock().unwrap();
        let last = seen
            .events
            .iter()
            .rev()
            .find(|(_, event)| is_about_one(event));
        last.map(|(at, _)| self.age().saturating_sub(*at))
    }

    pub(crate) fn seen(&self) -> Seen {
        self.played.seen.lock().unwrap().clone()
    }
}

async fn listen(played: Arc<Played>, torrent: usize, number: usize, listener: TcpListener) {
    // Those that are open end with the peer.
    let mut open = JoinSet::new();
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            played.strange(format!("peer {number} of torrent {torrent} hears no more"));
            return;
        };
        while open.try_join_next().is_some() {}
        played.note(Event::Connects(torrent, number));
        let played = played.clone();
        open.spawn(async move {
            // A crawler may close a connection whenever it likes.
            match peer::serve(&played.world.torrents[torrent], number, stream).await {
                Ok(peer::Served::All) => played.note(Event::Gave(torrent, number)),
                Ok(peer::Served::Strange(what)) => {
                    played.strange(format!("to peer {number} of torrent {torrent}: {what}"));
                }
                Ok(peer::Served::Less) | Err(_) => {}
            }
        });
    }
}

async fn node(played: Arc<Played>, number: usize, socket: Arc<UdpSocket>) {
    let mut datagram = vec![0; 65_536];
    let mut questions = 0;
    loop {
        let Ok((length, from)) = socket.recv_from(&mut datagram).await else {
            // Somebody who was sent an answer is gone. That is told at the next receive.
            continue;
        };
        let datagram = &datagram[..length];
        let Some((reply, sample)) = played.hear(number, questions, datagram, from) else {
            continue;
        };
        questions += 1;
        let is = &played.world.nodes[number];
        if is.leaves_at.is_some_and(|at| at <= played.began.elapsed()) {
            continue;
        }
        let note = (is.speaks == Speaks::InTime && !sample.is_empty()).then(|| played.clone());
        let transaction = reply.get("t").cloned().expect("a reply has it");
        let reply = match is.speaks {
            Speaks::InTime | Speaks::Late => reply.encode(),
            Speaks::Never => continue,
            Speaks::Fails => {
                let error = vec![Value::Number(202), Value::bytes("a made-up error")];
                Value::dictionary([
                    ("e", Value::List(error)),
                    ("t", transaction),
                    ("y", Value::bytes("e")),
                ])
                .encode()
            }
            Speaks::Garbles => b"d1:t2:".to_vec(),
        };
        let (socket, is_late) = (socket.clone(), is.speaks == Speaks::Late);
        let question = (is.asks_too && questions == 1).then(|| a_ping(&is.id));
        tokio::spawn(async move {
            if is_late {
                sleep(LATE).await;
            }
            // If the crawler has ended, nobody misses the answer.
            let sent = socket.send_to(&reply, from).await;
            if let Some(played) = note {
                played
                    .seen
                    .lock()
                    .unwrap()
                    .sample_sent(&sample, reply.len(), sent);
            }
            if let Some(text) = question {
                let _ = socket.send_to(&text, from).await;
            }
        });
    }
}

fn a_ping(id: &Hash) -> Vec<u8> {
    let id = Value::dictionary([("id", Value::bytes(*id))]);
    Value::dictionary([
        ("a", id),
        ("q", Value::bytes("ping")),
        ("t", Value::bytes("zz")),
        ("y", Value::bytes("q")),
    ])
    .encode()
}

impl Played {
    fn address_of(&self, torrent: usize, peer: usize) -> SocketAddrV4 {
        let number = self.directory.peer(torrent, peer);
        match self.world.torrents[torrent].peers[peer] {
            PeerDoes::Nothing => self.places.nothing.address(number),
            _ => self.places.peers.address(number),
        }
    }

    /// What the company is asked is not written down, because the world says nothing about it.
    fn note(&self, event: Event) {
        if matches!(event, Event::Asked(_, node, _) | Event::Answers(node) if node >= self.own_nodes)
        {
            return;
        }
        let at = self.began.elapsed();
        self.seen.lock().unwrap().events.push((at, event));
    }

    fn strange(&self, what: String) {
        self.seen.lock().unwrap().strange.push(what);
    }

    /// The question in a datagram, and what a good node says to it.
    fn hear(
        &self,
        node: usize,
        nth: usize,
        datagram: &[u8],
        from: SocketAddr,
    ) -> Option<(Value, Vec<HashOf>)> {
        self.seen.lock().unwrap().askers.insert(from);
        match self.read(node, datagram) {
            Ok(None) => {
                self.note(Event::Answers(node));
                None
            }
            Ok(Some(question)) => {
                let Question {
                    asks,
                    about,
                    target,
                    transaction,
                } = question;
                self.note(Event::Asked(asks, node, about));
                let (reply, sample) = self.answer(node, nth, asks, about, &target);
                let y = Value::bytes("r");
                Some((
                    Value::dictionary([("r", reply), ("t", transaction), ("y", y)]),
                    sample,
                ))
            }
            Err(what) => {
                let text = String::from_utf8_lossy(datagram);
                self.strange(format!("to node {node}: {what}: {text:?}"));
                None
            }
        }
    }

    /// Nothing is an answer to a question of the node.
    fn read(&self, node: usize, datagram: &[u8]) -> Result<Option<Question>, &'static str> {
        let (message, rest) = Value::read(datagram).ok_or("no bencode")?;
        if !rest.is_empty() {
            return Err("something after the message");
        }
        let text = |key| message.get(key).and_then(Value::as_bytes);
        let transaction = message.get("t").cloned().ok_or("no transaction")?;
        match text("y") {
            Some(b"q") => {}
            Some(b"r") if self.world.nodes[node].asks_too => return Ok(None),
            _ => return Err("neither a question nor an answer"),
        }
        let args = message.get("a").ok_or("no arguments")?;
        let hash = |key| -> Option<Hash> { args.get(key)?.as_bytes()?.try_into().ok() };
        hash("id").ok_or("no ID")?;
        let known = || -> Result<_, &'static str> {
            let hash = hash("info_hash").ok_or("no info hash")?;
            let about = self.directory.find(&hash);
            if about.is_none() && !is_a_rumour(&hash) {
                return Err("a hash of nobody");
            }
            Ok((about, hash))
        };
        let (asks, (about, target)) = match text("q") {
            Some(b"ping") => (Asks::Ping, (None, [0; 20])),
            Some(b"find_node") => (Asks::FindNode, (None, hash("target").ok_or("no target")?)),
            Some(b"sample_infohashes") => {
                (Asks::Sample, (None, hash("target").ok_or("no target")?))
            }
            Some(b"get_peers") => match args.get("scrape").and_then(Value::as_number) {
                Some(1) => (Asks::Scrape, known()?),
                None => (Asks::GetPeers, known()?),
                Some(_) => return Err("scrape is 1 or not there"),
            },
            _ => return Err("an unknown question"),
        };
        Ok(Some(Question {
            asks,
            about,
            target,
            transaction,
        }))
    }

    fn answer(
        &self,
        node: usize,
        nth: usize,
        asks: Asks,
        about: Option<HashOf>,
        target: &Hash,
    ) -> (Value, Vec<HashOf>) {
        let mut sample = Vec::new();
        let is = &self.world.nodes[node];
        let mut answer = vec![("id", Value::bytes(is.id))];
        let all = self.world.nodes.len();
        let nodes = match asks {
            Asks::Ping => Vec::new(),
            // Each time others, so that a crawler hears of everybody.
            Asks::Sample => (0..NODES.min(all))
                .map(|n| (nth * NODES + n + node) % all)
                .collect(),
            _ => self.directory.closest(target, NODES),
        };
        if asks != Asks::Ping {
            let nodes = nodes.into_iter().flat_map(|node| {
                let address = compact(self.places.nodes.address(node));
                self.world.nodes[node].id.into_iter().chain(address)
            });
            answer.push(("nodes", Value::Bytes(nodes.collect())));
        }
        if asks == Asks::Sample {
            let now = self.began.elapsed();
            let there: Vec<_> = (is.names.iter())
                .filter(|name| self.world.torrents[name.torrent].appears_at <= now)
                .collect();
            // Each time the next ones, so that a crawler hears of all.
            let turn = self.samples[node].fetch_add(1, Ordering::Relaxed);
            sample.extend(
                (0..NAMES.min(there.len())).map(|n| *there[(turn * NAMES + n) % there.len()]),
            );
            let names = sample.iter().flat_map(|&name| self.directory.hash(name));
            let names = names.chain(a_rumour(node, turn));
            answer.push(("samples", Value::Bytes(names.collect())));
            let count = i64::try_from(there.len()).expect("a count");
            answer.push(("num", Value::Number(count)));
            let interval = i64::try_from(self.world.interval.as_secs()).expect("a time");
            answer.push(("interval", Value::Number(interval)));
        }
        if let Some(about) = about.filter(|about| is.names.contains(about)) {
            answer.push(("token", Value::bytes("token")));
            let torrent = &self.world.torrents[about.torrent];
            if !is.is_forgetful {
                let peers = (0..torrent.peers.len())
                    .map(|peer| Value::bytes(compact(self.address_of(about.torrent, peer))));
                answer.push(("values", Value::List(peers.collect())));
            }
            if asks == Asks::Scrape && !is.is_plain {
                answer.push(("BFsd", Value::bytes(filter_of(torrent.seeders))));
                answer.push(("BFpe", Value::bytes(filter_of(torrent.leechers))));
            }
        }
        let answer = answer.into_iter();
        (
            Value::Dictionary(answer.map(|(key, value)| (key.into(), value)).collect()),
            sample,
        )
    }
}

struct Question {
    asks: Asks,
    about: Option<HashOf>,
    target: Hash,
    transaction: Value,
}

fn compact(address: SocketAddrV4) -> [u8; 6] {
    let [a, b, c, d] = address.ip().octets();
    let [high, low] = address.port().to_be_bytes();
    [a, b, c, d, high, low]
}
