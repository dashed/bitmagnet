//! The network as the crawler meets it: datagrams through its socket, and streams to peers. Both
//! carry real bytes, and those of a node are not made by the crates of the crawler.
//!
//! It writes down what it was asked and what it gave. That is the judge of a run, because no counter
//! of the crawler has a part in it.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};
use std::future::pending;
use std::io;
use std::net::{SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_crawler_network::{
    filter_of, serve, Draws, Hash, HashOf, Node, PeerDoes, Served, Speaks, Value,
};
use bitmagnet_dht::{Id20, Ipv4UdpSocket};
use futures::future::BoxFuture;
use tokio::io::DuplexStream;
use tokio::sync::Notify;
use tokio::time::{sleep, sleep_until, Instant};

use super::Scene;
use crate::budget::DhtHeldInfo;
use crate::peer_wire_meta_info_requester::DhtPeerWireMetaInfoRequesterError;
use crate::{DhtMetaInfoRequester, DhtPeerWireMetaInfoRequester, RequestMetaInfoCollaboratorError};

/// How many hashes a node names at once, and how many nodes.
const SAMPLES: usize = 20;
const NODES: usize = 8;

/// What the crawler asks a node for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Asks {
    Ping,
    FindNode,
    Sample,
    GetPeers,
    Scrape,
}

/// What happens in the network, with the number of the node or peer. Two runs of the same world have
/// to be the same here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Event {
    /// A datagram to an address where nobody is.
    ToNobody,
    Asked(Asks, usize),
    /// An answer has reached the crawler.
    Answered(Asks, usize),
    /// The crawler has answered a node.
    AnswerFor(usize),
    Connects(usize),
    /// The crawler has the metadata of this torrent.
    Has(usize),
}

/// What the network has seen up to now.
#[derive(Clone, Debug, Default)]
pub(super) struct Seen {
    pub events: Vec<(Duration, Event)>,
    /// What no crawler may send.
    pub strange: Vec<String>,
    pub queries: u64,
    /// How often the crawler has begun to ask a peer.
    pub requests: u64,
    /// Hashes in answers that came in time, each as often as it came.
    pub hashes_given: u64,
    /// The hashes that a node has named in time.
    pub named: HashSet<HashOf>,
    /// The hashes for whose peers the crawler has asked, and those for whose counts.
    pub asked_for_peers: HashSet<HashOf>,
    pub asked_for_counts: HashSet<HashOf>,
    /// When it has asked for the peers of a hash once more.
    pub asked_again: Vec<Duration>,
    /// The hashes whose counts a node has given in time.
    pub has_counts: HashSet<HashOf>,
    /// The hashes for which a node has named a peer that gives the metadata, in time.
    pub has_a_peer: HashSet<HashOf>,
    /// The hashes whose metadata the crawler has got.
    pub fetched: HashSet<HashOf>,
    pub fetches: u64,
}

struct Datagram {
    arrives_at: Instant,
    /// Those that arrive at the same time come in the order in which they were sent.
    number: u64,
    from: SocketAddrV4,
    bytes: Vec<u8>,
    is_in_time: bool,
    answer: Option<(Asks, usize)>,
    /// The hashes that it names, or the one that it says something about.
    hashes: Vec<HashOf>,
}

impl PartialEq for Datagram {
    fn eq(&self, other: &Self) -> bool {
        self.number == other.number
    }
}
impl Eq for Datagram {}
impl PartialOrd for Datagram {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Datagram {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.arrives_at, self.number).cmp(&(other.arrives_at, other.number))
    }
}

struct Inner {
    on_the_way: BinaryHeap<Reverse<Datagram>>,
    sent: u64,
    /// How often the crawler has asked each node.
    asked: Vec<usize>,
    seen: Seen,
}

pub(super) struct Network {
    scene: Arc<Scene>,
    pub started: Instant,
    /// How long the crawler waits for an answer.
    query_timeout: Duration,
    /// Until then, nodes name hashes.
    names_hashes_until: Duration,
    inner: Mutex<Inner>,
    arrived: Notify,
}

impl std::fmt::Debug for Network {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Network").finish_non_exhaustive()
    }
}

struct Question {
    asks: Asks,
    /// What it wants to have the closest nodes to.
    target: Option<Hash>,
    about: Option<HashOf>,
    transaction: Value,
}

impl Network {
    pub fn new(scene: Arc<Scene>, query_timeout: Duration, names_hashes_until: Duration) -> Self {
        let asked = vec![0; scene.world.nodes.len()];
        Self {
            scene,
            started: Instant::now(),
            query_timeout,
            names_hashes_until,
            inner: Mutex::new(Inner {
                on_the_way: BinaryHeap::new(),
                sent: 0,
                asked,
                seen: Seen::default(),
            }),
            arrived: Notify::new(),
        }
    }

    pub fn seen(&self) -> Seen {
        self.inner.lock().unwrap().seen.clone()
    }

    pub fn queries(&self) -> u64 {
        self.inner.lock().unwrap().seen.queries
    }

    fn note(&self, inner: &mut Inner, event: Event) {
        let at = self.started.elapsed();
        inner.seen.events.push((at, event));
    }

    /// The question in a datagram. Nothing is an answer to a question of the node.
    fn read(&self, datagram: &[u8]) -> Result<Option<Question>, &'static str> {
        let (message, rest) = Value::read(datagram).ok_or("no bencode")?;
        if !rest.is_empty() {
            return Err("something after the message");
        }
        let text = |key| message.get(key).and_then(Value::as_bytes);
        match text("y") {
            Some(b"q") => {}
            Some(b"r") => return Ok(None),
            _ => return Err("neither a question nor an answer"),
        }
        let args = message.get("a").ok_or("no arguments")?;
        let hash = |key| -> Option<Hash> { args.get(key)?.as_bytes()?.try_into().ok() };
        let scrape = args.get("scrape").and_then(Value::as_number);
        let (asks, target) = match text("q") {
            Some(b"ping") => (Asks::Ping, None),
            Some(b"find_node") => (Asks::FindNode, hash("target")),
            Some(b"sample_infohashes") => (Asks::Sample, hash("target")),
            Some(b"get_peers") if scrape == Some(1) => (Asks::Scrape, hash("info_hash")),
            Some(b"get_peers") => (Asks::GetPeers, hash("info_hash")),
            _ => return Err("an unknown question"),
        };
        if target.is_none() && asks != Asks::Ping {
            return Err("a question without its hash");
        }
        let is_about_one = matches!(asks, Asks::GetPeers | Asks::Scrape);
        let about = target.filter(|_| is_about_one);
        let about = about.map(|hash| self.scene.directory.find(&hash).ok_or("a hash of nobody"));
        Ok(Some(Question {
            asks,
            target,
            about: about.transpose()?,
            transaction: message.get("t").cloned().ok_or("no transaction")?,
        }))
    }

    /// One datagram from the crawler.
    fn hear(&self, to: SocketAddrV4, datagram: &[u8]) {
        let mut inner = self.inner.lock().unwrap();
        let Some(number) = self.scene.node_at(to) else {
            self.note(&mut inner, Event::ToNobody);
            return;
        };
        let question = match self.read(datagram) {
            Ok(Some(question)) => question,
            Ok(None) => return self.note(&mut inner, Event::AnswerFor(number)),
            Err(what) => {
                let text = String::from_utf8_lossy(datagram);
                let strange = format!("to node {number}: {what}: {text:?}");
                inner.seen.strange.push(strange);
                return;
            }
        };
        let (asks, about) = (question.asks, question.about);
        let now = self.started.elapsed();
        self.note(&mut inner, Event::Asked(asks, number));
        let nth = inner.asked[number];
        inner.asked[number] += 1;
        let seen = &mut inner.seen;
        seen.queries += 1;
        match (asks, about) {
            (Asks::GetPeers, Some(hash)) if !seen.asked_for_peers.insert(hash) => {
                seen.asked_again.push(now);
            }
            (Asks::Scrape, Some(hash)) => {
                seen.asked_for_counts.insert(hash);
            }
            _ => {}
        }

        let node = &self.scene.world.nodes[number];
        if node.speaks == Speaks::Never || node.leaves_at.is_some_and(|at| at <= now) {
            return;
        }
        let takes = self.scene.takes(Draws::Answer, (number << 32) | nth);
        let takes = if node.speaks == Speaks::Late {
            self.query_timeout + Duration::from_millis(100) + takes
        } else {
            takes
        };
        let message = |kind: &str, body: Value| {
            let transaction = question.transaction.clone();
            let kind_of = Value::bytes(kind);
            Value::dictionary([(kind, body), ("t", transaction), ("y", kind_of)]).encode()
        };
        let (bytes, hashes) = match node.speaks {
            Speaks::InTime | Speaks::Late | Speaks::Never => {
                let (answer, hashes) = self.answer(node, &question, nth, now);
                (message("r", answer), hashes)
            }
            Speaks::Fails => {
                let error = vec![Value::Number(202), Value::bytes("a made-up error")];
                (message("e", Value::List(error)), Vec::new())
            }
            Speaks::Garbles => (b"d1:t2:".to_vec(), Vec::new()),
        };
        self.send(&mut inner, to, bytes, takes, Some((asks, number)), hashes);
        if node.asks_too && nth == 0 {
            let ping = Value::dictionary([
                ("a", Value::dictionary([("id", Value::bytes(node.id))])),
                ("q", Value::bytes("ping")),
                ("t", Value::bytes("zz")),
                ("y", Value::bytes("q")),
            ]);
            self.send(&mut inner, to, ping.encode(), takes * 2, None, Vec::new());
        }
    }

    fn send(
        &self,
        inner: &mut Inner,
        from: SocketAddrV4,
        bytes: Vec<u8>,
        takes: Duration,
        answer: Option<(Asks, usize)>,
        hashes: Vec<HashOf>,
    ) {
        inner.sent += 1;
        inner.on_the_way.push(Reverse(Datagram {
            arrives_at: Instant::now() + takes,
            number: inner.sent,
            from,
            bytes,
            is_in_time: takes < self.query_timeout,
            answer,
            hashes,
        }));
        self.arrived.notify_one();
    }

    /// What this node says, and the hashes about which it says something.
    fn answer(
        &self,
        node: &Node,
        question: &Question,
        nth: usize,
        now: Duration,
    ) -> (Value, Vec<HashOf>) {
        let Scene {
            world, directory, ..
        } = &*self.scene;
        let mut answer = vec![("id", Value::bytes(node.id))];
        if let Some(target) = &question.target {
            let nodes = directory.closest(target, NODES).into_iter();
            let nodes = nodes.flat_map(|node| {
                let address = compact(self.scene.address_of_node(node));
                world.nodes[node].id.into_iter().chain(address)
            });
            answer.push(("nodes", Value::Bytes(nodes.collect())));
        }
        let knows = |hash: &HashOf| node.names.contains(hash) && !node.is_forgetful;
        let known = question.about.filter(knows);
        let mut hashes = Vec::new();
        match question.asks {
            Asks::Ping | Asks::FindNode => {}
            Asks::Sample => {
                let is_there = |hash: &&HashOf| {
                    world.torrents[hash.torrent].appears_at <= now && now < self.names_hashes_until
                };
                let there: Vec<_> = node.names.iter().filter(is_there).collect();
                hashes = (0..there.len().min(SAMPLES))
                    .map(|at| *there[(nth * SAMPLES + at) % there.len()])
                    .collect();
                let samples = hashes.iter().flat_map(|hash| directory.hash(*hash));
                answer.push(("samples", Value::Bytes(samples.collect())));
                answer.push(("num", number_of(there.len() as u64)));
                answer.push(("interval", number_of(world.interval.as_secs())));
            }
            Asks::GetPeers => {
                answer.push(("token", Value::bytes("token")));
                if let Some(hash) = known {
                    let peers = 0..world.torrents[hash.torrent].peers.len();
                    let peers = peers.map(|peer| directory.peer(hash.torrent, peer));
                    let peers =
                        peers.map(|peer| Value::bytes(compact(self.scene.address_of_peer(peer))));
                    answer.push(("values", Value::List(peers.collect())));
                    hashes = vec![hash];
                }
            }
            Asks::Scrape => {
                if let Some(hash) = known.filter(|_| !node.is_plain) {
                    let torrent = &world.torrents[hash.torrent];
                    answer.push(("BFsd", Value::bytes(filter_of(torrent.seeders))));
                    answer.push(("BFpe", Value::bytes(filter_of(torrent.leechers))));
                    hashes = vec![hash];
                }
            }
        }
        let answer = answer.into_iter();
        let answer = answer.map(|(key, value)| (key.as_bytes().to_vec(), value));
        (Value::Dictionary(answer.collect()), hashes)
    }

    /// The next datagram that is there by now, or when the next one will be.
    fn next(&self) -> Result<Datagram, Option<Instant>> {
        let mut inner = self.inner.lock().unwrap();
        match inner.on_the_way.peek() {
            Some(Reverse(datagram)) if datagram.arrives_at <= Instant::now() => {}
            Some(Reverse(datagram)) => return Err(Some(datagram.arrives_at)),
            None => return Err(None),
        }
        let Some(Reverse(datagram)) = inner.on_the_way.pop() else {
            unreachable!("it was there a moment ago");
        };
        let Some((asks, node)) = datagram.answer else {
            return Ok(datagram);
        };
        self.note(&mut inner, Event::Answered(asks, node));
        if datagram.is_in_time {
            let (seen, hashes) = (&mut inner.seen, datagram.hashes.iter().copied());
            match asks {
                Asks::Ping | Asks::FindNode => {}
                Asks::Sample => {
                    seen.hashes_given += hashes.len() as u64;
                    seen.named.extend(hashes);
                }
                Asks::Scrape => seen.has_counts.extend(hashes),
                Asks::GetPeers => {
                    let torrents = &self.scene.world.torrents;
                    let gives =
                        |hash: &HashOf| torrents[hash.torrent].peers.contains(&PeerDoes::Gives);
                    seen.has_a_peer.extend(hashes.filter(gives));
                }
            }
        }
        Ok(datagram)
    }

    /// Connects to a peer, if there is one.
    async fn connect(
        self: Arc<Self>,
        to: SocketAddrV4,
    ) -> Result<DuplexStream, DhtPeerWireMetaInfoRequesterError> {
        let (number, torrent, peer) = self.scene.peer_at(to).expect("a node has named this peer");
        self.note(&mut self.inner.lock().unwrap(), Event::Connects(number));
        let takes = self.scene.takes(Draws::Connection, number);
        match self.scene.world.torrents[torrent].peers[peer] {
            PeerDoes::Nothing => pending::<()>().await,
            PeerDoes::Refuses => {
                sleep(takes).await;
                let source = io::Error::from(io::ErrorKind::ConnectionRefused).into();
                return Err(DhtPeerWireMetaInfoRequesterError::Connect { peer: to, source });
            }
            _ => sleep(takes).await,
        }
        let (ours, theirs) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            // Two more ways there and back: the handshakes, and the metadata.
            sleep(2 * takes).await;
            // It ends when the crawler has hung up.
            let served = serve(&self.scene.world.torrents[torrent], peer, theirs).await;
            if let Ok(Served::Strange(what)) = served {
                let strange = format!("to peer {peer} of torrent {torrent}: {what}");
                self.inner.lock().unwrap().seen.strange.push(strange);
            }
        });
        Ok(ours)
    }
}

fn number_of(number: u64) -> Value {
    Value::Number(i64::try_from(number).expect("a small number"))
}

fn compact(address: SocketAddrV4) -> [u8; 6] {
    let [a, b, c, d] = address.ip().octets();
    let [high, low] = address.port().to_be_bytes();
    [a, b, c, d, high, low]
}

/// The socket of the crawler.
impl Ipv4UdpSocket for Network {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(SocketAddr::from(([198, 51, 100, 1], 3334)))
    }

    fn recv_from<'a>(
        &'a self,
        buffer: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        Box::pin(async move {
            loop {
                let arrived = self.arrived.notified();
                match self.next() {
                    Ok(Datagram { from, bytes, .. }) => {
                        buffer[..bytes.len()].copy_from_slice(&bytes);
                        return Ok((bytes.len(), from.into()));
                    }
                    Err(Some(at)) => tokio::select! {
                        biased;
                        () = arrived => {}
                        () = sleep_until(at) => {}
                    },
                    Err(None) => arrived.await,
                }
            }
        })
    }

    fn send_to<'a>(
        &'a self,
        datagram: &'a [u8],
        destination: SocketAddrV4,
    ) -> BoxFuture<'a, io::Result<usize>> {
        Box::pin(async move {
            self.hear(destination, datagram);
            Ok(datagram.len())
        })
    }
}

/// How the crawler asks a peer: the real protocol, over a stream of this network.
pub(super) struct Peers {
    pub network: Arc<Network>,
    pub real: DhtPeerWireMetaInfoRequester,
}

#[async_trait]
impl DhtMetaInfoRequester for Peers {
    async fn request(
        &self,
        info_hash: Id20,
        peer: SocketAddr,
    ) -> Result<DhtHeldInfo, RequestMetaInfoCollaboratorError> {
        let SocketAddr::V4(peer) = peer else {
            unreachable!("all peers have IPv4 addresses");
        };
        let network = &self.network;
        network.inner.lock().unwrap().seen.requests += 1;
        let connects = network.clone().connect(peer);
        let info = (self.real)
            .request_ipv4_with_connector(info_hash, peer, connects)
            .await?;
        let hash = network.scene.directory.find(info_hash.as_bytes());
        let hash = hash.expect("the hash is of this world");
        let mut inner = network.inner.lock().unwrap();
        network.note(&mut inner, Event::Has(hash.torrent));
        inner.seen.fetched.insert(hash);
        inner.seen.fetches += 1;
        Ok(info)
    }
}
