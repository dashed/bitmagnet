//! Plays a world on real sockets, and writes down what arrives.
//!
//! Each node and peer has an address of its own, because a crawler limits how often it asks one
//! address. No socket is bound to all addresses, and nothing is sent to somebody who has not asked
//! first.

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::net::{SocketAddr, SocketAddrV4};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bitmagnet_crawler_network::{
    filter_of, Directory, Hash, HashOf, PeerDoes, Range, Speaks, Value, World,
};
use tokio::net::{TcpListener, UdpSocket};
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

use super::peer;

const NODES: usize = 8;
/// A crawler waits for four seconds.
const LATE: Duration = Duration::from_secs(6);

/// What a hash that nobody has starts with.
const RUMOUR: [u8; 12] = *b"nobody has: ";

/// A hash that no node has named before, and that no peer has. Both crawlers leave a node alone for
/// more than five minutes after an answer without a new hash. What appears in that time would be found
/// after the end of the test.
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
    /// When a node has named a hash for the first time.
    pub(crate) named: HashMap<HashOf, Duration>,
    /// What no crawler may send. A run in which something is here has failed.
    pub(crate) strange: Vec<String>,
    /// Who has asked the nodes.
    pub(crate) askers: BTreeSet<SocketAddr>,
}

impl Seen {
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

/// Where the nodes and the peers are.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Places {
    pub(crate) nodes: Range,
    pub(crate) peers: Range,
    /// Where packets vanish.
    pub(crate) nothing: Range,
}

pub(crate) struct Played {
    pub(crate) world: World,
    pub(crate) directory: Directory,
    places: Places,
    began: Instant,
    seen: Mutex<Seen>,
    /// How often each node was asked for its hashes.
    samples: Vec<AtomicUsize>,
    /// Since when each node has named the same hashes, and how often it has taken others before.
    named: Vec<Mutex<(Duration, usize)>>,
}

pub(crate) struct Network {
    pub(crate) played: Arc<Played>,
    /// They end with the network.
    _tasks: JoinSet<()>,
}

impl Network {
    /// Everybody listens when this returns.
    pub(crate) async fn start(world: World, places: Places) -> io::Result<Self> {
        let played = Arc::new(Played {
            directory: Directory::of(&world),
            samples: world.nodes.iter().map(|_| AtomicUsize::new(0)).collect(),
            named: world.nodes.iter().map(|_| Mutex::default()).collect(),
            world,
            places,
            began: Instant::now(),
            seen: Mutex::default(),
        });
        let mut tasks = JoinSet::new();
        for number in 0..played.world.nodes.len() {
            let socket = UdpSocket::bind(places.nodes.address(number)).await?;
            tasks.spawn(node(played.clone(), number, Arc::new(socket)));
        }
        let hosts = played.world.hosts.map_or(0, NonZeroUsize::get);
        for host in 0..hosts {
            let listener = TcpListener::bind(places.peers.address(host)).await?;
            tasks.spawn(host_of_many(played.clone(), listener));
        }
        let have_their_own = if hosts == 0 {
            &played.world.torrents[..]
        } else {
            &[]
        };
        for (torrent, is) in have_their_own.iter().enumerate() {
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
            _tasks: tasks,
        })
    }

    pub(crate) fn first_node(&self) -> SocketAddrV4 {
        self.played.places.nodes.address(0)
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

/// The first peer of each torrent that somebody asks for here.
async fn host_of_many(played: Arc<Played>, listener: TcpListener) {
    let mut open = JoinSet::new();
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            played.strange("a peer hears no more".to_owned());
            return;
        };
        while open.try_join_next().is_some() {}
        let played = played.clone();
        open.spawn(async move {
            let mut hello = [0; 48];
            // This only looks, so the peer reads it once more.
            loop {
                match stream.peek(&mut hello).await? {
                    0 => return Ok(()),
                    48 => break,
                    _ => sleep(Duration::from_millis(1)).await,
                }
            }
            let hash = hello[28..].try_into().expect("20 bytes");
            let Some(about) = played.directory.find(&hash) else {
                played.strange("to a peer: a hash of nobody".to_owned());
                return Ok(());
            };
            played.note(Event::Connects(about.torrent, 0));
            sleep(played.world.peer_takes).await;
            let torrent = &played.world.torrents[about.torrent];
            match peer::serve(torrent, 0, stream).await? {
                peer::Served::All => played.note(Event::Gave(about.torrent, 0)),
                peer::Served::Strange(what) => played.strange(format!("to a peer: {what}")),
                peer::Served::Less => {}
            }
            io::Result::Ok(())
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
        let Some(reply) = played.hear(number, datagram, from) else {
            continue;
        };
        questions += 1;
        let is = &played.world.nodes[number];
        if is.leaves_at.is_some_and(|at| at <= played.began.elapsed()) {
            continue;
        }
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
        let socket = socket.clone();
        let takes = if is.speaks == Speaks::Late {
            LATE
        } else {
            played.world.node_takes
        };
        let question = (is.asks_too && questions == 1).then(|| {
            let id = Value::dictionary([("id", Value::bytes(is.id))]);
            Value::dictionary([
                ("a", id),
                ("q", Value::bytes("ping")),
                ("t", Value::bytes("zz")),
                ("y", Value::bytes("q")),
            ])
            .encode()
        });
        tokio::spawn(async move {
            sleep(takes).await;
            for text in [Some(reply), question].into_iter().flatten() {
                // If the crawler has ended, nobody misses it.
                let _ = socket.send_to(&text, from).await;
            }
        });
    }
}

impl Played {
    fn address_of(&self, torrent: usize, peer: usize) -> SocketAddrV4 {
        let number = self.directory.peer(torrent, peer);
        match self.world.torrents[torrent].peers[peer] {
            PeerDoes::Nothing => self.places.nothing.address(number),
            _ => self.places.peers.address(number),
        }
    }

    fn note(&self, event: Event) {
        let at = self.began.elapsed();
        self.seen.lock().unwrap().events.push((at, event));
    }

    fn strange(&self, what: String) {
        self.seen.lock().unwrap().strange.push(what);
    }

    /// The question in a datagram, and what a good node says to it.
    fn hear(&self, node: usize, datagram: &[u8], from: SocketAddr) -> Option<Value> {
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
                if about.is_some() && self.world.nodes[node].is_mute {
                    return None;
                }
                let reply = self.answer(node, asks, about, &target);
                let y = Value::bytes("r");
                Some(Value::dictionary([
                    ("r", reply),
                    ("t", transaction),
                    ("y", y),
                ]))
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

    /// Which of its hashes a node names now. It takes others once its interval is over, and not before,
    /// however often somebody asks.
    fn turn(&self, node: usize, now: Duration) -> usize {
        let (since, turn) = &mut *self.named[node].lock().unwrap();
        if now.saturating_sub(*since) >= self.world.interval {
            (*since, *turn) = (now, *turn + 1);
        }
        *turn
    }

    fn answer(&self, node: usize, asks: Asks, about: Option<HashOf>, target: &Hash) -> Value {
        let is = &self.world.nodes[node];
        let mut answer = vec![("id", Value::bytes(is.id))];
        let all = self.world.nodes.len();
        let is_sample = usize::from(asks == Asks::Sample);
        let nth = self.samples[node].fetch_add(is_sample, Ordering::Relaxed);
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
            let World {
                names_at_once,
                new_at_once,
                ..
            } = self.world;
            let turn = self.turn(node, now);
            let names = (0..names_at_once.min(there.len())).flat_map(|n| {
                let name = *there[(turn * new_at_once + n) % there.len()];
                (self.seen.lock().unwrap().named.entry(name)).or_insert(now);
                self.directory.hash(name)
            });
            let rumour = (there.len() < names_at_once).then(|| a_rumour(node, nth));
            let names = names.chain(rumour.into_iter().flatten());
            answer.push(("samples", Value::Bytes(names.collect())));
            let count = i64::try_from(there.len()).expect("a count");
            answer.push(("num", Value::Number(count)));
            let interval = i64::try_from(self.world.interval.as_secs()).expect("a time");
            answer.push(("interval", Value::Number(interval)));
        }
        if let Some(about) = about.filter(|about| is.names.contains(about)) {
            answer.push(("token", Value::bytes("token")));
            let torrent = &self.world.torrents[about.torrent];
            if !is.is_forgetful && !torrent.peers.is_empty() {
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
        Value::Dictionary(answer.map(|(key, value)| (key.into(), value)).collect())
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
