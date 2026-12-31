//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/dht_addresses.spock` with the
//! real code. `drive-dht-addresses.sh` starts it.
//!
//! What is real: the runtime with its socket, its client and its replies, the worker that asks nodes
//! and drops those that don't answer, the table, and [`Door`] with the connections of [`Passed`]. Somebody listens at each
//! address on this machine that a step names, and must hear nothing.
//!
//! No packet leaves this machine. All sockets are bound to it, so the system refuses to send from
//! them to a public address. That error shows that the address got as far as the socket.

use std::collections::BTreeMap;
use std::io::{self, BufRead as _, Write as _};
use std::net::{Ipv4Addr, Ipv6Addr, UdpSocket};
use std::num::NonZeroUsize;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::runtime::Runtime;

use super::*;
use crate::{
    dht_discovery_channel, ByteString, DhtClientError, DhtCrawlerTarget,
    DhtDiscoveredNodeFindWorker, DhtDiscoveredNodeRouteReceiver, DhtRuntime, DhtRuntimeConfig,
    DhtRuntimeControlledQueryError, KrpcMessage, MessageArgs, NodeId, QuerySendError, RoutingNode,
    TokioIpv4UdpError, TokioIpv4UdpWeakSendError,
};

/// Where the replies go. The test harness prints to stdout too, which spock reads.
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
/// What is wrong on purpose, or nothing.
const BUG: &str = "SPOCK_DRIVE_DHT_ADDRESSES";
const PLACES: [&str; 5] = ["Public", "Here", "HereInLong", "NoPort", "OnlyIpv6"];
const NODES: [&str; 2] = ["n", "m"];

/// It stays open for a whole run, and is asked whether somebody has connected.
#[expect(clippy::disallowed_types, reason = "the address stays taken")]
type Connections = std::net::TcpListener;

/// Hears each packet and each connection that comes to one address of this machine.
struct Listener {
    packets: UdpSocket,
    connections: Connections,
}

impl Listener {
    fn at(ip: Ipv4Addr) -> Self {
        // Another program may have the same port for the other protocol, so this can take a few tries.
        for _ in 0..100 {
            let packets = UdpSocket::bind((ip, 0)).unwrap();
            if let Ok(connections) = Connections::bind(packets.local_addr().unwrap()) {
                packets.set_nonblocking(true).unwrap();
                connections.set_nonblocking(true).unwrap();
                return Self {
                    packets,
                    connections,
                };
            }
        }
        panic!("no port is free for both");
    }

    fn port(&self) -> u16 {
        self.packets.local_addr().unwrap().port()
    }

    /// On one machine a packet is there as soon as it was sent, and so is a connection.
    fn has_heard(&self) -> bool {
        self.packets.recv_from(&mut [0; 2_048]).is_ok() || self.connections.accept().is_ok()
    }
}

/// One address that somebody has named.
struct Named {
    place: usize,
    addr: SocketAddr,
    listener: Option<Listener>,
}

struct Driver {
    bug: String,
    tokio: Runtime,
    dht: DhtRuntime,
    /// So many addresses were named. Each is another one, because of the limit for each address.
    named: u8,
    nodes: BTreeMap<usize, Named>,
    requests: usize,
    sent: [usize; PLACES.len()],
    refused: usize,
    public: usize,
    refused_last: Option<usize>,
    queries: usize,
    replies: usize,
}

fn node_id(number: usize) -> NodeId {
    NodeId::from([u8::try_from(number + 1).unwrap(); 20])
}

/// Whether the address got as far as the socket, and the system refused it there.
fn is_from_the_system(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::InvalidInput | io::ErrorKind::NetworkUnreachable
    )
}

impl Driver {
    fn start() -> Self {
        let bug = std::env::var(BUG).unwrap_or_default();
        let tokio = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let reach = match bug.as_str() {
            "asks-anybody" => Reach::Anybody,
            _ => Reach::default(),
        };
        let dht = tokio
            .block_on(DhtRuntime::start(DhtRuntimeConfig {
                bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
                query_timeout: Duration::from_millis(20),
                reach,
                ..DhtRuntimeConfig::default()
            }))
            .unwrap();
        Self {
            bug,
            tokio,
            dht,
            named: 0,
            nodes: BTreeMap::new(),
            requests: 0,
            sent: [0; PLACES.len()],
            refused: 0,
            public: 0,
            refused_last: None,
            queries: 0,
            replies: 0,
        }
    }

    fn new_address(&mut self, place: usize) -> Named {
        self.named += 1;
        let here = Ipv4Addr::new(127, 0, 1, self.named);
        let public = Ipv4Addr::new(192, 0, 2, self.named);
        let listener = matches!(PLACES[place], "Here" | "HereInLong").then(|| Listener::at(here));
        let port = listener.as_ref().map_or(6881, Listener::port);
        let addr = match PLACES[place] {
            "Public" => (public, port).into(),
            "Here" => (here, port).into(),
            "HereInLong" => (here.to_ipv6_mapped(), port).into(),
            "NoPort" => (public, 0).into(),
            _ => (Ipv6Addr::LOCALHOST, port).into(),
        };
        Named {
            place,
            addr,
            listener,
        }
    }

    /// `refused` is what the code said, or `None` if the address got as far as the socket.
    fn requested(&mut self, to: &Named, refused: Option<NotPublic>) {
        self.requests += 1;
        self.public += usize::from(PLACES[to.place] == "Public");
        let has_heard = to.listener.as_ref().is_some_and(Listener::has_heard);
        match refused {
            Some(NotPublic(addr)) => {
                assert_eq!(addr, to.addr);
                assert!(!has_heard, "refused, and sent all the same");
                self.refused += 1;
            }
            None => self.sent[to.place] += 1,
        }
        self.refused_last = None;
    }

    /// Each of the five kinds of queries has its turn. The table is left to the worker.
    fn query(&self, to: SocketAddr) -> Option<NotPublic> {
        let client = self.dht.client();
        let id = node_id(9);
        let hash = crate::InfoHash::from(*id.as_bytes());
        let error = self.tokio.block_on(async {
            match self.requests % 5 {
                0 => client.ping(to).await.unwrap_err(),
                1 => client.find_node(to, id).await.unwrap_err(),
                2 => client.get_peers(to, hash).await.unwrap_err(),
                3 => client.get_peers_scrape(to, hash).await.unwrap_err(),
                _ => client.sample_infohashes(to, id).await.unwrap_err(),
            }
        });
        match error {
            DhtRuntimeControlledQueryError::Refused(refused) => Some(refused),
            DhtRuntimeControlledQueryError::Query(DhtClientError::QuerySend(
                QuerySendError::Transport(TokioIpv4UdpWeakSendError::Transport(
                    TokioIpv4UdpError::SendIo { source, .. },
                )),
            )) if is_from_the_system(&source) => None,
            // It was sent, and nobody has answered.
            DhtRuntimeControlledQueryError::Query(DhtClientError::Timeout) => None,
            other => panic!("neither sent nor refused: {other}"),
        }
    }

    fn ask(&mut self, number: usize) {
        let to = self.nodes.remove(&number).expect("we know it");
        let node = RoutingNode {
            id: node_id(number),
            addr: to.addr,
        };
        let refused = self.query(to.addr);
        let is_refused = refused.is_some();

        if !(is_refused && self.bug == "keeps-who-is-refused") {
            let (queue, input) = DhtDiscoveredNodeRouteReceiver::test_channel(1);
            let (discovery, _discovered) = dht_discovery_channel(NonZeroUsize::MIN);
            let (worker, stats) = DhtDiscoveredNodeFindWorker::new(
                input,
                self.dht.client(),
                self.dht.table().clone(),
                discovery,
                DhtCrawlerTarget::new(node_id(9)),
            );
            self.tokio.block_on(async {
                queue.send(node).await.unwrap();
                drop(queue);
                worker.run(std::future::pending()).await;
            });
            assert_eq!(stats.snapshot().queries_failed, 1);
        }

        self.requested(&to, refused);
        if is_refused {
            self.refused_last = Some(number);
        }
        if self.dht.table().node_handle(node.id).is_some() {
            self.nodes.insert(number, to);
        }
    }

    fn connect(&mut self, place: usize) {
        let to = self.new_address(place);
        let reach = match self.bug.as_str() {
            "connects-to-anybody" => Reach::Anybody,
            _ => Reach::Public,
        };
        let door = Door::new(reach);
        let refused = match door.pass(to.addr) {
            Ok(passed) => self.tokio.block_on(async {
                let socket = TcpSocket::new_v4().unwrap();
                socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
                if let Err(error) = passed.connect_from(socket).await {
                    assert!(is_from_the_system(&error), "{error}");
                }
                None
            }),
            Err(refused) => Some(refused),
        };
        assert_eq!(door.refused(), u64::from(refused.is_some()));
        if self.bug == "refuses-everybody" {
            self.requested(&to, Some(NotPublic(to.addr)));
        } else {
            self.requested(&to, refused);
        }
    }

    fn is_asked(&mut self) {
        self.queries += 1;
        let asker = UdpSocket::bind((Ipv4Addr::new(127, 0, 2, self.queries as u8), 0)).unwrap();
        asker.set_nonblocking(true).unwrap();
        if self.bug != "answers-nobody" {
            asker.send_to(&a_ping(), self.dht.local_addr()).unwrap();
        }
        let is_answered = self.tokio.block_on(async {
            let asker = tokio::net::UdpSocket::from_std(asker).unwrap();
            let mut bytes = [0; 2_048];
            // Only a driver that is broken on purpose waits for so long.
            let limit = Duration::from_secs(if self.bug == "answers-nobody" { 1 } else { 20 });
            match tokio::time::timeout(limit, asker.recv_from(&mut bytes)).await {
                Ok(received) => {
                    let (length, from) = received.unwrap();
                    assert_eq!(from, self.dht.local_addr().into());
                    let reply = KrpcMessage::decode_inbound(&bytes[..length]).unwrap();
                    reply.response.is_some()
                }
                Err(_) => false,
            }
        });
        self.replies += usize::from(is_answered);
    }

    fn step(&mut self, action: &str, args: &[Value]) {
        let number = |names: &[&str], value: &Value| {
            let name = value.as_str().unwrap();
            names.iter().position(|known| *known == name).unwrap()
        };
        match action {
            "name" => {
                let node = number(&NODES, &args[0]);
                let named = self.new_address(number(&PLACES, &args[1]));
                self.dht.table().put_node(RoutingNode {
                    id: node_id(node),
                    addr: named.addr,
                });
                self.nodes.insert(node, named);
                self.refused_last = self.refused_last.filter(|last| *last != node);
            }
            "ask" => self.ask(number(&NODES, &args[0])),
            "connect" => self.connect(number(&PLACES, &args[0])),
            "is_asked" => self.is_asked(),
            _ => panic!("{action} is no step of the model"),
        }
    }

    fn state(&self) -> Value {
        for (number, named) in &self.nodes {
            let node = self.dht.table().node_handle(node_id(*number)).unwrap();
            let ip = node.addr().ip().to_canonical();
            assert_eq!(ip, named.addr.ip().to_canonical());
            assert_eq!(node.addr().port(), named.addr.port());
            let has_heard = named.listener.as_ref().is_some_and(Listener::has_heard);
            assert!(!has_heard, "nobody was to ask this node now");
        }
        let nodes: Vec<_> = (self.nodes.iter())
            .map(|(number, named)| json!([NODES[*number], PLACES[named.place]]))
            .collect();
        let sent: Vec<_> = PLACES.iter().zip(self.sent).collect();
        json!({
            "nodes": nodes,
            "requests": self.requests,
            "sent": sent,
            "refused": self.refused,
            "public": self.public,
            "refused_last": self.refused_last.map(|number| NODES[number]),
            "queries": self.queries,
            "replies": self.replies,
        })
    }
}

fn a_ping() -> Vec<u8> {
    let message = KrpcMessage {
        transaction_id: ByteString::new(b"tt"),
        message_type: ByteString::new(b"q"),
        query: ByteString::new(b"ping"),
        args: Some(MessageArgs {
            id: node_id(8),
            info_hash: None,
            target: None,
            token: ByteString::default(),
            port: None,
            implied_port: false,
            want: None,
            no_seed: 0,
            scrape: 0,
        }),
        response: None,
        error: None,
        observed_addr: None,
        read_only: false,
        client_id: ByteString::default(),
    };
    message.encode().unwrap()
}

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
    let mut driver = Driver::start();
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        match request["op"].as_str().unwrap() {
            "reset" => driver = Driver::start(),
            "step" => {
                let action = request["action"].as_str().unwrap();
                let args = request["args"].as_array().unwrap();
                driver.step(action.rsplit("::").next().unwrap(), args);
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        }
        writeln!(replies, "{}", json!({ "state": driver.state() })).unwrap();
    }
}
