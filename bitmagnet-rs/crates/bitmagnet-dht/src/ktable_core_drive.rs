//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/dht_table.spock` with the
//! real [`KTableCore`]. `drive-dht-table.sh` starts it.
//!
//! What is reported is read from the core after each call: both trees, both maps, and what is known
//! at each address. Other IDs fill one bucket of each tree, all but one place, so that the rule of
//! admission is the real one, with its real capacity.

use std::io::{BufRead as _, Write as _};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

use serde_json::{json, Value};

use super::*;
use crate::node_table::NODE_TABLE_CAPACITY;

/// Where the replies go. The test harness prints to stdout too, which spock reads.
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
/// MAX_PEERS of the model, and what is wrong on purpose, or nothing.
const SETUP: &str = "SPOCK_DRIVE_DHT_TABLE";

const ORIGIN: [u8; 20] = first_byte(0b0100_0000);
/// The first byte of the distance of the model's IDs to the origin. Number 1 has a bucket for itself.
/// The others are in one bucket, and none of them has one member that is nearest to it.
const DISTANCES: [u8; 5] = [0, 0b0010_0000, 0b1001_0000, 0b1010_0000, 0b1100_0000];
const IPS: [&str; 3] = ["a", "b", "c"];

const fn first_byte(byte: u8) -> [u8; 20] {
    let mut id = [0; 20];
    id[0] = byte;
    id
}

fn id(number: &Value) -> Id20 {
    let number = usize::try_from(number.as_u64().unwrap()).unwrap();
    Id20::from(first_byte(DISTANCES[number] ^ ORIGIN[0]))
}

/// The IDs that fill the bucket. All of them are closer to the origin than the model's.
fn others(filled: usize) -> impl Iterator<Item = Id20> {
    (1..=filled).map(|number| {
        let mut id = first_byte(0b1000_0000 ^ ORIGIN[0]);
        id[19] = u8::try_from(number).unwrap();
        Id20::from(id)
    })
}

/// One of the addresses is IPv6, with a scope.
fn addr(ip: &str, port: u64) -> SocketAddr {
    let port = 6881 + u16::try_from(port).unwrap();
    match ip {
        "a" => (Ipv4Addr::new(192, 0, 2, 1), port).into(),
        "c" => (Ipv4Addr::new(192, 0, 2, 2), port).into(),
        "b" => SocketAddrV6::new(Ipv6Addr::LOCALHOST, port, 7, 3).into(),
        _ => panic!("{ip} is no address"),
    }
}

fn answer(result: RoutingPutResult) -> &'static str {
    match result {
        RoutingPutResult::Accepted => "Accepted",
        RoutingPutResult::Rejected => "Rejected",
        RoutingPutResult::AlreadyExists => "AlreadyExists",
    }
}

fn dropped(there: bool) -> &'static str {
    if there {
        "Dropped"
    } else {
        "NotThere"
    }
}

fn place(addr: SocketAddr) -> Value {
    let port = addr.port() - 6881;
    match addr {
        SocketAddr::V6(_) => json!(["b", port]),
        SocketAddr::V4(at) if at.ip().octets()[3] == 1 => json!(["a", port]),
        SocketAddr::V4(_) => json!(["c", port]),
    }
}

struct Driver {
    core: KTableCore,
    /// So many of the others are in each tree.
    filled: usize,
    answer: &'static str,
    bug: String,
}

impl Driver {
    fn start() -> Self {
        let setup = std::env::var(SETUP).expect("the limit of the model");
        let mut setup = setup.split_whitespace();
        let max_peers = setup.next().unwrap().parse().unwrap();
        let bug = setup.next().unwrap_or_default().to_owned();
        let filled = NODE_TABLE_CAPACITY - if bug == "one-more-place" { 2 } else { 1 };
        let mut core = KTableCore::with_max_peers(Id20::from(ORIGIN), max_peers);
        for (number, id) in (0_u8..).zip(others(filled)) {
            let addr = (Ipv4Addr::new(198, 51, 100, number), 6881).into();
            assert_eq!(
                core.put_node(RoutingNode { id, addr }),
                RoutingPutResult::Accepted
            );
            assert_eq!(core.put_hash(id, &[]), RoutingPutResult::Accepted);
        }
        Self {
            core,
            filled,
            answer: "Nothing",
            bug,
        }
    }

    fn step(&mut self, action: &str, args: &[Value]) {
        let ip = |value: &Value| value.as_str().unwrap().to_owned();
        self.answer = match action {
            "put_node" | "put_hash" if self.bug == "refuses-everything" => "Rejected",
            "put_node" => {
                let addr = addr(&ip(&args[1][0]), args[1][1].as_u64().unwrap());
                let node = RoutingNode {
                    id: id(&args[0]),
                    addr,
                };
                answer(self.core.put_node(node))
            }
            "drop_node" => {
                let id = id(&args[0]);
                let was = self.core.node(id);
                let there = self.core.drop_node(id);
                if self.bug == "still-known" && there {
                    let key = ReverseAddress::from_socket_addr(was.unwrap().addr);
                    self.core.reverse.entry(key).or_default().peer_id = id;
                }
                if self.bug == "still-in-the-tree" && there {
                    self.core.nodes.parts().0.put(id);
                }
                dropped(there)
            }
            "drop_addr" => {
                // The port says nothing.
                dropped(self.core.drop_addr(addr(&ip(&args[0]), 9)))
            }
            "put_hash" => {
                let mut peers: Vec<_> = args[1]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|peer| KTableHashPeer {
                        addr: addr(&ip(&peer[0]), peer[1].as_u64().unwrap()),
                    })
                    .collect();
                let id = id(&args[0]);
                if self.bug == "first-peer-only" {
                    peers.truncate(1);
                }
                if self.bug == "newest-goes" {
                    if let Some(entry) = self.core.hashes.get_mut(&id) {
                        entry.peers.reverse();
                    }
                }
                answer(self.core.put_hash(id, &peers))
            }
            _ => panic!("{action} is no step of the model"),
        };
    }

    fn state(&mut self) -> Value {
        let numbers = || (0..DISTANCES.len()).map(|number| (number, id(&json!(number))));
        let filled = self.filled;

        let (tree, map) = self.core.nodes.parts();
        let node_tree: Vec<_> = numbers()
            .filter(|(_, id)| tree.contains(*id))
            .map(|(number, _)| number)
            .collect();
        assert_eq!(tree.count(), filled + node_tree.len());
        assert!(others(filled).all(|id| tree.contains(id) && map.contains_key(&id)));
        let in_map: Vec<_> = numbers()
            .filter_map(|(number, id)| Some((number, *map.get(&id)?)))
            .collect();
        let core = &self.core;
        assert!(others(filled).all(|id| core.hash(id).is_some()));
        assert_eq!(core.node_count(), filled + in_map.len());
        // `node` goes through the tree, and stops the program if the tree has more than the map.
        if in_map.iter().map(|(number, _)| number).eq(&node_tree) {
            for (number, id) in numbers() {
                let there = in_map.iter().find(|(other, _)| *other == number);
                assert_eq!(core.node(id), there.map(|(_, node)| *node));
            }
        }
        let nodes: Vec<_> = in_map
            .iter()
            .map(|(number, node)| json!([number, place(node.addr)]))
            .collect();

        let hash_tree: Vec<_> = numbers()
            .filter(|(_, id)| core.hash_routing.contains(*id))
            .map(|(number, _)| number)
            .collect();
        assert_eq!(core.hash_routing.count(), filled + hash_tree.len());
        let hashes: Vec<_> = numbers()
            .filter_map(|(number, id)| {
                // In the order in which they go. What `hash` returns is sorted.
                let peers = core.hashes.get(&id)?.peers.iter();
                let peers: Vec<_> = peers.map(|peer| place(peer.addr)).collect();
                assert_eq!(core.hash(id)?.peers.len(), peers.len());
                Some(json!([number, peers]))
            })
            .collect();
        assert_eq!(core.hash_count(), filled + hashes.len());

        let number_of = |wanted: Id20| numbers().find(|(_, id)| *id == wanted).unwrap().0;
        let known: Vec<_> = IPS
            .into_iter()
            .filter_map(|ip| {
                let info = core.reverse_info(addr(ip, 9))?;
                let hashes: Vec<_> = info.hashes.into_iter().map(number_of).collect();
                let node = info.peer_id.map(number_of);
                Some(json!([ip, { "node": node, "hashes": hashes }]))
            })
            .collect();
        assert_eq!(core.reverse_address_count(), known.len());

        json!({
            "node_tree": node_tree,
            "nodes": nodes,
            "hash_tree": hash_tree,
            "hashes": hashes,
            "known": known,
            "answer": self.answer,
        })
    }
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
