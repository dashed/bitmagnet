//! Which other nodes a lookup asks, if the one that named the hash has no peers for it.
//!
//! That node may have named the hash hours ago. Its reply names others that are closer to the
//! hash, and those are more likely to know who has it. `dht_closer_nodes.spock` has the rules.

use std::net::SocketAddr;

use bitmagnet_dht::{Door, InfoHash, NodeId, Reach, RoutingNode};

/// How many other nodes a lookup asks at most, one after the other, until one has peers.
/// Without a word it is none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DhtGetPeersMoreNodes(u8);

impl DhtGetPeersMoreNodes {
    /// One less than the eight nodes of an ordinary reply.
    pub(crate) const MOST: Self = Self(7);

    /// More than [`Self::MOST`] is that.
    #[must_use]
    pub(crate) fn new(nodes: usize) -> Self {
        u8::try_from(nodes).map_or(Self::MOST, |nodes| Self(nodes.min(Self::MOST.0)))
    }

    #[must_use]
    pub(crate) const fn get(self) -> usize {
        self.0 as usize
    }

    /// Where the nodes are that a reply names, and that say they are closer to the hash than
    /// the node at `asked` with `responder_id`, which has replied. The closest is first, and each
    /// address is there once.
    ///
    /// All that a node says can be false. So the number doesn't depend on it, and an address
    /// that nobody on the public IPv4 network has is left out through [`Door`].
    pub(crate) fn of(
        self,
        info_hash: InfoHash,
        asked: SocketAddr,
        responder_id: NodeId,
        reply_nodes: &[RoutingNode],
    ) -> Vec<SocketAddr> {
        if self.0 == 0 {
            return Vec::new();
        }
        let first_distance = distance(info_hash, responder_id);
        let mut closer: Vec<_> = reply_nodes
            .iter()
            .map(|node| (distance(info_hash, node.id), node.addr))
            .filter(|(its, _)| *its < first_distance)
            .collect();
        closer.sort_by_key(|(distance, _)| *distance);

        let door = Door::new(Reach::Public);
        let mut taken = vec![asked.ip().to_canonical()];
        let mut nodes = Vec::new();
        for (_, addr) in closer {
            if nodes.len() == self.get() {
                break;
            }
            let ip = addr.ip().to_canonical();
            if addr.port() != 0 && door.pass(addr).is_ok() && !taken.contains(&ip) {
                taken.push(ip);
                nodes.push(addr);
            }
        }
        nodes
    }
}

/// How far apart a torrent's hash and a node's ID are, in the order of the DHT.
fn distance(hash: InfoHash, node: NodeId) -> [u8; 20] {
    let (a, b) = (hash.as_bytes(), node.as_bytes());
    std::array::from_fn(|index| a[index] ^ b[index])
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use bitmagnet_campaign::prelude::{gens, Config};
    use bitmagnet_campaign::{assert_seen, Refusal, Seen};

    use super::*;

    fn hash_at(distance: u8) -> InfoHash {
        let mut bytes = [0; 20];
        bytes[19] = distance;
        InfoHash::from(bytes)
    }

    /// At this distance from the hash of 20 zeros.
    fn at(distance: u8) -> NodeId {
        let mut bytes = [0; 20];
        bytes[19] = distance;
        NodeId::from(bytes)
    }

    /// The nodes that a lookup asks after one at distance 9 has named these.
    fn asks(more: usize, named: &[(u8, &str)]) -> Vec<String> {
        let reply_nodes: Vec<_> = named
            .iter()
            .map(|&(distance, addr)| RoutingNode {
                id: at(distance),
                addr: addr.parse().unwrap(),
            })
            .collect();
        let first = "192.0.2.9:9".parse().unwrap();
        let nodes = DhtGetPeersMoreNodes::new(more).of(hash_at(0), first, at(9), &reply_nodes);
        nodes.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn the_closest_come_first_and_none_that_is_farther() {
        let named = [
            (10, "192.0.2.1:1"),
            (3, "192.0.2.2:2"),
            (9, "192.0.2.3:3"),
            (1, "192.0.2.4:4"),
            (8, "192.0.2.5:5"),
        ];
        assert_eq!(
            asks(7, &named),
            ["192.0.2.4:4", "192.0.2.2:2", "192.0.2.5:5"]
        );
        assert_eq!(asks(2, &named), ["192.0.2.4:4", "192.0.2.2:2"]);
        assert_eq!(asks(0, &named), [""; 0]);
        assert_eq!(asks(7, &[]), [""; 0]);
    }

    #[test]
    fn a_distance_counts_from_its_first_byte() {
        let far = |index: usize| {
            let mut bytes = [0xff; 20];
            bytes[..=index].fill(0);
            NodeId::from(bytes)
        };
        assert!(distance(hash_at(0), far(1)) < distance(hash_at(0), far(0)));
        assert_eq!(distance(hash_at(6), at(3)), distance(hash_at(0), at(5)));
    }

    #[test]
    fn each_address_is_there_once_whatever_its_port_and_its_form() {
        let named = [
            (1, "192.0.2.9:1"),
            (2, "192.0.2.1:1"),
            (3, "192.0.2.1:2"),
            (4, "[::ffff:192.0.2.1]:1"),
            (5, "192.0.2.2:1"),
        ];
        assert_eq!(asks(7, &named), ["192.0.2.1:1", "192.0.2.2:1"]);
    }

    #[test]
    fn an_address_that_nobody_on_the_internet_has_is_left_out() {
        let nowhere = [
            "0.0.0.0:1",
            "0.1.2.3:1",
            "10.0.0.1:1",
            "100.64.0.1:1",
            "100.127.255.255:1",
            "127.0.0.1:1",
            "169.254.0.1:1",
            "172.16.0.1:1",
            "192.0.0.1:1",
            "192.168.0.1:1",
            "198.18.0.1:1",
            "224.0.0.1:1",
            "240.0.0.1:1",
            "255.255.255.255:1",
            "192.0.2.1:0",
            "[::]:1",
            "[::1]:1",
            "[::ffff:10.0.0.1]:1",
            "[fc00::1]:1",
            "[fe80::1]:1",
            "[ff02::1]:1",
            "[2001:db8::1]:1",
        ];
        for addr in nowhere {
            assert_eq!(asks(7, &[(1, addr)]), [""; 0], "{addr}");
        }
        for addr in [
            "1.0.0.1:1",
            "100.63.255.255:1",
            "100.128.0.1:1",
            "172.32.0.1:1",
            "223.255.255.255:65535",
            "[::ffff:192.0.2.1]:1",
        ] {
            assert_eq!(asks(7, &[(1, addr)]), [addr], "{addr}");
        }
    }

    #[test]
    fn more_than_seven_is_seven() {
        for (nodes, are) in [
            (0, 0),
            (1, 1),
            (7, 7),
            (8, 7),
            (255, 7),
            (256, 7),
            (usize::MAX, 7),
        ] {
            assert_eq!(DhtGetPeersMoreNodes::new(nodes).get(), are, "{nodes}");
        }
        assert_eq!(DhtGetPeersMoreNodes::default().get(), 0);
    }

    /// What the choice has to be, said by hosts and distances. The closest place of each host
    /// that may be asked counts, and of those the closest hosts are asked.
    #[test]
    fn whatever_is_named_the_closest_hosts_are_asked() {
        const FIRST_HOST: u8 = 0;
        // Few distances and hosts, so that the same ones come up again.
        let node = (
            gens::int(0..=12_u8),
            gens::int(FIRST_HOST..=11_u8),
            gens::pick_from(vec!["", "", "", "::ffff:", "inside"]),
            gens::pick_from(vec![1, 1, 2, 0_u16]),
        );
        let config = Config::default()
            .name("closer_nodes_of_a_reply")
            .seed(20_261_225)
            .tests(5_000)
            .no_regressions();
        let case = (
            gens::vec(node).len(0..=24),
            gens::int(0..=12_u8),
            gens::int(0..=9_usize),
            (gens::int(0..=255_u8), gens::int(0..=19_usize)),
        );
        type Node = (u8, u8, &'static str, u16);
        type Case = (Vec<Node>, u8, usize, (u8, usize));
        let report =
            bitmagnet_campaign::run(&config, case, |(named, first, more, (hash, byte)): Case| {
                let info_hash = InfoHash::from([hash; 20]);
                let id = |distance: u8| {
                    let mut id = [hash; 20];
                    id[byte] ^= distance;
                    NodeId::from(id)
                };
                let addr = |host: u8, form: &str, port: u16| -> SocketAddr {
                    let ip = match form {
                        "inside" => format!("10.0.0.{host}"),
                        form => format!("{form}192.0.2.{host}"),
                    };
                    SocketAddr::new(ip.parse().unwrap(), port)
                };
                let mut closest = BTreeMap::new();
                for &(distance, host, form, port) in &named {
                    if distance < first && host != FIRST_HOST && form != "inside" && port != 0 {
                        let its = closest.entry(host).or_insert(distance);
                        *its = distance.min(*its);
                    }
                }
                let mut wanted: Vec<u8> = closest.values().copied().collect();
                wanted.sort_unstable();
                let hosts = wanted.len();
                wanted.truncate(more.min(7));

                let reply_nodes: Vec<_> = named
                    .iter()
                    .map(|&(distance, host, form, port)| RoutingNode {
                        id: id(distance),
                        addr: addr(host, form, port),
                    })
                    .collect();
                let asked = addr(FIRST_HOST, "", 1);
                let taken =
                    DhtGetPeersMoreNodes::new(more).of(info_hash, asked, id(first), &reply_nodes);

                // Each is one that was named, at the closest place of its host.
                let places: Option<Vec<(u8, u8)>> = taken
                    .iter()
                    .map(|&taken| {
                        let is_it = |&&(distance, host, form, port): &&Node| {
                            addr(host, form, port) == taken && closest.get(&host) == Some(&distance)
                        };
                        named.iter().find(is_it).map(|node| (node.0, node.1))
                    })
                    .collect();
                let is_right = places.is_some_and(|places| {
                    let (distances, hosts): (Vec<_>, BTreeSet<_>) = places.into_iter().unzip();
                    distances == wanted && hosts.len() == distances.len()
                });
                if !is_right {
                    return Err(Refusal::new(
                        "wrong closer nodes chosen",
                        format!("asks {taken:?}, at {wanted:?}"),
                    ));
                }
                let mut seen = Seen::nothing();
                seen.mark(
                    hosts > 7 && more >= 7 && taken.len() == 7,
                    "more than seven could be asked",
                );
                seen.mark(
                    hosts > taken.len() && !taken.is_empty(),
                    "more could be asked",
                );
                seen.mark(
                    hosts > 0 && hosts <= more && taken.len() == hosts,
                    "all that are closer are asked",
                );
                seen.mark(hosts == 0 && taken.is_empty(), "nobody is closer");
                Ok(seen)
            });
        assert_seen(
            &report,
            [
                ("more than seven could be asked", 20),
                ("more could be asked", 20),
                ("all that are closer are asked", 20),
                ("nobody is closer", 20),
            ],
        );
    }
}
