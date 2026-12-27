use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};

use crate::{Id20, NodeTable, RoutingNode, RoutingPutResult, RoutingTree};

pub const HASH_TABLE_CAPACITY: usize = 80;

/// How many peers the table holds for one hash at most.
///
/// A reply names all of them. With IPv6 addresses each takes 21 bytes, so that
/// the reply stays below 1,280 bytes, and is never sent in pieces.
pub(crate) const MAX_HASH_PEERS: usize = 50;

/// One peer address stored for an info hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KTableHashPeer {
    pub addr: SocketAddr,
}

/// A current info-hash entry. Peer order is deterministic here even though
/// the Go map exposed by `Hash.Peers` has no iteration-order contract.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KTableHash {
    pub id: Id20,
    pub peers: Vec<KTableHashPeer>,
}

/// Go's `GetHashOrClosestNodes` result without an invalid nil-hash state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KTableHashLookup {
    Found(KTableHash),
    ClosestNodes(Vec<RoutingNode>),
}

/// A deterministic projection of one shared reverse-address entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KTableReverseInfo {
    /// `None` includes Go's all-zero-ID sentinel, even if a zero-ID node
    /// caused the entry to be created by a duplicate update.
    pub peer_id: Option<Id20>,
    pub hashes: Vec<Id20>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ReverseAddress {
    V4(Ipv4Addr),
    V6 { ip: Ipv6Addr, scope_id: u32 },
}

impl ReverseAddress {
    fn from_socket_addr(addr: SocketAddr) -> Self {
        match addr {
            SocketAddr::V4(addr) => Self::V4(*addr.ip()),
            SocketAddr::V6(addr) => Self::V6 {
                ip: *addr.ip(),
                scope_id: addr.scope_id(),
            },
        }
    }
}

#[derive(Debug, Default)]
struct ReverseInfo {
    // Go uses the all-zero ID as the absence sentinel.
    peer_id: Id20,
    hashes: HashSet<Id20>,
}

/// The current-state node and hash keyspaces plus Go's shared reverse-address
/// index.
///
/// This intentionally preserves the production implementation's observable
/// reverse-map behavior. A newly accepted node is not indexed until a
/// duplicate put updates it. Reverse identity ignores ports, while changing a
/// node's full address or dropping a node removes the entire shared entry,
/// including hash associations. Those surprising rules are parity, not a
/// recommended general-purpose index design.
#[derive(Debug)]
pub struct KTableCore {
    origin: Id20,
    nodes: NodeTable,
    /// Each hash with its peers, one for an address. It begins with the one that we haven't heard of
    /// for the longest, which is the first to go. One that announces itself again moves to the end.
    hashes: RoutingTree<Vec<KTableHashPeer>>,
    reverse: HashMap<ReverseAddress, ReverseInfo>,
    max_peers: usize,
}

impl KTableCore {
    #[must_use]
    pub fn new(origin: Id20) -> Self {
        Self::with_max_peers(origin, MAX_HASH_PEERS)
    }

    /// A table for at most `max_peers` peers of each hash.
    fn with_max_peers(origin: Id20, max_peers: usize) -> Self {
        Self {
            origin,
            nodes: NodeTable::new(origin),
            hashes: RoutingTree::new(origin, HASH_TABLE_CAPACITY, true),
            reverse: HashMap::new(),
            max_peers,
        }
    }

    #[must_use]
    pub const fn origin(&self) -> Id20 {
        self.origin
    }

    #[must_use]
    pub fn node_count(&self) -> usize {
        self.nodes.count()
    }

    #[must_use]
    pub fn hash_count(&self) -> usize {
        self.hashes.count()
    }

    #[must_use]
    pub fn reverse_address_count(&self) -> usize {
        self.reverse.len()
    }

    #[must_use]
    pub fn reverse_info(&self, addr: SocketAddr) -> Option<KTableReverseInfo> {
        self.reverse
            .get(&ReverseAddress::from_socket_addr(addr))
            .map(|info| {
                let mut hashes = info.hashes.iter().copied().collect::<Vec<_>>();
                hashes.sort_unstable();
                KTableReverseInfo {
                    peer_id: (info.peer_id != Id20::ZERO).then_some(info.peer_id),
                    hashes,
                }
            })
    }

    #[must_use]
    pub fn node(&self, id: Id20) -> Option<RoutingNode> {
        self.nodes.get(id)
    }

    pub fn put_node(&mut self, node: RoutingNode) -> RoutingPutResult {
        let node = RoutingNode {
            addr: normalize_socket_addr(node.addr),
            ..node
        };
        let previous = self.node(node.id);
        let result = self.nodes.put(node);
        let Some(previous) = previous else {
            // Go's accepted-node factory deliberately does not populate the
            // reverse map. Rejected puts likewise have no side effect.
            return result;
        };
        if previous.addr != node.addr {
            self.reverse
                .remove(&ReverseAddress::from_socket_addr(previous.addr));
        }
        self.reverse
            .entry(ReverseAddress::from_socket_addr(node.addr))
            .or_default()
            .peer_id = node.id;
        result
    }

    pub fn drop_node(&mut self, id: Id20) -> bool {
        let Some(node) = self.node(id) else {
            return false;
        };
        if !self.nodes.drop(id) {
            return false;
        }
        self.reverse
            .remove(&ReverseAddress::from_socket_addr(node.addr));
        true
    }

    /// Drop the node currently indexed for the address's IP and scope. The
    /// supplied port and IPv6 flowinfo do not participate in reverse identity.
    pub fn drop_addr(&mut self, addr: SocketAddr) -> bool {
        let key = ReverseAddress::from_socket_addr(addr);
        let Some(peer_id) = self.reverse.get(&key).map(|info| info.peer_id) else {
            return false;
        };
        if peer_id == Id20::ZERO {
            return false;
        }
        self.drop_node(peer_id)
    }

    #[must_use]
    pub(crate) fn node_id_for_addr(&self, addr: SocketAddr) -> Option<Id20> {
        let peer_id = self
            .reverse
            .get(&ReverseAddress::from_socket_addr(addr))?
            .peer_id;
        (peer_id != Id20::ZERO).then_some(peer_id)
    }

    pub(crate) fn hashes_by_id(&self) -> Vec<KTableHash> {
        let mut hashes = self.hashes.all();
        hashes.sort_unstable_by_key(|(id, _)| *id);
        hashes
            .into_iter()
            .map(|(id, peers)| sorted_hash(id, peers))
            .collect()
    }

    pub fn put_hash(&mut self, id: Id20, peers: &[KTableHashPeer]) -> RoutingPutResult {
        let result = self.hashes.put(id, Vec::new());
        let Some(there) = self.hashes.get_mut(id) else {
            return result;
        };
        let told = peers.iter().map(|peer| KTableHashPeer {
            addr: normalize_socket_addr(peer.addr),
        });
        // IP-only identity makes the last port in this update win while
        // updates accumulate addresses not present in the new input.
        let told = last_of_each(told, self.max_peers, is_same_host);
        let known = there.iter().chain(&told).copied();
        let kept = last_of_each(known, self.max_peers, is_same_host);
        for peer in &told {
            let key = ReverseAddress::from_socket_addr(peer.addr);
            self.reverse.entry(key).or_default().hashes.insert(id);
        }
        for known in std::mem::replace(there, kept) {
            if there.iter().any(|peer| is_same_host(peer, &known)) {
                continue;
            }
            let key = ReverseAddress::from_socket_addr(known.addr);
            if let Entry::Occupied(mut info) = self.reverse.entry(key) {
                info.get_mut().hashes.remove(&id);
                if info.get().hashes.is_empty() && info.get().peer_id == Id20::ZERO {
                    info.remove();
                }
            }
        }
        result
    }

    #[must_use]
    pub fn hash(&self, id: Id20) -> Option<KTableHash> {
        self.hashes.get(id).map(|peers| sorted_hash(id, peers))
    }

    #[must_use]
    pub fn closest_nodes(&self, id: Id20) -> Vec<RoutingNode> {
        self.nodes.closest(id)
    }

    #[must_use]
    pub fn get_hash_or_closest_nodes(&self, id: Id20) -> KTableHashLookup {
        match self.hash(id) {
            Some(hash) => KTableHashLookup::Found(hash),
            None => KTableHashLookup::ClosestNodes(self.closest_nodes(id)),
        }
    }

    /// Preserve the order, duplicates, and full socket representation of each
    /// unknown input. Only IP family/address and IPv6 scope determine whether
    /// the shared reverse map knows an input; its port and flowinfo are ignored.
    #[must_use]
    pub fn filter_known_addrs(&self, addrs: &[SocketAddr]) -> Vec<SocketAddr> {
        addrs
            .iter()
            .copied()
            .filter(|addr| {
                !self
                    .reverse
                    .contains_key(&ReverseAddress::from_socket_addr(*addr))
            })
            .collect()
    }

    #[cfg(test)]
    fn assert_invariants(&self) {
        let hashes = self.hashes.all();
        assert_eq!(hashes.len(), self.hashes.count());
        for (_, peers) in hashes {
            assert!(peers.len() <= self.max_peers);
            let hosts = peers
                .iter()
                .map(|peer| ReverseAddress::from_socket_addr(peer.addr));
            assert_eq!(hosts.collect::<HashSet<_>>().len(), peers.len());
        }
    }
}

fn sorted_hash(id: Id20, peers: &[KTableHashPeer]) -> KTableHash {
    let mut peers = peers.to_vec();
    peers.sort_by_key(|peer| peer.addr.to_string());
    KTableHash { id, peers }
}

/// Whether two peers are at one IP address, whatever their ports are.
fn is_same_host(one: &KTableHashPeer, other: &KTableHashPeer) -> bool {
    ReverseAddress::from_socket_addr(one.addr) == ReverseAddress::from_socket_addr(other.addr)
}

/// The last `limit` of the items in their order, each of them once, at its last place. They are
/// read from the end, so each is only compared with those that stay.
fn last_of_each<T>(
    items: impl DoubleEndedIterator<Item = T>,
    limit: usize,
    mut is_same: impl FnMut(&T, &T) -> bool,
) -> Vec<T> {
    let mut kept = Vec::new();
    for item in items.rev() {
        if kept.len() == limit {
            break;
        }
        if !kept.iter().any(|later| is_same(later, &item)) {
            kept.push(item);
        }
    }
    kept.reverse();
    kept
}

fn normalize_socket_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V4(addr) => SocketAddr::V4(addr),
        SocketAddr::V6(addr) => SocketAddr::V6(SocketAddrV6::new(
            *addr.ip(),
            addr.port(),
            0,
            addr.scope_id(),
        )),
    }
}

#[cfg(test)]
#[path = "ktable_core_drive.rs"]
mod drive;

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use bitmagnet_campaign::prelude::*;
    use bitmagnet_campaign::{assert_seen, Refusal, Seen};

    use super::*;

    fn id(last: u8) -> Id20 {
        let mut bytes = [0; 20];
        bytes[19] = last;
        Id20::from_slice(&bytes).unwrap()
    }

    #[test]
    fn flowinfo_is_ignored_but_mapped_and_scoped_identities_remain_distinct() {
        let mut core = KTableCore::new(Id20::ZERO);
        let native = SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 1, 77, 7));
        let mapped = SocketAddr::V6(SocketAddrV6::new(
            Ipv4Addr::new(192, 0, 2, 1).to_ipv6_mapped(),
            2,
            88,
            0,
        ));
        assert_eq!(
            core.put_hash(
                id(1),
                &[
                    KTableHashPeer { addr: native },
                    KTableHashPeer { addr: mapped },
                ],
            ),
            RoutingPutResult::Accepted
        );
        let native_alias = SocketAddr::V6(SocketAddrV6::new(
            "fe80::1".parse().unwrap(),
            65535,
            u32::MAX,
            7,
        ));
        let plain_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)), 2);
        assert!(core.filter_known_addrs(&[native_alias]).is_empty());
        assert_eq!(core.filter_known_addrs(&[plain_v4]), vec![plain_v4]);
        let peers = core.hash(id(1)).unwrap().peers;
        assert!(peers.contains(&KTableHashPeer {
            addr: normalize_socket_addr(native),
        }));
        core.assert_invariants();
    }

    fn peer(n: u32) -> KTableHashPeer {
        KTableHashPeer {
            addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::from(0x0100_0000 + n)), 6881),
        }
    }

    fn host_of(peer: &KTableHashPeer) -> u32 {
        match peer.addr.ip() {
            IpAddr::V4(ip) => u32::from(ip) - 0x0100_0000,
            IpAddr::V6(ip) => panic!("{ip} is none of these"),
        }
    }

    #[test]
    fn a_hash_keeps_the_peers_of_which_we_heard_last() {
        let limit = u32::try_from(MAX_HASH_PEERS).unwrap();
        // The first peer comes again and again, with all the others in between.
        let told = (0..3 * limit)
            .flat_map(|n| std::iter::once(n).chain((n % 10 == 9).then_some(0)))
            .map(peer)
            .collect::<Vec<_>>();
        for at_once in [1, told.len()] {
            let mut core = KTableCore::new(Id20::ZERO);
            for peers in told.chunks(at_once) {
                core.put_hash(id(1), peers);
            }
            let mut want = (2 * limit + 1..3 * limit)
                .chain([0])
                .map(peer)
                .collect::<Vec<_>>();
            want.sort_by_key(|peer| peer.addr.to_string());
            assert_eq!(core.hash(id(1)).unwrap().peers, want);
            assert_eq!(core.reverse_address_count(), MAX_HASH_PEERS);
            core.assert_invariants();
        }
    }

    /// The number of an IP address, and a port.
    type Told = (u32, u16);

    #[derive(Clone, Debug)]
    struct Case {
        limit: usize,
        /// Which hash, and its peers.
        puts: Vec<(u8, Vec<Told>)>,
    }

    fn case(g: &mut Source) -> Case {
        let hosts = g.int(1..=12u32);
        let puts = g.int(1..=6usize);
        Case {
            limit: g.int(1..=6usize),
            puts: (0..puts)
                .map(|_| {
                    let told = g.int(0..=20usize);
                    let told = (0..told)
                        .map(|_| (g.int(0..hosts), g.int(1..=3u16)))
                        .collect();
                    (g.int(1..=2u8), told)
                })
                .collect(),
        }
    }

    /// Puts one peer after the other at the end of the list, and then takes away those that are too
    /// many.
    fn one_by_one(list: &mut Vec<Told>, told: &[Told], limit: usize) {
        for peer in told {
            list.retain(|known| known.0 != peer.0);
            list.push(*peer);
        }
        list.drain(..list.len().saturating_sub(limit));
    }

    // A different port on a known host refreshes that peer. Count a new host only if it stays
    // beside a host kept from an earlier announcement and absent from this one.
    fn kept_old_and_new(before: &[Told], told: &[Told], kept: &HashSet<u32>) -> bool {
        let kept_only_from = |these: &[Told], others: &[Told]| {
            these.iter().any(|(host, _)| {
                kept.contains(host) && !others.iter().any(|(other, _)| other == host)
            })
        };
        kept_only_from(told, before) && kept_only_from(before, told)
    }

    #[test]
    fn refreshing_a_peer_does_not_count_as_adding_one() {
        let kept = HashSet::from([1, 2]);
        let both = &[(1, 1), (2, 1)];
        assert!(!kept_old_and_new(both, &[(1, 2)], &kept));
        assert!(!kept_old_and_new(both, &[], &kept));
        assert!(!kept_old_and_new(&[], both, &kept));
        assert!(!kept_old_and_new(&[(1, 1)], both, &kept));
        assert!(!kept_old_and_new(&[(1, 1)], &[(2, 2)], &HashSet::from([2])));
        assert!(kept_old_and_new(&[(1, 1)], &[(2, 2)], &kept));
    }

    #[test]
    fn many_peers_at_once_are_the_same_as_one_by_one() {
        let config = Config::default()
            .name("peers_of_a_hash")
            .seed(20_261_225)
            .tests(3_000)
            .no_regressions();
        let report = bitmagnet_campaign::run(&config, case, |Case { limit, puts }| {
            let mut seen = Seen::nothing();
            let mut core = KTableCore::with_max_peers(Id20::ZERO, limit);
            let mut want: HashMap<u8, Vec<Told>> = HashMap::new();
            for (hash, told) in puts {
                let peers: Vec<_> = told
                    .iter()
                    .map(|(host, port)| {
                        let mut peer = peer(*host);
                        peer.addr.set_port(*port);
                        peer
                    })
                    .collect();
                core.put_hash(id(hash), &peers);
                let list = want.entry(hash).or_default();
                let kept = core.hashes.get(id(hash)).unwrap().iter().map(host_of);
                let kept: HashSet<u32> = kept.collect();
                seen.mark(kept.len() < told.len(), "fewer kept than it was told");
                seen.mark(
                    kept_old_and_new(list, &told, &kept),
                    "a new peer beside one from before",
                );
                one_by_one(list, &told, limit);

                let mut known: HashMap<u32, HashSet<Id20>> = HashMap::new();
                for (hash, list) in &want {
                    let peers = core.hashes.get(id(*hash)).unwrap().iter();
                    let peers = peers.map(|peer| (host_of(peer), peer.addr.port()));
                    let peers: Vec<_> = peers.collect();
                    if peers != *list {
                        let shown = format!("{peers:?}, not {list:?}");
                        return Err(Refusal::new("a hash has other peers", shown));
                    }
                    for (host, _) in list {
                        known.entry(*host).or_default().insert(id(*hash));
                    }
                }
                assert_eq!(core.reverse_address_count(), known.len());
                for (host, hashes) in known {
                    let info = core.reverse_info(peer(host).addr).unwrap();
                    assert_eq!(info.hashes.into_iter().collect::<HashSet<_>>(), hashes);
                }
                core.assert_invariants();
            }
            Ok(seen)
        });
        assert_seen(
            &report,
            [
                ("fewer kept than it was told", 1),
                ("a new peer beside one from before", 1),
            ],
        );
    }

    #[test]
    fn each_peer_is_only_compared_with_those_that_stay() {
        const TOLD: u32 = 1_000;
        let limit = u32::try_from(MAX_HASH_PEERS).unwrap();
        for (hosts, most) in [(TOLD, limit * limit), (limit - 1, limit * TOLD), (1, TOLD)] {
            let mut compared = 0;
            let peers = (0..TOLD).map(|n| peer(n % hosts));
            let kept = last_of_each(peers, MAX_HASH_PEERS, |one, other| {
                compared += 1;
                is_same_host(one, other)
            });
            assert_eq!(u32::try_from(kept.len()).unwrap(), limit.min(hosts));
            assert!(compared <= most, "{hosts} hosts, {compared} comparisons");
        }
    }

    #[test]
    fn a_replaced_peer_stays_known_for_what_else_it_has() {
        let mut core = KTableCore::new(Id20::ZERO);
        let limit = u32::try_from(MAX_HASH_PEERS).unwrap();
        let (at_other, at_node) = (peer(limit), peer(limit + 1));
        core.put_hash(id(2), &[at_other]);
        for _ in 0..2 {
            core.put_node(RoutingNode {
                id: id(3),
                addr: at_node.addr,
            });
        }
        core.put_hash(id(1), &[at_other, at_node]);
        for n in 0..limit {
            core.put_hash(id(1), &[peer(n)]);
        }
        let info = |peer: KTableHashPeer| core.reverse_info(peer.addr).unwrap();
        assert_eq!(info(at_other).hashes, [id(2)]);
        assert_eq!(info(at_node).hashes, []);
        assert_eq!(info(at_node).peer_id, Some(id(3)));
        core.assert_invariants();
    }

    #[test]
    fn rejected_hash_put_cannot_mutate_reverse_or_payload_state() {
        let mut core = KTableCore::new(Id20::ZERO);
        assert_eq!(
            core.put_hash(
                Id20::ZERO,
                &[KTableHashPeer {
                    addr: "192.0.2.1:1".parse().unwrap(),
                }],
            ),
            RoutingPutResult::Rejected
        );
        assert_eq!(core.hash_count(), 0);
        assert_eq!(core.reverse_address_count(), 0);
        core.assert_invariants();
    }
}
