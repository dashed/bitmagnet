use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};

use crate::{InfoHash, NodeId, NodeTable, RoutingNode, RoutingPutResult};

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
    pub id: InfoHash,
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
    pub peer_id: Option<NodeId>,
    pub hashes: Vec<InfoHash>,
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
    peer_id: NodeId,
    hashes: HashSet<InfoHash>,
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
    origin: NodeId,
    nodes: NodeTable,
    /// Each hash with its peers, one for an address. It begins with the one that we haven't heard of
    /// for the longest, which is the first to go. One that announces itself again moves to the end.
    hashes: bitmagnet_routing_tree::RoutingTree<Vec<KTableHashPeer>>,
    reverse: HashMap<ReverseAddress, ReverseInfo>,
    max_peers: usize,
}

impl KTableCore {
    #[must_use]
    pub fn new(origin: NodeId) -> Self {
        Self::with_max_peers(origin, MAX_HASH_PEERS)
    }

    /// A table for at most `max_peers` peers of each hash.
    fn with_max_peers(origin: NodeId, max_peers: usize) -> Self {
        Self {
            origin,
            nodes: NodeTable::new(origin),
            hashes: bitmagnet_routing_tree::RoutingTree::new(
                *origin.as_bytes(),
                HASH_TABLE_CAPACITY,
                true,
            ),
            reverse: HashMap::new(),
            max_peers,
        }
    }

    #[must_use]
    pub const fn origin(&self) -> NodeId {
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
                    peer_id: (info.peer_id != NodeId::ZERO).then_some(info.peer_id),
                    hashes,
                }
            })
    }

    #[must_use]
    pub fn node(&self, id: NodeId) -> Option<RoutingNode> {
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

    pub fn drop_node(&mut self, id: NodeId) -> bool {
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
        if peer_id == NodeId::ZERO {
            return false;
        }
        self.drop_node(peer_id)
    }

    #[must_use]
    pub(crate) fn node_id_for_addr(&self, addr: SocketAddr) -> Option<NodeId> {
        let peer_id = self
            .reverse
            .get(&ReverseAddress::from_socket_addr(addr))?
            .peer_id;
        (peer_id != NodeId::ZERO).then_some(peer_id)
    }

    pub(crate) fn hashes_by_id(&self) -> Vec<KTableHash> {
        let mut hashes = self
            .hashes
            .all()
            .into_iter()
            .map(|(id, peers)| (InfoHash::from(id), peers))
            .collect::<Vec<_>>();
        hashes.sort_unstable_by_key(|(id, _)| *id);
        hashes
            .into_iter()
            .map(|(id, peers)| sorted_hash(id, peers))
            .collect()
    }

    pub fn put_hash(&mut self, id: InfoHash, peers: &[KTableHashPeer]) -> RoutingPutResult {
        let result = self.hashes.put(*id.as_bytes(), Vec::new());
        let Some(there) = self.hashes.get_mut(*id.as_bytes()) else {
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
                if info.get().hashes.is_empty() && info.get().peer_id == NodeId::ZERO {
                    info.remove();
                }
            }
        }
        result
    }

    #[must_use]
    pub fn hash(&self, id: InfoHash) -> Option<KTableHash> {
        self.hashes
            .get(*id.as_bytes())
            .map(|peers| sorted_hash(id, peers))
    }

    #[must_use]
    pub fn closest_nodes(&self, id: NodeId) -> Vec<RoutingNode> {
        self.nodes.closest(id)
    }

    #[must_use]
    pub fn get_hash_or_closest_nodes(&self, id: InfoHash) -> KTableHashLookup {
        match self.hash(id) {
            Some(hash) => KTableHashLookup::Found(hash),
            None => KTableHashLookup::ClosestNodes(self.nodes.closest_to_hash(id)),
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

fn sorted_hash(id: InfoHash, peers: &[KTableHashPeer]) -> KTableHash {
    let mut peers = peers.to_vec();
    peers.sort_by_key(|peer| peer.addr.to_string());
    KTableHash { id, peers }
}

/// Whether two peers are at one IP address, whatever their ports are.
fn is_same_host(one: &KTableHashPeer, other: &KTableHashPeer) -> bool {
    ReverseAddress::from_socket_addr(one.addr) == ReverseAddress::from_socket_addr(other.addr)
}

/// Writes the last `limit` of `items` in their order, each of them once, at its last place,
/// into `out` and returns how many were kept. They are read from the end, so each is only
/// compared with those that stay.
fn last_of_each_into<T>(
    items: impl DoubleEndedIterator<Item = T>,
    limit: usize,
    mut is_same: impl FnMut(&T, &T) -> bool,
    out: &mut [Option<T>],
) -> usize {
    let limit = limit.min(out.len());
    let mut len = 0;
    for item in items.rev() {
        if len == limit {
            break;
        }
        if !out[..len]
            .iter()
            .any(|later| later.as_ref().is_some_and(|later| is_same(later, &item)))
        {
            out[len] = Some(item);
            len += 1;
        }
    }
    let kept = &mut out[..len];
    kept.reverse();
    len
}

/// The last `limit` of the items in their order, each of them once, at its last place. They are
/// read from the end, so each is only compared with those that stay.
fn last_of_each<T>(
    items: impl DoubleEndedIterator<Item = T>,
    limit: usize,
    is_same: impl FnMut(&T, &T) -> bool,
) -> Vec<T> {
    let mut out: Vec<Option<T>> = std::iter::repeat_with(|| None).take(limit).collect();
    let len = last_of_each_into(items, limit, is_same, &mut out);
    out.into_iter().take(len).flatten().collect()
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

    fn node_id(last: u8) -> NodeId {
        let mut bytes = [0; 20];
        bytes[19] = last;
        NodeId::from(bytes)
    }

    fn info_hash(last: u8) -> InfoHash {
        let mut bytes = [0; 20];
        bytes[19] = last;
        InfoHash::from(bytes)
    }

    #[test]
    fn flowinfo_is_ignored_but_mapped_and_scoped_identities_remain_distinct() {
        let mut core = KTableCore::new(NodeId::ZERO);
        let native = SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 1, 77, 7));
        let mapped = SocketAddr::V6(SocketAddrV6::new(
            Ipv4Addr::new(192, 0, 2, 1).to_ipv6_mapped(),
            2,
            88,
            0,
        ));
        assert_eq!(
            core.put_hash(
                info_hash(1),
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
        let peers = core.hash(info_hash(1)).unwrap().peers;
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
            let mut core = KTableCore::new(NodeId::ZERO);
            for peers in told.chunks(at_once) {
                core.put_hash(info_hash(1), peers);
            }
            let mut want = (2 * limit + 1..3 * limit)
                .chain([0])
                .map(peer)
                .collect::<Vec<_>>();
            want.sort_by_key(|peer| peer.addr.to_string());
            assert_eq!(core.hash(info_hash(1)).unwrap().peers, want);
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
            let mut core = KTableCore::with_max_peers(NodeId::ZERO, limit);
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
                core.put_hash(info_hash(hash), &peers);
                let list = want.entry(hash).or_default();
                let kept = core
                    .hashes
                    .get(*info_hash(hash).as_bytes())
                    .unwrap()
                    .iter()
                    .map(host_of);
                let kept: HashSet<u32> = kept.collect();
                seen.mark(kept.len() < told.len(), "fewer kept than it was told");
                seen.mark(
                    kept_old_and_new(list, &told, &kept),
                    "a new peer beside one from before",
                );
                one_by_one(list, &told, limit);

                let mut known: HashMap<u32, HashSet<InfoHash>> = HashMap::new();
                for (hash, list) in &want {
                    let peers = core
                        .hashes
                        .get(*info_hash(*hash).as_bytes())
                        .unwrap()
                        .iter();
                    let peers = peers.map(|peer| (host_of(peer), peer.addr.port()));
                    let peers: Vec<_> = peers.collect();
                    if peers != *list {
                        let shown = format!("{peers:?}, not {list:?}");
                        return Err(Refusal::new("a hash has other peers", shown));
                    }
                    for (host, _) in list {
                        known.entry(*host).or_default().insert(info_hash(*hash));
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
        let mut core = KTableCore::new(NodeId::ZERO);
        let limit = u32::try_from(MAX_HASH_PEERS).unwrap();
        let (at_other, at_node) = (peer(limit), peer(limit + 1));
        core.put_hash(info_hash(2), &[at_other]);
        for _ in 0..2 {
            core.put_node(RoutingNode {
                id: node_id(3),
                addr: at_node.addr,
            });
        }
        core.put_hash(info_hash(1), &[at_other, at_node]);
        for n in 0..limit {
            core.put_hash(info_hash(1), &[peer(n)]);
        }
        let info = |peer: KTableHashPeer| core.reverse_info(peer.addr).unwrap();
        assert_eq!(info(at_other).hashes, [info_hash(2)]);
        assert_eq!(info(at_node).hashes, []);
        assert_eq!(info(at_node).peer_id, Some(node_id(3)));
        core.assert_invariants();
    }

    #[test]
    fn rejected_hash_put_cannot_mutate_reverse_or_payload_state() {
        let mut core = KTableCore::new(NodeId::ZERO);
        assert_eq!(
            core.put_hash(
                InfoHash::ZERO,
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

#[cfg(kani)]
mod proofs {
    use std::net::SocketAddrV4;

    use super::*;

    #[derive(Clone, Copy, PartialEq, Eq)]
    struct Peer {
        host: u8,
        port: u8,
    }

    fn any_peer(hosts: u8, ports: u8) -> Peer {
        let host: u8 = kani::any();
        let port: u8 = kani::any();
        kani::assume(host < hosts && port < ports);
        Peer { host, port }
    }

    fn any_socket_addr() -> SocketAddr {
        if kani::any() {
            let octets: [u8; 4] = kani::any();
            let port: u16 = kani::any();
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::from(octets), port))
        } else {
            let segments: [u16; 8] = kani::any();
            let port: u16 = kani::any();
            let flowinfo: u32 = kani::any();
            let scope_id: u32 = kani::any();
            SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::from(segments),
                port,
                flowinfo,
                scope_id,
            ))
        }
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn last_of_each_keeps_bounded_distinct_latest_peers_in_order() {
        let n: usize = kani::any();
        let limit: usize = kani::any();
        kani::assume(n <= 4 && limit <= 4);
        let items = [
            any_peer(4, 4),
            any_peer(4, 4),
            any_peer(4, 4),
            any_peer(4, 4),
        ];
        let slice = match n {
            0 => &items[..0],
            1 => &items[..1],
            2 => &items[..2],
            3 => &items[..3],
            _ => &items[..4],
        };
        let mut out = [None; 4];
        let kept_len = last_of_each_into(
            slice.iter().copied(),
            limit,
            |a, b| a.host == b.host,
            &mut out,
        );

        assert!(kept_len <= limit, "kept peers must never exceed limit");
        assert!(kept_len <= n, "kept peers cannot exceed input length");

        let mut prev_last_idx: Option<usize> = None;
        for i in 0..kept_len {
            let kept_i = out[i].expect("written slot must be Some");
            for j in (i + 1)..kept_len {
                let kept_j = out[j].expect("written slot must be Some");
                assert!(kept_i.host != kept_j.host, "kept hosts must be distinct");
            }
            let mut last_idx = None;
            for k in 0..n {
                if slice[k].host == kept_i.host {
                    last_idx = Some(k);
                }
            }
            let idx = last_idx.expect("every kept peer must come from the input");
            assert!(
                slice[idx].port == kept_i.port,
                "each kept host must retain its latest port"
            );
            if let Some(prev) = prev_last_idx {
                assert!(
                    prev < idx,
                    "kept peers must remain in chronological order of last occurrence"
                );
            }
            prev_last_idx = Some(idx);
        }

        if kept_len < limit {
            for k in 0..n {
                let mut found = false;
                for i in 0..kept_len {
                    if out[i].unwrap().host == slice[k].host {
                        found = true;
                    }
                }
                assert!(
                    found,
                    "no distinct host may be dropped while below the peer limit"
                );
            }
        }

        kani::cover!(kept_len == limit && limit > 0);
        kani::cover!(n >= 3 && kept_len < n && kept_len < limit);
    }

    #[kani::proof]
    #[kani::unwind(8)]
    fn last_of_each_batching_matches_combined_history() {
        let there_len: usize = kani::any();
        let told_len: usize = kani::any();
        let limit: usize = kani::any();
        kani::assume(there_len <= 3 && told_len <= 3 && limit <= 3);

        let there_buf = [any_peer(3, 3), any_peer(3, 3), any_peer(3, 3)];
        let told_buf = [any_peer(3, 3), any_peer(3, 3), any_peer(3, 3)];
        let there = match there_len {
            0 => &there_buf[..0],
            1 => &there_buf[..1],
            2 => &there_buf[..2],
            _ => &there_buf[..3],
        };
        let told = match told_len {
            0 => &told_buf[..0],
            1 => &told_buf[..1],
            2 => &told_buf[..2],
            _ => &told_buf[..3],
        };

        let same = |a: &Peer, b: &Peer| a.host == b.host;
        let mut told_out = [None; 3];
        let told_kept_len = last_of_each_into(told.iter().copied(), limit, same, &mut told_out);
        let mut told_kept_arr = [Peer { host: 0, port: 0 }; 3];
        for i in 0..told_kept_len {
            told_kept_arr[i] = told_out[i].unwrap();
        }
        let told_kept = match told_kept_len {
            0 => &told_kept_arr[..0],
            1 => &told_kept_arr[..1],
            2 => &told_kept_arr[..2],
            _ => &told_kept_arr[..3],
        };

        let mut batched_out = [None; 3];
        let batched_len = last_of_each_into(
            there.iter().copied().chain(told_kept.iter().copied()),
            limit,
            same,
            &mut batched_out,
        );
        let mut combined_out = [None; 3];
        let combined_len = last_of_each_into(
            there.iter().copied().chain(told.iter().copied()),
            limit,
            same,
            &mut combined_out,
        );

        assert!(
            batched_len == combined_len,
            "batched deduplication must keep the exact same count as combined history"
        );
        for i in 0..batched_len {
            let b = batched_out[i].unwrap();
            let c = combined_out[i].unwrap();
            assert!(
                b.host == c.host && b.port == c.port,
                "batched deduplication must keep the exact same peers in the same order"
            );
        }

        kani::cover!(there_len >= 2 && told_len >= 2 && limit == 2);
        kani::cover!(batched_len == limit && limit > 0);
    }

    #[kani::proof]
    fn reverse_address_and_normalization_ignore_port_and_flowinfo() {
        let addr = any_socket_addr();
        let norm = normalize_socket_addr(addr);
        let norm2 = normalize_socket_addr(norm);

        assert!(norm == norm2, "normalize_socket_addr must be idempotent");
        assert!(
            ReverseAddress::from_socket_addr(addr) == ReverseAddress::from_socket_addr(norm),
            "normalization must preserve reverse-address identity"
        );

        match (addr, norm) {
            (SocketAddr::V4(a), SocketAddr::V4(n)) => {
                assert!(a == n, "IPv4 addresses are unchanged by normalization");
                let other_port: u16 = kani::any();
                let same_ip = SocketAddr::V4(SocketAddrV4::new(*a.ip(), other_port));
                assert!(
                    ReverseAddress::from_socket_addr(addr)
                        == ReverseAddress::from_socket_addr(same_ip),
                    "IPv4 reverse identity must ignore port"
                );
                let mapped =
                    SocketAddr::V6(SocketAddrV6::new(a.ip().to_ipv6_mapped(), a.port(), 0, 0));
                assert!(
                    ReverseAddress::from_socket_addr(addr)
                        != ReverseAddress::from_socket_addr(mapped),
                    "IPv4 and IPv4-mapped IPv6 must remain distinct"
                );
            }
            (SocketAddr::V6(a), SocketAddr::V6(n)) => {
                assert!(n.flowinfo() == 0, "normalization must clear IPv6 flowinfo");
                assert!(
                    *a.ip() == *n.ip() && a.port() == n.port() && a.scope_id() == n.scope_id(),
                    "normalization must preserve IPv6 ip, port, and scope_id"
                );
                let other_port: u16 = kani::any();
                let other_flow: u32 = kani::any();
                let same_host = SocketAddr::V6(SocketAddrV6::new(
                    *a.ip(),
                    other_port,
                    other_flow,
                    a.scope_id(),
                ));
                assert!(
                    ReverseAddress::from_socket_addr(addr)
                        == ReverseAddress::from_socket_addr(same_host),
                    "IPv6 reverse identity must ignore port and flowinfo"
                );
                let other_scope: u32 = kani::any();
                if other_scope != a.scope_id() {
                    let diff_scope = SocketAddr::V6(SocketAddrV6::new(
                        *a.ip(),
                        a.port(),
                        a.flowinfo(),
                        other_scope,
                    ));
                    assert!(
                        ReverseAddress::from_socket_addr(addr)
                            != ReverseAddress::from_socket_addr(diff_scope),
                        "distinct IPv6 scope_ids must remain distinct"
                    );
                }
            }
            _ => unreachable!("normalization must preserve address family"),
        }

        kani::cover!(matches!(addr, SocketAddr::V4(_)));
        kani::cover!(
            matches!(addr, SocketAddr::V6(v6) if v6.flowinfo() != 0 && v6.scope_id() != 0)
        );
    }

    #[kani::proof]
    fn is_same_host_matches_reverse_address_equivalence() {
        let a = KTableHashPeer {
            addr: any_socket_addr(),
        };
        let b = KTableHashPeer {
            addr: any_socket_addr(),
        };
        let c = KTableHashPeer {
            addr: any_socket_addr(),
        };

        assert!(is_same_host(&a, &a), "is_same_host must be reflexive");
        assert!(
            is_same_host(&a, &b) == is_same_host(&b, &a),
            "is_same_host must be symmetric"
        );
        if is_same_host(&a, &b) && is_same_host(&b, &c) {
            assert!(is_same_host(&a, &c), "is_same_host must be transitive");
        }
        assert!(
            is_same_host(&a, &b)
                == (ReverseAddress::from_socket_addr(a.addr)
                    == ReverseAddress::from_socket_addr(b.addr)),
            "is_same_host must match ReverseAddress equality"
        );

        kani::cover!(is_same_host(&a, &b) && a.addr != b.addr);
        kani::cover!(!is_same_host(&a, &b));
    }
}
