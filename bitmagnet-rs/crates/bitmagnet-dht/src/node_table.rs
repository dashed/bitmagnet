use std::net::{SocketAddr, SocketAddrV6};

use crate::{InfoHash, NodeId, RoutingPutResult, RoutingTree};

pub const NODE_TABLE_CAPACITY: usize = 80;
pub const NODE_TABLE_CLOSEST_LIMIT: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RoutingNode {
    pub id: NodeId,
    pub addr: SocketAddr,
}

/// Deterministic current-state node keyspace over the production routing tree.
///
/// This deliberately owns only ID-to-address payloads. Go's shared reverse
/// address map, response clocks, BEP-51 options, and table synchronization are
/// separate contracts and are not represented here.
#[derive(Debug)]
pub struct NodeTable {
    origin: NodeId,
    /// Each ID with its address.
    nodes: RoutingTree<SocketAddr>,
}

impl NodeTable {
    #[must_use]
    pub fn new(origin: NodeId) -> Self {
        Self {
            origin,
            nodes: RoutingTree::new(origin, NODE_TABLE_CAPACITY, true),
        }
    }

    #[must_use]
    pub const fn origin(&self) -> NodeId {
        self.origin
    }

    #[must_use]
    pub fn count(&self) -> usize {
        self.nodes.count()
    }

    /// Insert a new node or update the address of an existing ID.
    ///
    /// Duplicate detection occurs inside the routing tree before capacity, so
    /// an existing node's address is updated even when its bucket is full.
    pub fn put(&mut self, node: RoutingNode) -> RoutingPutResult {
        let addr = normalize_addr(node.addr);
        let result = self.nodes.put(node.id, addr);
        if let Some(there) = self.nodes.get_mut(node.id) {
            *there = addr;
        }
        result
    }

    pub fn drop(&mut self, id: NodeId) -> bool {
        self.nodes.drop(id).is_some()
    }

    #[must_use]
    pub fn get(&self, id: NodeId) -> Option<RoutingNode> {
        self.nodes
            .get(id)
            .map(|addr| RoutingNode { id, addr: *addr })
    }

    /// Return the exact target as a singleton when present; otherwise return
    /// at most eight nodes using the production tree's exact traversal order.
    #[must_use]
    pub fn closest(&self, id: NodeId) -> Vec<RoutingNode> {
        if let Some(node) = self.get(id) {
            return vec![node];
        }

        self.nodes
            .closest(id, NODE_TABLE_CLOSEST_LIMIT)
            .into_iter()
            .map(|(id, addr)| RoutingNode { id, addr: *addr })
            .collect()
    }

    /// Closest routing nodes to a torrent info hash in the shared 160-bit XOR space.
    #[must_use]
    pub(crate) fn closest_to_hash(&self, info_hash: InfoHash) -> Vec<RoutingNode> {
        let target = NodeId::from(*info_hash.as_bytes());
        if let Some(node) = self.get(target) {
            return vec![node];
        }

        self.nodes
            .closest_bytes(*info_hash.as_bytes(), NODE_TABLE_CLOSEST_LIMIT)
            .into_iter()
            .map(|(id, addr)| RoutingNode { id, addr: *addr })
            .collect()
    }

    #[cfg(test)]
    fn assert_invariants(&self) {
        let nodes = self.nodes.all();
        assert_eq!(nodes.len(), self.nodes.count());
        assert!(!self.nodes.contains(self.origin));
        for (id, addr) in nodes {
            if let SocketAddr::V6(addr) = addr {
                assert_eq!(addr.flowinfo(), 0);
            }
            assert_eq!(self.closest(id), vec![RoutingNode { id, addr: *addr }]);
        }
    }
}

fn normalize_addr(addr: SocketAddr) -> SocketAddr {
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
mod tests {
    use super::*;

    fn id(value: u16) -> NodeId {
        let mut bytes = [0_u8; 20];
        bytes[18..].copy_from_slice(&value.to_be_bytes());
        NodeId::from_slice(&bytes).unwrap()
    }

    #[test]
    fn duplicate_updates_at_capacity_and_drop_reopens_the_bucket() {
        let mut table = NodeTable::new(NodeId::ZERO);
        for value in 1..=NODE_TABLE_CAPACITY as u16 {
            let mut bytes = *id(value).as_bytes();
            bytes[0] = 0xc0;
            assert_eq!(
                table.put(RoutingNode {
                    id: NodeId::from_slice(&bytes).unwrap(),
                    addr: format!("192.0.2.1:{value}").parse().unwrap(),
                }),
                RoutingPutResult::Accepted
            );
            table.assert_invariants();
        }

        let mut first_bytes = *id(1).as_bytes();
        first_bytes[0] = 0xc0;
        let first = NodeId::from_slice(&first_bytes).unwrap();
        let replacement = "[fe80::1%7]:0".parse().unwrap();
        assert_eq!(
            table.put(RoutingNode {
                id: first,
                addr: replacement,
            }),
            RoutingPutResult::AlreadyExists
        );
        assert_eq!(table.closest(first)[0].addr, replacement);
        table.assert_invariants();

        let rejected = NodeId::from_hex("ffffffffffffffffffffffffffffffffffffffff").unwrap();
        assert_eq!(
            table.put(RoutingNode {
                id: rejected,
                addr: "198.51.100.1:81".parse().unwrap(),
            }),
            RoutingPutResult::Rejected
        );
        assert!(table.drop(first));
        assert_eq!(
            table.put(RoutingNode {
                id: rejected,
                addr: "198.51.100.1:81".parse().unwrap(),
            }),
            RoutingPutResult::Accepted
        );
        table.assert_invariants();
    }

    #[test]
    fn identical_endpoints_remain_independent_without_a_reverse_map() {
        let mut table = NodeTable::new(NodeId::ZERO);
        let addr = "[::ffff:192.0.2.9]:6881".parse().unwrap();
        for node_id in [id(1), id(2)] {
            assert_eq!(
                table.put(RoutingNode { id: node_id, addr }),
                RoutingPutResult::Accepted
            );
        }
        assert!(table.drop(id(1)));
        assert_eq!(table.closest(id(2)), vec![RoutingNode { id: id(2), addr }]);
        table.assert_invariants();
    }

    #[test]
    fn ipv6_flowinfo_is_normalized_on_new_and_duplicate_puts() {
        let mut table = NodeTable::new(NodeId::ZERO);
        let node_id = id(1);
        let initial = SocketAddr::V6(SocketAddrV6::new("2001:db8::1".parse().unwrap(), 1, 7, 3));
        assert_eq!(
            table.put(RoutingNode {
                id: node_id,
                addr: initial,
            }),
            RoutingPutResult::Accepted
        );
        assert_eq!(
            table.closest(node_id),
            vec![RoutingNode {
                id: node_id,
                addr: SocketAddr::V6(SocketAddrV6::new("2001:db8::1".parse().unwrap(), 1, 0, 3,)),
            }]
        );

        let replacement = SocketAddr::V6(SocketAddrV6::new(
            "2001:db8::2".parse().unwrap(),
            2,
            u32::MAX,
            4,
        ));
        assert_eq!(
            table.put(RoutingNode {
                id: node_id,
                addr: replacement,
            }),
            RoutingPutResult::AlreadyExists
        );
        assert_eq!(
            table.closest(node_id),
            vec![RoutingNode {
                id: node_id,
                addr: SocketAddr::V6(SocketAddrV6::new("2001:db8::2".parse().unwrap(), 2, 0, 4,)),
            }]
        );
        table.assert_invariants();
    }
}
