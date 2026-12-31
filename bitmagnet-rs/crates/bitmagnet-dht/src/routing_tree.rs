use bitmagnet_routing_tree as kernel;
pub use bitmagnet_routing_tree::{RoutingPutResult, ROUTING_ID_BITS};

use crate::{InfoHash, NodeId};

/// The pure 160-bit binary tree used by the Go Kademlia table, with this crate's type for a node
/// ID. It keeps a value for each member, so there is no second map that could miss one.
///
/// All decisions are in `bitmagnet-routing-tree`. This only converts.
#[derive(Debug)]
pub struct RoutingTree<V>(kernel::RoutingTree<V>);

impl<V> RoutingTree<V> {
    #[must_use]
    pub fn new(origin: NodeId, bucket_capacity: usize, splitting_enabled: bool) -> Self {
        Self(kernel::RoutingTree::new(
            *origin.as_bytes(),
            bucket_capacity,
            splitting_enabled,
        ))
    }

    #[must_use]
    pub const fn bits(&self) -> usize {
        ROUTING_ID_BITS
    }

    #[must_use]
    pub fn count(&self) -> usize {
        self.0.count()
    }

    #[must_use]
    pub fn contains(&self, id: NodeId) -> bool {
        self.0.contains(*id.as_bytes())
    }

    #[must_use]
    pub fn get(&self, id: NodeId) -> Option<&V> {
        self.0.get(*id.as_bytes())
    }

    pub fn get_mut(&mut self, id: NodeId) -> Option<&mut V> {
        self.0.get_mut(*id.as_bytes())
    }

    /// A member keeps the value that it has. `get_mut` changes it.
    pub fn put(&mut self, id: NodeId, value: V) -> RoutingPutResult {
        self.0.put(*id.as_bytes(), value)
    }

    /// The value of the ID that is no member any more, or nothing if it was none.
    pub fn drop(&mut self, id: NodeId) -> Option<V> {
        self.0.drop(*id.as_bytes())
    }

    /// All members, in the order of their distance to the origin.
    #[must_use]
    pub fn all(&self) -> Vec<(NodeId, &V)> {
        with_ids(self.0.all())
    }

    #[must_use]
    pub fn closest(&self, id: NodeId, limit: usize) -> Vec<(NodeId, &V)> {
        self.closest_bytes(*id.as_bytes(), limit)
    }

    #[must_use]
    pub(crate) fn closest_bytes(&self, target: [u8; 20], limit: usize) -> Vec<(NodeId, &V)> {
        with_ids(self.0.closest(target, limit))
    }
}

/// The same proven 160-bit routing tree keyed by torrent [`InfoHash`] around a local [`NodeId`]
/// origin, used only by [`crate::KTableCore`].
#[derive(Debug)]
pub(crate) struct HashRoutingTree<V>(kernel::RoutingTree<V>);

impl<V> HashRoutingTree<V> {
    #[must_use]
    pub(crate) fn new(origin: NodeId, bucket_capacity: usize, splitting_enabled: bool) -> Self {
        Self(kernel::RoutingTree::new(
            *origin.as_bytes(),
            bucket_capacity,
            splitting_enabled,
        ))
    }

    #[must_use]
    pub(crate) fn count(&self) -> usize {
        self.0.count()
    }

    #[must_use]
    pub(crate) fn get(&self, id: InfoHash) -> Option<&V> {
        self.0.get(*id.as_bytes())
    }

    pub(crate) fn get_mut(&mut self, id: InfoHash) -> Option<&mut V> {
        self.0.get_mut(*id.as_bytes())
    }

    pub(crate) fn put(&mut self, id: InfoHash, value: V) -> RoutingPutResult {
        self.0.put(*id.as_bytes(), value)
    }

    #[must_use]
    pub(crate) fn all(&self) -> Vec<(InfoHash, &V)> {
        self.0
            .all()
            .into_iter()
            .map(|(id, value)| (InfoHash::from(id), value))
            .collect()
    }
}

fn with_ids<V>(found: Vec<(kernel::Id, &V)>) -> Vec<(NodeId, &V)> {
    found
        .into_iter()
        .map(|(id, value)| (NodeId::from(id), value))
        .collect()
}
