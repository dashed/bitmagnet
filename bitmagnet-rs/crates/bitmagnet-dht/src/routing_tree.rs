use bitmagnet_routing_tree as kernel;
pub use bitmagnet_routing_tree::{RoutingPutResult, ROUTING_ID_BITS};

use crate::Id20;

/// The pure 160-bit binary tree used by the Go Kademlia table, with this crate's type for an ID.
///
/// All decisions are in `bitmagnet-routing-tree`. This only converts.
#[derive(Debug)]
pub struct RoutingTree(kernel::RoutingTree);

impl RoutingTree {
    #[must_use]
    pub fn new(origin: Id20, bucket_capacity: usize, splitting_enabled: bool) -> Self {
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
    pub fn contains(&self, id: Id20) -> bool {
        self.0.contains(*id.as_bytes())
    }

    pub fn put(&mut self, id: Id20) -> RoutingPutResult {
        self.0.put(*id.as_bytes())
    }

    pub fn drop(&mut self, id: Id20) -> bool {
        self.0.drop(*id.as_bytes())
    }

    #[must_use]
    pub fn closest(&self, id: Id20, limit: usize) -> Vec<Id20> {
        let found = self.0.closest(*id.as_bytes(), limit);
        found.into_iter().map(Id20::from).collect()
    }
}
