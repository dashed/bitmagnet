//! The nodes that wait for a question, and those that are asked one.
//!
//! There is a lane for pings, one for `find_node`, and one for `sample_infohashes`. A lane has at most
//! one node of each IP address, however many tell us of it, and there is no other way to its workers.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::NonZeroUsize;

#[cfg(test)]
use tokio::sync::mpsc;

use crate::one_each::{Held, Lane, NotQueued, OneEach, Place, Receiver};
use crate::queue::QueueLength;
use crate::{KTableNodeHandle, RoutingNode};

/// An IP address without its port, and with the scope that IPv6 can have.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub(crate) enum NodeAddressKey {
    V4(Ipv4Addr),
    V6(Ipv6Addr, u32),
}

impl From<SocketAddr> for NodeAddressKey {
    fn from(addr: SocketAddr) -> Self {
        match addr {
            SocketAddr::V4(addr) => Self::V4(*addr.ip()),
            SocketAddr::V6(addr) => Self::V6(*addr.ip(), addr.scope_id()),
        }
    }
}

impl NodeAddressKey {
    /// The table filters by this.
    pub(crate) fn filter_addr(self) -> SocketAddr {
        match self {
            Self::V4(ip) => SocketAddr::V4(SocketAddrV4::new(ip, 0)),
            Self::V6(ip, scope_id) => SocketAddr::V6(SocketAddrV6::new(ip, 0, 0, scope_id)),
        }
    }
}

/// The limits for questions count by this. An IPv4 address that is written as IPv6 is the same one.
fn lane_key(addr: SocketAddr) -> NodeAddressKey {
    let key = NodeAddressKey::from(addr);
    match key {
        NodeAddressKey::V6(ip, _) => ip.to_ipv4_mapped().map_or(key, NodeAddressKey::V4),
        NodeAddressKey::V4(_) => key,
    }
}

/// A node that somebody wants to be asked.
pub(crate) enum NodeToAsk {
    /// We have only heard of it.
    Discovered(RoutingNode),
    /// The table has it, or had it. What the handle says is what holds now.
    Retained(KTableNodeHandle),
}

impl From<RoutingNode> for NodeToAsk {
    fn from(node: RoutingNode) -> Self {
        Self::Discovered(node)
    }
}

impl From<KTableNodeHandle> for NodeToAsk {
    fn from(handle: KTableNodeHandle) -> Self {
        Self::Retained(handle)
    }
}

impl NodeToAsk {
    pub(crate) fn node(&self) -> RoutingNode {
        match self {
            Self::Discovered(node) => *node,
            Self::Retained(handle) => handle.routing_node(),
        }
    }
}

/// A node from a lane. Until this is dropped, the lane takes no other one with its address. So a worker
/// keeps it until the question has ended.
pub(crate) type HeldNode = Held<NodeAddressKey, NodeToAsk>;

impl HeldNode {
    /// Snapshot the destination to query if this node is still live and at the canonical IP
    /// covered by its lane permit.
    ///
    /// Returns `None` if a retained node was dropped or has moved to another canonical IP
    /// while waiting. Both permit validation and the returned `SocketAddr` come from one
    /// snapshot, so callers dispatch only to the IP covered by this permit.
    pub(crate) fn dispatch_addr(&self) -> Option<SocketAddr> {
        match &**self {
            NodeToAsk::Discovered(node) => (lane_key(node.addr) == self.key()).then_some(node.addr),
            NodeToAsk::Retained(handle) => {
                let addr = handle.live_addr()?;
                (lane_key(addr) == self.key()).then_some(addr)
            }
        }
    }

    /// One that never was in a lane.
    #[cfg(test)]
    pub(crate) fn of(node: impl Into<NodeToAsk>) -> Self {
        let node = node.into();
        Self::alone(lane_key(node.node().addr), node)
    }
}

/// The three lanes, for nodes that can go to any of them.
pub(crate) struct NodeLanes(OneEach<NodeAddressKey, NodeToAsk>);

/// One of the lanes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NodeLane {
    Ping,
    FindNode,
    SampleInfoHashes,
}

impl NodeLane {
    /// By the number that they have in [`OneEach`].
    const ALL: [Self; 3] = [Self::Ping, Self::FindNode, Self::SampleInfoHashes];
}

impl NodeLanes {
    /// The capacities are in the order of [`NodeLane::ALL`], and so are the receivers.
    pub(crate) fn new(
        capacities: [NonZeroUsize; 3],
    ) -> (Self, [DhtDiscoveredNodeRouteReceiver; 3]) {
        let (lanes, [ping, find_node, sample_infohashes]) = OneEach::new(capacities);
        let all = lanes.lanes();
        let receivers = [
            DhtDiscoveredNodeRouteReceiver {
                receiver: ping,
                length: all[0].length(),
            },
            DhtDiscoveredNodeRouteReceiver {
                receiver: find_node,
                length: all[1].length(),
            },
            DhtDiscoveredNodeRouteReceiver {
                receiver: sample_infohashes,
                length: all[2].length(),
            },
        ];
        (Self(lanes), receivers)
    }

    pub(crate) fn input(&self, lane: NodeLane) -> DhtDiscoveredNodeRouteInput {
        DhtDiscoveredNodeRouteInput {
            lane: self.0.lanes()[lane as usize].clone(),
        }
    }

    /// Queues the node in the lane that has room first. It does so only if its address is in none.
    pub(crate) async fn offer_to_any(
        &self,
        node: impl Into<NodeToAsk>,
    ) -> Result<NodeLane, NotQueued> {
        let node = node.into();
        let number = self
            .0
            .offer_to_any(lane_key(node.node().addr), node)
            .await?;
        Ok(NodeLane::ALL[number])
    }

    /// Waits until no lane has workers any more.
    pub(crate) async fn closed(&self) {
        for lane in self.0.lanes() {
            lane.closed().await;
        }
    }
}

/// Offers nodes to one lane.
///
/// All clones share the queue of that lane. Whoever waits for room does so in the order in which they
/// came. The lane's workers go on as long as somebody has a clone, or until they are stopped.
#[derive(Clone)]
pub struct DhtDiscoveredNodeRouteInput {
    lane: Lane<NodeAddressKey, NodeToAsk>,
}

/// Room in a lane for one node, which is not queued yet.
pub(crate) type NodePlace = Place<NodeAddressKey, NodeToAsk>;

impl DhtDiscoveredNodeRouteInput {
    /// Queues the node, and waits for room if it has to. If nobody waits for the answer any longer, the
    /// node is not queued.
    pub(crate) async fn send(&self, node: impl Into<NodeToAsk>) -> Result<(), NotQueued> {
        self.reserve(node).await.map(Place::fill)
    }

    /// Waits for room, for whoever wants to look at the node again before it is queued.
    pub(crate) async fn reserve(&self, node: impl Into<NodeToAsk>) -> Result<NodePlace, NotQueued> {
        let node = node.into();
        self.lane.reserve(lane_key(node.node().addr), node).await
    }

    /// Whether the lane has a node with this address, as of now.
    pub(crate) fn already_asked(&self) -> impl Fn(SocketAddr) -> bool {
        let keys = self.lane.keys();
        move |addr| keys.contains(&lane_key(addr))
    }

    /// Waits until the lane has no workers any more.
    pub(crate) async fn closed(&self) {
        self.lane.closed().await;
    }

    #[cfg(test)]
    pub(crate) fn test_channel(capacity: usize) -> (Self, DhtDiscoveredNodeRouteReceiver) {
        let capacity = NonZeroUsize::new(capacity).expect("room for a node");
        let (lanes, [receiver, ..]) = NodeLanes::new([capacity; 3]);
        (lanes.input(NodeLane::Ping), receiver)
    }

    #[cfg(test)]
    pub(crate) fn without_permits(&self) -> Self {
        Self {
            lane: self.lane.without_permits(),
        }
    }
}

/// Where the workers of one lane take their nodes.
pub struct DhtDiscoveredNodeRouteReceiver {
    receiver: Receiver<NodeAddressKey, NodeToAsk>,
    length: QueueLength,
}

impl DhtDiscoveredNodeRouteReceiver {
    /// How many nodes wait in this lane, without keeping the lane open.
    #[must_use]
    pub(crate) fn length(&self) -> QueueLength {
        self.length.clone()
    }

    /// The next node. There is none if nobody can offer one any more, or if this is closed and empty.
    pub(crate) async fn recv_held(&mut self) -> Option<HeldNode> {
        self.receiver.recv().await
    }

    /// Takes no more nodes. Those that are queued stay so.
    pub(crate) fn close(&mut self) {
        self.receiver.close();
    }

    /// Drops what is queued, and says how many these were.
    pub(crate) fn drain(&mut self) -> usize {
        std::iter::from_fn(|| self.receiver.try_recv().ok()).count()
    }

    #[cfg(test)]
    pub(crate) async fn recv(&mut self) -> Option<RoutingNode> {
        self.recv_held().await.map(|held| held.node())
    }

    #[cfg(test)]
    pub(crate) fn try_recv(&mut self) -> Result<RoutingNode, mpsc::error::TryRecvError> {
        self.receiver.try_recv().map(|held| held.node())
    }
}

#[cfg(test)]
#[path = "node_lanes_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "one_each_conformance.rs"]
mod conformance;
