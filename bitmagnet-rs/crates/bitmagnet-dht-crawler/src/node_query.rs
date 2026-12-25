//! Asking the DHT node that named a hash, which get-peers and scrape both do.
//!
//! The routing table is told whether the node answered, unless it was never asked. An answer also names other
//! nodes. They go back to the crawler's maintenance, which finds more hashes there.
//! All of an answer's nodes together wait a limited time for room on that way back,
//! and those that are left then are dropped. That is what keeps this loop in the
//! pipeline from locking up.

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_dht::{
    DhtDiscoveryOffer, DhtDiscoverySender, DhtInfoHashTriageRequest, Id20, KTable, KTableCommand,
    KTableNodeOption, RoutingNode, Unanswered,
};
use tokio::time::{sleep_until, Instant};

use crate::search::Search;
use crate::stage::{Counter, Held};

/// How long the nodes of one answer wait for room.
pub(crate) const WAY_BACK_TIMEOUT: Duration = Duration::from_secs(1);

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// What became of a question about a hash.
pub(crate) type Heard<A> = Result<A, NoAnswer>;

/// Asks a node about a hash. The first future waits until the crawler may ask this address
/// again. It gives the one that asks.
pub(crate) type Question<A> =
    Box<dyn Fn(SocketAddr, Id20) -> BoxFuture<Heard<BoxFuture<Heard<A>>>> + Send + Sync>;

/// Why a question has no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoAnswer {
    OfTheNode,
    /// Too many others wait for the same address. That says nothing about the node, so it stays in the
    /// table.
    NotAsked,
}

impl NoAnswer {
    pub(crate) fn because(error: &impl Unanswered) -> Self {
        if error.is_about_the_node() {
            Self::OfTheNode
        } else {
            Self::NotAsked
        }
    }
}

/// What became of the questions, and of the nodes that the answers named.
///
/// ```text
/// started = succeeded + failed + stopped, and those that wait or whose task was dropped
/// nodes = nodes_queued + nodes_closed_dropped + nodes_timed_out + nodes_task_dropped
/// ```
#[derive(Default)]
pub(crate) struct NodeQueryCounts {
    pub(crate) started: Counter,
    pub(crate) succeeded: Counter,
    pub(crate) failed: Counter,
    /// Not asked, or not heard out, because the crawler stopped.
    pub(crate) stopped: Counter,
    pub(crate) put_node_commands: Counter,
    pub(crate) drop_addr_commands: Counter,
    pub(crate) nodes: Counter,
    pub(crate) nodes_queued: Counter,
    pub(crate) nodes_closed_dropped: Counter,
    pub(crate) nodes_timed_out: Counter,
    pub(crate) nodes_task_dropped: Counter,
}

/// An answer that names the node it came from.
pub(crate) trait NodeAnswer {
    fn id(&self) -> Id20;
}

/// Where the tests watch and hold up a stage that asks nodes.
#[derive(Default)]
pub(crate) struct Probes {
    pub(crate) way_back_deadline: Option<Box<dyn Fn() -> Instant + Send + Sync>>,
    pub(crate) before_way_back: Option<BeforeWayBack>,
    pub(crate) told_table: Option<ToldTable>,
}

type ToldTable = Box<dyn Fn(&KTableCommand) + Send + Sync>;
type BeforeWayBack = Box<dyn Fn(usize, RoutingNode) -> BoxFuture<()> + Send + Sync>;

pub(crate) struct NodeQuery<A> {
    pub(crate) question: Question<A>,
    pub(crate) search: Search,
    pub(crate) table: KTable,
    pub(crate) way_back: DhtDiscoverySender,
    pub(crate) counts: Arc<NodeQueryCounts>,
    pub(crate) probes: Probes,
}

pub(crate) enum Asked<A> {
    Answer(A),
    NoAnswer,
    /// The crawler stops.
    Stopped,
}

impl<A: NodeAnswer> NodeQuery<A> {
    pub(crate) async fn ask<F>(
        &self,
        request: &DhtInfoHashTriageRequest,
        held: &mut Held<F>,
    ) -> Asked<A> {
        self.counts.started.one();
        let addr = request.source_node_addr;
        let its_turn = (self.question)(addr, request.info_hash);
        let answer = async { held.wait_its_turn(its_turn).await?.await };
        match self.search.ask(answer).await {
            Some(Ok(answer)) => {
                self.counts.succeeded.one();
                self.tell_table(KTableCommand::PutNode {
                    node: RoutingNode {
                        id: answer.id(),
                        addr,
                    },
                    options: vec![KTableNodeOption::Responded],
                });
                self.counts.put_node_commands.one();
                Asked::Answer(answer)
            }
            Some(Err(why)) => {
                self.counts.failed.one();
                if why == NoAnswer::OfTheNode {
                    self.tell_table(KTableCommand::DropAddr { addr });
                    self.counts.drop_addr_commands.one();
                }
                Asked::NoAnswer
            }
            None => {
                self.counts.stopped.one();
                Asked::Stopped
            }
        }
    }

    pub(crate) fn tell_table(&self, command: KTableCommand) {
        self.table.batch_command(std::slice::from_ref(&command));
        if let Some(told_table) = &self.probes.told_table {
            told_table(&command);
        }
    }

    /// Sends the nodes of an answer back to the maintenance. That is the last thing that a
    /// request waits for, before its result goes to the next stage. Its work is through.
    pub(crate) async fn send_back<F>(&self, nodes: Vec<RoutingNode>, held: &mut Held<F>) {
        self.counts.nodes.add(nodes.len());
        if nodes.is_empty() {
            return;
        }
        held.only_hands_on();
        let mut left = NodesLeft {
            count: nodes.len(),
            counts: &self.counts,
        };
        let deadline = match &self.probes.way_back_deadline {
            Some(deadline) => deadline(),
            None => Instant::now() + WAY_BACK_TIMEOUT,
        };
        for (index, node) in nodes.into_iter().enumerate() {
            let room = async {
                if let Some(before) = &self.probes.before_way_back {
                    before(index, node).await;
                }
                self.way_back.reserve().await
            };
            #[expect(clippy::disallowed_methods, reason = "a time limit")]
            let time_is_up = sleep_until(deadline);
            let room = tokio::select! {
                biased;
                () = time_is_up => return left.are(&self.counts.nodes_timed_out),
                room = room => room,
            };
            match room.map(|room| room.deliver(node)) {
                Ok(DhtDiscoveryOffer::Queued) => {
                    left.count -= 1;
                    self.counts.nodes_queued.one();
                }
                Ok(DhtDiscoveryOffer::ReceiverClosed) | Err(_) => {
                    return left.are(&self.counts.nodes_closed_dropped);
                }
                Ok(DhtDiscoveryOffer::FullDropped) => unreachable!("there was room for the node"),
            }
        }
    }
}

/// Nodes that have not found room yet. They are counted when this is dropped.
struct NodesLeft<'a> {
    count: usize,
    counts: &'a NodeQueryCounts,
}

impl NodesLeft<'_> {
    fn are(mut self, reason: &Counter) {
        reason.add(std::mem::take(&mut self.count));
    }
}

impl Drop for NodesLeft<'_> {
    fn drop(&mut self) {
        self.counts.nodes_task_dropped.add(self.count);
    }
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::num::NonZeroUsize;

    use bitmagnet_dht::{
        dht_discovery_channel, DhtRateLimitWaitError, DhtRuntimeControlledQueryError,
    };

    use super::*;

    impl NodeAnswer for Id20 {
        fn id(&self) -> Id20 {
            *self
        }
    }

    #[tokio::test]
    async fn only_a_node_that_was_asked_is_dropped() {
        let addr: SocketAddr = "192.0.2.1:6881".parse().unwrap();
        let node = RoutingNode {
            id: Id20::from_slice(&[7; 20]).unwrap(),
            addr,
        };
        let busy = DhtRuntimeControlledQueryError::from(DhtRateLimitWaitError::Busy);
        for (why, stays) in [
            (NoAnswer::OfTheNode, false),
            (NoAnswer::because(&busy), true),
        ] {
            let table = KTable::new(Id20::ZERO);
            for _ in 0..2 {
                table.put_node(node);
            }
            let (way_back, _nodes) = dht_discovery_channel(NonZeroUsize::MIN);
            let query = NodeQuery::<Id20> {
                question: Box::new(move |_, _| Box::pin(ready(Err(why)))),
                search: Search::without_end(),
                table: table.clone(),
                way_back,
                counts: Arc::default(),
                probes: Probes::default(),
            };
            let request = DhtInfoHashTriageRequest {
                info_hash: node.id,
                source_node_addr: addr,
            };
            assert!(matches!(query.ask(&request).await, Asked::NoAnswer));
            assert_eq!(table.node_handle(node.id).is_some(), stays, "{why:?}");
            assert_eq!(query.counts.failed.get(), 1);
        }
    }
}
