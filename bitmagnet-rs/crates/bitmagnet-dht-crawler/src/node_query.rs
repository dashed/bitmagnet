//! Asking the DHT node that named a hash, which get-peers and scrape both do.
//!
//! The routing table is told whether the node answered, unless the node was not asked. An answer also names other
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
    DhtAddressBusy, DhtAsked, DhtDiscoveryOffer, DhtDiscoverySender, DhtInfoHashTriageRequest,
    Id20, KTable, KTableCommand, KTableNodeOption, RoutingNode,
};
use tokio::time::{sleep_until, Instant};

use crate::search::Search;
use crate::stage::{Counter, Held, Stage};

/// How long the nodes of one answer wait for room.
pub(crate) const WAY_BACK_TIMEOUT: Duration = Duration::from_secs(1);

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Asks a node about a hash, when it is its turn.
pub(crate) type Question<A> = Box<dyn Fn(SocketAddr, Id20) -> Turn<A> + Send + Sync>;

/// Waits until the crawler may ask this address again, and gives the future that asks.
pub(crate) type Turn<A> = BoxFuture<Result<BoxFuture<Option<A>>, DhtAddressBusy>>;

/// What became of the questions, and of the nodes that the answers named.
///
/// ```text
/// started = succeeded + failed + not_sent + stopped, and those that wait or whose task was dropped
/// nodes = nodes_queued + nodes_closed_dropped + nodes_timed_out + nodes_task_dropped
/// ```
#[derive(Default)]
pub(crate) struct NodeQueryCounts {
    pub(crate) started: Counter,
    pub(crate) succeeded: Counter,
    pub(crate) failed: Counter,
    /// Not asked, because too many waited already for their turn to ask the same address.
    pub(crate) not_sent: Counter,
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
    /// It was not this question's turn soon enough. That says nothing about the node.
    NotSent,
    /// The crawler stops.
    Stopped,
}

impl<A: NodeAnswer> NodeQuery<A> {
    pub(crate) async fn ask<S: Stage>(
        &self,
        request: &DhtInfoHashTriageRequest,
        held: &mut Held<S>,
    ) -> Asked<A> {
        self.counts.started.one();
        let addr = request.source_node_addr;
        let its_turn = (self.question)(addr, request.info_hash);
        let answer = async {
            match held.wait_its_turn(its_turn).await {
                Ok(question) => question
                    .await
                    .map_or(DhtAsked::NoAnswer(()), DhtAsked::Answer),
                Err(DhtAddressBusy) => DhtAsked::NotSent,
            }
        };
        match self.search.ask(answer).await {
            Some(DhtAsked::Answer(answer)) => {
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
            Some(DhtAsked::NoAnswer(())) => {
                self.counts.failed.one();
                self.tell_table(KTableCommand::DropAddr { addr });
                self.counts.drop_addr_commands.one();
                Asked::NoAnswer
            }
            Some(DhtAsked::NotSent) => {
                self.counts.not_sent.one();
                Asked::NotSent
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
    pub(crate) async fn send_back<S: Stage>(&self, nodes: Vec<RoutingNode>, held: &mut Held<S>) {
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
