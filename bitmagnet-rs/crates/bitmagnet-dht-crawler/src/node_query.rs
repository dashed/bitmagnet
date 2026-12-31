//! Asking the DHT node that named a hash, which get-peers and scrape both do. Get-peers can go on
//! with nodes that are closer to the hash.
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

use bitmagnet_dht::queue::{GivesNodesBack, WayBack, WentBack};
#[cfg(test)]
use bitmagnet_dht::NODE_HANDOVER_TIMEOUT;
use bitmagnet_dht::{
    BeforeHandoverReserve, DhtAddressBusy, DhtAsked, DhtInfoHashTriageRequest, InfoHash, KTable,
    KTableCommand, KTableNodeOption, NodeHandoverObserver, NodeId, RoutingNode,
};
use bitmagnet_node_answers::{
    learns, Answer, Asked, Becomes, Found, Learns, Question as AnswerQuestion,
};
use tokio::time::{timeout, Instant};

use crate::search::Search;
use crate::stage::{Counter, Held, Rest, Stage};

/// How long the nodes of one answer wait for room.
#[cfg(test)]
pub(crate) const WAY_BACK_TIMEOUT: Duration = NODE_HANDOVER_TIMEOUT;

/// How long a lookup waits for one of the closer nodes, with its turn at the address.
pub(crate) const CLOSER_NODE_TIMEOUT: Duration = Duration::from_secs(1);

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Asks a node about a hash, when it is its turn.
pub(crate) type Question<A> = Box<dyn Fn(SocketAddr, InfoHash) -> Turn<A> + Send + Sync>;

/// Waits until the crawler may ask this address again, and gives the future that asks.
pub(crate) type Turn<A> = BoxFuture<Result<BoxFuture<Option<A>>, DhtAddressBusy>>;

/// What became of the questions to closer nodes.
///
/// ```text
/// started = succeeded + failed + not_sent + stopped, and those that wait or whose task was dropped
/// ```
#[derive(Default)]
pub(crate) struct CloserQueryCounts {
    pub(crate) started: Counter,
    pub(crate) succeeded: Counter,
    pub(crate) failed: Counter,
    /// Not asked, because too many waited already or its turn did not come in time.
    pub(crate) not_sent: Counter,
    /// Not asked, or not heard out, because the crawler stopped.
    pub(crate) stopped: Counter,
}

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
    /// Questions to nodes that are closer to the hash.
    pub(crate) closer: CloserQueryCounts,
    pub(crate) put_node_commands: Counter,
    pub(crate) drop_addr_commands: Counter,
    pub(crate) nodes: Counter,
    pub(crate) nodes_queued: Counter,
    pub(crate) nodes_full_dropped: Counter,
    pub(crate) nodes_closed_dropped: Counter,
    pub(crate) nodes_timed_out: Counter,
    pub(crate) nodes_task_dropped: Counter,
}

/// The name of a responding node is distinct from the hash it was asked about.
#[derive(Clone, Copy)]
pub(crate) struct Respondent(NodeId);

impl Respondent {
    pub(crate) const fn id(self) -> NodeId {
        self.0
    }
}

/// The stage gets the same outcome that determined the table command.
pub(crate) struct Reply<T> {
    pub(crate) question: AnswerQuestion<InfoHash, SocketAddr>,
    pub(crate) asked: Asked<Answer<Respondent, RoutingNode, T>>,
}

/// Keep the result to hand on, or tell the books how this question ended.
pub(crate) fn for_stage<H, A, T, W, R: From<W>>(
    end: Becomes<H, A, T, W>,
) -> Result<Found<H, A, T>, Rest<R>> {
    match end {
        Becomes::GoesOn(found) => Ok(found),
        Becomes::Leaves(why) => Err(Rest::Leave(why.into())),
        Becomes::IsGivenUp => Err(Rest::GivenUp),
    }
}

/// Where the tests watch and hold up a stage that asks nodes.
#[derive(Default)]
pub(crate) struct Probes {
    pub(crate) way_back_deadline: Option<Box<dyn Fn() -> Instant + Send + Sync>>,
    pub(crate) before_way_back: Option<BeforeHandoverReserve>,
    pub(crate) told_table: Option<ToldTable>,
}

type ToldTable = Box<dyn Fn(&KTableCommand) + Send + Sync>;

/// `From` is the stage that asks.
pub(crate) struct NodeQuery<From, A> {
    pub(crate) question: Question<A>,
    pub(crate) search: Search,
    pub(crate) table: KTable,
    pub(crate) way_back: WayBack<From>,
    pub(crate) counts: Arc<NodeQueryCounts>,
    pub(crate) probes: Probes,
}

impl<From: GivesNodesBack, A> NodeQuery<From, A> {
    pub(crate) async fn ask<S: Stage<At = From>, T>(
        &self,
        request: &DhtInfoHashTriageRequest,
        held: &mut Held<S>,
        split: impl FnOnce(A) -> (NodeId, Vec<RoutingNode>, T),
    ) -> Reply<T> {
        self.counts.started.one();
        let question = AnswerQuestion {
            hash: request.info_hash,
            node: request.source_node_addr,
        };
        let addr = question.node;
        let its_turn = (self.question)(addr, question.hash);
        let answer = async {
            match held.wait_its_turn(its_turn).await {
                Ok(question) => question
                    .await
                    .map_or(DhtAsked::NoAnswer(()), DhtAsked::Answer),
                Err(DhtAddressBusy) => DhtAsked::NotSent,
            }
        };
        let asked = match self.search.ask(answer).await {
            Some(DhtAsked::Answer(answer)) => {
                self.counts.succeeded.one();
                let (id, nodes, knows) = split(answer);
                Asked::Answer(Answer {
                    id: Respondent(id),
                    nodes,
                    knows,
                })
            }
            Some(DhtAsked::NoAnswer(())) => {
                self.counts.failed.one();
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
        };
        match learns(addr, &asked) {
            Learns::Answers {
                id: Respondent(id),
                node,
            } => {
                self.tell_table(KTableCommand::PutNode {
                    node: RoutingNode { id, addr: node },
                    options: vec![KTableNodeOption::Responded],
                });
                self.counts.put_node_commands.one();
            }
            Learns::IsSilent { node } => {
                self.tell_table(KTableCommand::DropAddr { addr: node });
                self.counts.drop_addr_commands.one();
            }
            Learns::Nothing => {}
        }
        Reply { question, asked }
    }

    /// Asks a node that another one has named. It has [`CLOSER_NODE_TIMEOUT`], and its turn is a
    /// part of that. If it is silent for so short a time, that says little about it, so it stays
    /// in the table.
    pub(crate) async fn ask_closer<S: Stage<At = From>, T>(
        &self,
        addr: SocketAddr,
        info_hash: InfoHash,
        held: &mut Held<S>,
        split: impl FnOnce(A) -> (NodeId, Vec<RoutingNode>, T),
    ) -> Reply<T> {
        self.counts.closer.started.one();
        let its_turn = (self.question)(addr, info_hash);
        let answer = async {
            let mut is_sent = false;
            let outcome = timeout(CLOSER_NODE_TIMEOUT, async {
                let query = held.wait_its_turn(its_turn).await.ok()?;
                is_sent = true;
                query.await
            })
            .await;
            match outcome {
                Ok(Some(answer)) => DhtAsked::Answer(answer),
                Ok(None) | Err(_) if is_sent => DhtAsked::NoAnswer(()),
                Ok(None) | Err(_) => DhtAsked::NotSent,
            }
        };
        let asked = match self.search.ask(answer).await {
            Some(DhtAsked::Answer(answer)) => {
                self.counts.closer.succeeded.one();
                let (id, nodes, knows) = split(answer);
                Asked::Answer(Answer {
                    id: Respondent(id),
                    nodes,
                    knows,
                })
            }
            Some(DhtAsked::NoAnswer(())) => {
                self.counts.closer.failed.one();
                Asked::NoAnswer
            }
            Some(DhtAsked::NotSent) => {
                self.counts.closer.not_sent.one();
                Asked::NotSent
            }
            None => {
                self.counts.closer.stopped.one();
                Asked::Stopped
            }
        };
        if let Learns::Answers {
            id: Respondent(id),
            node,
        } = learns(addr, &asked)
        {
            self.tell_table(KTableCommand::PutNode {
                node: RoutingNode { id, addr: node },
                options: vec![KTableNodeOption::Responded],
            });
            self.counts.put_node_commands.one();
        }
        Reply {
            question: AnswerQuestion {
                hash: info_hash,
                node: addr,
            },
            asked,
        }
    }

    pub(crate) fn tell_table(&self, command: KTableCommand) {
        self.table.batch_command(std::slice::from_ref(&command));
        if let Some(told_table) = &self.probes.told_table {
            told_table(&command);
        }
    }

    /// Holds the nodes that an answer has named under a single [`NodesLeft`] guard. Nodes of
    /// later closer-node answers can join them before [`Self::send_collected`].
    pub(crate) fn collect(&self, nodes: Vec<RoutingNode>) -> CollectedNodes<'_> {
        let mut collected = CollectedNodes {
            nodes: Vec::new(),
            left: NodesLeft {
                count: 0,
                counts: &self.counts,
            },
        };
        collected.add(nodes);
        collected
    }

    /// Hands the nodes of an answer back to maintenance through the bounded
    /// non-blocking handover without holding the stage's worker place.
    pub(crate) fn send_back(&self, nodes: Vec<RoutingNode>) {
        self.send_collected(self.collect(nodes));
    }

    /// Hands all collected nodes back to maintenance under one shared deadline
    /// without blocking the caller or delaying forwarding its primary result.
    pub(crate) fn send_collected(&self, collected: CollectedNodes<'_>) {
        let CollectedNodes { nodes, left } = collected;
        let count = left.into_remaining();
        if nodes.is_empty() {
            debug_assert_eq!(count, 0);
            return;
        }
        let deadline = self
            .probes
            .way_back_deadline
            .as_ref()
            .map(|deadline| deadline());
        let observer: Arc<dyn NodeHandoverObserver> = Arc::new(QueryHandoverObserver {
            counts: Arc::clone(&self.counts),
        });
        let before = self.probes.before_way_back.clone();
        self.way_back
            .offer_nodes(nodes, Some(observer), deadline, before);
    }
}

struct QueryHandoverObserver {
    counts: Arc<NodeQueryCounts>,
}

impl NodeHandoverObserver for QueryHandoverObserver {
    fn on_went_back(&self, outcome: WentBack, remaining: usize) {
        let count = match outcome {
            WentBack::Queued => remaining.saturating_add(1),
            WentBack::TooLate | WentBack::Closed => remaining,
        };
        let left = NodesLeft {
            count,
            counts: &self.counts,
        };
        if let Some(rest) = left.offered(outcome) {
            let _ = rest.into_remaining();
        }
    }

    fn on_dropped_full(&self, count: usize) {
        self.counts.nodes_full_dropped.add(count);
    }

    fn on_dropped_stopped(&self, count: usize) {
        self.counts.nodes_task_dropped.add(count);
    }
}

/// Nodes collected across answers of one lookup, accounted by one [`NodesLeft`] guard so that
/// cancellation at any point charges every unqueued node once.
pub(crate) struct CollectedNodes<'a> {
    nodes: Vec<RoutingNode>,
    left: NodesLeft<'a>,
}

impl CollectedNodes<'_> {
    pub(crate) fn add(&mut self, nodes: Vec<RoutingNode>) {
        self.left.add(nodes.len());
        self.nodes.extend(nodes);
    }
}

/// Nodes that have not found room yet. They are counted when this is dropped.
struct NodesLeft<'a> {
    count: usize,
    counts: &'a NodeQueryCounts,
}

impl NodesLeft<'_> {
    fn add(&mut self, count: usize) {
        self.counts.nodes.add(count);
        self.count += count;
    }

    fn into_remaining(mut self) -> usize {
        std::mem::take(&mut self.count)
    }

    /// An accepted node leaves at most a shorter suffix. A refusal includes the
    /// attempted node and leaves nothing for the task's drop handler.
    fn offered(mut self, result: WentBack) -> Option<Self> {
        let reason = match result {
            WentBack::Queued => {
                self.count -= 1;
                self.counts.nodes_queued.one();
                return (self.count != 0).then_some(self);
            }
            WentBack::TooLate => &self.counts.nodes_timed_out,
            WentBack::Closed => &self.counts.nodes_closed_dropped,
        };
        reason.add(std::mem::take(&mut self.count));
        None
    }
}

impl Drop for NodesLeft<'_> {
    fn drop(&mut self) {
        self.counts.nodes_task_dropped.add(self.count);
    }
}

#[cfg(test)]
pub(crate) mod returning {
    use super::{BoxFuture, Duration, Instant, Question, RoutingNode};
    use bitmagnet_dht::DhtDiscoveryReceiver;
    use std::future::ready;
    use tokio::sync::mpsc::error::TryRecvError;

    pub(crate) fn answering<A: Clone + Send + Sync + 'static>(answer: A) -> Question<A> {
        Box::new(move |_, _| {
            let reply: BoxFuture<_> = Box::pin(ready(Some(answer.clone())));
            Box::pin(ready(Ok(reply)))
        })
    }

    /// The one slot is full. Making room once uses up most of the second
    /// allowed for the whole answer. Leave a tick for the paused timer to wake.
    pub(crate) async fn after_two(
        mut nodes: DhtDiscoveryReceiver,
        [first, second]: [RoutingNode; 2],
        mut timed_out: impl FnMut() -> bool,
    ) {
        let start = Instant::now();
        tokio::time::advance(Duration::from_millis(750)).await;
        assert_eq!(nodes.try_recv(), Ok(first));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(260)).await;
        for _ in 0..1_000 {
            if timed_out() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            start.elapsed() >= Duration::from_secs(1),
            "the answer still has time to send its nodes"
        );
        assert_eq!(nodes.try_recv(), Ok(second));
        assert!(matches!(
            nodes.try_recv(),
            Err(TryRecvError::Empty | TryRecvError::Disconnected)
        ));
    }
}

#[cfg(kani)]
mod proofs;
