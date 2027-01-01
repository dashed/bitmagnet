//! Owned execution of the crawler's DHT `get_peers` stage.

#[cfg(test)]
use std::future::Future;
use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
#[cfg(test)]
use std::{future::ready, net::SocketAddr};

use bitmagnet_dht::queue::{self, WayBack};
use bitmagnet_dht::{
    DhtDiscoverySender, DhtGetPeersReceiver, DhtInfoHashTriageRequest, DhtLookupEnd,
    DhtRuntimeClient, GetPeersResult, KTable, KTableCommand, KTableHashPeer, NodeHandover,
};
#[cfg(test)]
use bitmagnet_dht::{InfoHash, RoutingNode};
use bitmagnet_node_answers::{after_get_peers, Asked, Ends, Found, NoPeer};

use crate::closer_nodes::DhtGetPeersMoreNodes;
use crate::lookup_end::{EndsLookup, LookupStage, Lookups, Reported};
use crate::node_query::{for_stage, BoxFuture, NodeQuery, NodeQueryCounts, Probes, Question};
use crate::search::Search;
use crate::stage::{
    self, as_usize, reasons, Books, Counter, DhtCrawlerStagePlaces, Ended, Handed, Handoff, Held,
    NextQueue, Rest, Singles, StageStop,
};
use crate::{DhtMetaInfoRequest, DhtRequestMetaInfoInput};

const DEFAULT_MAX_INFLIGHT: NonZeroUsize = NonZeroUsize::new(200).unwrap();

/// Concurrency bound for accepted `get_peers` work, and how far one lookup goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DhtGetPeersWorkerConfig {
    pub max_inflight: NonZeroUsize,
    pub more_nodes: DhtGetPeersMoreNodes,
}

impl Default for DhtGetPeersWorkerConfig {
    fn default() -> Self {
        Self {
            max_inflight: DEFAULT_MAX_INFLIGHT,
            more_nodes: DhtGetPeersMoreNodes::default(),
        }
    }
}

/// Terminal state of the owned `get_peers` worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DhtGetPeersWorkerExit {
    /// Every shared-route producer is gone and every accepted task completed.
    InputClosed,
    /// Caller shutdown won before another completion or route receive.
    Shutdown {
        /// Requests drained from the closed input route.
        queued_dropped: usize,
        /// Accepted tasks whose abort was observed while joining.
        tasks_cancelled: usize,
        /// Ordered response-node suffixes abandoned by cancelled tasks.
        recursive_nodes_dropped: usize,
        /// Future metainfo requests abandoned by cancelled tasks.
        meta_info_requests_dropped: usize,
    },
}

reasons! {
    /// Why a hash leaves the crawler without a peer.
    enum Why {
        NoAnswer,
        /// Too many waited already for their turn to ask the same address.
        NotSent,
        NoPeers,
    }
}

impl From<NoPeer> for Why {
    fn from(reason: NoPeer) -> Self {
        match reason {
            NoPeer::NoAnswer => Self::NoAnswer,
            NoPeer::NotSent => Self::NotSent,
            NoPeer::NoPeers => Self::NoPeers,
        }
    }
}

#[derive(Default)]
struct AnswerCounts {
    without_peers: Counter,
    with_peers: Counter,
    peer_values: Counter,
    put_hash_commands: Counter,
}

/// Cloneable, sender-free view of `get_peers` worker counters.
#[derive(Clone, Default)]
pub struct DhtGetPeersWorkerStatsHandle {
    items: Books<Why>,
    nodes: Arc<NodeQueryCounts>,
    answers: Arc<AnswerCounts>,
}

/// One non-transactional snapshot of monotonic `get_peers` counters.
///
/// After normal EOF, `dequeued = queries_started = tasks_completed`,
/// `queries_started = queries_succeeded + queries_failed + queries_not_sent`,
/// `put_node_commands = queries_succeeded`, and
/// `drop_addr_commands = queries_failed`. Successful responses satisfy
/// `queries_succeeded = responses_without_peers + responses_with_peers`.
/// Recursive classification satisfies `recursive_nodes =
/// recursive_nodes_queued + recursive_nodes_closed_dropped +
/// recursive_nodes_timed_out_dropped`. Nonempty responses satisfy
/// `put_hash_commands = responses_with_peers` and `responses_with_peers =
/// meta_info_queued + meta_info_closed_dropped`. `peer_values` counts response
/// occurrences before the table normalizes addresses, so duplicates remain
/// visible in this counter.
///
/// Once the crawler has stopped, `queries_stopped` adds to `tasks_completed` in
/// the first equation and to `queries_succeeded + queries_failed`.
///
/// A lookup that asks closer nodes counts those questions apart: `closer_queries_started =
/// closer_queries_succeeded + closer_queries_failed + closer_queries_not_sent +
/// closer_queries_stopped`. Their answers count as responses and as `put_node_commands` too, so
/// there `queries_succeeded + closer_queries_succeeded` takes the place of `queries_succeeded`.
///
/// On shutdown, `dequeued = tasks_completed + shutdown_tasks_cancelled`.
/// Adding `shutdown_recursive_nodes_dropped` to the recursive-node equation
/// accounts for fanout abandoned by graceful task cancellation. In addition,
/// `responses_with_peers = meta_info_queued + meta_info_closed_dropped +
/// shutdown_meta_info_dropped`; a cancelled task can classify its returned
/// response before it reaches the later hash put. Consequently the normal-only
/// `put_hash_commands = responses_with_peers` equality is not claimed after
/// shutdown.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtGetPeersWorkerStats {
    pub dequeued: u64,
    pub queries_started: u64,
    pub tasks_completed: u64,
    pub queries_succeeded: u64,
    pub queries_failed: u64,
    /// Requests whose node was not asked, because too many waited already for their turn to
    /// ask the same address. The table is not told.
    pub queries_not_sent: u64,
    /// Requests that were given up because the crawler stopped: their node was not
    /// asked, or not heard out.
    pub queries_stopped: u64,
    /// Questions to nodes that are closer to the hash, after the one that named it had no peers.
    pub closer_queries_started: u64,
    pub closer_queries_succeeded: u64,
    /// The node did not answer in time. It stays in the table.
    pub closer_queries_failed: u64,
    /// It was not the question's turn in time, or too many waited already.
    pub closer_queries_not_sent: u64,
    pub closer_queries_stopped: u64,
    /// Attempted `PutNode` commands, including rejected or no-op commands.
    pub put_node_commands: u64,
    /// Attempted `DropAddr` commands, including absent-address commands.
    pub drop_addr_commands: u64,
    /// Ordered response nodes returned by successful queries.
    pub recursive_nodes: u64,
    pub recursive_nodes_queued: u64,
    /// Batches dropped immediately because the bounded node handover was at capacity.
    pub recursive_nodes_full_dropped: u64,
    /// Whole remaining response-node suffixes discarded after closure.
    pub recursive_nodes_closed_dropped: u64,
    /// Whole remaining response-node suffixes discarded at the shared deadline.
    pub recursive_nodes_timed_out_dropped: u64,
    pub responses_without_peers: u64,
    pub responses_with_peers: u64,
    /// Ordered peer occurrences returned by nonempty successful responses.
    pub peer_values: u64,
    /// Attempted `PutHash` commands, including rejected or no-op commands.
    pub put_hash_commands: u64,
    pub meta_info_queued: u64,
    pub meta_info_closed_dropped: u64,
    pub shutdown_queued_dropped: u64,
    pub shutdown_tasks_cancelled: u64,
    pub shutdown_recursive_nodes_dropped: u64,
    pub shutdown_meta_info_dropped: u64,
}

impl DhtGetPeersWorkerStatsHandle {
    #[must_use]
    pub(crate) fn places(&self) -> DhtCrawlerStagePlaces {
        self.items.places()
    }

    #[cfg(test)]
    pub(super) fn item_counts(&self) -> bitmagnet_stage_ledger::Counts {
        *self.items.counts()
    }

    /// The exits in the stage's own books, independent of the query and answer counters.
    #[cfg(test)]
    pub(super) fn endings(&self) -> (u64, u64, u64) {
        let c = self.items.counts();
        (
            c.left(Why::NoAnswer),
            c.left(Why::NotSent),
            c.left(Why::NoPeers),
        )
    }

    /// The counts of requests and results are of one moment, so their sums are right
    /// then. The others are read one by one, and theirs are right once the worker has
    /// ended.
    #[must_use]
    pub fn snapshot(&self) -> DhtGetPeersWorkerStats {
        let Self {
            items,
            nodes,
            answers,
        } = self;
        let items = items.counts();
        DhtGetPeersWorkerStats {
            dequeued: items.taken,
            queries_started: nodes.started.get(),
            tasks_completed: items.worked,
            queries_succeeded: nodes.succeeded.get(),
            queries_failed: nodes.failed.get(),
            queries_not_sent: nodes.not_sent.get(),
            queries_stopped: nodes.stopped.get(),
            closer_queries_started: nodes.closer.started.get(),
            closer_queries_succeeded: nodes.closer.succeeded.get(),
            closer_queries_failed: nodes.closer.failed.get(),
            closer_queries_not_sent: nodes.closer.not_sent.get(),
            closer_queries_stopped: nodes.closer.stopped.get(),
            put_node_commands: nodes.put_node_commands.get(),
            drop_addr_commands: nodes.drop_addr_commands.get(),
            recursive_nodes: nodes.nodes.get(),
            recursive_nodes_queued: nodes.nodes_queued.get(),
            recursive_nodes_full_dropped: nodes.nodes_full_dropped.get(),
            recursive_nodes_closed_dropped: nodes.nodes_closed_dropped.get(),
            recursive_nodes_timed_out_dropped: nodes.nodes_timed_out.get(),
            responses_without_peers: answers.without_peers.get(),
            responses_with_peers: answers.with_peers.get(),
            peer_values: answers.peer_values.get(),
            put_hash_commands: answers.put_hash_commands.get(),
            meta_info_queued: items.handed_on,
            meta_info_closed_dropped: items.refused,
            shutdown_queued_dropped: items.queue_dropped,
            shutdown_tasks_cancelled: items.dropped,
            shutdown_recursive_nodes_dropped: nodes.nodes_task_dropped.get(),
            shutdown_meta_info_dropped: items.results_dropped,
        }
    }
}

/// Owned, bounded consumer for the crawler's `get_peers` route.
///
/// At most `max_inflight` requests are accepted at once. The input is not
/// polled at capacity, so no extra request is retained outside the shared
/// route. EOF joins every accepted task. Shutdown closes and drains input,
/// aborts accepted tasks, and awaits every cancellation before returning.
/// Discovery and metainfo receiver closure is local to the affected task and
/// does not terminate this worker. Recursive fanout shares one absolute
/// one-second budget per successful response; expiry is biased over an
/// equal-ready capacity reservation and classifies the whole remaining suffix.
#[must_use = "the worker must be run to consume get-peers work"]
pub(crate) struct DhtGetPeersWorker {
    client: DhtRuntimeClient,
    core: DhtGetPeersWorkerCore,
}

impl DhtGetPeersWorker {
    #[cfg(test)]
    pub(crate) fn config_for_test(&self) -> DhtGetPeersWorkerConfig {
        DhtGetPeersWorkerConfig {
            max_inflight: self.core.stats.items.at_once(),
            more_nodes: self.core.more_nodes,
        }
    }

    /// Construct a worker with an explicit concurrency bound.
    pub(crate) fn with_config(
        input: DhtGetPeersReceiver,
        client: DhtRuntimeClient,
        table: KTable,
        meta_info: DhtRequestMetaInfoInput,
        discovery: DhtDiscoverySender,
        config: DhtGetPeersWorkerConfig,
    ) -> (Self, DhtGetPeersWorkerStatsHandle) {
        let stats = DhtGetPeersWorkerStatsHandle::default();
        (
            Self {
                client,
                core: DhtGetPeersWorkerCore::new(
                    input,
                    table,
                    meta_info,
                    discovery,
                    config.max_inflight,
                    stats.clone(),
                )
                .asking_more(config.more_nodes),
            },
            stats,
        )
    }

    /// Asks nodes only as long as `search` lasts.
    pub(crate) fn searching(mut self, search: Search) -> Self {
        self.core.search = search;
        self
    }

    /// Share the crawler's bounded non-blocking node handover.
    pub(crate) fn with_handover(mut self, handover: NodeHandover) -> Self {
        self.core.handover = handover;
        self
    }

    /// `lookups` hears how each lookup ends that ends here.
    ///
    /// In production a `DhtGetPeersWorker` must be paired with [`Lookups`] before it can run.
    pub(crate) fn telling(self, lookups: Lookups) -> DhtGetPeersWorkerWithLookups {
        DhtGetPeersWorkerWithLookups {
            worker: self,
            lookups,
        }
    }

    /// Run until route EOF or caller shutdown (unit tests without a shared [`Lookups`] table).
    #[cfg(test)]
    pub(crate) async fn run(self, shutdown: StageStop) -> DhtGetPeersWorkerExit {
        self.telling(Lookups::ignored()).run(shutdown).await
    }
}

/// A [`DhtGetPeersWorker`] bound to the crawler's shared [`Lookups`] table.
#[must_use = "the worker must be run to consume get-peers work"]
pub(crate) struct DhtGetPeersWorkerWithLookups {
    worker: DhtGetPeersWorker,
    lookups: Lookups,
}

impl DhtGetPeersWorkerWithLookups {
    /// Run until route EOF or caller shutdown.
    ///
    /// Shutdown is biased ahead of ready task joins and receives. Cancelling an
    /// already-started runtime query stops awaiting it, but cannot retract a
    /// UDP datagram that may already have been sent. Downstream receiver
    /// closure is counted by the child and does not stop later input work.
    pub(crate) async fn run(mut self, shutdown: StageStop) -> DhtGetPeersWorkerExit {
        let client = self.worker.client.clone();
        let question: Question<GetPeersResult> = Box::new(move |node, info_hash| {
            let client = client.clone();
            Box::pin(async move {
                let query = client.admit(node).await?;
                let answer: BoxFuture<_> =
                    Box::pin(async move { query.get_peers(info_hash).await.ok() });
                Ok(answer)
            })
        });
        self.worker
            .core
            .run(shutdown, self.lookups, question, Probes::default(), None)
            .await
    }
}

pub(super) struct DhtGetPeersWorkerCore {
    input: DhtGetPeersReceiver,
    table: KTable,
    meta_info: DhtRequestMetaInfoInput,
    handover: NodeHandover,
    search: Search,
    more_nodes: DhtGetPeersMoreNodes,
    #[cfg(test)]
    lookups: Option<Lookups>,
    stats: DhtGetPeersWorkerStatsHandle,
}

/// Where the tests hold up a result before it is handed on.
type BeforeHandOn = Box<dyn Fn(DhtMetaInfoRequest) -> BoxFuture<()> + Send + Sync>;

impl DhtGetPeersWorkerCore {
    pub(super) fn new(
        input: DhtGetPeersReceiver,
        table: KTable,
        meta_info: DhtRequestMetaInfoInput,
        discovery: DhtDiscoverySender,
        max_inflight: NonZeroUsize,
        stats: DhtGetPeersWorkerStatsHandle,
    ) -> Self {
        stats.items.begin(max_inflight, NonZeroUsize::MIN);
        Self {
            input,
            table,
            meta_info,
            handover: NodeHandover::new(discovery),
            search: Search::without_end(),
            more_nodes: DhtGetPeersMoreNodes::default(),
            #[cfg(test)]
            lookups: None,
            stats,
        }
    }

    pub(super) const fn asking_more(mut self, nodes: DhtGetPeersMoreNodes) -> Self {
        self.more_nodes = nodes;
        self
    }

    #[cfg(test)]
    pub(super) fn searching(mut self, search: Search) -> Self {
        self.search = search;
        self
    }

    #[cfg(test)]
    pub(super) fn with_handover(mut self, handover: NodeHandover) -> Self {
        self.handover = handover;
        self
    }

    /// The stage with a question of the test's own, and points to hold it up.
    #[cfg(test)]
    pub(super) async fn run_with<F, Q, QF, E, FD, BR, BRF, BM, BMF, OC>(
        &mut self,
        shutdown: F,
        query: Q,
        fanout_deadline: FD,
        before_recursive_reserve: BR,
        before_meta_info_send: BM,
        observe_command: OC,
    ) -> DhtGetPeersWorkerExit
    where
        F: Future<Output = ()> + Send + 'static,
        Q: Fn(SocketAddr, InfoHash) -> QF + Clone + Send + Sync + 'static,
        QF: Future<Output = Result<GetPeersResult, E>> + Send + 'static,
        E: Send + 'static,
        FD: Fn() -> tokio::time::Instant + Clone + Send + Sync + 'static,
        BR: Fn(usize, RoutingNode) -> BRF + Clone + Send + Sync + 'static,
        BRF: Future<Output = ()> + Send + 'static,
        BM: Fn(DhtMetaInfoRequest) -> BMF + Clone + Send + Sync + 'static,
        BMF: Future<Output = ()> + Send + 'static,
        OC: Fn(&KTableCommand) + Clone + Send + Sync + 'static,
    {
        let question: Question<GetPeersResult> = Box::new(move |node, info_hash| {
            let answer = query(node, info_hash);
            let answer: BoxFuture<_> = Box::pin(async move { answer.await.ok() });
            Box::pin(ready(Ok(answer)))
        });
        let probes = Probes {
            way_back_deadline: Some(Box::new(fanout_deadline)),
            before_way_back: Some(Arc::new(move |index, node| {
                Box::pin(before_recursive_reserve(index, node))
            })),
            told_table: Some(Box::new(observe_command)),
        };
        let before_hand_on: BeforeHandOn =
            Box::new(move |request| Box::pin(before_meta_info_send(request)));
        let lookups = self.lookups.clone().unwrap_or_else(Lookups::ignored);
        self.run(
            stage::test_stage_stop(shutdown),
            lookups,
            question,
            probes,
            Some(before_hand_on),
        )
        .await
    }

    #[cfg(test)]
    pub(super) async fn run_asking(
        &mut self,
        time_is_up: StageStop,
        question: Question<GetPeersResult>,
        before: BeforeHandOn,
    ) -> DhtGetPeersWorkerExit {
        let lookups = self.lookups.clone().unwrap_or_else(Lookups::ignored);
        self.run(
            time_is_up,
            lookups,
            question,
            Probes::default(),
            Some(before),
        )
        .await
    }

    async fn run(
        &mut self,
        time_is_up: StageStop,
        lookups: Lookups,
        question: Question<GetPeersResult>,
        probes: Probes,
        before_hand_on: Option<BeforeHandOn>,
    ) -> DhtGetPeersWorkerExit {
        let stage = Reported::new(
            GetPeersStage {
                node: NodeQuery {
                    question,
                    search: self.search.clone(),
                    table: self.table.clone(),
                    way_back: WayBack::with_handover(self.handover.clone()),
                    counts: Arc::clone(&self.stats.nodes),
                    probes,
                },
                more_nodes: self.more_nodes,
                meta_info: NextQueue::new(self.meta_info.clone()),
                before_hand_on,
                answers: Arc::clone(&self.stats.answers),
            },
            lookups,
        );
        let ended = stage::run(
            stage,
            &mut self.input,
            Singles,
            &self.stats.items,
            time_is_up,
        )
        .await;
        if matches!(ended, Ended::TimeIsUp) {
            self.handover.stop_and_drain().await;
        }
        let counts = self.stats.items.counts();
        let nodes = &self.stats.nodes;
        match ended {
            Ended::Done => DhtGetPeersWorkerExit::InputClosed,
            Ended::TimeIsUp => DhtGetPeersWorkerExit::Shutdown {
                queued_dropped: as_usize(counts.queue_dropped),
                tasks_cancelled: as_usize(counts.dropped),
                recursive_nodes_dropped: nodes.nodes_task_dropped.as_usize(),
                meta_info_requests_dropped: as_usize(counts.results_dropped),
            },
        }
    }
}

struct GetPeersStage {
    node: NodeQuery<queue::GetPeers, GetPeersResult>,
    more_nodes: DhtGetPeersMoreNodes,
    meta_info: NextQueue<queue::RequestMetaInfo, DhtMetaInfoRequest, queue::GetPeers>,
    before_hand_on: Option<BeforeHandOn>,
    answers: Arc<AnswerCounts>,
}

impl EndsLookup for Why {
    /// The next stage asks the peers.
    const GOES_ON: Option<DhtLookupEnd> = None;

    fn lookup_end(self) -> Option<DhtLookupEnd> {
        match self {
            Self::NoAnswer => Some(DhtLookupEnd::NoAnswer),
            // It was not this node's turn.
            Self::NotSent => None,
            Self::NoPeers => Some(DhtLookupEnd::Failed),
        }
    }
}

impl GetPeersStage {
    async fn look_up_hash(
        &self,
        request: DhtInfoHashTriageRequest,
        held: &mut Held<Reported<Self>>,
    ) -> Rest<Why> {
        let reply = self
            .node
            .ask(&request, held, |r| (r.id, r.nodes, r.values))
            .await;
        let closer = match &reply.asked {
            Asked::Answer(answer) if answer.knows.is_empty() => self.more_nodes.of(
                reply.question.hash,
                reply.question.node,
                answer.id.id(),
                &answer.nodes,
            ),
            _ => Vec::new(),
        };
        let Ends { nodes, becomes } = after_get_peers(reply.question, reply.asked);
        let mut named = self.node.collect(nodes);
        let found = match for_stage(becomes) {
            Ok(found) => {
                self.answers.with_peers.one();
                self.answers.peer_values.add(found.knows.len());
                Some(found)
            }
            Err(Rest::Leave(Why::NoPeers)) => {
                self.answers.without_peers.one();
                let mut found = None;
                let mut is_stopped = false;
                for addr in closer {
                    let reply = self
                        .node
                        .ask_closer(addr, request.info_hash, held, |r| (r.id, r.nodes, r.values))
                        .await;
                    let Ends { nodes, becomes } = after_get_peers(reply.question, reply.asked);
                    named.add(nodes);
                    match for_stage::<_, _, _, _, Why>(becomes) {
                        Ok(peers) => {
                            self.answers.with_peers.one();
                            self.answers.peer_values.add(peers.knows.len());
                            found = Some(peers);
                            break;
                        }
                        Err(Rest::Leave(Why::NoPeers)) => {
                            self.answers.without_peers.one();
                        }
                        Err(Rest::Leave(Why::NoAnswer | Why::NotSent)) => {}
                        Err(Rest::GivenUp) => {
                            is_stopped = true;
                            break;
                        }
                        Err(Rest::GoOn(_)) => unreachable!("for_stage returns Ok for GoOn"),
                    }
                }
                if is_stopped {
                    self.node.send_collected(named);
                    return Rest::GivenUp;
                }
                found
            }
            Err(rest) => return rest,
        };
        let Some(Found {
            hash,
            node,
            knows: values,
        }) = found
        else {
            self.node.send_collected(named);
            return Rest::Leave(Why::NoPeers);
        };
        let peers = values.iter().map(|&addr| KTableHashPeer { addr }).collect();
        let found = held.found(DhtMetaInfoRequest {
            info_hash: hash,
            // The one that had the peers, since it is asked for the counts later.
            source_node_addr: node,
            peers: values,
        });
        self.node.send_collected(named);
        self.node
            .tell_table(KTableCommand::PutHash { id: hash, peers });
        self.answers.put_hash_commands.one();
        Rest::GoOn(found)
    }
}

impl LookupStage for GetPeersStage {
    type At = queue::GetPeers;
    type Input = DhtInfoHashTriageRequest;
    type Found = DhtMetaInfoRequest;
    type Reason = Why;

    fn hash_and_sender(request: &Self::Input) -> (bitmagnet_dht::InfoHash, IpAddr) {
        (request.info_hash, request.source_node_addr.ip())
    }

    async fn look_up(&self, request: Self::Input, held: &mut Held<Reported<Self>>) -> Rest<Why> {
        self.look_up_hash(request, held).await
    }

    async fn hand_on(&self, request: Self::Found, send: Handoff<'_, Self::At>) -> Handed<Self::At> {
        if let Some(before) = &self.before_hand_on {
            before(request.clone()).await;
        }
        send.to(&self.meta_info, request).await
    }
}

#[cfg(test)]
pub(crate) use tests::checked_return;

#[cfg(test)]
#[path = "closer_nodes_drive.rs"]
mod closer_nodes_drive;

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddrV6};
    use std::sync::atomic::{
        AtomicBool, AtomicUsize as TestAtomicUsize, Ordering, Ordering as TestOrdering,
    };
    use std::sync::Mutex;

    use bitmagnet_dht::{
        dht_discovery_channel, dht_get_peers_channel, DhtAddressBusy, DhtDiscoveryReceiver,
        DhtGetPeersInput, KTableNodeOption,
    };
    use tokio::sync::{oneshot, Semaphore};

    use super::*;
    use crate::node_query::{returning, WAY_BACK_TIMEOUT as RECURSIVE_FANOUT_TIMEOUT};
    use crate::{
        dht_request_meta_info_channel, DhtRequestMetaInfoInput, DhtRequestMetaInfoReceiver,
    };

    fn id(value: u8) -> InfoHash {
        let mut bytes = [0_u8; 20];
        bytes[19] = value;
        InfoHash::from(bytes)
    }

    fn node_id(value: u8) -> bitmagnet_dht::NodeId {
        let mut bytes = [0_u8; 20];
        bytes[19] = value;
        bitmagnet_dht::NodeId::from(bytes)
    }

    fn ipv4(value: u8) -> SocketAddr {
        SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, value)),
            10_000 + u16::from(value),
        )
    }

    fn ipv6(value: u8, scope: u32) -> SocketAddr {
        SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, u16::from(value)),
            20_000 + u16::from(value),
            u32::from(value),
            scope,
        ))
    }

    fn node(value: u8) -> RoutingNode {
        RoutingNode {
            id: node_id(value),
            addr: ipv4(value),
        }
    }

    fn request(value: u8) -> DhtInfoHashTriageRequest {
        DhtInfoHashTriageRequest {
            info_hash: id(value),
            source_node_addr: ipv4(value),
        }
    }

    #[allow(clippy::type_complexity)]
    fn core(
        max_inflight: usize,
        discovery_capacity: usize,
    ) -> (
        DhtGetPeersInput,
        DhtGetPeersWorkerCore,
        DhtGetPeersWorkerStatsHandle,
        KTable,
        DhtRequestMetaInfoInput,
        DhtRequestMetaInfoReceiver,
        DhtDiscoveryReceiver,
    ) {
        let (input, receiver) = dht_get_peers_channel();
        let (meta_info, meta_info_receiver) = dht_request_meta_info_channel();
        let meta_info_probe = meta_info.clone();
        let (discovery, discovery_receiver) =
            dht_discovery_channel(NonZeroUsize::new(discovery_capacity).unwrap());
        let table = KTable::new(node_id(250));
        let stats = DhtGetPeersWorkerStatsHandle::default();
        let core = DhtGetPeersWorkerCore::new(
            receiver,
            table.clone(),
            meta_info,
            discovery,
            NonZeroUsize::new(max_inflight).unwrap(),
            stats.clone(),
        );
        (
            input,
            core,
            stats,
            table,
            meta_info_probe,
            meta_info_receiver,
            discovery_receiver,
        )
    }

    fn deadline() -> tokio::time::Instant {
        tokio::time::Instant::now() + RECURSIVE_FANOUT_TIMEOUT
    }

    async fn yield_until(mut predicate: impl FnMut() -> bool) {
        for _ in 0..1_000 {
            if predicate() {
                return;
            }
            tokio::task::yield_now().await;
        }
        assert!(predicate(), "condition did not become true after yielding");
    }

    fn assert_send<T: Send>() {}
    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn public_defaults_traits_and_saturating_snapshot_are_exact() {
        assert_eq!(DhtGetPeersWorkerConfig::default().max_inflight.get(), 200);
        assert_send::<DhtGetPeersWorker>();
        assert_send_sync::<DhtGetPeersWorkerConfig>();
        assert_send_sync::<DhtGetPeersWorkerExit>();
        assert_send_sync::<DhtGetPeersWorkerStats>();
        assert_send_sync::<DhtGetPeersWorkerStatsHandle>();
    }

    #[tokio::test]
    async fn pre_ready_shutdown_drains_input_without_starting_queries() {
        let (input, mut core, stats, _, _, mut meta_receiver, mut discovery_receiver) = core(2, 2);
        input.send(request(1)).await.unwrap();
        input.send(request(2)).await.unwrap();
        let query_calls = Arc::new(TestAtomicUsize::new(0));
        let calls = Arc::clone(&query_calls);

        let exit = core
            .run_with(
                ready(()),
                move |_, _| {
                    calls.fetch_add(1, TestOrdering::Relaxed);
                    ready(Ok::<_, ()>(GetPeersResult {
                        id: node_id(1),
                        values: vec![],
                        nodes: vec![],
                    }))
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await;

        assert_eq!(
            exit,
            DhtGetPeersWorkerExit::Shutdown {
                queued_dropped: 2,
                tasks_cancelled: 0,
                recursive_nodes_dropped: 0,
                meta_info_requests_dropped: 0,
            }
        );
        assert_eq!(query_calls.load(TestOrdering::Relaxed), 0);
        assert_eq!(
            stats.snapshot(),
            DhtGetPeersWorkerStats {
                shutdown_queued_dropped: 2,
                ..DhtGetPeersWorkerStats::default()
            }
        );
        assert_eq!(
            meta_receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );
        assert_eq!(
            discovery_receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );
    }

    #[tokio::test]
    async fn the_end_of_the_search_gives_up_the_question() {
        let (input, core, stats, _, _, _, _) = core(1, 1);
        input.send(request(7)).await.unwrap();
        drop(input);
        let (search, stop) = Search::new();
        stop.end();
        let ask: Question<GetPeersResult> =
            Box::new(|_, _| Box::pin(async { panic!("the search has ended") }));
        let exit = core
            .searching(search)
            .run(
                crate::stage::test_stage_stop(pending()),
                Lookups::ignored(),
                ask,
                Probes::default(),
                None,
            )
            .await;
        assert_eq!(exit, DhtGetPeersWorkerExit::InputClosed);
        let counted = stats.items.counts();
        assert_eq!(
            (counted.gave_up, counted.worked),
            (1, 0),
            "a search stop leaves no reason for the node"
        );
        assert_eq!(stats.snapshot().queries_stopped, 1);
    }

    #[tokio::test]
    async fn error_drops_source_address_and_completes_without_downstream_work() {
        let (input, mut core, stats, table, _, mut meta_receiver, mut discovery_receiver) =
            core(1, 1);
        let source = ipv6(9, 7);
        let existing = RoutingNode {
            id: node_id(90),
            addr: source,
        };
        assert!(matches!(
            table.put_node(existing),
            bitmagnet_dht::RoutingPutResult::Accepted
        ));
        let _ = table.put_node(existing);
        let retained = table.node_handle(existing.id).unwrap();
        let req = DhtInfoHashTriageRequest {
            info_hash: id(9),
            source_node_addr: source,
        };
        input.send(req).await.unwrap();
        drop(input);
        let commands = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&commands);

        let exit = core
            .run_with(
                pending(),
                |_, _| ready(Err::<GetPeersResult, _>("query failed")),
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                move |command| observed.lock().unwrap().push(command.clone()),
            )
            .await;

        assert_eq!(exit, DhtGetPeersWorkerExit::InputClosed);
        assert!(retained.dropped());
        assert!(table.node_handle(existing.id).is_none());
        assert_eq!(
            *commands.lock().unwrap(),
            vec![KTableCommand::DropAddr { addr: source }]
        );
        assert_eq!(
            stats.snapshot(),
            DhtGetPeersWorkerStats {
                dequeued: 1,
                queries_started: 1,
                tasks_completed: 1,
                queries_failed: 1,
                drop_addr_commands: 1,
                ..DhtGetPeersWorkerStats::default()
            }
        );
        assert!(meta_receiver.try_recv().is_err());
        assert!(discovery_receiver.try_recv().is_err());
        let counted = stats.items.counts();
        assert_eq!(
            (counted.left(Why::NoAnswer), counted.left(Why::NotSent)),
            (1, 0),
            "the question went unanswered"
        );
    }

    #[tokio::test]
    async fn a_node_that_was_not_asked_stays_in_the_table() {
        let (input, mut core, stats, table, _, _meta_receiver, _discovery_receiver) = core(1, 1);
        // Twice, so that the table finds it by its address too, see `KTableCore`.
        let _ = table.put_node(node(9));
        let _ = table.put_node(node(9));
        let _ = table.put_node(node(9));
        let request = DhtInfoHashTriageRequest {
            info_hash: id(7),
            source_node_addr: node(9).addr,
        };
        input.send(request).await.unwrap();
        drop(input);

        let busy: Question<GetPeersResult> = Box::new(|_, _| Box::pin(ready(Err(DhtAddressBusy))));
        let exit = core
            .run(
                crate::stage::test_stage_stop(pending()),
                Lookups::ignored(),
                busy,
                Probes::default(),
                None,
            )
            .await;
        assert_eq!(exit, DhtGetPeersWorkerExit::InputClosed);
        assert!(table.node_handle(node_id(9)).is_some());
        assert_eq!(
            stats.snapshot(),
            DhtGetPeersWorkerStats {
                dequeued: 1,
                queries_started: 1,
                queries_not_sent: 1,
                tasks_completed: 1,
                ..Default::default()
            }
        );

        assert!(table.drop_addr(node(9).addr), "the table would find it");
        let counted = stats.items.counts();
        assert_eq!(
            (counted.left(Why::NoAnswer), counted.left(Why::NotSent)),
            (0, 1),
            "the question never went out"
        );
    }

    #[tokio::test]
    async fn it_says_how_each_lookup_ends_that_ends_here() {
        use bitmagnet_dht::{DhtTriedInfoHashes, DhtWhichHashesRest};

        let answer = |values| GetPeersResult {
            id: node_id(9),
            values,
            nodes: vec![],
        };
        for (reply, expected, taken_again) in [
            (Some(Ok(answer(vec![]))), Some("failed"), false),
            // The next stage says how this one ends.
            (Some(Ok(answer(vec![ipv4(30)]))), None, false),
            (Some(Err("query failed")), Some("no_answer"), false),
            // It wasn't asked, so a later sample can try the hash again without counting a failure.
            (None, None, true),
        ] {
            let case = format!("{reply:?}");
            let (input, mut core, _, _, _, _meta_receiver, _discovery_receiver) = core(1, 1);
            let tried = DhtTriedInfoHashes::new(Some(DhtWhichHashesRest::Count));
            let req = request(7);
            assert!(tried.goes_on(req.info_hash, req.source_node_addr.ip()));
            assert!(!tried.goes_on(req.info_hash, req.source_node_addr.ip()));
            core.lookups = Some(Lookups::heard_by(tried.clone()));
            input.send(req).await.unwrap();
            drop(input);
            if let Some(reply) = reply {
                core.run_with(
                    pending(),
                    move |_, _| ready(reply.clone()),
                    deadline,
                    |_, _| ready(()),
                    |_| ready(()),
                    |_| {},
                )
                .await;
            } else {
                let busy: Question<GetPeersResult> =
                    Box::new(|_, _| Box::pin(ready(Err(DhtAddressBusy))));
                core.run(
                    crate::stage::test_stage_stop(pending()),
                    Lookups::heard_by(tried.clone()),
                    busy,
                    Probes::default(),
                    None,
                )
                .await;
            }

            let ends = tried.counts().lookups.into_iter();
            let ends: Vec<_> = ends.filter(|(_, count)| *count > 0).collect();
            let expected = expected.map(|end| (["as_before", "0", end], 1));
            assert_eq!(ends, Vec::from_iter(expected), "{case}");
            assert_eq!(
                tried.goes_on(req.info_hash, req.source_node_addr.ip()),
                taken_again,
                "{case}"
            );
            assert!(
                !tried.goes_on(req.info_hash, req.source_node_addr.ip()),
                "only once"
            );
        }
    }

    #[tokio::test]
    async fn success_preserves_recursive_order_peer_duplicates_and_command_order() {
        let (input, mut core, stats, table, _, mut meta_receiver, mut discovery_receiver) =
            core(1, 4);
        let req = request(7);
        let response_id = node_id(70);
        let nodes = vec![node(1), node(2)];
        let peers = vec![ipv4(40), ipv6(41, 12), ipv4(40)];
        let result = GetPeersResult {
            id: response_id,
            values: peers.clone(),
            nodes: nodes.clone(),
        };
        input.send(req).await.unwrap();
        drop(input);
        let commands = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&commands);

        assert_eq!(
            core.run_with(
                pending(),
                move |_, _| ready(Ok::<_, ()>(result.clone())),
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                move |command| observed.lock().unwrap().push(command.clone()),
            )
            .await,
            DhtGetPeersWorkerExit::InputClosed
        );

        assert_eq!(discovery_receiver.recv().await, Some(nodes[0]));
        assert_eq!(discovery_receiver.recv().await, Some(nodes[1]));
        let metadata = meta_receiver.recv().await.expect("a request for metadata");
        assert_eq!(
            metadata.info_hash, req.info_hash,
            "metadata keeps the requested hash"
        );
        assert_eq!(metadata.source_node_addr, req.source_node_addr);
        assert_eq!(metadata.peers, peers);
        let commands = commands.lock().unwrap();
        assert_eq!(commands.len(), 2);
        assert_eq!(
            commands[0],
            KTableCommand::PutNode {
                node: RoutingNode {
                    id: response_id,
                    addr: req.source_node_addr,
                },
                options: vec![KTableNodeOption::Responded],
            }
        );
        assert_eq!(
            commands[1],
            KTableCommand::PutHash {
                id: req.info_hash,
                peers: peers
                    .iter()
                    .copied()
                    .map(|addr| KTableHashPeer { addr })
                    .collect(),
            }
        );
        let handle = table.node_handle(response_id).unwrap();
        assert_eq!(handle.addr(), req.source_node_addr);
        assert!(handle.last_responded_at().is_some());
        assert_eq!(table.hash(req.info_hash).unwrap().peers.len(), 2);
        assert_eq!(
            stats.snapshot(),
            DhtGetPeersWorkerStats {
                dequeued: 1,
                queries_started: 1,
                tasks_completed: 1,
                queries_succeeded: 1,
                put_node_commands: 1,
                recursive_nodes: 2,
                recursive_nodes_queued: 2,
                responses_with_peers: 1,
                peer_values: 3,
                put_hash_commands: 1,
                meta_info_queued: 1,
                ..DhtGetPeersWorkerStats::default()
            }
        );
        assert_eq!(stats.items.counts().went_on, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn one_absolute_discovery_deadline_keeps_prefix_and_times_out_suffix() {
        checked_return().await;
    }

    pub(crate) async fn checked_return() -> queue::Position {
        let (input, mut core, stats, _, _, mut meta_receiver, discovery_receiver) = core(1, 1);
        let req = request(8);
        let question = returning::answering(GetPeersResult {
            id: node_id(80),
            values: vec![ipv4(60)],
            nodes: vec![node(1), node(2), node(3), node(4)],
        });
        input.send(req).await.unwrap();
        drop(input);
        let run = tokio::spawn(async move {
            core.run(
                crate::stage::test_stage_stop(pending()),
                Lookups::ignored(),
                question,
                Probes::default(),
                None,
            )
            .await
        });
        yield_until(|| stats.snapshot().recursive_nodes_queued == 1).await;
        // Worker does not hold its place or delay MetaInfo while handover waits on discovery.
        let places = stats.places();
        assert_eq!(
            places.handing_on, 0,
            "handover must not hold the worker place"
        );
        assert_eq!(run.await.unwrap(), DhtGetPeersWorkerExit::InputClosed);
        assert_eq!(
            meta_receiver.recv().await,
            Some(DhtMetaInfoRequest {
                info_hash: req.info_hash,
                source_node_addr: req.source_node_addr,
                peers: vec![ipv4(60)],
            })
        );
        assert_eq!(
            meta_receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected),
            "one answer must go forward exactly once"
        );
        returning::after_two(discovery_receiver, [node(1), node(2)], || {
            stats.snapshot().recursive_nodes_timed_out_dropped == 2
        })
        .await;
        assert_eq!(stats.snapshot().recursive_nodes_queued, 2);
        assert_eq!(
            stats.snapshot().recursive_nodes_timed_out_dropped,
            2,
            "the deadline accounts for every node still waiting"
        );
        assert_eq!(stats.snapshot().put_hash_commands, 1);
        <<GetPeersStage as LookupStage>::At as queue::At>::POSITION
    }

    #[tokio::test]
    async fn capacity_bound_does_not_dequeue_an_extra_request_and_eof_joins_tasks() {
        let (input, mut core, stats, _, _, _, _) = core(2, 1);
        for value in 1..=3 {
            input.send(request(value)).await.unwrap();
        }
        drop(input);
        let permits = Arc::new(Semaphore::new(0));
        let query_calls = Arc::new(TestAtomicUsize::new(0));
        let run_permits = Arc::clone(&permits);
        let run_calls = Arc::clone(&query_calls);
        let run = tokio::spawn(async move {
            core.run_with(
                pending(),
                move |_, _| {
                    let permits = Arc::clone(&run_permits);
                    let calls = Arc::clone(&run_calls);
                    async move {
                        calls.fetch_add(1, TestOrdering::Relaxed);
                        permits.acquire_owned().await.unwrap().forget();
                        Ok::<_, ()>(GetPeersResult {
                            id: node_id(99),
                            values: vec![],
                            nodes: vec![],
                        })
                    }
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await
        });

        yield_until(|| query_calls.load(TestOrdering::Relaxed) == 2).await;
        assert_eq!(stats.snapshot().dequeued, 2);
        assert!(!run.is_finished());
        permits.add_permits(1);
        yield_until(|| query_calls.load(TestOrdering::Relaxed) == 3).await;
        assert_eq!(stats.snapshot().dequeued, 3);
        permits.add_permits(2);
        assert_eq!(run.await.unwrap(), DhtGetPeersWorkerExit::InputClosed);
        assert_eq!(stats.snapshot().tasks_completed, 3);
    }

    #[tokio::test]
    async fn shutdown_during_query_counts_only_started_owned_task() {
        let (input, mut core, stats, _, _, _, _) = core(1, 1);
        input.send(request(1)).await.unwrap();
        let (started_tx, started_rx) = oneshot::channel();
        let started_tx = Arc::new(Mutex::new(Some(started_tx)));
        let started = Arc::clone(&started_tx);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let run = tokio::spawn(async move {
            core.run_with(
                async move {
                    let _ = shutdown_rx.await;
                },
                move |_, _| {
                    if let Some(tx) = started.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    pending::<Result<GetPeersResult, ()>>()
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await
        });
        started_rx.await.unwrap();
        shutdown_tx.send(()).unwrap();
        assert_eq!(
            run.await.unwrap(),
            DhtGetPeersWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                recursive_nodes_dropped: 0,
                meta_info_requests_dropped: 0,
            }
        );
        assert_eq!(
            stats.snapshot(),
            DhtGetPeersWorkerStats {
                dequeued: 1,
                queries_started: 1,
                shutdown_tasks_cancelled: 1,
                ..DhtGetPeersWorkerStats::default()
            }
        );
    }

    #[tokio::test]
    async fn shutdown_after_recursive_prefix_conserves_suffix_and_future_meta() {
        let (input, mut core, stats, _, _, _meta_receiver, mut discovery_receiver) = core(1, 1);
        input.send(request(1)).await.unwrap();
        let (barrier_tx, barrier_rx) = oneshot::channel();
        let barrier_tx = Arc::new(Mutex::new(Some(barrier_tx)));
        let barrier = Arc::clone(&barrier_tx);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let run = tokio::spawn(async move {
            core.run_with(
                async move {
                    let _ = shutdown_rx.await;
                },
                |_, _| {
                    ready(Ok::<_, ()>(GetPeersResult {
                        id: node_id(70),
                        values: vec![ipv4(50)],
                        nodes: vec![node(1), node(2), node(3)],
                    }))
                },
                deadline,
                move |index, _| {
                    if index == 1 {
                        if let Some(tx) = barrier.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                    }
                    ready(())
                },
                |_| ready(()),
                |_| {},
            )
            .await
        });
        barrier_rx.await.unwrap();
        shutdown_tx.send(()).unwrap();
        assert_eq!(
            run.await.unwrap(),
            DhtGetPeersWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 0,
                recursive_nodes_dropped: 2,
                meta_info_requests_dropped: 0,
            }
        );
        assert_eq!(discovery_receiver.recv().await, Some(node(1)));
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.tasks_completed, 1);
        assert_eq!(snapshot.responses_with_peers, 1);
        assert_eq!(snapshot.peer_values, 1);
        assert_eq!(snapshot.put_hash_commands, 1);
        assert_eq!(snapshot.meta_info_queued, 1);
        assert_eq!(snapshot.shutdown_recursive_nodes_dropped, 2);
        assert_eq!(snapshot.shutdown_meta_info_dropped, 0);
    }

    #[tokio::test]
    async fn shared_handover_stop_from_maintenance_retains_stop_for_downstream_offers() {
        use std::net::SocketAddrV4;

        use bitmagnet_dht::{
            dht_info_hash_triage_channel, DhtCrawlerMaintenanceConfig,
            DhtCrawlerMaintenanceSupervisor, DhtCrawlerMaintenanceSupervisorExit, DhtRuntime,
            DhtRuntimeConfig, NodeHandoverStats,
        };
        use tokio::sync::watch;

        // Wire maintenance and downstream get_peers to the exact same shared
        // NodeHandover instance as `DhtCrawlerPipelineSupervisor` (`pipeline_supervisor.rs`).
        let runtime_config = DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            ..DhtRuntimeConfig::default()
        };
        let mut runtime = DhtRuntime::start(runtime_config).await.unwrap();
        let client = runtime.client();
        let table = runtime.table().clone();
        let discovery_receiver = runtime
            .take_discovered_nodes()
            .expect("runtime exposes discovery receiver once");
        let discovery = discovery_receiver
            .try_sender()
            .expect("live runtime retains discovery sender");
        let discovery_stats = discovery.stats_handle();
        let (triage_input, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (maintenance, _maintenance_stats) = DhtCrawlerMaintenanceSupervisor::with_config(
            discovery_receiver,
            &client,
            &table,
            &triage_input,
            DhtCrawlerMaintenanceConfig::default(),
        )
        .unwrap();
        let shared_handover = maintenance.node_handover();
        let handover_stats = shared_handover.stats_handle();

        let (get_peers_input, get_peers_receiver) = dht_get_peers_channel();
        let (meta_info_input, mut meta_info_receiver) = dht_request_meta_info_channel();
        let get_peers_stats = DhtGetPeersWorkerStatsHandle::default();
        let mut get_peers_core = DhtGetPeersWorkerCore::new(
            get_peers_receiver,
            table.clone(),
            meta_info_input,
            discovery,
            NonZeroUsize::MIN,
            get_peers_stats.clone(),
        )
        .with_handover(shared_handover);

        let (maintenance_stop_tx, mut maintenance_stop_rx) = watch::channel(false);
        let (get_peers_stop_tx, get_peers_stop_rx) = oneshot::channel();
        let (runtime_stop_tx, mut runtime_stop_rx) = watch::channel(false);

        let runtime_task = tokio::spawn(async move {
            runtime
                .run_until_shutdown(async move {
                    let _ = runtime_stop_rx.wait_for(|stopped| *stopped).await;
                })
                .await
        });
        let maintenance_task = tokio::spawn(async move {
            maintenance
                .run(async move {
                    let _ = maintenance_stop_rx.wait_for(|stopped| *stopped).await;
                })
                .await
        });
        let get_peers_task = tokio::spawn(async move {
            get_peers_core
                .run_with(
                    async move {
                        let _ = get_peers_stop_rx.await;
                    },
                    |_addr, info_hash| {
                        let reply_nodes = if info_hash == id(1) {
                            vec![node(1), node(2)]
                        } else {
                            vec![node(3), node(4)]
                        };
                        ready(Ok::<_, ()>(GetPeersResult {
                            id: node_id(70),
                            values: vec![ipv4(50)],
                            nodes: reply_nodes,
                        }))
                    },
                    deadline,
                    |_, _| ready(()),
                    |_| ready(()),
                    |_| {},
                )
                .await
        });

        // Positive control before shutdown: get_peers forwards discovered nodes
        // into the shared discovery queue through the shared NodeHandover.
        get_peers_input.send(request(1)).await.unwrap();
        let first_meta = meta_info_receiver.recv().await.unwrap();
        assert_eq!(first_meta.info_hash, id(1));
        yield_until(|| {
            let snap = handover_stats.snapshot();
            snap.queued == 2 && snap.active_handovers == 0
        })
        .await;
        assert_eq!(discovery_stats.snapshot().queued, 2);

        // Shared production shutdown path: maintenance stops FIRST (calling
        // `handover.stop_and_drain().await` with zero active handover receivers)
        // while downstream `get_peers` is still running and offering nodes.
        maintenance_stop_tx.send_replace(true);
        let maintenance_exit = maintenance_task.await.unwrap();
        assert!(matches!(
            maintenance_exit,
            DhtCrawlerMaintenanceSupervisorExit::Shutdown { .. }
        ));
        assert_eq!(handover_stats.snapshot().active_handovers, 0);
        assert_eq!(handover_stats.snapshot().in_flight, 0);

        // Downstream stage receives another reply while still running and offers
        // nodes to the stopped shared handover.
        get_peers_input.send(request(2)).await.unwrap();
        let second_meta = meta_info_receiver.recv().await.unwrap();
        assert_eq!(second_meta.info_hash, id(2));

        assert_eq!(
            discovery_stats.snapshot().queued,
            2,
            "post-maintenance downstream offer must enqueue nothing into discovery"
        );
        assert_eq!(
            handover_stats.snapshot(),
            NodeHandoverStats {
                offered: 4,
                queued: 2,
                dropped_full: 0,
                dropped_timed_out: 0,
                dropped_closed: 0,
                dropped_stopped: 2,
                in_flight: 0,
                active_handovers: 0,
            }
        );
        assert_eq!(
            get_peers_stats.snapshot().shutdown_recursive_nodes_dropped,
            2
        );
        assert_eq!(get_peers_stats.snapshot().recursive_nodes_closed_dropped, 0);

        get_peers_stop_tx.send(()).unwrap();
        let _ = get_peers_task.await.unwrap();
        drop((client, table, triage_input, get_peers_input));
        runtime_stop_tx.send_replace(true);
        let _ = runtime_task.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_while_metadata_is_backpressured_keeps_hash_and_counts_request() {
        let (input, mut core, stats, table, meta_input, _meta_receiver, _) = core(1, 1);
        for value in 0..100 {
            meta_input
                .send(DhtMetaInfoRequest {
                    info_hash: id(value),
                    source_node_addr: ipv4(value),
                    peers: vec![ipv4(value)],
                })
                .await
                .unwrap();
        }
        let req = request(110);
        input.send(req).await.unwrap();
        let (attempt_tx, attempt_rx) = oneshot::channel();
        let attempt_tx = Arc::new(Mutex::new(Some(attempt_tx)));
        let attempt = Arc::clone(&attempt_tx);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let run = tokio::spawn(async move {
            core.run_with(
                async move {
                    let _ = shutdown_rx.await;
                },
                |_, _| {
                    ready(Ok::<_, ()>(GetPeersResult {
                        id: node_id(111),
                        values: vec![ipv4(112)],
                        nodes: vec![],
                    }))
                },
                deadline,
                |_, _| ready(()),
                move |_| {
                    if let Some(tx) = attempt.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    ready(())
                },
                |_| {},
            )
            .await
        });
        attempt_rx.await.unwrap();
        tokio::task::yield_now().await;
        shutdown_tx.send(()).unwrap();
        assert_eq!(
            run.await.unwrap(),
            DhtGetPeersWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                recursive_nodes_dropped: 0,
                meta_info_requests_dropped: 1,
            }
        );
        assert!(table.hash(req.info_hash).is_some());
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.put_hash_commands, 1);
        assert_eq!(snapshot.meta_info_queued, 0);
        assert_eq!(snapshot.shutdown_meta_info_dropped, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_closed_way_back_counts_only_the_suffix_and_still_forwards_metadata() {
        let (input, mut core, stats, _, _, mut metadata, discovery) = core(1, 1);
        let discovery = Arc::new(Mutex::new(discovery));
        let req = request(8);
        input.send(req).await.unwrap();
        drop(input);

        let exit = core
            .run_with(
                pending(),
                |_, _| {
                    ready(Ok::<_, ()>(GetPeersResult {
                        id: node_id(80),
                        values: vec![ipv4(60)],
                        nodes: vec![node(1), node(2), node(3)],
                    }))
                },
                deadline,
                move |index, _| {
                    if index == 1 {
                        let mut receiver = discovery.lock().unwrap();
                        assert_eq!(receiver.try_recv(), Ok(node(1)));
                        receiver.close();
                    }
                    ready(())
                },
                |_| ready(()),
                |_| {},
            )
            .await;

        assert_eq!(exit, DhtGetPeersWorkerExit::InputClosed);
        let counts = stats.snapshot();
        assert_eq!(counts.recursive_nodes, 3);
        assert_eq!(counts.recursive_nodes_queued, 1);
        assert_eq!(counts.recursive_nodes_closed_dropped, 2);
        assert_eq!(counts.recursive_nodes_timed_out_dropped, 0);
        assert_eq!(counts.shutdown_recursive_nodes_dropped, 0);
        assert_eq!(metadata.try_recv().unwrap().info_hash, req.info_hash);
    }

    #[tokio::test]
    async fn closed_discovery_classifies_whole_suffix_then_still_puts_hash_and_metadata() {
        let (input, mut core, stats, table, _, mut meta_receiver, discovery_receiver) = core(1, 1);
        drop(discovery_receiver);
        let req = request(120);
        input.send(req).await.unwrap();
        drop(input);

        assert_eq!(
            core.run_with(
                pending(),
                |_, _| {
                    ready(Ok::<_, ()>(GetPeersResult {
                        id: node_id(121),
                        values: vec![ipv4(122)],
                        nodes: vec![node(1), node(2), node(3)],
                    }))
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await,
            DhtGetPeersWorkerExit::InputClosed
        );

        assert!(table.hash(req.info_hash).is_some());
        assert_eq!(meta_receiver.recv().await.unwrap().info_hash, req.info_hash);
        assert_eq!(
            stats.snapshot(),
            DhtGetPeersWorkerStats {
                dequeued: 1,
                queries_started: 1,
                tasks_completed: 1,
                queries_succeeded: 1,
                put_node_commands: 1,
                recursive_nodes: 3,
                recursive_nodes_closed_dropped: 3,
                responses_with_peers: 1,
                peer_values: 1,
                put_hash_commands: 1,
                meta_info_queued: 1,
                ..DhtGetPeersWorkerStats::default()
            }
        );
    }

    #[tokio::test]
    async fn closed_metadata_classifies_exact_request_without_stopping_worker() {
        let (input, mut core, stats, table, _, meta_receiver, _) = core(1, 1);
        drop(meta_receiver);
        let first = request(123);
        let second = request(124);
        input.send(first).await.unwrap();
        input.send(second).await.unwrap();
        drop(input);

        assert_eq!(
            core.run_with(
                pending(),
                |_, info_hash| {
                    ready(Ok::<_, ()>(GetPeersResult {
                        id: bitmagnet_dht::NodeId::from(*info_hash.as_bytes()),
                        values: vec![ipv4(125)],
                        nodes: vec![],
                    }))
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await,
            DhtGetPeersWorkerExit::InputClosed
        );

        assert!(table.hash(first.info_hash).is_some());
        assert!(table.hash(second.info_hash).is_some());
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.tasks_completed, 2);
        assert_eq!(snapshot.responses_with_peers, 2);
        assert_eq!(snapshot.put_hash_commands, 2);
        assert_eq!(snapshot.meta_info_closed_dropped, 2);
        assert_eq!(
            stats.items.counts().went_on,
            2,
            "both results reached the handoff"
        );
    }

    #[tokio::test]
    async fn child_panic_aborts_and_joins_sibling_then_resumes_original_payload() {
        struct DropSignal(Arc<AtomicBool>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let (input, mut core, stats, _, _, _, _) = core(2, 1);
        input.send(request(1)).await.unwrap();
        input.send(request(2)).await.unwrap();
        drop(input);
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let sibling_dropped = Arc::new(AtomicBool::new(false));
        let run_barrier = Arc::clone(&barrier);
        let run_sibling_dropped = Arc::clone(&sibling_dropped);

        let run = tokio::spawn(async move {
            core.run_with(
                pending(),
                move |_, info_hash| {
                    let barrier = Arc::clone(&run_barrier);
                    let sibling_dropped = Arc::clone(&run_sibling_dropped);
                    async move {
                        barrier.wait().await;
                        if info_hash == id(1) {
                            tokio::task::yield_now().await;
                            panic!("get-peers-child-panic");
                        }
                        let _drop_signal = DropSignal(sibling_dropped);
                        pending::<Result<GetPeersResult, ()>>().await
                    }
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await
        });

        let error = run.await.unwrap_err();
        assert!(error.is_panic());
        let payload = error.into_panic();
        assert_eq!(
            payload.downcast_ref::<&str>(),
            Some(&"get-peers-child-panic")
        );
        assert!(sibling_dropped.load(Ordering::SeqCst));
        assert_eq!(
            stats.snapshot(),
            DhtGetPeersWorkerStats {
                dequeued: 2,
                queries_started: 2,
                // The sibling. The request that the panic was about is in no counter.
                shutdown_tasks_cancelled: 1,
                ..DhtGetPeersWorkerStats::default()
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn equal_ready_deadline_is_biased_over_available_discovery_capacity() {
        let (input, mut core, stats, _, _, _, mut discovery_receiver) = core(1, 2);
        input.send(request(130)).await.unwrap();
        drop(input);

        assert_eq!(
            core.run_with(
                pending(),
                |_, _| {
                    ready(Ok::<_, ()>(GetPeersResult {
                        id: node_id(131),
                        values: vec![],
                        nodes: vec![node(1), node(2)],
                    }))
                },
                tokio::time::Instant::now,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await,
            DhtGetPeersWorkerExit::InputClosed
        );

        assert_eq!(
            discovery_receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.recursive_nodes, 2);
        assert_eq!(snapshot.recursive_nodes_queued, 0);
        assert_eq!(snapshot.recursive_nodes_timed_out_dropped, 2);
        assert_eq!(snapshot.responses_without_peers, 1);
        assert_eq!(stats.items.counts().left(Why::NoPeers), 1);
    }

    #[tokio::test]
    async fn shutdown_can_abort_an_accepted_never_polled_child_without_starting_query() {
        struct PendingThenReady(bool);
        impl std::future::Future for PendingThenReady {
            type Output = ();

            fn poll(
                mut self: std::pin::Pin<&mut Self>,
                context: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Self::Output> {
                if self.0 {
                    std::task::Poll::Ready(())
                } else {
                    self.0 = true;
                    context.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            }
        }

        let (input, mut core, stats, _, _, _, _) = core(1, 1);
        input.send(request(132)).await.unwrap();
        let calls = Arc::new(TestAtomicUsize::new(0));
        let query_calls = Arc::clone(&calls);

        assert_eq!(
            core.run_with(
                PendingThenReady(false),
                move |_, _| {
                    query_calls.fetch_add(1, TestOrdering::Relaxed);
                    pending::<Result<GetPeersResult, ()>>()
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await,
            DhtGetPeersWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                recursive_nodes_dropped: 0,
                meta_info_requests_dropped: 0,
            }
        );
        assert_eq!(calls.load(TestOrdering::Relaxed), 0);
        assert_eq!(
            stats.snapshot(),
            DhtGetPeersWorkerStats {
                dequeued: 1,
                shutdown_tasks_cancelled: 1,
                ..DhtGetPeersWorkerStats::default()
            }
        );
    }

    #[tokio::test]
    async fn dropping_active_run_aborts_child_closes_input_and_counts() {
        struct DropSignal(Arc<AtomicBool>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let (input, mut core, stats, _, _, _, _) = core(1, 1);
        input.send(request(133)).await.unwrap();
        let (started_tx, started_rx) = oneshot::channel();
        let started_tx = Arc::new(Mutex::new(Some(started_tx)));
        let started = Arc::clone(&started_tx);
        let child_dropped = Arc::new(AtomicBool::new(false));
        let child_drop_signal = Arc::clone(&child_dropped);
        let run = tokio::spawn(async move {
            core.run_with(
                pending(),
                move |_, _| {
                    let started = Arc::clone(&started);
                    let child_drop_signal = Arc::clone(&child_drop_signal);
                    async move {
                        let _drop_signal = DropSignal(child_drop_signal);
                        if let Some(tx) = started.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        pending::<Result<GetPeersResult, ()>>().await
                    }
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await
        });

        started_rx.await.unwrap();
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled());
        assert!(child_dropped.load(Ordering::SeqCst));
        let later = request(134);
        assert_eq!(input.send(later).await.unwrap_err().into_request(), later);
        assert_eq!(stats.snapshot().queries_started, 1);
        assert_eq!(stats.snapshot().shutdown_tasks_cancelled, 1);
    }

    #[tokio::test]
    async fn dropping_core_closes_input_and_recovers_exact_request() {
        let (input, core, _, _, _, _, _) = core(1, 1);
        drop(core);
        let req = request(9);
        assert_eq!(input.send(req).await.unwrap_err().into_request(), req);
    }
}
