//! Owned execution of the crawler's DHT BEP-33 scrape stage.

#[cfg(test)]
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
#[cfg(test)]
use std::{future::ready, net::SocketAddr};

use bitmagnet_dht::queue::{self, WayBack};
use bitmagnet_dht::{
    DhtDiscoverySender, DhtInfoHashTriageRequest, DhtRuntimeClient, DhtScrapeReceiver,
    GetPeersScrapeResult, KTable, NodeHandover, ScrapeBloomFilter,
};
#[cfg(test)]
use bitmagnet_dht::{InfoHash, KTableCommand, RoutingNode};
use bitmagnet_node_answers::{after_scrape, Ends, Found, NoCounts};

use crate::node_query::{for_stage, BoxFuture, NodeQuery, NodeQueryCounts, Probes, Question};
use crate::search::Search;
use crate::stage::{
    self, as_usize, reasons, Books, Counter, DhtCrawlerStagePlaces, Ended, Handed, Handoff, Held,
    NextQueue, Rest, Singles, Stage, StageStop,
};
use crate::{DhtPersistSourceInput, DhtPersistSourceRequest};

const DEFAULT_MAX_INFLIGHT: NonZeroUsize = NonZeroUsize::new(200).unwrap();

/// Concurrency bound for accepted BEP-33 scrape work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtScrapeWorkerConfig {
    pub max_inflight: NonZeroUsize,
}

impl Default for DhtScrapeWorkerConfig {
    fn default() -> Self {
        Self {
            max_inflight: DEFAULT_MAX_INFLIGHT,
        }
    }
}

/// Terminal state of the owned BEP-33 scrape worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DhtScrapeWorkerExit {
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
        /// Future scraped-source requests abandoned by cancelled tasks.
        persist_source_requests_dropped: usize,
    },
}

reasons! {
    /// Why a hash leaves the crawler without its counts.
    enum Why {
        NoAnswer,
        /// Too many waited already for their turn to ask the same address.
        NotSent,
    }
}

impl From<NoCounts> for Why {
    fn from(reason: NoCounts) -> Self {
        match reason {
            NoCounts::NoAnswer => Self::NoAnswer,
            NoCounts::NotSent => Self::NotSent,
        }
    }
}

/// Cloneable, sender-free view of BEP-33 scrape worker counters.
#[derive(Clone, Default)]
pub struct DhtScrapeWorkerStatsHandle {
    items: Books<Why>,
    nodes: Arc<NodeQueryCounts>,
    peer_values_ignored: Arc<Counter>,
}

/// One non-transactional snapshot of monotonic BEP-33 scrape counters.
///
/// After normal EOF, `dequeued = queries_started = tasks_completed`,
/// `queries_started = queries_succeeded + queries_failed + queries_not_sent`,
/// `put_node_commands = queries_succeeded`, and
/// `drop_addr_commands = queries_failed`. Recursive classification satisfies
/// `recursive_nodes = recursive_nodes_queued +
/// recursive_nodes_closed_dropped + recursive_nodes_timed_out_dropped`.
/// Every successful query produces one raw scraped-source request, so
/// `queries_succeeded = persist_source_queued +
/// persist_source_closed_dropped`. `peer_values_ignored` counts response
/// occurrences, including duplicates, that deliberately produce no table or
/// persistence projection.
///
/// Once the crawler has stopped, `queries_stopped` adds to `tasks_completed` in
/// the first equation and to `queries_succeeded + queries_failed`.
///
/// On shutdown, `dequeued = tasks_completed + shutdown_tasks_cancelled`.
/// Adding `shutdown_recursive_nodes_dropped` to the recursive-node equation
/// accounts for fanout abandoned by graceful task cancellation. In addition,
/// `queries_succeeded = persist_source_queued +
/// persist_source_closed_dropped + shutdown_persist_source_dropped`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtScrapeWorkerStats {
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
    /// Attempted `PutNode` commands, including rejected or no-op commands.
    pub put_node_commands: u64,
    /// Attempted `DropAddr` commands, including absent-address commands.
    pub drop_addr_commands: u64,
    /// Ordered peer occurrences deliberately ignored from scrape responses.
    pub peer_values_ignored: u64,
    /// Ordered response nodes returned by successful queries.
    pub recursive_nodes: u64,
    pub recursive_nodes_queued: u64,
    /// Batches dropped immediately because the bounded node handover was at capacity.
    pub recursive_nodes_full_dropped: u64,
    /// Whole remaining response-node suffixes discarded after closure.
    pub recursive_nodes_closed_dropped: u64,
    /// Whole remaining response-node suffixes discarded at the shared deadline.
    pub recursive_nodes_timed_out_dropped: u64,
    pub persist_source_queued: u64,
    pub persist_source_closed_dropped: u64,
    pub shutdown_queued_dropped: u64,
    pub shutdown_tasks_cancelled: u64,
    pub shutdown_recursive_nodes_dropped: u64,
    pub shutdown_persist_source_dropped: u64,
}

impl DhtScrapeWorkerStatsHandle {
    #[must_use]
    pub(crate) fn places(&self) -> DhtCrawlerStagePlaces {
        self.items.places()
    }

    #[cfg(test)]
    pub(super) fn item_counts(&self) -> bitmagnet_stage_ledger::Counts {
        *self.items.counts()
    }

    /// The stage's own reasons, independent of the node query counters.
    #[cfg(test)]
    pub(super) fn endings(&self) -> (u64, u64, u64) {
        let c = self.items.counts();
        (c.left(Why::NoAnswer), c.left(Why::NotSent), c.gave_up)
    }

    /// The counts of requests and results are of one moment, so their sums are right
    /// then. The others are read one by one, and theirs are right once the worker has
    /// ended.
    #[must_use]
    pub fn snapshot(&self) -> DhtScrapeWorkerStats {
        let Self {
            items,
            nodes,
            peer_values_ignored,
        } = self;
        let items = items.counts();
        DhtScrapeWorkerStats {
            dequeued: items.taken,
            queries_started: nodes.started.get(),
            tasks_completed: items.worked,
            queries_succeeded: nodes.succeeded.get(),
            queries_failed: nodes.failed.get(),
            queries_not_sent: nodes.not_sent.get(),
            queries_stopped: nodes.stopped.get(),
            peer_values_ignored: peer_values_ignored.get(),
            put_node_commands: nodes.put_node_commands.get(),
            drop_addr_commands: nodes.drop_addr_commands.get(),
            recursive_nodes: nodes.nodes.get(),
            recursive_nodes_queued: nodes.nodes_queued.get(),
            recursive_nodes_full_dropped: nodes.nodes_full_dropped.get(),
            recursive_nodes_closed_dropped: nodes.nodes_closed_dropped.get(),
            recursive_nodes_timed_out_dropped: nodes.nodes_timed_out.get(),
            persist_source_queued: items.handed_on,
            persist_source_closed_dropped: items.refused,
            shutdown_queued_dropped: items.queue_dropped,
            shutdown_tasks_cancelled: items.dropped,
            shutdown_recursive_nodes_dropped: nodes.nodes_task_dropped.get(),
            shutdown_persist_source_dropped: items.results_dropped,
        }
    }
}

/// Owned, bounded consumer for the crawler's BEP-33 scrape route.
///
/// At most `max_inflight` requests are accepted at once. The input is not
/// polled at capacity, so no extra request is retained outside the shared
/// route. EOF joins every accepted task. Shutdown closes and drains input,
/// aborts accepted tasks, and awaits every cancellation before returning.
/// Discovery and scraped-source receiver closure is local to the affected
/// task and does not terminate this worker. Recursive fanout shares one
/// absolute one-second budget per successful response; expiry is biased over
/// an equal-ready capacity reservation and classifies the whole remaining
/// suffix. Successful work preserves the original request identity and raw
/// seeder/peer Bloom-filter direction while ignoring response peer values.
#[must_use = "the worker must be run to consume scrape work"]
pub struct DhtScrapeWorker {
    client: DhtRuntimeClient,
    core: DhtScrapeWorkerCore,
}

impl DhtScrapeWorker {
    #[cfg(test)]
    pub(crate) fn config_for_test(&self) -> DhtScrapeWorkerConfig {
        DhtScrapeWorkerConfig {
            max_inflight: self.core.stats.items.at_once(),
        }
    }

    /// Construct the production-compatible two-hundred-task worker.
    pub fn new(
        input: DhtScrapeReceiver,
        client: DhtRuntimeClient,
        table: KTable,
        persist_source: DhtPersistSourceInput,
        discovery: DhtDiscoverySender,
    ) -> (Self, DhtScrapeWorkerStatsHandle) {
        Self::with_config(
            input,
            client,
            table,
            persist_source,
            discovery,
            DhtScrapeWorkerConfig::default(),
        )
    }

    /// Construct a worker with an explicit concurrency bound.
    pub fn with_config(
        input: DhtScrapeReceiver,
        client: DhtRuntimeClient,
        table: KTable,
        persist_source: DhtPersistSourceInput,
        discovery: DhtDiscoverySender,
        config: DhtScrapeWorkerConfig,
    ) -> (Self, DhtScrapeWorkerStatsHandle) {
        let stats = DhtScrapeWorkerStatsHandle::default();
        (
            Self {
                client,
                core: DhtScrapeWorkerCore::new(
                    input,
                    table,
                    persist_source,
                    discovery,
                    config.max_inflight,
                    stats.clone(),
                ),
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

    /// Run until route EOF or caller shutdown.
    ///
    /// Shutdown is biased ahead of ready task joins and receives. Cancelling an
    /// already-started runtime query stops awaiting it and removes its pending
    /// transaction registration, but cannot retract a UDP datagram that may
    /// already have been sent. Downstream receiver closure is counted by the
    /// child and does not stop later input work.
    pub async fn run(mut self, shutdown: StageStop) -> DhtScrapeWorkerExit {
        let client = self.client.clone();
        let question: Question<GetPeersScrapeResult> = Box::new(move |node, info_hash| {
            let client = client.clone();
            Box::pin(async move {
                let query = client.admit(node).await?;
                let answer: BoxFuture<_> =
                    Box::pin(async move { query.get_peers_scrape(info_hash).await.ok() });
                Ok(answer)
            })
        });
        self.core
            .run(shutdown, question, Probes::default(), None)
            .await
    }
}

pub(super) struct DhtScrapeWorkerCore {
    input: DhtScrapeReceiver,
    table: KTable,
    persist_source: DhtPersistSourceInput,
    handover: NodeHandover,
    search: Search,
    stats: DhtScrapeWorkerStatsHandle,
}

/// Where the tests hold up a result before it is handed on.
type BeforeHandOn = Box<dyn Fn(DhtPersistSourceRequest) -> BoxFuture<()> + Send + Sync>;

impl DhtScrapeWorkerCore {
    pub(super) fn new(
        input: DhtScrapeReceiver,
        table: KTable,
        persist_source: DhtPersistSourceInput,
        discovery: DhtDiscoverySender,
        max_inflight: NonZeroUsize,
        stats: DhtScrapeWorkerStatsHandle,
    ) -> Self {
        stats.items.begin(max_inflight, NonZeroUsize::MIN);
        Self {
            input,
            table,
            persist_source,
            handover: NodeHandover::new(discovery),
            search: Search::without_end(),
            stats,
        }
    }

    #[cfg(test)]
    pub(super) fn searching(mut self, search: Search) -> Self {
        self.search = search;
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
        before_persist_source_send: BM,
        observe_command: OC,
    ) -> DhtScrapeWorkerExit
    where
        F: Future<Output = ()> + Send + 'static,
        Q: Fn(SocketAddr, InfoHash) -> QF + Clone + Send + Sync + 'static,
        QF: Future<Output = Result<GetPeersScrapeResult, E>> + Send + 'static,
        E: Send + 'static,
        FD: Fn() -> tokio::time::Instant + Clone + Send + Sync + 'static,
        BR: Fn(usize, RoutingNode) -> BRF + Clone + Send + Sync + 'static,
        BRF: Future<Output = ()> + Send + 'static,
        BM: Fn(DhtPersistSourceRequest) -> BMF + Clone + Send + Sync + 'static,
        BMF: Future<Output = ()> + Send + 'static,
        OC: Fn(&KTableCommand) + Clone + Send + Sync + 'static,
    {
        let question: Question<GetPeersScrapeResult> = Box::new(move |node, info_hash| {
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
            Box::new(move |request| Box::pin(before_persist_source_send(request)));
        self.run(
            stage::test_stage_stop(shutdown),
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
        question: Question<GetPeersScrapeResult>,
        probes: Probes,
        before: BeforeHandOn,
    ) -> DhtScrapeWorkerExit {
        self.run(time_is_up, question, probes, Some(before)).await
    }

    async fn run(
        &mut self,
        time_is_up: StageStop,
        question: Question<GetPeersScrapeResult>,
        probes: Probes,
        before_hand_on: Option<BeforeHandOn>,
    ) -> DhtScrapeWorkerExit {
        let stage = ScrapeStage {
            node: NodeQuery {
                question,
                search: self.search.clone(),
                table: self.table.clone(),
                way_back: WayBack::with_handover(self.handover.clone()),
                counts: Arc::clone(&self.stats.nodes),
                probes,
            },
            persist_source: NextQueue::new(self.persist_source.clone()),
            before_hand_on,
            peer_values_ignored: Arc::clone(&self.stats.peer_values_ignored),
        };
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
            Ended::Done => DhtScrapeWorkerExit::InputClosed,
            Ended::TimeIsUp => DhtScrapeWorkerExit::Shutdown {
                queued_dropped: as_usize(counts.queue_dropped),
                tasks_cancelled: as_usize(counts.dropped),
                recursive_nodes_dropped: nodes.nodes_task_dropped.as_usize(),
                persist_source_requests_dropped: as_usize(counts.results_dropped),
            },
        }
    }
}

struct ScrapeStage {
    node: NodeQuery<queue::Scrape, GetPeersScrapeResult>,
    persist_source: NextQueue<queue::PersistSource, DhtPersistSourceRequest, queue::Scrape>,
    before_hand_on: Option<BeforeHandOn>,
    peer_values_ignored: Arc<Counter>,
}

/// Only the number of peer addresses survives the projection of a scrape response.
struct Counts {
    seeders_bloom: ScrapeBloomFilter,
    peers_bloom: ScrapeBloomFilter,
    ignored: usize,
}

impl Stage for ScrapeStage {
    type At = queue::Scrape;
    type Input = DhtInfoHashTriageRequest;
    type Found = DhtPersistSourceRequest;
    type Reason = Why;

    async fn work(&self, request: Self::Input, held: &mut Held<Self>) -> Rest<Why> {
        let reply = self
            .node
            .ask(&request, held, |r| {
                (
                    r.id,
                    r.nodes,
                    Counts {
                        seeders_bloom: r.seeders_bloom,
                        peers_bloom: r.peers_bloom,
                        ignored: r.values.len(),
                    },
                )
            })
            .await;
        let Ends { nodes, becomes } = after_scrape(reply.question, reply.asked);
        let Found {
            hash,
            node,
            knows: counts,
        } = match for_stage(becomes) {
            Ok(found) => found,
            Err(rest) => return rest,
        };
        self.peer_values_ignored.add(counts.ignored);
        let found = held.found(DhtPersistSourceRequest {
            info_hash: hash,
            source_node_addr: node,
            seeders_bloom: counts.seeders_bloom,
            peers_bloom: counts.peers_bloom,
        });
        self.node.send_back(nodes);
        Rest::GoOn(found)
    }

    async fn hand_on(&self, request: Self::Found, send: Handoff<'_, Self::At>) -> Handed<Self::At> {
        if let Some(before) = &self.before_hand_on {
            before(request.clone()).await;
        }
        send.to(&self.persist_source, request).await
    }
}

#[cfg(test)]
pub(crate) use tests::checked_return;

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddrV6};
    use std::sync::atomic::{
        AtomicBool, AtomicUsize as TestAtomicUsize, Ordering, Ordering as TestOrdering,
    };
    use std::sync::Mutex;

    use bitmagnet_dht::{
        dht_discovery_channel, dht_scrape_channel, DhtAddressBusy, DhtDiscoveryReceiver,
        DhtScrapeInput, KTableNodeOption,
    };
    use tokio::sync::{oneshot, Semaphore};

    use super::*;
    use crate::node_query::{returning, WAY_BACK_TIMEOUT as RECURSIVE_FANOUT_TIMEOUT};
    use crate::{
        dht_persist_source_channel, DhtPersistSourceInput, DhtPersistSourceReceiver,
        DHT_PERSIST_SOURCE_ROUTE_CAPACITY,
    };

    fn id(value: u16) -> InfoHash {
        let mut bytes = [0_u8; 20];
        bytes[18..].copy_from_slice(&value.to_be_bytes());
        InfoHash::from(bytes)
    }

    fn node_id(value: u16) -> bitmagnet_dht::NodeId {
        let mut bytes = [0_u8; 20];
        bytes[18..].copy_from_slice(&value.to_be_bytes());
        bitmagnet_dht::NodeId::from(bytes)
    }

    fn ipv4(value: u16) -> SocketAddr {
        SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(192, 0, (value >> 8) as u8, value as u8)),
            10_000 + value,
        )
    }

    fn ipv6(value: u16, scope: u32) -> SocketAddr {
        SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, value),
            20_000 + value,
            0,
            scope,
        ))
    }

    fn node(value: u16) -> RoutingNode {
        RoutingNode {
            id: node_id(value),
            addr: ipv4(value),
        }
    }

    fn request(value: u16) -> DhtInfoHashTriageRequest {
        DhtInfoHashTriageRequest {
            info_hash: id(value),
            source_node_addr: ipv4(value),
        }
    }

    fn source_request(value: u16) -> DhtPersistSourceRequest {
        DhtPersistSourceRequest {
            info_hash: id(value),
            source_node_addr: ipv4(value),
            seeders_bloom: ScrapeBloomFilter::from([value as u8; 256]),
            peers_bloom: ScrapeBloomFilter::from([(value >> 8) as u8; 256]),
        }
    }

    fn scrape_result(id_value: u16) -> GetPeersScrapeResult {
        GetPeersScrapeResult {
            id: node_id(id_value),
            values: vec![],
            nodes: vec![],
            peers_bloom: ScrapeBloomFilter::EMPTY,
            seeders_bloom: ScrapeBloomFilter::EMPTY,
        }
    }

    #[allow(clippy::type_complexity)]
    fn core(
        max_inflight: usize,
        discovery_capacity: usize,
    ) -> (
        DhtScrapeInput,
        DhtScrapeWorkerCore,
        DhtScrapeWorkerStatsHandle,
        KTable,
        DhtPersistSourceInput,
        DhtPersistSourceReceiver,
        DhtDiscoveryReceiver,
    ) {
        let (input, receiver) = dht_scrape_channel();
        let (persist_source, persist_source_receiver) = dht_persist_source_channel();
        let persist_source_probe = persist_source.clone();
        let (discovery, discovery_receiver) =
            dht_discovery_channel(NonZeroUsize::new(discovery_capacity).unwrap());
        let table = KTable::new(node_id(60_000));
        let stats = DhtScrapeWorkerStatsHandle::default();
        let core = DhtScrapeWorkerCore::new(
            receiver,
            table.clone(),
            persist_source,
            discovery,
            NonZeroUsize::new(max_inflight).unwrap(),
            stats.clone(),
        );
        (
            input,
            core,
            stats,
            table,
            persist_source_probe,
            persist_source_receiver,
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
        assert_eq!(DhtScrapeWorkerConfig::default().max_inflight.get(), 200);
        assert_send::<DhtScrapeWorker>();
        assert_send_sync::<DhtScrapeWorkerConfig>();
        assert_send_sync::<DhtScrapeWorkerExit>();
        assert_send_sync::<DhtScrapeWorkerStats>();
        assert_send_sync::<DhtScrapeWorkerStatsHandle>();
    }

    #[tokio::test]
    async fn pre_ready_shutdown_drains_input_without_starting_queries() {
        let (input, mut core, stats, _, _, mut persist_receiver, mut discovery_receiver) =
            core(2, 2);
        input.send(request(1)).await.unwrap();
        input.send(request(2)).await.unwrap();
        let query_calls = Arc::new(TestAtomicUsize::new(0));
        let calls = Arc::clone(&query_calls);

        let exit = core
            .run_with(
                ready(()),
                move |_, _| {
                    calls.fetch_add(1, TestOrdering::Relaxed);
                    ready(Ok::<_, ()>(scrape_result(1)))
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await;

        assert_eq!(
            exit,
            DhtScrapeWorkerExit::Shutdown {
                queued_dropped: 2,
                tasks_cancelled: 0,
                recursive_nodes_dropped: 0,
                persist_source_requests_dropped: 0,
            }
        );
        assert_eq!(query_calls.load(TestOrdering::Relaxed), 0);
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                shutdown_queued_dropped: 2,
                ..DhtScrapeWorkerStats::default()
            }
        );
        assert_eq!(
            persist_receiver.try_recv(),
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
        let ask: Question<GetPeersScrapeResult> =
            Box::new(|_, _| Box::pin(async { panic!("the search has ended") }));
        let exit = core
            .searching(search)
            .run(
                crate::stage::test_stage_stop(pending()),
                ask,
                Probes::default(),
                None,
            )
            .await;
        assert_eq!(exit, DhtScrapeWorkerExit::InputClosed);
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
        let (input, mut core, stats, table, _, mut persist_receiver, mut discovery_receiver) =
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
                |_, _| ready(Err::<GetPeersScrapeResult, _>("query failed")),
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                move |command| observed.lock().unwrap().push(command.clone()),
            )
            .await;

        assert_eq!(exit, DhtScrapeWorkerExit::InputClosed);
        assert!(retained.dropped());
        assert!(table.node_handle(existing.id).is_none());
        assert_eq!(
            *commands.lock().unwrap(),
            vec![KTableCommand::DropAddr { addr: source }]
        );
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                dequeued: 1,
                queries_started: 1,
                tasks_completed: 1,
                queries_failed: 1,
                drop_addr_commands: 1,
                ..DhtScrapeWorkerStats::default()
            }
        );
        assert!(persist_receiver.try_recv().is_err());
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
        let (input, mut core, stats, table, _, _persist_receiver, _discovery_receiver) = core(1, 1);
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

        let busy: Question<GetPeersScrapeResult> =
            Box::new(|_, _| Box::pin(ready(Err(DhtAddressBusy))));
        let exit = core
            .run(
                crate::stage::test_stage_stop(pending()),
                busy,
                Probes::default(),
                None,
            )
            .await;
        assert_eq!(exit, DhtScrapeWorkerExit::InputClosed);
        assert!(table.node_handle(node_id(9)).is_some());
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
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
    async fn success_preserves_raw_blooms_order_duplicates_and_ignores_peer_values() {
        let (input, mut core, stats, table, _, mut persist_receiver, mut discovery_receiver) =
            core(1, 4);
        let req = DhtInfoHashTriageRequest {
            info_hash: id(7),
            source_node_addr: ipv6(7, 12),
        };
        let response_id = node_id(70);
        let nodes = vec![node(1), node(2), node(1)];
        let values = vec![ipv4(40), ipv6(41, 13), ipv4(40)];
        let peers_pattern = std::array::from_fn(|index| index as u8);
        let seeders_pattern = std::array::from_fn(|index| 255_u8.wrapping_sub(index as u8));
        let expected_source = DhtPersistSourceRequest {
            info_hash: req.info_hash,
            source_node_addr: req.source_node_addr,
            seeders_bloom: ScrapeBloomFilter::from(seeders_pattern),
            peers_bloom: ScrapeBloomFilter::from(peers_pattern),
        };
        let result = GetPeersScrapeResult {
            id: response_id,
            values: values.clone(),
            nodes: nodes.clone(),
            peers_bloom: expected_source.peers_bloom,
            seeders_bloom: expected_source.seeders_bloom,
        };
        input.send(req).await.unwrap();
        drop(input);
        let events = Arc::new(Mutex::new(Vec::new()));
        let commands = Arc::new(Mutex::new(Vec::new()));
        let reserve_events = Arc::clone(&events);
        let persist_events = Arc::clone(&events);
        let command_events = Arc::clone(&events);
        let observed_commands = Arc::clone(&commands);

        assert_eq!(
            core.run_with(
                pending(),
                move |_, _| ready(Ok::<_, ()>(result.clone())),
                deadline,
                move |index, _| {
                    reserve_events.lock().unwrap().push(match index {
                        0 => "reserve:0",
                        1 => "reserve:1",
                        2 => "reserve:2",
                        _ => "reserve:other",
                    });
                    ready(())
                },
                move |_| {
                    persist_events.lock().unwrap().push("persist");
                    ready(())
                },
                move |command| {
                    observed_commands.lock().unwrap().push(command.clone());
                    command_events.lock().unwrap().push("table");
                },
            )
            .await,
            DhtScrapeWorkerExit::InputClosed
        );

        for expected in &nodes {
            assert_eq!(discovery_receiver.recv().await, Some(*expected));
        }
        assert_eq!(persist_receiver.recv().await, Some(expected_source));
        assert!(
            commands
                .lock()
                .unwrap()
                .iter()
                .all(|command| matches!(command, KTableCommand::PutNode { .. })),
            "a scrape only updates the responding node"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec!["table", "persist", "reserve:0", "reserve:1", "reserve:2"]
        );
        assert_eq!(
            *commands.lock().unwrap(),
            vec![KTableCommand::PutNode {
                node: RoutingNode {
                    id: response_id,
                    addr: req.source_node_addr,
                },
                options: vec![KTableNodeOption::Responded],
            }]
        );
        let handle = table.node_handle(response_id).unwrap();
        assert_eq!(handle.addr(), req.source_node_addr);
        assert!(handle.last_responded_at().is_some());
        assert!(table.hash(req.info_hash).is_none());
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                dequeued: 1,
                queries_started: 1,
                tasks_completed: 1,
                queries_succeeded: 1,
                put_node_commands: 1,
                peer_values_ignored: 3,
                recursive_nodes: 3,
                recursive_nodes_queued: 3,
                persist_source_queued: 1,
                ..DhtScrapeWorkerStats::default()
            }
        );
        assert_eq!(stats.items.counts().went_on, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn one_absolute_discovery_deadline_keeps_prefix_and_times_out_suffix() {
        checked_return().await;
    }

    pub(crate) async fn checked_return() -> queue::Position {
        let (input, mut core, stats, _, _, mut persist_receiver, discovery_receiver) = core(1, 1);
        let req = request(8);
        let question = returning::answering(GetPeersScrapeResult {
            nodes: vec![node(1), node(2), node(3), node(4)],
            ..scrape_result(80)
        });
        input.send(req).await.unwrap();
        drop(input);
        let run = tokio::spawn(async move {
            core.run(
                crate::stage::test_stage_stop(pending()),
                question,
                Probes::default(),
                None,
            )
            .await
        });
        yield_until(|| stats.snapshot().recursive_nodes_queued == 1).await;
        // Worker does not hold its place or delay PersistSource while handover waits on discovery.
        assert_eq!(
            stats.places().handing_on,
            0,
            "handover must not hold the worker place"
        );
        assert_eq!(run.await.unwrap(), DhtScrapeWorkerExit::InputClosed);
        assert_eq!(
            persist_receiver.recv().await,
            Some(DhtPersistSourceRequest {
                info_hash: req.info_hash,
                source_node_addr: req.source_node_addr,
                seeders_bloom: ScrapeBloomFilter::EMPTY,
                peers_bloom: ScrapeBloomFilter::EMPTY,
            })
        );
        assert_eq!(
            persist_receiver.try_recv(),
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
        <<ScrapeStage as Stage>::At as queue::At>::POSITION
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
                move |_, info_hash| {
                    let permits = Arc::clone(&run_permits);
                    let calls = Arc::clone(&run_calls);
                    async move {
                        calls.fetch_add(1, TestOrdering::Relaxed);
                        permits.acquire_owned().await.unwrap().forget();
                        Ok::<_, ()>(GetPeersScrapeResult {
                            id: bitmagnet_dht::NodeId::from(*info_hash.as_bytes()),
                            ..scrape_result(99)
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
        assert_eq!(run.await.unwrap(), DhtScrapeWorkerExit::InputClosed);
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
                    pending::<Result<GetPeersScrapeResult, ()>>()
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
            DhtScrapeWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                recursive_nodes_dropped: 0,
                persist_source_requests_dropped: 0,
            }
        );
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                dequeued: 1,
                queries_started: 1,
                shutdown_tasks_cancelled: 1,
                ..DhtScrapeWorkerStats::default()
            }
        );
    }

    #[tokio::test]
    async fn shutdown_after_recursive_prefix_conserves_suffix_and_future_source() {
        let (input, mut core, stats, _, _, _persist_receiver, mut discovery_receiver) = core(1, 1);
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
                    let mut result = scrape_result(70);
                    result.nodes = vec![node(1), node(2), node(3)];
                    ready(Ok::<_, ()>(result))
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
            DhtScrapeWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 0,
                recursive_nodes_dropped: 2,
                persist_source_requests_dropped: 0,
            }
        );
        assert_eq!(discovery_receiver.recv().await, Some(node(1)));
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                dequeued: 1,
                queries_started: 1,
                tasks_completed: 1,
                queries_succeeded: 1,
                put_node_commands: 1,
                recursive_nodes: 3,
                recursive_nodes_queued: 1,
                persist_source_queued: 1,
                shutdown_tasks_cancelled: 0,
                shutdown_recursive_nodes_dropped: 2,
                shutdown_persist_source_dropped: 0,
                ..DhtScrapeWorkerStats::default()
            }
        );
    }

    #[tokio::test]
    async fn shutdown_while_persist_source_is_backpressured_counts_exact_request() {
        let (input, mut core, stats, _, persist_source, mut persist_receiver, _) = core(1, 1);
        for value in 0..DHT_PERSIST_SOURCE_ROUTE_CAPACITY {
            persist_source
                .send(source_request(u16::try_from(value).unwrap()))
                .await
                .unwrap();
        }
        input.send(request(90)).await.unwrap();
        let (barrier_tx, barrier_rx) = oneshot::channel();
        let barrier_tx = Arc::new(Mutex::new(Some(barrier_tx)));
        let barrier = Arc::clone(&barrier_tx);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let run = tokio::spawn(async move {
            core.run_with(
                async move {
                    let _ = shutdown_rx.await;
                },
                |_, _| ready(Ok::<_, ()>(scrape_result(91))),
                deadline,
                |_, _| ready(()),
                move |_| {
                    if let Some(tx) = barrier.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    ready(())
                },
                |_| {},
            )
            .await
        });

        barrier_rx.await.unwrap();
        shutdown_tx.send(()).unwrap();
        assert_eq!(
            run.await.unwrap(),
            DhtScrapeWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                recursive_nodes_dropped: 0,
                persist_source_requests_dropped: 1,
            }
        );
        assert_eq!(persist_receiver.recv().await, Some(source_request(0)));
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                dequeued: 1,
                queries_started: 1,
                queries_succeeded: 1,
                put_node_commands: 1,
                shutdown_tasks_cancelled: 1,
                shutdown_persist_source_dropped: 1,
                ..DhtScrapeWorkerStats::default()
            }
        );
    }

    #[tokio::test]
    async fn closed_discovery_classifies_whole_suffix_then_still_persists() {
        let (input, mut core, stats, _, _, mut persist_receiver, discovery_receiver) = core(1, 1);
        drop(discovery_receiver);
        let req = request(120);
        input.send(req).await.unwrap();
        drop(input);

        assert_eq!(
            core.run_with(
                pending(),
                |_, _| {
                    let mut result = scrape_result(121);
                    result.nodes = vec![node(1), node(2), node(3)];
                    ready(Ok::<_, ()>(result))
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await,
            DhtScrapeWorkerExit::InputClosed
        );

        assert_eq!(
            persist_receiver.recv().await.unwrap().info_hash,
            req.info_hash
        );
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                dequeued: 1,
                queries_started: 1,
                tasks_completed: 1,
                queries_succeeded: 1,
                put_node_commands: 1,
                recursive_nodes: 3,
                recursive_nodes_closed_dropped: 3,
                persist_source_queued: 1,
                ..DhtScrapeWorkerStats::default()
            }
        );
    }

    #[tokio::test]
    async fn closed_persist_source_classifies_requests_without_stopping_worker() {
        let (input, mut core, stats, _, _, persist_receiver, _) = core(1, 1);
        drop(persist_receiver);
        input.send(request(123)).await.unwrap();
        input.send(request(124)).await.unwrap();
        drop(input);

        assert_eq!(
            core.run_with(
                pending(),
                |_, info_hash| {
                    ready(Ok::<_, ()>(GetPeersScrapeResult {
                        id: bitmagnet_dht::NodeId::from(*info_hash.as_bytes()),
                        ..scrape_result(125)
                    }))
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await,
            DhtScrapeWorkerExit::InputClosed
        );

        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                dequeued: 2,
                queries_started: 2,
                tasks_completed: 2,
                queries_succeeded: 2,
                put_node_commands: 2,
                persist_source_closed_dropped: 2,
                ..DhtScrapeWorkerStats::default()
            }
        );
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
                            panic!("scrape-child-panic");
                        }
                        let _drop_signal = DropSignal(sibling_dropped);
                        pending::<Result<GetPeersScrapeResult, ()>>().await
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
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"scrape-child-panic"));
        assert!(sibling_dropped.load(Ordering::SeqCst));
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                dequeued: 2,
                queries_started: 2,
                // The sibling. The request that the panic was about is in no counter.
                shutdown_tasks_cancelled: 1,
                ..DhtScrapeWorkerStats::default()
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn equal_ready_deadline_is_biased_over_available_discovery_capacity() {
        let (input, mut core, stats, _, _, mut persist_receiver, mut discovery_receiver) =
            core(1, 2);
        input.send(request(130)).await.unwrap();
        drop(input);

        assert_eq!(
            core.run_with(
                pending(),
                |_, _| {
                    let mut result = scrape_result(131);
                    result.nodes = vec![node(1), node(2)];
                    ready(Ok::<_, ()>(result))
                },
                tokio::time::Instant::now,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await,
            DhtScrapeWorkerExit::InputClosed
        );

        assert_eq!(
            discovery_receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );
        assert!(persist_receiver.recv().await.is_some());
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.recursive_nodes, 2);
        assert_eq!(snapshot.recursive_nodes_queued, 0);
        assert_eq!(snapshot.recursive_nodes_timed_out_dropped, 2);
        assert_eq!(snapshot.persist_source_queued, 1);
    }

    #[tokio::test]
    async fn shutdown_can_abort_an_accepted_never_polled_child_without_starting_query() {
        struct PendingThenReady(bool);
        impl Future for PendingThenReady {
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
                    pending::<Result<GetPeersScrapeResult, ()>>()
                },
                deadline,
                |_, _| ready(()),
                |_| ready(()),
                |_| {},
            )
            .await,
            DhtScrapeWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                recursive_nodes_dropped: 0,
                persist_source_requests_dropped: 0,
            }
        );
        assert_eq!(calls.load(TestOrdering::Relaxed), 0);
        assert_eq!(
            stats.snapshot(),
            DhtScrapeWorkerStats {
                dequeued: 1,
                shutdown_tasks_cancelled: 1,
                ..DhtScrapeWorkerStats::default()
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
                        pending::<Result<GetPeersScrapeResult, ()>>().await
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
