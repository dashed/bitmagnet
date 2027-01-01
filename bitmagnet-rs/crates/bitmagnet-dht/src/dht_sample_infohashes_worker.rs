use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::panic::resume_unwind;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use tokio::task::{JoinError, JoinSet};

use crate::dht_runtime::DhtQuestionOutcome;
use crate::node_lanes::{HeldNode, NodeToAsk};
use crate::queue::{Maintenance, QueueInput, QueueLength, Triage, WentBack};
use crate::{
    BeforeHandoverReserve, DhtAddressBusy, DhtAsked, DhtCrawlerStagePlaces, DhtCrawlerTarget,
    DhtDiscoveredNodeRouteReceiver, DhtDiscoverySender, DhtInfoHashTriageInput,
    DhtInfoHashTriageRequest, DhtRuntimeClient, DhtTriedInfoHashes, DhtWhichHashesRest, InfoHash,
    KTable, KTableCommand, KTableNodeOption, NodeHandover, NodeHandoverObserver, NodeId,
    RoutingNode, SampleInfoHashesResult, NODE_HANDOVER_TIMEOUT,
};

const DEFAULT_MAX_INFLIGHT: NonZeroUsize = NonZeroUsize::new(100).unwrap();
const ACTIVE_DISCOVERY_INTERVAL_SECONDS: i64 = 60;
const LONG_INTERVAL_THRESHOLD_SECONDS: i64 = 300;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
const RECURSIVE_FANOUT_TIMEOUT: Duration = NODE_HANDOVER_TIMEOUT;
/// How many new hashes we take from one reply. The same node is asked for the peers of each of them, and
/// it can be asked for a sample again after a minute if there were new ones.
const MOST_NEW_HASHES: usize = 20;

/// Concurrency bound for accepted `sample_infohashes` work, and which hashes rest after a lookup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtSampleInfoHashesWorkerConfig {
    pub max_inflight: NonZeroUsize,
    /// Without it, no hash rests.
    pub rest_failed_hashes: Option<DhtWhichHashesRest>,
}

impl Default for DhtSampleInfoHashesWorkerConfig {
    fn default() -> Self {
        Self {
            max_inflight: DEFAULT_MAX_INFLIGHT,
            rest_failed_hashes: None,
        }
    }
}

/// Terminal state of the owned `sample_infohashes` worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DhtSampleInfoHashesWorkerExit {
    /// Every shared-route producer is gone and every accepted task completed.
    InputClosed,
    /// Caller shutdown won before another completion or route receive.
    Shutdown {
        /// Work items drained from the closed route before task cancellation.
        queued_dropped: usize,
        /// Accepted tasks whose abort was observed while joining.
        tasks_cancelled: usize,
        /// Novel-hash suffixes abandoned by those cancelled tasks.
        triage_hashes_dropped: usize,
        /// Recursive-node suffixes abandoned by those cancelled tasks.
        recursive_nodes_dropped: usize,
    },
}

#[derive(Default)]
struct DhtSampleInfoHashesWorkerStatsInner {
    dequeued: AtomicU64,
    candidate_skipped: AtomicU64,
    queries_started: AtomicU64,
    tasks_completed: AtomicU64,
    queries_succeeded: AtomicU64,
    queries_failed: AtomicU64,
    queries_not_sent: AtomicU64,
    sample_hashes_returned: AtomicU64,
    sample_hashes_suppressed: AtomicU64,
    sample_hashes_novel: AtomicU64,
    sample_hashes_left_out: AtomicU64,
    triage_queued: AtomicU64,
    triage_closed_dropped: AtomicU64,
    put_commands: AtomicU64,
    drop_commands: AtomicU64,
    recursive_nodes: AtomicU64,
    recursive_nodes_queued: AtomicU64,
    recursive_nodes_full_dropped: AtomicU64,
    recursive_nodes_closed_dropped: AtomicU64,
    recursive_nodes_timed_out_dropped: AtomicU64,
    shutdown_queued_dropped: AtomicU64,
    shutdown_tasks_cancelled: AtomicU64,
    shutdown_triage_hashes_dropped: AtomicU64,
    shutdown_recursive_nodes_dropped: AtomicU64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlaceState {
    Working,
    HeldBack,
    HandingOn,
}

struct SamplePlacesTimed {
    free: u64,
    working: u64,
    held_back: u64,
    handing_on: u64,
    works_ended: u64,
    until: tokio::time::Instant,
    work_time: Duration,
    held_back_time: Duration,
    hand_on_time: Duration,
    queue: Option<QueueLength>,
}

impl SamplePlacesTimed {
    fn new(limit: NonZeroUsize) -> Self {
        Self {
            free: u64::try_from(limit.get()).unwrap_or(u64::MAX),
            working: 0,
            held_back: 0,
            handing_on: 0,
            works_ended: 0,
            until: tokio::time::Instant::now(),
            work_time: Duration::ZERO,
            held_back_time: Duration::ZERO,
            hand_on_time: Duration::ZERO,
            queue: None,
        }
    }

    fn count_until(&mut self, now: tokio::time::Instant) {
        let passed = now.saturating_duration_since(self.until);
        self.until += passed;
        for (time, places) in [
            (&mut self.work_time, self.working),
            (&mut self.held_back_time, self.held_back),
            (&mut self.hand_on_time, self.handing_on),
        ] {
            let places = u32::try_from(places).unwrap_or(u32::MAX);
            *time = time.saturating_add(passed.saturating_mul(places));
        }
    }

    fn start(&mut self) {
        debug_assert!(self.free > 0, "started a sample task with no free place");
        self.free -= 1;
        self.working += 1;
    }

    fn hold_back(&mut self, state: &mut PlaceState) {
        if *state == PlaceState::Working {
            *state = PlaceState::HeldBack;
            self.working -= 1;
            self.held_back += 1;
        }
    }

    fn go_on(&mut self, state: &mut PlaceState) {
        if *state == PlaceState::HeldBack {
            *state = PlaceState::Working;
            self.held_back -= 1;
            self.working += 1;
        }
    }

    fn only_hands_on(&mut self, state: &mut PlaceState) {
        self.go_on(state);
        if *state == PlaceState::Working {
            *state = PlaceState::HandingOn;
            self.working -= 1;
            self.works_ended = self.works_ended.saturating_add(1);
            self.handing_on += 1;
        }
    }

    fn end(&mut self, state: &mut PlaceState) {
        self.only_hands_on(state);
        debug_assert_eq!(*state, PlaceState::HandingOn);
        self.handing_on -= 1;
        self.free += 1;
    }

    fn places(&self) -> DhtCrawlerStagePlaces {
        let queue = self.queue.as_ref();
        let in_queue = queue.and_then(QueueLength::waiting).unwrap_or(0);
        DhtCrawlerStagePlaces {
            free: self.free,
            working: self.working,
            held_back: self.held_back,
            handing_on: self.handing_on,
            works_ended: self.works_ended,
            work_time: self.work_time,
            held_back_time: self.held_back_time,
            hand_on_time: self.hand_on_time,
            in_queue: u64::try_from(in_queue).unwrap_or(u64::MAX),
            queue_limit: u64::try_from(queue.map_or(0, QueueLength::limit)).unwrap_or(u64::MAX),
        }
    }
}

#[derive(Clone, Default)]
struct SamplePlaces(Arc<OnceLock<Mutex<SamplePlacesTimed>>>);

impl SamplePlaces {
    fn begin(&self, limit: NonZeroUsize) {
        let is_new = self
            .0
            .set(Mutex::new(SamplePlacesTimed::new(limit)))
            .is_ok();
        assert!(is_new, "sample_infohashes places have already begun");
    }

    fn takes_from(&self, queue: QueueLength) {
        self.open().queue = Some(queue);
    }

    fn places(&self) -> DhtCrawlerStagePlaces {
        if self.0.get().is_none() {
            return DhtCrawlerStagePlaces::default();
        }
        self.open().places()
    }

    fn start(&self) -> SamplePlaceGuard {
        self.open().start();
        SamplePlaceGuard {
            places: self.clone(),
            state: PlaceState::Working,
        }
    }

    fn hold_back(&self, state: &mut PlaceState) {
        self.open().hold_back(state);
    }

    fn go_on(&self, state: &mut PlaceState) {
        self.open().go_on(state);
    }

    fn only_hands_on(&self, state: &mut PlaceState) {
        self.open().only_hands_on(state);
    }

    fn end(&self, state: &mut PlaceState) {
        self.open().end(state);
    }

    fn open(&self) -> MutexGuard<'_, SamplePlacesTimed> {
        let timed = self
            .0
            .get()
            .expect("whoever makes a sample_infohashes worker begins its places");
        let mut timed = timed.lock().unwrap_or_else(PoisonError::into_inner);
        timed.count_until(tokio::time::Instant::now());
        timed
    }
}

struct SamplePlaceGuard {
    places: SamplePlaces,
    state: PlaceState,
}

impl SamplePlaceGuard {
    async fn wait_its_turn<T>(&mut self, turn: impl Future<Output = T>) -> T {
        struct Waits<'a>(&'a mut SamplePlaceGuard);

        impl Drop for Waits<'_> {
            fn drop(&mut self) {
                self.0.places.go_on(&mut self.0.state);
            }
        }

        self.places.hold_back(&mut self.state);
        let _waits = Waits(self);
        turn.await
    }

    fn only_hands_on(&mut self) {
        self.places.only_hands_on(&mut self.state);
    }
}

impl Drop for SamplePlaceGuard {
    fn drop(&mut self) {
        self.places.end(&mut self.state);
    }
}

/// Cloneable, sender-free view of `sample_infohashes` worker counters.
#[derive(Clone, Default)]
pub struct DhtSampleInfoHashesWorkerStatsHandle {
    inner: Arc<DhtSampleInfoHashesWorkerStatsInner>,
    places: SamplePlaces,
}

/// One non-transactional snapshot of monotonic worker counters.
///
/// After normal EOF, `dequeued = candidate_skipped + queries_started =
/// tasks_completed`, `queries_started = queries_succeeded + queries_failed +
/// queries_not_sent`, `sample_hashes_returned = sample_hashes_suppressed +
/// sample_hashes_novel + sample_hashes_left_out`, and
/// `sample_hashes_novel = triage_queued + triage_closed_dropped`.
/// Recursive nodes are classified as queued, receiver-closed, or timed out.
/// On shutdown, completed plus cancelled tasks account for every dequeued item,
/// while the two shutdown suffix counters extend the corresponding downstream
/// conservation equations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtSampleInfoHashesWorkerStats {
    pub dequeued: u64,
    pub candidate_skipped: u64,
    pub queries_started: u64,
    pub tasks_completed: u64,
    pub queries_succeeded: u64,
    pub queries_failed: u64,
    /// Not sent, because too many waited already for their turn to ask the same address.
    /// The table is not told, since the node was not asked.
    pub queries_not_sent: u64,
    pub sample_hashes_returned: u64,
    pub sample_hashes_suppressed: u64,
    pub sample_hashes_novel: u64,
    /// Those after the 20th new one of a reply. Nobody has looked at them, and they can come again.
    pub sample_hashes_left_out: u64,
    pub triage_queued: u64,
    pub triage_closed_dropped: u64,
    /// Attempted atomic table puts, including rejected/no-op commands.
    pub put_commands: u64,
    /// Attempted atomic table drops, including absent-ID commands.
    pub drop_commands: u64,
    pub recursive_nodes: u64,
    pub recursive_nodes_queued: u64,
    pub recursive_nodes_full_dropped: u64,
    pub recursive_nodes_closed_dropped: u64,
    pub recursive_nodes_timed_out_dropped: u64,
    pub shutdown_queued_dropped: u64,
    pub shutdown_tasks_cancelled: u64,
    pub shutdown_triage_hashes_dropped: u64,
    pub shutdown_recursive_nodes_dropped: u64,
}

impl DhtSampleInfoHashesWorkerStatsHandle {
    /// Transactionally consistent stage-places snapshot for `sample_infohashes`.
    #[must_use]
    pub fn places(&self) -> DhtCrawlerStagePlaces {
        self.places.places()
    }

    /// Read each saturating counter independently with relaxed ordering.
    ///
    /// Cross-field conservation is guaranteed only after normal worker exit.
    #[must_use]
    pub fn snapshot(&self) -> DhtSampleInfoHashesWorkerStats {
        let inner = &self.inner;
        DhtSampleInfoHashesWorkerStats {
            dequeued: inner.dequeued.load(Ordering::Relaxed),
            candidate_skipped: inner.candidate_skipped.load(Ordering::Relaxed),
            queries_started: inner.queries_started.load(Ordering::Relaxed),
            tasks_completed: inner.tasks_completed.load(Ordering::Relaxed),
            queries_succeeded: inner.queries_succeeded.load(Ordering::Relaxed),
            queries_failed: inner.queries_failed.load(Ordering::Relaxed),
            queries_not_sent: inner.queries_not_sent.load(Ordering::Relaxed),
            sample_hashes_returned: inner.sample_hashes_returned.load(Ordering::Relaxed),
            sample_hashes_suppressed: inner.sample_hashes_suppressed.load(Ordering::Relaxed),
            sample_hashes_novel: inner.sample_hashes_novel.load(Ordering::Relaxed),
            sample_hashes_left_out: inner.sample_hashes_left_out.load(Ordering::Relaxed),
            triage_queued: inner.triage_queued.load(Ordering::Relaxed),
            triage_closed_dropped: inner.triage_closed_dropped.load(Ordering::Relaxed),
            put_commands: inner.put_commands.load(Ordering::Relaxed),
            drop_commands: inner.drop_commands.load(Ordering::Relaxed),
            recursive_nodes: inner.recursive_nodes.load(Ordering::Relaxed),
            recursive_nodes_queued: inner.recursive_nodes_queued.load(Ordering::Relaxed),
            recursive_nodes_full_dropped: inner
                .recursive_nodes_full_dropped
                .load(Ordering::Relaxed),
            recursive_nodes_closed_dropped: inner
                .recursive_nodes_closed_dropped
                .load(Ordering::Relaxed),
            recursive_nodes_timed_out_dropped: inner
                .recursive_nodes_timed_out_dropped
                .load(Ordering::Relaxed),
            shutdown_queued_dropped: inner.shutdown_queued_dropped.load(Ordering::Relaxed),
            shutdown_tasks_cancelled: inner.shutdown_tasks_cancelled.load(Ordering::Relaxed),
            shutdown_triage_hashes_dropped: inner
                .shutdown_triage_hashes_dropped
                .load(Ordering::Relaxed),
            shutdown_recursive_nodes_dropped: inner
                .shutdown_recursive_nodes_dropped
                .load(Ordering::Relaxed),
        }
    }
}

/// Owned, bounded consumer for mixed discovered and retained sample work.
///
/// Discovered-node snapshots are always eligible. Generation-specific retained
/// handles are rechecked inside their accepted task and all later address reads
/// remain live. Every accepted task, sequential triage send, table update, and
/// recursive-discovery wait remains owned by this worker.
///
/// At most `max_inflight` tasks are accepted at once. The input is not polled at
/// capacity, so no extra work item is retained outside the shared route. EOF
/// joins every accepted task. Shutdown closes and drains input, aborts accepted
/// tasks, and awaits every cancellation before returning.
#[must_use = "the worker must be run to consume sample_infohashes work"]
pub struct DhtSampleInfoHashesWorker {
    client: DhtRuntimeClient,
    target: DhtCrawlerTarget,
    tried: DhtTriedInfoHashes,
    core: DhtSampleInfoHashesWorkerCore,
}

impl DhtSampleInfoHashesWorker {
    /// Construct the fixed hundred-task worker, which has tried no hash yet.
    pub fn new(
        input: DhtDiscoveredNodeRouteReceiver,
        client: DhtRuntimeClient,
        table: KTable,
        triage: DhtInfoHashTriageInput,
        discovery: DhtDiscoverySender,
        target: DhtCrawlerTarget,
    ) -> (Self, DhtSampleInfoHashesWorkerStatsHandle) {
        Self::with_config(
            input,
            client,
            table,
            triage,
            discovery,
            target,
            DhtSampleInfoHashesWorkerConfig::default(),
        )
    }

    /// Construct a worker with an explicit concurrency bound.
    pub fn with_config(
        input: DhtDiscoveredNodeRouteReceiver,
        client: DhtRuntimeClient,
        table: KTable,
        triage: DhtInfoHashTriageInput,
        discovery: DhtDiscoverySender,
        target: DhtCrawlerTarget,
        config: DhtSampleInfoHashesWorkerConfig,
    ) -> (Self, DhtSampleInfoHashesWorkerStatsHandle) {
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();
        (
            Self {
                client,
                target,
                tried: DhtTriedInfoHashes::new(config.rest_failed_hashes),
                core: DhtSampleInfoHashesWorkerCore::new(
                    input,
                    table,
                    triage,
                    discovery,
                    config.max_inflight,
                    stats.clone(),
                ),
            },
            stats,
        )
    }

    pub(crate) fn tried_info_hashes(&self) -> DhtTriedInfoHashes {
        self.tried.clone()
    }

    pub(crate) fn node_handover(&self) -> NodeHandover {
        self.core.handover.clone()
    }

    #[cfg(test)]
    pub(crate) fn config_for_test(&self) -> DhtSampleInfoHashesWorkerConfig {
        DhtSampleInfoHashesWorkerConfig {
            max_inflight: self.core.max_inflight,
            rest_failed_hashes: self.tried.which_for_test(),
        }
    }

    /// Run until route EOF or caller shutdown.
    ///
    /// Shutdown is biased ahead of a ready task join and receive. Cancelling an
    /// already-started runtime query stops awaiting it, but cannot retract a UDP
    /// datagram that may already have been sent.
    pub async fn run<F>(mut self, shutdown: F) -> DhtSampleInfoHashesWorkerExit
    where
        F: Future<Output = ()>,
    {
        let client = self.client.clone();
        let target = self.target.clone();
        let tried = self.tried.clone();
        self.core
            .run_with_admission(
                shutdown,
                move || target.current(),
                move |remote| {
                    let client = client.clone();
                    async move { client.admit(remote).await }
                },
                move |query, target| async move {
                    query
                        .sample_infohashes(target)
                        .await
                        .map_or_else(DhtAsked::NoAnswer, DhtAsked::Answer)
                },
                move |info_hash, sender| tried.goes_on(info_hash, sender),
                Instant::now,
                || tokio::time::Instant::now() + RECURSIVE_FANOUT_TIMEOUT,
                |_, _| {},
                |_, _| {},
            )
            .await
    }
}

type FromMaintenance = QueueInput<Triage, DhtInfoHashTriageRequest, Maintenance>;

pub(crate) struct DhtSampleInfoHashesWorkerCore {
    input: DhtDiscoveredNodeRouteReceiver,
    table: KTable,
    triage: FromMaintenance,
    handover: NodeHandover,
    max_inflight: NonZeroUsize,
    tasks: JoinSet<()>,
    stats: DhtSampleInfoHashesWorkerStatsHandle,
    abandoned_triage_hashes: Arc<AtomicUsize>,
    abandoned_recursive_nodes: Arc<AtomicUsize>,
    shutdown_in_progress: Arc<AtomicBool>,
}

impl DhtSampleInfoHashesWorkerCore {
    pub(crate) fn new(
        input: DhtDiscoveredNodeRouteReceiver,
        table: KTable,
        triage: DhtInfoHashTriageInput,
        discovery: DhtDiscoverySender,
        max_inflight: NonZeroUsize,
        stats: DhtSampleInfoHashesWorkerStatsHandle,
    ) -> Self {
        Self::with_handover(
            input,
            table,
            triage,
            NodeHandover::new(discovery),
            max_inflight,
            stats,
        )
    }

    fn with_handover(
        input: DhtDiscoveredNodeRouteReceiver,
        table: KTable,
        triage: DhtInfoHashTriageInput,
        handover: NodeHandover,
        max_inflight: NonZeroUsize,
        stats: DhtSampleInfoHashesWorkerStatsHandle,
    ) -> Self {
        stats.places.begin(max_inflight);
        Self {
            input,
            table,
            triage: triage.sent_by(),
            handover,
            max_inflight,
            tasks: JoinSet::new(),
            stats,
            abandoned_triage_hashes: Arc::new(AtomicUsize::new(0)),
            abandoned_recursive_nodes: Arc::new(AtomicUsize::new(0)),
            shutdown_in_progress: Arc::new(AtomicBool::new(false)),
        }
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn run_with<F, T, Q, QF, G, N, FD, BT, BR>(
        &mut self,
        shutdown: F,
        target_snapshot: T,
        query: Q,
        goes_on: G,
        now: N,
        fanout_deadline: FD,
        before_triage_send: BT,
        before_recursive_reserve: BR,
    ) -> DhtSampleInfoHashesWorkerExit
    where
        F: Future<Output = ()>,
        T: Fn() -> NodeId + Clone + Send + Sync + 'static,
        Q: Fn(SocketAddr, NodeId) -> QF + Clone + Send + Sync + 'static,
        QF: Future<Output: DhtQuestionOutcome<Answer = SampleInfoHashesResult>> + Send + 'static,
        G: Fn(InfoHash, IpAddr) -> bool + Clone + Send + Sync + 'static,
        N: Fn() -> Instant + Clone + Send + Sync + 'static,
        FD: Fn() -> tokio::time::Instant + Clone + Send + Sync + 'static,
        BT: Fn(usize, &DhtInfoHashTriageRequest) + Clone + Send + Sync + 'static,
        BR: Fn(usize, &RoutingNode) + Clone + Send + Sync + 'static,
    {
        self.run_with_admission(
            shutdown,
            target_snapshot,
            |remote| std::future::ready(Ok(remote)),
            query,
            goes_on,
            now,
            fanout_deadline,
            before_triage_send,
            before_recursive_reserve,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn run_with_admission<F, T, A, AF, QArg, Q, QF, G, N, FD, BT, BR>(
        &mut self,
        shutdown: F,
        target_snapshot: T,
        admit: A,
        query: Q,
        goes_on: G,
        now: N,
        fanout_deadline: FD,
        before_triage_send: BT,
        before_recursive_reserve: BR,
    ) -> DhtSampleInfoHashesWorkerExit
    where
        F: Future<Output = ()>,
        T: Fn() -> NodeId + Clone + Send + Sync + 'static,
        A: Fn(SocketAddr) -> AF + Clone + Send + Sync + 'static,
        AF: Future<Output = Result<QArg, DhtAddressBusy>> + Send + 'static,
        QArg: Send + 'static,
        Q: Fn(QArg, NodeId) -> QF + Clone + Send + Sync + 'static,
        QF: Future<Output: DhtQuestionOutcome<Answer = SampleInfoHashesResult>> + Send + 'static,
        G: Fn(InfoHash, IpAddr) -> bool + Clone + Send + Sync + 'static,
        N: Fn() -> Instant + Clone + Send + Sync + 'static,
        FD: Fn() -> tokio::time::Instant + Clone + Send + Sync + 'static,
        BT: Fn(usize, &DhtInfoHashTriageRequest) + Clone + Send + Sync + 'static,
        BR: Fn(usize, &RoutingNode) + Clone + Send + Sync + 'static,
    {
        self.stats.places.takes_from(self.input.length());
        tokio::pin!(shutdown);
        let mut input_closed = false;

        loop {
            if input_closed && self.tasks.is_empty() {
                return DhtSampleInfoHashesWorkerExit::InputClosed;
            }

            enum Event {
                Shutdown,
                Joined(Result<(), JoinError>),
                Input(Option<HeldNode>),
            }

            let event = tokio::select! {
                biased;
                () = &mut shutdown => Event::Shutdown,
                joined = self.tasks.join_next(), if !self.tasks.is_empty() => {
                    Event::Joined(joined.expect("guarded sample-infohashes task remains present"))
                }
                work = self.input.recv_held(),
                    if !input_closed && self.tasks.len() < self.max_inflight.get() =>
                {
                    Event::Input(work)
                }
            };

            match event {
                Event::Shutdown => return self.finish_shutdown().await,
                Event::Joined(Ok(())) => {}
                Event::Joined(Err(error)) => self.finish_abnormal_join(error).await,
                Event::Input(Some(work)) => {
                    increment_saturating(&self.stats.inner.dequeued);
                    let place = self.stats.places.start();
                    let table = self.table.clone();
                    let triage = self.triage.clone();
                    let handover = self.handover.clone();
                    let stats = self.stats.clone();
                    let target_snapshot = target_snapshot.clone();
                    let admit = admit.clone();
                    let query = query.clone();
                    let goes_on = goes_on.clone();
                    let now = now.clone();
                    let fanout_deadline = fanout_deadline.clone();
                    let before_triage_send = before_triage_send.clone();
                    let before_recursive_reserve = before_recursive_reserve.clone();
                    let abandoned_triage_hashes = Arc::clone(&self.abandoned_triage_hashes);
                    let abandoned_recursive_nodes = Arc::clone(&self.abandoned_recursive_nodes);
                    let shutdown_in_progress = Arc::clone(&self.shutdown_in_progress);
                    self.tasks.spawn(async move {
                        finish_sample_work_with_admission(
                            work,
                            place,
                            &table,
                            &triage,
                            &handover,
                            &stats,
                            abandoned_triage_hashes,
                            abandoned_recursive_nodes,
                            shutdown_in_progress,
                            target_snapshot,
                            admit,
                            query,
                            goes_on,
                            now,
                            fanout_deadline,
                            before_triage_send,
                            before_recursive_reserve,
                        )
                        .await;
                    });
                }
                Event::Input(None) => input_closed = true,
            }
        }
    }

    async fn finish_shutdown(&mut self) -> DhtSampleInfoHashesWorkerExit {
        self.input.close();
        let queued_dropped = self.input.drain();
        add_saturating(&self.stats.inner.shutdown_queued_dropped, queued_dropped);

        self.shutdown_in_progress.store(true, Ordering::SeqCst);
        self.tasks.abort_all();
        let mut tasks_cancelled = 0usize;
        let mut first_panic = None;
        while let Some(joined) = self.tasks.join_next().await {
            match joined {
                Ok(()) => {}
                Err(error) if error.is_cancelled() => {
                    tasks_cancelled = tasks_cancelled.saturating_add(1);
                }
                Err(error) if error.is_panic() => {
                    if first_panic.is_none() {
                        first_panic = Some(error.into_panic());
                    }
                }
                Err(error) => panic!("unexpected sample-infohashes task join error: {error}"),
            }
        }
        add_saturating(&self.stats.inner.shutdown_tasks_cancelled, tasks_cancelled);
        self.handover.stop_and_drain().await;
        let triage_hashes_dropped = self.abandoned_triage_hashes.load(Ordering::Relaxed);
        let recursive_nodes_dropped = self.abandoned_recursive_nodes.load(Ordering::Relaxed);
        if let Some(payload) = first_panic {
            resume_unwind(payload);
        }
        DhtSampleInfoHashesWorkerExit::Shutdown {
            queued_dropped,
            tasks_cancelled,
            triage_hashes_dropped,
            recursive_nodes_dropped,
        }
    }

    async fn finish_abnormal_join(&mut self, error: JoinError) -> ! {
        let panic_payload = error.is_panic().then(|| error.into_panic());
        self.tasks.abort_all();
        while self.tasks.join_next().await.is_some() {}
        if let Some(payload) = panic_payload {
            resume_unwind(payload);
        }
        panic!("sample-infohashes task was cancelled outside worker cleanup")
    }
}

impl Drop for DhtSampleInfoHashesWorkerCore {
    fn drop(&mut self) {
        self.input.close();
        self.tasks.abort_all();
        self.handover.stop();
    }
}

impl NodeToAsk {
    fn is_sample_candidate(&self) -> bool {
        match self {
            Self::Discovered(_) => true,
            Self::Retained(handle) => handle.is_sample_infohashes_candidate(),
        }
    }
}

struct TriageGuard {
    remaining: usize,
    stats: DhtSampleInfoHashesWorkerStatsHandle,
    abandoned: Arc<AtomicUsize>,
    shutdown_in_progress: Arc<AtomicBool>,
}

impl TriageGuard {
    fn queued_one(&mut self) {
        self.remaining = self.remaining.saturating_sub(1);
        increment_saturating(&self.stats.inner.triage_queued);
    }

    fn receiver_closed(&mut self) {
        add_saturating(&self.stats.inner.triage_closed_dropped, self.remaining);
        self.remaining = 0;
    }
}

impl Drop for TriageGuard {
    fn drop(&mut self) {
        if self.remaining == 0 || !self.shutdown_in_progress.load(Ordering::SeqCst) {
            return;
        }
        add_saturating(
            &self.stats.inner.shutdown_triage_hashes_dropped,
            self.remaining,
        );
        add_saturating_usize(&self.abandoned, self.remaining);
    }
}

struct SampleHandoverObserver {
    stats: DhtSampleInfoHashesWorkerStatsHandle,
    abandoned: Arc<AtomicUsize>,
}

impl NodeHandoverObserver for SampleHandoverObserver {
    fn on_offered(&self, count: usize) {
        add_saturating(&self.stats.inner.recursive_nodes, count);
    }

    fn on_went_back(&self, outcome: WentBack, remaining: usize) {
        match outcome {
            WentBack::Queued => increment_saturating(&self.stats.inner.recursive_nodes_queued),
            WentBack::TooLate => {
                add_saturating(
                    &self.stats.inner.recursive_nodes_timed_out_dropped,
                    remaining,
                );
            }
            WentBack::Closed => {
                add_saturating(&self.stats.inner.recursive_nodes_closed_dropped, remaining);
            }
        }
    }

    fn on_dropped_full(&self, count: usize) {
        add_saturating(&self.stats.inner.recursive_nodes_full_dropped, count);
    }

    fn on_dropped_stopped(&self, count: usize) {
        add_saturating(&self.stats.inner.shutdown_recursive_nodes_dropped, count);
        add_saturating_usize(&self.abandoned, count);
    }
}

/// Test helper preserving the original 15-argument `finish_sample_work` signature.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn finish_sample_work<T, Q, QF, G, N, FD, BT, BR>(
    work: HeldNode,
    table: &KTable,
    triage: &FromMaintenance,
    handover: &NodeHandover,
    stats: &DhtSampleInfoHashesWorkerStatsHandle,
    abandoned_triage_hashes: Arc<AtomicUsize>,
    abandoned_recursive_nodes: Arc<AtomicUsize>,
    shutdown_in_progress: Arc<AtomicBool>,
    target_snapshot: T,
    query: Q,
    goes_on: G,
    now: N,
    fanout_deadline: FD,
    before_triage_send: BT,
    before_recursive_reserve: BR,
) where
    T: Fn() -> NodeId,
    Q: Fn(SocketAddr, NodeId) -> QF,
    QF: Future<Output: DhtQuestionOutcome<Answer = SampleInfoHashesResult>>,
    G: Fn(InfoHash, IpAddr) -> bool,
    N: Fn() -> Instant,
    FD: Fn() -> tokio::time::Instant,
    BT: Fn(usize, &DhtInfoHashTriageRequest),
    BR: Fn(usize, &RoutingNode) + Send + Sync + 'static,
{
    let places = SamplePlaces::default();
    places.begin(NonZeroUsize::MIN);
    let place = places.start();
    finish_sample_work_with_admission(
        work,
        place,
        table,
        triage,
        handover,
        stats,
        abandoned_triage_hashes,
        abandoned_recursive_nodes,
        shutdown_in_progress,
        target_snapshot,
        |remote| std::future::ready(Ok(remote)),
        query,
        goes_on,
        now,
        fanout_deadline,
        before_triage_send,
        before_recursive_reserve,
    )
    .await;
}

/// The next question to this address can only come when this has ended.
#[allow(clippy::too_many_arguments)]
async fn finish_sample_work_with_admission<T, A, AF, QArg, Q, QF, G, N, FD, BT, BR>(
    work: HeldNode,
    mut place: SamplePlaceGuard,
    table: &KTable,
    triage: &FromMaintenance,
    handover: &NodeHandover,
    stats: &DhtSampleInfoHashesWorkerStatsHandle,
    abandoned_triage_hashes: Arc<AtomicUsize>,
    abandoned_recursive_nodes: Arc<AtomicUsize>,
    shutdown_in_progress: Arc<AtomicBool>,
    target_snapshot: T,
    admit: A,
    query: Q,
    goes_on: G,
    now: N,
    fanout_deadline: FD,
    before_triage_send: BT,
    before_recursive_reserve: BR,
) where
    T: Fn() -> NodeId,
    A: Fn(SocketAddr) -> AF,
    AF: Future<Output = Result<QArg, DhtAddressBusy>>,
    Q: Fn(QArg, NodeId) -> QF,
    QF: Future<Output: DhtQuestionOutcome<Answer = SampleInfoHashesResult>>,
    G: Fn(InfoHash, IpAddr) -> bool,
    N: Fn() -> Instant,
    FD: Fn() -> tokio::time::Instant,
    BT: Fn(usize, &DhtInfoHashTriageRequest),
    BR: Fn(usize, &RoutingNode) + Send + Sync + 'static,
{
    let Some(remote) = work.dispatch_addr().filter(|_| work.is_sample_candidate()) else {
        increment_saturating(&stats.inner.candidate_skipped);
        increment_saturating(&stats.inner.tasks_completed);
        return;
    };

    let target = target_snapshot();
    increment_saturating(&stats.inner.queries_started);
    let outcome = match place.wait_its_turn(admit(remote)).await {
        Ok(admitted) => query(admitted, target).await.asked(),
        Err(DhtAddressBusy) => DhtAsked::NotSent,
    };
    let SampleInfoHashesResult {
        id: _,
        samples,
        nodes,
        num,
        interval,
    } = match outcome {
        DhtAsked::Answer(result) => {
            increment_saturating(&stats.inner.queries_succeeded);
            result
        }
        DhtAsked::NoAnswer(()) => {
            increment_saturating(&stats.inner.queries_failed);
            table.batch_command(&[KTableCommand::DropNode { id: work.node().id }]);
            increment_saturating(&stats.inner.drop_commands);
            increment_saturating(&stats.inner.tasks_completed);
            return;
        }
        DhtAsked::NotSent => {
            increment_saturating(&stats.inner.queries_not_sent);
            increment_saturating(&stats.inner.tasks_completed);
            return;
        }
    };

    let samples = samples.unwrap_or_default();
    add_saturating(&stats.inner.sample_hashes_returned, samples.len());
    // The client has put them in a random order.
    let mut samples = samples.into_iter();
    let novel = choose(&mut samples, MOST_NEW_HASHES, |info_hash| {
        if goes_on(info_hash, work.node().addr.ip()) {
            increment_saturating(&stats.inner.sample_hashes_novel);
            Some(DhtInfoHashTriageRequest {
                info_hash,
                source_node_addr: work.node().addr,
            })
        } else {
            increment_saturating(&stats.inner.sample_hashes_suppressed);
            None
        }
    });
    add_saturating(&stats.inner.sample_hashes_left_out, samples.len());

    let novel_count = novel.len();
    let mut triage_guard = TriageGuard {
        remaining: novel_count,
        stats: stats.clone(),
        abandoned: abandoned_triage_hashes,
        shutdown_in_progress: Arc::clone(&shutdown_in_progress),
    };
    place.only_hands_on();
    for (index, request) in novel.into_iter().enumerate() {
        before_triage_send(index, &request);
        #[expect(clippy::disallowed_methods, reason = "the first queue, from sampling")]
        if triage.send(request).await.is_err() {
            triage_guard.receiver_closed();
            break;
        }
        triage_guard.queued_one();
    }

    let node = work.node();
    let discovered_num = i64::try_from(novel_count).unwrap_or(i64::MAX);
    let next_sample_at = next_sample_at(now(), interval, novel_count);
    table.batch_command(&[KTableCommand::PutNode {
        node,
        options: vec![
            KTableNodeOption::Responded,
            KTableNodeOption::Bep51Support(true),
            KTableNodeOption::SampleInfoHashesResponse {
                discovered_num,
                total_num: num,
                next_sample_at,
            },
        ],
    }]);
    increment_saturating(&stats.inner.put_commands);

    if !nodes.is_empty() {
        let deadline = fanout_deadline();
        let observer: Arc<dyn NodeHandoverObserver> = Arc::new(SampleHandoverObserver {
            stats: stats.clone(),
            abandoned: abandoned_recursive_nodes,
        });
        let before: BeforeHandoverReserve = Arc::new(move |index, node| {
            before_recursive_reserve(index, &node);
            Box::pin(std::future::ready(()))
        });
        handover.offer_observed(nodes, Some(observer), Some(deadline), Some(before));
    }
    increment_saturating(&stats.inner.tasks_completed);
}

/// Goes through a sample until so many of its hashes go on. The others are not even looked at.
pub(crate) fn choose<T>(
    samples: &mut impl Iterator<Item = InfoHash>,
    most: usize,
    goes_on: impl FnMut(InfoHash) -> Option<T>,
) -> Vec<T> {
    samples.filter_map(goes_on).take(most).collect()
}

fn effective_interval_duration_ns(raw_interval: i64, novel_count: usize) -> i64 {
    let effective = if novel_count > 0 && raw_interval > LONG_INTERVAL_THRESHOLD_SECONDS {
        ACTIVE_DISCOVERY_INTERVAL_SECONDS
    } else {
        raw_interval
    };
    effective.wrapping_mul(NANOS_PER_SECOND)
}

pub(crate) fn next_sample_at(now: Instant, raw_interval: i64, novel_count: usize) -> Instant {
    let duration_ns = effective_interval_duration_ns(raw_interval, novel_count);
    if duration_ns >= 0 {
        saturating_add_duration(now, Duration::from_nanos(duration_ns as u64))
    } else {
        saturating_sub_duration(now, Duration::from_nanos(duration_ns.unsigned_abs()))
    }
}

fn saturating_add_duration(value: Instant, duration: Duration) -> Instant {
    saturating_shift_duration(value, duration, true)
}

fn saturating_sub_duration(value: Instant, duration: Duration) -> Instant {
    saturating_shift_duration(value, duration, false)
}

fn saturating_shift_duration(value: Instant, duration: Duration, add: bool) -> Instant {
    let checked = |duration| {
        if add {
            value.checked_add(duration)
        } else {
            value.checked_sub(duration)
        }
    };
    if let Some(shifted) = checked(duration) {
        return shifted;
    }

    let mut low = 0_u64;
    let mut high = duration.as_nanos().min(u128::from(u64::MAX)) as u64;
    while low < high {
        let middle = low + (high - low) / 2 + 1;
        if checked(Duration::from_nanos(middle)).is_some() {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    checked(Duration::from_nanos(low)).unwrap_or(value)
}

fn increment_saturating(counter: &AtomicU64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(1))
    });
}

fn add_saturating(counter: &AtomicU64, amount: usize) {
    let amount = u64::try_from(amount).unwrap_or(u64::MAX);
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

fn add_saturating_usize(counter: &AtomicUsize, amount: usize) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

#[cfg(test)]
#[path = "dht_sample_infohashes_worker_parity.rs"]
mod parity_tests;

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::future::{pending, poll_fn, ready, Future};
    use std::net::{IpAddr, Ipv4Addr};
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::task::{Context, Poll};

    use tokio::sync::{oneshot, Notify};

    use super::*;
    use crate::one_each::NotQueued;
    use crate::{
        dht_discovery_channel, dht_info_hash_triage_channel, DhtDiscoveredNodeRouteInput,
        DhtDiscoveryReceiver, DhtInfoHashTriageReceiver, KTableClock, KTableNodeHandle,
        RoutingPutResult,
    };

    struct PendingQueryDropProbe {
        drops: Arc<AtomicUsize>,
    }

    impl Future for PendingQueryDropProbe {
        type Output = Result<SampleInfoHashesResult, ()>;

        fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
            Poll::Pending
        }
    }

    impl Drop for PendingQueryDropProbe {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct PanicClock;

    impl KTableClock for PanicClock {
        fn now(&self) -> Instant {
            panic!("worker test clock sentinel")
        }
    }

    fn id(value: u8) -> NodeId {
        let mut bytes = [0_u8; 20];
        bytes[19] = value;
        NodeId::from(bytes)
    }

    fn info_hash(value: u8) -> InfoHash {
        let mut bytes = [0_u8; 20];
        bytes[19] = value;
        InfoHash::from(bytes)
    }

    fn node(value: u8, port: u16) -> RoutingNode {
        RoutingNode {
            id: id(value),
            addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, value)), port),
        }
    }

    fn retained(table: &KTable, value: u8, port: u16) -> KTableNodeHandle {
        let node = node(value, port);
        assert_eq!(table.put_node(node), RoutingPutResult::Accepted);
        table.node_handle(node.id).unwrap()
    }

    fn response(
        samples: impl IntoIterator<Item = InfoHash>,
        nodes: impl IntoIterator<Item = RoutingNode>,
        num: i64,
        interval: i64,
    ) -> SampleInfoHashesResult {
        SampleInfoHashesResult {
            id: id(250),
            samples: Some(samples.into_iter().collect()),
            nodes: nodes.into_iter().collect(),
            num,
            interval,
        }
    }

    fn core(
        input: DhtDiscoveredNodeRouteReceiver,
        table: KTable,
        triage: DhtInfoHashTriageInput,
        discovery: DhtDiscoverySender,
        max_inflight: usize,
    ) -> (
        DhtSampleInfoHashesWorkerCore,
        DhtSampleInfoHashesWorkerStatsHandle,
    ) {
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();
        (
            DhtSampleInfoHashesWorkerCore::new(
                input,
                table,
                triage,
                discovery,
                NonZeroUsize::new(max_inflight).unwrap(),
                stats.clone(),
            ),
            stats,
        )
    }

    async fn poll_once_pending<F: Future>(mut future: Pin<&mut F>) {
        poll_fn(|context| {
            assert!(future.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
    }

    fn assert_normal_conservation(stats: DhtSampleInfoHashesWorkerStats) {
        assert_eq!(
            stats.dequeued,
            stats
                .candidate_skipped
                .saturating_add(stats.queries_started)
        );
        assert_eq!(stats.dequeued, stats.tasks_completed);
        assert_eq!(
            stats.queries_started,
            stats.queries_succeeded.saturating_add(stats.queries_failed)
        );
        assert_eq!(
            stats.sample_hashes_returned,
            stats
                .sample_hashes_suppressed
                .saturating_add(stats.sample_hashes_novel)
                .saturating_add(stats.sample_hashes_left_out)
        );
        assert_eq!(
            stats.sample_hashes_novel,
            stats
                .triage_queued
                .saturating_add(stats.triage_closed_dropped)
        );
        assert_eq!(
            stats.recursive_nodes,
            stats
                .recursive_nodes_queued
                .saturating_add(stats.recursive_nodes_closed_dropped)
                .saturating_add(stats.recursive_nodes_timed_out_dropped)
        );
    }

    fn assert_shutdown_conservation(stats: DhtSampleInfoHashesWorkerStats) {
        assert_eq!(
            stats.dequeued,
            stats
                .tasks_completed
                .saturating_add(stats.shutdown_tasks_cancelled)
        );
        assert_eq!(
            stats.sample_hashes_novel,
            stats
                .triage_queued
                .saturating_add(stats.triage_closed_dropped)
                .saturating_add(stats.shutdown_triage_hashes_dropped)
        );
        assert_eq!(
            stats.recursive_nodes,
            stats
                .recursive_nodes_queued
                .saturating_add(stats.recursive_nodes_closed_dropped)
                .saturating_add(stats.recursive_nodes_timed_out_dropped)
                .saturating_add(stats.shutdown_recursive_nodes_dropped)
        );
    }

    #[test]
    fn public_types_constants_and_interval_vectors_are_fixed() {
        fn assert_send_sync<T: Send + Sync>() {}

        assert_send_sync::<DhtSampleInfoHashesWorker>();
        assert_send_sync::<DhtSampleInfoHashesWorkerConfig>();
        assert_send_sync::<DhtSampleInfoHashesWorkerExit>();
        assert_send_sync::<DhtSampleInfoHashesWorkerStats>();
        assert_send_sync::<DhtSampleInfoHashesWorkerStatsHandle>();
        assert_eq!(
            DhtSampleInfoHashesWorkerConfig::default()
                .max_inflight
                .get(),
            100
        );
        assert_eq!(RECURSIVE_FANOUT_TIMEOUT, Duration::from_secs(1));
        assert_eq!(
            [
                effective_interval_duration_ns(-7, 1),
                effective_interval_duration_ns(300, 1),
                effective_interval_duration_ns(301, 1),
                effective_interval_duration_ns(301, 0),
                effective_interval_duration_ns(i64::MAX, 1),
                effective_interval_duration_ns(i64::MAX, 0),
                effective_interval_duration_ns(i64::MIN, 1),
                effective_interval_duration_ns(i64::MIN, 0),
            ],
            [
                -7_000_000_000,
                300_000_000_000,
                60_000_000_000,
                301_000_000_000,
                60_000_000_000,
                -1_000_000_000,
                0,
                0,
            ]
        );

        let now = Instant::now();
        assert_eq!(next_sample_at(now, -7, 1), now - Duration::from_secs(7));
        assert_eq!(next_sample_at(now, 301, 1), now + Duration::from_secs(60));
        assert_eq!(
            next_sample_at(now, i64::MAX, 0),
            now - Duration::from_secs(1)
        );
        assert_eq!(next_sample_at(now, i64::MIN, 0), now);
    }

    #[test]
    fn every_counter_saturates() {
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();
        for counter in [
            &stats.inner.dequeued,
            &stats.inner.candidate_skipped,
            &stats.inner.queries_started,
            &stats.inner.tasks_completed,
            &stats.inner.queries_succeeded,
            &stats.inner.queries_failed,
            &stats.inner.queries_not_sent,
            &stats.inner.sample_hashes_returned,
            &stats.inner.sample_hashes_suppressed,
            &stats.inner.sample_hashes_novel,
            &stats.inner.sample_hashes_left_out,
            &stats.inner.triage_queued,
            &stats.inner.triage_closed_dropped,
            &stats.inner.put_commands,
            &stats.inner.drop_commands,
            &stats.inner.recursive_nodes,
            &stats.inner.recursive_nodes_queued,
            &stats.inner.recursive_nodes_closed_dropped,
            &stats.inner.recursive_nodes_timed_out_dropped,
            &stats.inner.shutdown_queued_dropped,
            &stats.inner.shutdown_tasks_cancelled,
            &stats.inner.shutdown_triage_hashes_dropped,
            &stats.inner.shutdown_recursive_nodes_dropped,
        ] {
            counter.store(u64::MAX, Ordering::Relaxed);
            increment_saturating(counter);
            add_saturating(counter, usize::MAX);
            assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
        }
    }

    #[tokio::test]
    async fn ready_shutdown_drains_without_dequeue_or_query() {
        let table = KTable::new(NodeId::ZERO);
        let first = retained(&table, 1, 1001);
        let second = retained(&table, 2, 1002);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(2);
        input.send(first).await.unwrap();
        input.send(second).await.unwrap();
        drop(input);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);

        let exit = core
            .run_with(
                ready(()),
                || id(9),
                |_, _| ready(Err::<SampleInfoHashesResult, ()>(())),
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await;
        assert_eq!(
            exit,
            DhtSampleInfoHashesWorkerExit::Shutdown {
                queued_dropped: 2,
                tasks_cancelled: 0,
                triage_hashes_dropped: 0,
                recursive_nodes_dropped: 0,
            }
        );
        assert_eq!(
            stats.snapshot(),
            DhtSampleInfoHashesWorkerStats {
                shutdown_queued_dropped: 2,
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn retained_candidate_is_rechecked_after_queueing_and_skipped() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 3, 1003);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(1);
        input.send(handle).await.unwrap();
        drop(input);
        table.put_node_with_options(node(3, 1003), &[KTableNodeOption::Bep51Support(false)]);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);

        let exit = core
            .run_with(
                pending(),
                || id(9),
                |_, _| ready(Err::<SampleInfoHashesResult, ()>(())),
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await;
        assert_eq!(exit, DhtSampleInfoHashesWorkerExit::InputClosed);
        assert_eq!(
            stats.snapshot(),
            DhtSampleInfoHashesWorkerStats {
                dequeued: 1,
                candidate_skipped: 1,
                tasks_completed: 1,
                ..Default::default()
            }
        );
        assert_normal_conservation(stats.snapshot());
    }

    #[tokio::test]
    async fn discovered_snapshot_is_always_eligible_and_error_drops_advertised_id() {
        let table = KTable::new(NodeId::ZERO);
        let advertised = node(4, 1004);
        assert_eq!(table.put_node(advertised), RoutingPutResult::Accepted);
        let handle = table.node_handle(advertised.id).unwrap();
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();

        let handover = NodeHandover::new(discovery);
        let triage = triage.sent_by();
        finish_sample_work(
            HeldNode::of(advertised),
            &table,
            &triage,
            &handover,
            &stats,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            || id(44),
            move |remote, target| {
                assert_eq!(remote, advertised.addr);
                assert_eq!(target, id(44));
                ready(Err::<SampleInfoHashesResult, ()>(()))
            },
            |_, _| panic!("query error reached the hashes"),
            Instant::now,
            || tokio::time::Instant::now() + Duration::from_secs(60),
            |_, _| {},
            |_, _| {},
        )
        .await;

        assert!(handle.dropped());
        assert_eq!(
            stats.snapshot(),
            DhtSampleInfoHashesWorkerStats {
                queries_started: 1,
                tasks_completed: 1,
                queries_failed: 1,
                drop_commands: 1,
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn a_node_that_was_not_asked_stays_as_it_is() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 3, 1_003);
        let busy = RoutingNode {
            id: id(3),
            addr: handle.addr(),
        };
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();

        let handover = NodeHandover::new(discovery);
        let triage = triage.sent_by();
        finish_sample_work(
            HeldNode::of(busy),
            &table,
            &triage,
            &handover,
            &stats,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            || id(44),
            |_, _| ready(DhtAsked::<SampleInfoHashesResult>::NotSent),
            |_, _| panic!("there is no sample"),
            Instant::now,
            || tokio::time::Instant::now() + Duration::from_secs(60),
            |_, _| {},
            |_, _| {},
        )
        .await;

        assert!(!handle.dropped());
        assert_eq!(
            stats.snapshot(),
            DhtSampleInfoHashesWorkerStats {
                queries_started: 1,
                queries_not_sent: 1,
                tasks_completed: 1,
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn a_sample_gives_20_new_hashes_at_most() {
        // Of the hashes in a sample, every so many are known already.
        for (hashes, known) in [
            (19, 256),
            (20, 256),
            (21, 256),
            (250, 256),
            (30, 2),
            (250, 2),
        ] {
            let case = format!("{hashes} hashes, 1 of {known} known");
            let is_known =
                move |info_hash: InfoHash| usize::from(info_hash.as_bytes()[19]) % known == 0;
            let sample: Vec<_> = (1..=hashes).map(info_hash).collect();
            let new: Vec<_> = sample
                .iter()
                .copied()
                .filter(|hash| !is_known(*hash))
                .collect();
            let taken = &new[..new.len().min(20)];
            let looked_at = match taken.len() {
                20 => usize::from(taken[19].as_bytes()[19]),
                _ => sample.len(),
            };

            let table = KTable::new(NodeId::ZERO);
            let handle = retained(&table, 5, 1005);
            let (triage, mut hashes_to_triage) =
                dht_info_hash_triage_channel(NonZeroUsize::new(300).unwrap());
            let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
            let stats = DhtSampleInfoHashesWorkerStatsHandle::default();
            let answer = response(sample.clone(), [], 1_000, 60);
            let asked = Arc::new(AtomicUsize::new(0));
            let asks = Arc::clone(&asked);
            let handover = NodeHandover::new(discovery);
            let triage = triage.sent_by();
            finish_sample_work(
                HeldNode::of(handle.clone()),
                &table,
                &triage,
                &handover,
                &stats,
                Arc::new(AtomicUsize::new(0)),
                Arc::new(AtomicUsize::new(0)),
                Arc::new(AtomicBool::new(false)),
                || id(90),
                move |_, _| ready(DhtAsked::<_, ()>::Answer(answer.clone())),
                move |info_hash, _| {
                    asks.fetch_add(1, Ordering::SeqCst);
                    !is_known(info_hash)
                },
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await;

            for info_hash in taken {
                let request = hashes_to_triage.try_recv().expect(&case);
                assert_eq!(request.info_hash, *info_hash, "{case}");
            }
            assert!(hashes_to_triage.try_recv().is_err(), "{case}");
            // The others are not marked as known, so they can come with a later sample.
            assert_eq!(asked.load(Ordering::SeqCst), looked_at, "{case}");
            assert_eq!(handle.last_discovered_num(), taken.len() as i64, "{case}");
            let left_out = u64::from(hashes) - looked_at as u64;
            assert_eq!(stats.snapshot().sample_hashes_left_out, left_out, "{case}");
            assert_eq!(
                stats.snapshot().sample_hashes_returned,
                u64::from(hashes),
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn success_preserves_full_dedupe_dynamic_addresses_and_atomic_put() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 5, 1005);
        let (triage, mut triage_receiver) =
            dht_info_hash_triage_channel(NonZeroUsize::new(4).unwrap());
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();
        let target = id(90);
        let base = Instant::now();
        let dedup_results = Arc::new(Mutex::new(VecDeque::from([false, true, false])));
        let dedup_order = Arc::new(Mutex::new(Vec::new()));
        let deadline_calls = Arc::new(AtomicUsize::new(0));

        let target_table = table.clone();
        let dedup_table = table.clone();
        let dedup_results_clone = Arc::clone(&dedup_results);
        let dedup_order_clone = Arc::clone(&dedup_order);
        let put_table = table.clone();
        let deadline_calls_clone = Arc::clone(&deadline_calls);
        let handover = NodeHandover::new(discovery);
        let triage = triage.sent_by();
        finish_sample_work(
            HeldNode::of(handle.clone()),
            &table,
            &triage,
            &handover,
            &stats,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            move || {
                target_table.put_node(node(5, 1006));
                target
            },
            move |remote, actual_target| {
                assert_eq!(remote, node(5, 1005).addr);
                assert_eq!(actual_target, target);
                ready(Ok::<_, ()>(response(
                    [info_hash(10), info_hash(11), info_hash(12)],
                    [],
                    -17,
                    301,
                )))
            },
            move |info_hash, _| {
                dedup_order_clone.lock().unwrap().push(info_hash);
                let next_port = 1007 + dedup_order_clone.lock().unwrap().len() as u16;
                dedup_table.put_node(node(5, next_port));
                !dedup_results_clone.lock().unwrap().pop_front().unwrap()
            },
            move || base,
            move || {
                deadline_calls_clone.fetch_add(1, Ordering::SeqCst);
                tokio::time::Instant::now() + Duration::from_secs(60)
            },
            move |index, _| {
                if index == 1 {
                    put_table.put_node(node(5, 1011));
                }
            },
            |_, _| {},
        )
        .await;

        assert_eq!(
            *dedup_order.lock().unwrap(),
            vec![info_hash(10), info_hash(11), info_hash(12)]
        );
        assert_eq!(deadline_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            triage_receiver.recv().await,
            Some(DhtInfoHashTriageRequest {
                info_hash: info_hash(10),
                source_node_addr: node(5, 1008).addr,
            })
        );
        assert_eq!(
            triage_receiver.recv().await,
            Some(DhtInfoHashTriageRequest {
                info_hash: info_hash(12),
                source_node_addr: node(5, 1010).addr,
            })
        );
        assert_eq!(handle.addr(), node(5, 1011).addr);
        assert_eq!(handle.bep51_support(), crate::KTableBep51Support::Yes);
        assert_eq!(handle.sampled_num(), 2);
        assert_eq!(handle.last_discovered_num(), 2);
        assert_eq!(handle.total_num(), -17);
        assert_eq!(
            handle.next_sample_infohashes_at(),
            Some(base + Duration::from_secs(60))
        );
        assert_eq!(
            stats.snapshot(),
            DhtSampleInfoHashesWorkerStats {
                queries_started: 1,
                tasks_completed: 1,
                queries_succeeded: 1,
                sample_hashes_returned: 3,
                sample_hashes_suppressed: 1,
                sample_hashes_novel: 2,
                triage_queued: 2,
                put_commands: 1,
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn absent_samples_are_empty_and_apply_existing_zero_discovery_penalty() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 22, 1022);
        let (triage, mut triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();
        let base = Instant::now();
        let deadline_calls = Arc::new(AtomicUsize::new(0));
        let deadline_calls_clone = Arc::clone(&deadline_calls);

        let handover = NodeHandover::new(discovery);
        let triage = triage.sent_by();
        finish_sample_work(
            HeldNode::of(handle.clone()),
            &table,
            &triage,
            &handover,
            &stats,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            || id(99),
            |_, _| {
                ready(Ok::<_, ()>(SampleInfoHashesResult {
                    id: id(200),
                    samples: None,
                    nodes: Vec::new(),
                    num: 7,
                    interval: 10,
                }))
            },
            |_, _| panic!("absent samples reached the hashes"),
            move || base,
            move || {
                deadline_calls_clone.fetch_add(1, Ordering::SeqCst);
                tokio::time::Instant::now() + Duration::from_secs(60)
            },
            |_, _| {},
            |_, _| {},
        )
        .await;

        assert!(matches!(
            triage_receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(deadline_calls.load(Ordering::SeqCst), 0);
        assert_eq!(handle.sampled_num(), 0);
        assert_eq!(handle.last_discovered_num(), 0);
        assert_eq!(handle.total_num(), 7);
        assert_eq!(
            handle.next_sample_infohashes_at(),
            Some(base + Duration::from_secs(5 * 60 + 10))
        );
        assert_eq!(
            stats.snapshot(),
            DhtSampleInfoHashesWorkerStats {
                queries_started: 1,
                tasks_completed: 1,
                queries_succeeded: 1,
                put_commands: 1,
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn triage_closure_drops_whole_suffix_then_puts_and_fans_out() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 6, 1006);
        let (triage, mut triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        triage_receiver.close();
        let (discovery, mut discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();

        let handover = NodeHandover::new(discovery);
        let triage = triage.sent_by();
        finish_sample_work(
            HeldNode::of(handle),
            &table,
            &triage,
            &handover,
            &stats,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            || id(9),
            |_, _| {
                ready(Ok::<_, ()>(response(
                    [info_hash(20), info_hash(21)],
                    [node(22, 2022)],
                    5,
                    10,
                )))
            },
            |_, _| true,
            Instant::now,
            || tokio::time::Instant::now() + Duration::from_secs(60),
            |_, _| {},
            |_, _| {},
        )
        .await;

        assert_eq!(discovery_receiver.recv().await, Some(node(22, 2022)));
        for _ in 0..100 {
            if stats.snapshot().recursive_nodes_queued == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.triage_closed_dropped, 2);
        assert_eq!(snapshot.put_commands, 1);
        assert_eq!(snapshot.recursive_nodes_queued, 1);
        assert_eq!(snapshot.tasks_completed, 1);
    }

    #[tokio::test]
    async fn recursive_receiver_closure_drops_whole_suffix() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 7, 1007);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        drop(discovery_receiver);
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();

        let handover = NodeHandover::new(discovery);
        let triage = triage.sent_by();
        finish_sample_work(
            HeldNode::of(handle),
            &table,
            &triage,
            &handover,
            &stats,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            || id(9),
            |_, _| {
                ready(Ok::<_, ()>(response(
                    [],
                    [node(30, 3030), node(31, 3031)],
                    0,
                    1,
                )))
            },
            |_, _| true,
            Instant::now,
            || tokio::time::Instant::now() + Duration::from_secs(60),
            |_, _| {},
            |_, _| {},
        )
        .await;

        for _ in 0..100 {
            if stats.snapshot().recursive_nodes_closed_dropped == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.recursive_nodes, 2);
        assert_eq!(snapshot.recursive_nodes_closed_dropped, 2);
        assert_eq!(snapshot.tasks_completed, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn one_shared_recursive_deadline_preserves_prefix_and_times_out_suffix() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 8, 1008);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, mut discovery_receiver) =
            dht_discovery_channel(NonZeroUsize::new(2).unwrap());
        let stats = DhtSampleInfoHashesWorkerStatsHandle::default();
        let now = Instant::now();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let deadline_calls = Arc::new(AtomicUsize::new(0));
        let deadline_calls_clone = Arc::clone(&deadline_calls);
        let handover = NodeHandover::new(discovery);
        let triage = triage.sent_by();
        // Worker completes immediately without blocking on full discovery; the
        // bounded handover task enforces the shared 1-second deadline.
        finish_sample_work(
            HeldNode::of(handle),
            &table,
            &triage,
            &handover,
            &stats,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            || id(9),
            |_, _| {
                ready(Ok::<_, ()>(response(
                    [],
                    [
                        node(40, 4040),
                        node(41, 4041),
                        node(42, 4042),
                        node(43, 4043),
                    ],
                    0,
                    1,
                )))
            },
            |_, _| true,
            move || now,
            move || {
                deadline_calls_clone.fetch_add(1, Ordering::SeqCst);
                deadline
            },
            |_, _| {},
            |_, _| {},
        )
        .await;
        assert_eq!(stats.snapshot().tasks_completed, 1);
        for _ in 0..100 {
            if stats.snapshot().recursive_nodes_queued == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..100 {
            if stats.snapshot().recursive_nodes_timed_out_dropped == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }

        assert_eq!(discovery_receiver.try_recv(), Ok(node(40, 4040)));
        assert_eq!(discovery_receiver.try_recv(), Ok(node(41, 4041)));
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.recursive_nodes, 4);
        assert_eq!(snapshot.recursive_nodes_queued, 2);
        assert_eq!(snapshot.recursive_nodes_timed_out_dropped, 2);
        assert_eq!(snapshot.tasks_completed, 1);
        assert_eq!(deadline_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn shutdown_during_blocked_triage_counts_exact_suffix() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 9, 1009);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(1);
        input.send(handle).await.unwrap();
        drop(input);
        let (triage, mut triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let root = triage.clone();
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let (blocked_tx, blocked_rx) = oneshot::channel();
        let blocked_tx = Arc::new(Mutex::new(Some(blocked_tx)));

        let run = tokio::spawn(async move {
            core.run_with(
                async {
                    let _ = shutdown_rx.await;
                },
                || id(99),
                |_, _| {
                    ready(Ok::<_, ()>(response(
                        [info_hash(50), info_hash(51)],
                        [],
                        0,
                        1,
                    )))
                },
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                move |index, _| {
                    if index == 1 {
                        if let Some(sender) = blocked_tx.lock().unwrap().take() {
                            let _ = sender.send(());
                        }
                    }
                },
                |_, _| {},
            )
            .await
        });
        blocked_rx.await.unwrap();
        shutdown_tx.send(()).unwrap();
        let exit = run.await.unwrap();
        assert_eq!(
            exit,
            DhtSampleInfoHashesWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                triage_hashes_dropped: 1,
                recursive_nodes_dropped: 0,
            }
        );
        assert_eq!(
            triage_receiver.try_recv().unwrap(),
            DhtInfoHashTriageRequest {
                info_hash: info_hash(50),
                source_node_addr: node(9, 1009).addr,
            }
        );
        assert_eq!(
            triage_receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );
        drop(root);
        assert_eq!(
            triage_receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.triage_queued, 1);
        assert_eq!(snapshot.shutdown_triage_hashes_dropped, 1);
        assert_eq!(snapshot.put_commands, 0);
        assert_eq!(snapshot.recursive_nodes, 0);
        assert_shutdown_conservation(snapshot);
    }

    #[tokio::test]
    async fn retained_old_generation_updates_current_generation_by_advertised_identity() {
        let table = KTable::new(NodeId::ZERO);
        let old = retained(&table, 17, 1017);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(1);
        input.send(old.clone()).await.unwrap();
        drop(input);
        // It is dropped and comes back while it is being asked. Before that, nobody would ask it.
        let replaces = table.clone();
        let (replaced, mut new) = tokio::sync::mpsc::unbounded_channel();
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);

        assert_eq!(
            core.run_with(
                pending(),
                || id(99),
                move |remote, target| {
                    assert_eq!(remote, node(17, 1017).addr);
                    assert!(replaces.drop_node(id(17)));
                    replaced.send(retained(&replaces, 17, 2017)).unwrap();
                    assert_eq!(target, id(99));
                    ready(Ok::<_, ()>(response([], [], 0, 1)))
                },
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await,
            DhtSampleInfoHashesWorkerExit::InputClosed
        );

        let new = new.recv().await.expect("it was asked");
        assert_ne!(old, new);
        assert!(old.dropped());
        assert_eq!(old.addr(), node(17, 1017).addr);
        assert_eq!(old.last_responded_at(), None);
        assert_eq!(new.addr(), node(17, 1017).addr);
        assert!(new.last_responded_at().is_some());
        assert_normal_conservation(stats.snapshot());
    }

    #[tokio::test]
    async fn shutdown_during_blocked_recursive_fanout_counts_exact_suffix() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 10, 1010);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(1);
        input.send(handle).await.unwrap();
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, mut discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let (blocked_tx, blocked_rx) = oneshot::channel();
        let blocked_tx = Arc::new(Mutex::new(Some(blocked_tx)));

        let run = tokio::spawn(async move {
            core.run_with(
                async {
                    let _ = shutdown_rx.await;
                },
                || id(99),
                |_, _| {
                    ready(Ok::<_, ()>(response(
                        [],
                        [node(60, 6060), node(61, 6061)],
                        0,
                        1,
                    )))
                },
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                move |index, _| {
                    if index == 1 {
                        if let Some(sender) = blocked_tx.lock().unwrap().take() {
                            let _ = sender.send(());
                        }
                    }
                },
            )
            .await
        });
        blocked_rx.await.unwrap();
        shutdown_tx.send(()).unwrap();
        let exit = run.await.unwrap();
        drop(input);
        assert_eq!(
            exit,
            DhtSampleInfoHashesWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 0,
                triage_hashes_dropped: 0,
                recursive_nodes_dropped: 1,
            }
        );
        assert_eq!(discovery_receiver.recv().await, Some(node(60, 6060)));
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.tasks_completed, 1);
        assert_eq!(snapshot.put_commands, 1);
        assert_eq!(snapshot.recursive_nodes_queued, 1);
        assert_eq!(snapshot.shutdown_recursive_nodes_dropped, 1);
        assert_shutdown_conservation(snapshot);
    }

    #[tokio::test]
    async fn max_inflight_does_not_overdequeue_and_shutdown_drains_queue() {
        let table = KTable::new(NodeId::ZERO);
        let first = retained(&table, 11, 1011);
        let second = retained(&table, 12, 1012);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(2);
        input.send(first).await.unwrap();
        input.send(second).await.unwrap();
        drop(input);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);
        let (started_tx, started_rx) = oneshot::channel();
        let started_tx = Arc::new(Mutex::new(Some(started_tx)));
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        let run = tokio::spawn(async move {
            core.run_with(
                async {
                    let _ = shutdown_rx.await;
                },
                || id(99),
                move |_, _| {
                    if let Some(sender) = started_tx.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    pending::<Result<SampleInfoHashesResult, ()>>()
                },
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await
        });
        started_rx.await.unwrap();
        assert_eq!(stats.snapshot().dequeued, 1);
        shutdown_tx.send(()).unwrap();
        assert_eq!(
            run.await.unwrap(),
            DhtSampleInfoHashesWorkerExit::Shutdown {
                queued_dropped: 1,
                tasks_cancelled: 1,
                triage_hashes_dropped: 0,
                recursive_nodes_dropped: 0,
            }
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.shutdown_queued_dropped, 1);
        assert_shutdown_conservation(snapshot);
    }

    #[tokio::test]
    async fn eof_waits_for_accepted_query_then_returns_input_closed() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 13, 1013);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(1);
        input.send(handle).await.unwrap();
        drop(input);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);
        let (result_tx, result_rx) = oneshot::channel::<Result<SampleInfoHashesResult, ()>>();
        let result_rx = Arc::new(Mutex::new(Some(result_rx)));

        let run = core.run_with(
            pending(),
            || id(99),
            move |_, _| {
                let receiver = result_rx.lock().unwrap().take().unwrap();
                async move { receiver.await.unwrap() }
            },
            |_, _| true,
            Instant::now,
            || tokio::time::Instant::now() + Duration::from_secs(60),
            |_, _| {},
            |_, _| {},
        );
        tokio::pin!(run);
        poll_once_pending(run.as_mut()).await;
        assert_eq!(stats.snapshot().dequeued, 1);
        result_tx
            .send(Ok(response([], [], 0, 1)))
            .expect("accepted query remains waiting");
        assert_eq!(run.await, DhtSampleInfoHashesWorkerExit::InputClosed);
        assert_normal_conservation(stats.snapshot());
    }

    #[tokio::test]
    async fn dropping_core_closes_input() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 14, 1014);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(1);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (core, _stats) = core(receiver, table, triage, discovery, 1);
        drop(core);

        assert_eq!(input.send(handle).await, Err(NotQueued::Closed));
    }

    #[tokio::test]
    async fn dropping_an_active_run_aborts_query_without_terminal_accounting() {
        let table = KTable::new(NodeId::ZERO);
        let handle = retained(&table, 18, 1018);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(1);
        input.send(handle).await.unwrap();
        drop(input);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);
        let drops = Arc::new(AtomicUsize::new(0));
        let query_drops = Arc::clone(&drops);
        let (started_tx, started_rx) = oneshot::channel();
        let started_tx = Arc::new(Mutex::new(Some(started_tx)));

        let run = tokio::spawn(async move {
            core.run_with(
                pending(),
                || id(99),
                move |_, _| {
                    if let Some(sender) = started_tx.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    PendingQueryDropProbe {
                        drops: Arc::clone(&query_drops),
                    }
                },
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await
        });
        started_rx.await.unwrap();
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert_eq!(
            stats.snapshot(),
            DhtSampleInfoHashesWorkerStats {
                dequeued: 1,
                queries_started: 1,
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn shutdown_opaque_drain_does_not_project_poisoned_retained_handle() {
        let table = KTable::with_clock(NodeId::ZERO, Arc::new(PanicClock));
        let handle = retained(&table, 19, 1019);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(1);
        input.send(handle).await.unwrap();
        drop(input);
        assert!(catch_unwind(AssertUnwindSafe(|| {
            table.put_node_with_options(node(19, 1019), &[KTableNodeOption::Responded]);
        }))
        .is_err());
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);

        let exit = core
            .run_with(
                ready(()),
                || id(99),
                |_, _| ready(Err::<SampleInfoHashesResult, ()>(())),
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await;
        assert_eq!(
            exit,
            DhtSampleInfoHashesWorkerExit::Shutdown {
                queued_dropped: 1,
                tasks_cancelled: 0,
                triage_hashes_dropped: 0,
                recursive_nodes_dropped: 0,
            }
        );
        assert_eq!(stats.snapshot().shutdown_queued_dropped, 1);
    }

    #[tokio::test]
    async fn shutdown_close_rejects_blocked_send_and_drains_committed_prefix() {
        let table = KTable::new(NodeId::ZERO);
        let first = retained(&table, 20, 1020);
        let second = retained(&table, 21, 1021);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(1);
        input.send(first).await.unwrap();
        let send = input.send(second.clone());
        tokio::pin!(send);
        poll_once_pending(send.as_mut()).await;
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 1);

        let exit = core
            .run_with(
                ready(()),
                || id(99),
                |_, _| ready(Err::<SampleInfoHashesResult, ()>(())),
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await;
        assert_eq!(
            exit,
            DhtSampleInfoHashesWorkerExit::Shutdown {
                queued_dropped: 1,
                tasks_cancelled: 0,
                triage_hashes_dropped: 0,
                recursive_nodes_dropped: 0,
            }
        );
        assert_eq!(send.await, Err(NotQueued::Closed));
        assert_eq!(stats.snapshot().shutdown_queued_dropped, 1);
    }

    #[tokio::test]
    async fn child_panic_aborts_sibling_and_resumes_payload() {
        let table = KTable::new(NodeId::ZERO);
        let first = retained(&table, 15, 1015);
        let second = retained(&table, 16, 1016);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(2);
        input.send(first).await.unwrap();
        input.send(second).await.unwrap();
        drop(input);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 2);
        let panic_gate = Arc::new(Notify::new());
        let sibling_drops = Arc::new(AtomicUsize::new(0));
        let (sibling_started_tx, sibling_started_rx) = oneshot::channel();
        let sibling_started_tx = Arc::new(Mutex::new(Some(sibling_started_tx)));
        let query_panic_gate = Arc::clone(&panic_gate);
        let query_sibling_drops = Arc::clone(&sibling_drops);

        let outer = tokio::spawn(async move {
            core.run_with(
                pending(),
                || id(99),
                move |remote, _| {
                    let panic_gate = Arc::clone(&query_panic_gate);
                    let sibling_drops = Arc::clone(&query_sibling_drops);
                    let sibling_started_tx = Arc::clone(&sibling_started_tx);
                    async move {
                        if remote.port() == 1015 {
                            panic_gate.notified().await;
                            panic!("sample worker child sentinel");
                        }
                        if let Some(sender) = sibling_started_tx.lock().unwrap().take() {
                            let _ = sender.send(());
                        }
                        PendingQueryDropProbe {
                            drops: sibling_drops,
                        }
                        .await
                    }
                },
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await
        });
        sibling_started_rx.await.unwrap();
        assert_eq!(stats.snapshot().queries_started, 2);
        panic_gate.notify_waiters();
        let error = outer.await.unwrap_err();
        assert!(error.is_panic());
        let payload = error.into_panic();
        assert_eq!(
            payload.downcast_ref::<&str>(),
            Some(&"sample worker child sentinel")
        );
        assert_eq!(sibling_drops.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn places_track_held_back_working_handing_on_and_queue_under_paused_time() {
        let table = KTable::new(NodeId::ZERO);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(4);
        let (triage, mut triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 2);

        // Before run starts: free == max_inflight, queue metrics are zero.
        let initial = stats.places();
        assert_eq!(
            initial,
            DhtCrawlerStagePlaces {
                free: 2,
                ..DhtCrawlerStagePlaces::default()
            }
        );
        assert_eq!(initial.all(), 2);

        let admit_gate = Arc::new(Notify::new());
        let query_gate = Arc::new(Notify::new());
        let admit_started = Arc::new(Notify::new());
        let query_started = Arc::new(Notify::new());

        let (admit_gate_c, admit_started_c) = (Arc::clone(&admit_gate), Arc::clone(&admit_started));
        let (query_gate_c, query_started_c) = (Arc::clone(&query_gate), Arc::clone(&query_started));

        let runner = tokio::spawn(async move {
            core.run_with_admission(
                pending(),
                || id(99),
                move |remote| {
                    let admit_gate = Arc::clone(&admit_gate_c);
                    let admit_started = Arc::clone(&admit_started_c);
                    async move {
                        admit_started.notify_waiters();
                        admit_gate.notified().await;
                        Ok(remote)
                    }
                },
                move |_remote, _target| {
                    let query_gate = Arc::clone(&query_gate_c);
                    let query_started = Arc::clone(&query_started_c);
                    async move {
                        query_started.notify_waiters();
                        query_gate.notified().await;
                        Ok::<_, ()>(response([info_hash(1), info_hash(2)], [], 2, 60))
                    }
                },
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await
        });

        let settle = || async {
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
        };

        input.send(node(1, 1001)).await.unwrap();
        admit_started.notified().await;
        settle().await;

        // Task 1 is awaiting outbound admission -> held_back == 1.
        tokio::time::advance(Duration::from_secs(2)).await;
        let during_admit = stats.places();
        assert_eq!(during_admit.all(), 2);
        assert_eq!(
            (
                during_admit.free,
                during_admit.working,
                during_admit.held_back,
                during_admit.handing_on,
                during_admit.works_ended,
                during_admit.in_queue,
                during_admit.queue_limit,
            ),
            (1, 0, 1, 0, 0, 0, 4)
        );
        assert_eq!(during_admit.held_back_time, Duration::from_secs(2));
        assert_eq!(during_admit.work_time, Duration::ZERO);
        assert_eq!(during_admit.hand_on_time, Duration::ZERO);

        // Release admission -> task 1 enters query (working == 1).
        admit_gate.notify_waiters();
        query_started.notified().await;
        settle().await;
        tokio::time::advance(Duration::from_secs(3)).await;
        let during_query = stats.places();
        assert_eq!(during_query.all(), 2);
        assert_eq!(
            (
                during_query.free,
                during_query.working,
                during_query.held_back,
                during_query.handing_on,
                during_query.works_ended,
            ),
            (1, 1, 0, 0, 0)
        );
        assert_eq!(during_query.held_back_time, Duration::from_secs(2));
        assert_eq!(during_query.work_time, Duration::from_secs(3));
        assert_eq!(during_query.hand_on_time, Duration::ZERO);

        // Release query -> first hash enters triage (cap 1), second blocks in handing_on == 1.
        query_gate.notify_waiters();
        settle().await;
        tokio::time::advance(Duration::from_secs(5)).await;
        let during_handoff = stats.places();
        assert_eq!(during_handoff.all(), 2);
        assert_eq!(
            (
                during_handoff.free,
                during_handoff.working,
                during_handoff.held_back,
                during_handoff.handing_on,
                during_handoff.works_ended,
            ),
            (1, 0, 0, 1, 1)
        );
        assert_eq!(during_handoff.held_back_time, Duration::from_secs(2));
        assert_eq!(during_handoff.work_time, Duration::from_secs(3));
        assert_eq!(during_handoff.hand_on_time, Duration::from_secs(5));

        // Drain triage and close input -> task finishes and returns its place to free.
        assert!(triage_receiver.recv().await.is_some());
        assert!(triage_receiver.recv().await.is_some());
        drop(input);
        assert_eq!(
            runner.await.unwrap(),
            DhtSampleInfoHashesWorkerExit::InputClosed
        );
        let finished = stats.places();
        assert_eq!(finished.all(), 2);
        assert_eq!(
            (
                finished.free,
                finished.working,
                finished.held_back,
                finished.handing_on,
                finished.works_ended,
                finished.in_queue,
                finished.queue_limit,
            ),
            (2, 0, 0, 0, 1, 0, 4)
        );
        assert_eq!(finished.held_back_time, Duration::from_secs(2));
        assert_eq!(finished.work_time, Duration::from_secs(3));
        assert_eq!(finished.hand_on_time, Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn places_conserve_on_shutdown_across_held_back_working_and_handing_on() {
        let table = KTable::new(NodeId::ZERO);
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(6);
        let (triage, _triage_receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (discovery, _discovery_receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let (mut core, stats) = core(receiver, table, triage, discovery, 3);

        // Queue 4 nodes into a 3-place worker: 3 active + 1 waiting in_queue.
        for i in 1..=4 {
            input.send(node(i, 2000 + u16::from(i))).await.unwrap();
        }
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let runner = tokio::spawn(async move {
            core.run_with_admission(
                async move {
                    let _ = shutdown_rx.await;
                },
                || id(99),
                move |remote| async move {
                    if remote.port() == 2001 {
                        // Stays held_back until aborted.
                        pending::<Result<SocketAddr, DhtAddressBusy>>().await
                    } else {
                        Ok(remote)
                    }
                },
                move |remote, _| async move {
                    if remote.port() == 2002 {
                        // Stays working until aborted.
                        pending::<Result<SampleInfoHashesResult, ()>>().await
                    } else {
                        // Sends 2 novel hashes to a cap-1 triage queue -> stays handing_on.
                        Ok(response([info_hash(10), info_hash(11)], [], 2, 60))
                    }
                },
                |_, _| true,
                Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await
        });

        for _ in 0..30 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_secs(4)).await;

        let active = stats.places();
        assert_eq!(active.all(), 3);
        assert_eq!(
            (
                active.free,
                active.working,
                active.held_back,
                active.handing_on,
                active.works_ended,
                active.in_queue,
                active.queue_limit,
            ),
            (0, 1, 1, 1, 1, 1, 6)
        );
        assert_eq!(active.held_back_time, Duration::from_secs(4));
        assert_eq!(active.work_time, Duration::from_secs(4));
        assert_eq!(active.hand_on_time, Duration::from_secs(4));

        shutdown_tx.send(()).unwrap();
        let exit = runner.await.unwrap();
        assert!(matches!(
            exit,
            DhtSampleInfoHashesWorkerExit::Shutdown {
                queued_dropped: 1,
                tasks_cancelled: 3,
                ..
            }
        ));

        let after = stats.places();
        assert_eq!(after.all(), 3);
        assert_eq!(
            (
                after.free,
                after.working,
                after.held_back,
                after.handing_on,
                after.works_ended,
            ),
            (3, 0, 0, 0, 3)
        );
        assert_eq!(after.held_back_time, Duration::from_secs(4));
        assert_eq!(after.work_time, Duration::from_secs(4));
        assert_eq!(after.hand_on_time, Duration::from_secs(4));
        drop(input);
    }

    #[allow(dead_code)]
    fn _receiver_types_are_nominal(
        _triage: DhtInfoHashTriageReceiver,
        _discovery: DhtDiscoveryReceiver,
    ) {
    }
}
