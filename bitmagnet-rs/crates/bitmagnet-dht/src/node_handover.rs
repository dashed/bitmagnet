//! Bounded, non-blocking handover of discovered DHT nodes back to maintenance.
//!
//! Replies to `get_peers`, `scrape`, and `sample_infohashes` carry routing nodes
//! in addition to their primary results. Usually there are more nodes than
//! maintenance can query, so waiting synchronously on the discovery channel
//! freezes worker slots and stalls downstream stages.
//!
//! [`NodeHandover`] is the single authoritative owner of that handover:
//! - [`NodeHandover::offer`] is synchronous and never blocks the caller.
//! - At most `max_handovers` (default [`NODE_HANDOVER_MAX_CONCURRENT`] = 1,000)
//!   reply handovers wait concurrently; excess offers drop immediately and are
//!   counted in `dropped_full`.
//! - Each accepted handover runs a bounded task holding an RAII permit, a
//!   shared stop watch, and a single absolute [`NODE_HANDOVER_TIMEOUT`] (1 s)
//!   deadline for the entire batch.
//! - Every offered node is conserved across exactly one terminal bucket or
//!   `in_flight`:
//!   `offered == queued + dropped_full + dropped_timed_out + dropped_closed + dropped_stopped + in_flight`.

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio::time::{sleep_until, Instant};

use crate::{DhtDiscoveryOffer, DhtDiscoverySender, RoutingNode};

/// What became of a node that was to go back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "a node that did not go back is dropped, and has to be counted"]
pub enum WentBack {
    Queued,
    /// There was no room for it in time.
    TooLate,
    /// The maintenance takes nothing any more.
    Closed,
}

/// Maps the result of delivering a node into a reserved maintenance slot (or
/// failing to reserve because maintenance is closed) to [`WentBack`].
fn classify_handover_delivery(delivery: Result<DhtDiscoveryOffer, ()>) -> WentBack {
    match delivery {
        Ok(DhtDiscoveryOffer::Queued) => WentBack::Queued,
        Ok(DhtDiscoveryOffer::ReceiverClosed) | Err(()) => WentBack::Closed,
        Ok(DhtDiscoveryOffer::FullDropped) => unreachable!("there was room for the node"),
    }
}

/// Single-node timed delivery into the maintenance discovery queue.
async fn offer_way_back(
    sender: &DhtDiscoverySender,
    node: RoutingNode,
    until: Instant,
) -> WentBack {
    #[expect(clippy::disallowed_methods, reason = "a time limit")]
    let time_is_up = sleep_until(until);
    let room = tokio::select! {
        biased;
        () = time_is_up => return WentBack::TooLate,
        room = sender.reserve() => room,
    };
    classify_handover_delivery(room.map(|room| room.deliver(node)).map_err(|_| ()))
}

/// Default maximum number of replies simultaneously waiting to hand discovered
/// nodes back to maintenance (matches Go commit `0cf1fdbf0`).
pub(crate) const NODE_HANDOVER_MAX_CONCURRENT: usize = 1_000;

/// Default maximum time one reply's discovered nodes wait for room in the
/// discovery channel before the remaining suffix is dropped.
pub const NODE_HANDOVER_TIMEOUT: Duration = Duration::from_secs(1);

/// Optional test/instrumentation hook run inside a handover task before each
/// node attempts to reserve room in the discovery channel.
pub type BeforeHandoverReserve =
    Arc<dyn Fn(usize, RoutingNode) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Per-caller callback notified synchronously as a handover classifies each
/// node or suffix.
pub trait NodeHandoverObserver: Send + Sync + 'static {
    fn on_offered(&self, _count: usize) {}
    fn on_went_back(&self, _outcome: WentBack, _remaining: usize) {}
    fn on_dropped_full(&self, _count: usize) {}
    fn on_dropped_stopped(&self, _count: usize) {}
}

#[derive(Default)]
struct NodeHandoverStatsInner {
    offered: AtomicU64,
    queued: AtomicU64,
    dropped_full: AtomicU64,
    dropped_timed_out: AtomicU64,
    dropped_closed: AtomicU64,
    dropped_stopped: AtomicU64,
    in_flight: AtomicU64,
    active_handovers: AtomicU64,
}

/// Cloneable, sender-free view of [`NodeHandover`] conservation counters.
///
/// Retaining this handle cannot keep the discovery channel open.
#[derive(Clone, Default)]
pub struct NodeHandoverStatsHandle {
    inner: Arc<NodeHandoverStatsInner>,
}

/// Point-in-time snapshot of [`NodeHandover`] counters.
///
/// Exact conservation holds across all transitions:
/// `offered == queued + dropped_full + dropped_timed_out + dropped_closed + dropped_stopped + in_flight`.
/// After [`NodeHandover::stop_and_drain`] returns, `in_flight == 0` and
/// `active_handovers == 0`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeHandoverStats {
    pub offered: u64,
    pub queued: u64,
    pub dropped_full: u64,
    pub dropped_timed_out: u64,
    pub dropped_closed: u64,
    pub dropped_stopped: u64,
    pub in_flight: u64,
    pub active_handovers: u64,
}

impl NodeHandoverStats {
    /// Total nodes dropped across all drop causes, exported as
    /// `bitmagnet_dht_crawler_nodes_dropped_total`.
    #[must_use]
    pub const fn dropped_total(self) -> u64 {
        self.dropped_full
            .saturating_add(self.dropped_timed_out)
            .saturating_add(self.dropped_closed)
            .saturating_add(self.dropped_stopped)
    }
}

impl NodeHandoverStatsHandle {
    #[must_use]
    pub fn snapshot(&self) -> NodeHandoverStats {
        let inner = &self.inner;
        NodeHandoverStats {
            offered: inner.offered.load(Ordering::Acquire),
            queued: inner.queued.load(Ordering::Acquire),
            dropped_full: inner.dropped_full.load(Ordering::Acquire),
            dropped_timed_out: inner.dropped_timed_out.load(Ordering::Acquire),
            dropped_closed: inner.dropped_closed.load(Ordering::Acquire),
            dropped_stopped: inner.dropped_stopped.load(Ordering::Acquire),
            in_flight: inner.in_flight.load(Ordering::Acquire),
            active_handovers: inner.active_handovers.load(Ordering::Acquire),
        }
    }
}

#[cfg(test)]
type BeforeSubscribeHook = Arc<dyn Fn() + Send + Sync>;

struct NodeHandoverInner {
    sender: DhtDiscoverySender,
    permits: Arc<Semaphore>,
    max_handovers: NonZeroUsize,
    timeout: Duration,
    stop_tx: watch::Sender<bool>,
    stats: NodeHandoverStatsHandle,
    #[cfg(test)]
    before_subscribe: Option<BeforeSubscribeHook>,
}

/// Bounded, non-blocking handover of discovered nodes to maintenance.
#[derive(Clone)]
pub struct NodeHandover {
    inner: Arc<NodeHandoverInner>,
}

impl NodeHandover {
    /// Construct a handover with the production defaults: 1,000 concurrent
    /// reply handovers and a 1-second batch deadline.
    #[must_use]
    pub fn new(sender: DhtDiscoverySender) -> Self {
        Self::with_config(
            sender,
            NonZeroUsize::new(NODE_HANDOVER_MAX_CONCURRENT).expect("nonzero max handovers"),
            NODE_HANDOVER_TIMEOUT,
        )
    }

    /// Construct a handover with explicit concurrency and timeout bounds.
    ///
    /// # Panics
    ///
    /// Panics if `max_handovers` exceeds [`u32::MAX`].
    #[must_use]
    pub(crate) fn with_config(
        sender: DhtDiscoverySender,
        max_handovers: NonZeroUsize,
        timeout: Duration,
    ) -> Self {
        assert!(
            u32::try_from(max_handovers.get()).is_ok(),
            "max_handovers {} exceeds u32::MAX",
            max_handovers
        );
        let (stop_tx, _stop_rx) = watch::channel(false);
        Self {
            inner: Arc::new(NodeHandoverInner {
                sender,
                permits: Arc::new(Semaphore::new(max_handovers.get())),
                max_handovers,
                timeout,
                stop_tx,
                stats: NodeHandoverStatsHandle::default(),
                #[cfg(test)]
                before_subscribe: None,
            }),
        }
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_before_subscribe(
        sender: DhtDiscoverySender,
        max_handovers: NonZeroUsize,
        timeout: Duration,
        before_subscribe: BeforeSubscribeHook,
    ) -> Self {
        let mut handover = Self::with_config(sender, max_handovers, timeout);
        Arc::get_mut(&mut handover.inner)
            .expect("unique inner during construction")
            .before_subscribe = Some(before_subscribe);
        handover
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn stop_receiver_count(&self) -> usize {
        self.inner.stop_tx.receiver_count()
    }

    /// Clone a sender-free handle to the handover counters.
    #[must_use]
    pub fn stats_handle(&self) -> NodeHandoverStatsHandle {
        self.inner.stats.clone()
    }

    /// Read the current handover counter snapshot.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn stats(&self) -> NodeHandoverStats {
        self.inner.stats.snapshot()
    }

    #[cfg(test)]
    pub(crate) fn sender(&self) -> &DhtDiscoverySender {
        &self.inner.sender
    }

    /// Offer a batch of discovered nodes without blocking the caller.
    #[cfg(test)]
    pub(crate) fn offer(&self, nodes: Vec<RoutingNode>) {
        self.offer_observed(nodes, None, None, None);
    }

    /// Offer a batch of discovered nodes without blocking the caller, notifying
    /// an optional per-caller observer and supporting deterministic test hooks.
    pub(crate) fn offer_observed(
        &self,
        nodes: Vec<RoutingNode>,
        observer: Option<Arc<dyn NodeHandoverObserver>>,
        deadline: Option<Instant>,
        before_reserve: Option<BeforeHandoverReserve>,
    ) {
        if nodes.is_empty() {
            return;
        }
        let count = nodes.len();
        add_saturating(&self.inner.stats.inner.offered, count);
        if let Some(observer) = &observer {
            observer.on_offered(count);
        }

        if *self.inner.stop_tx.borrow() {
            add_saturating(&self.inner.stats.inner.dropped_stopped, count);
            if let Some(observer) = &observer {
                observer.on_dropped_stopped(count);
            }
            return;
        }

        let Ok(permit) = Arc::clone(&self.inner.permits).try_acquire_owned() else {
            add_saturating(&self.inner.stats.inner.dropped_full, count);
            if let Some(observer) = &observer {
                observer.on_dropped_full(count);
            }
            return;
        };

        #[cfg(test)]
        if let Some(before_subscribe) = &self.inner.before_subscribe {
            before_subscribe();
        }

        // Subscribe after acquiring the permit and re-check through the
        // receiver so a concurrent `stop_and_drain` with zero active receivers
        // either is already retained in `stop_rx` (via `send_replace(true)`)
        // or notifies this registered receiver directly.
        let stop_rx = self.inner.stop_tx.subscribe();
        if *stop_rx.borrow() {
            add_saturating(&self.inner.stats.inner.dropped_stopped, count);
            if let Some(observer) = &observer {
                observer.on_dropped_stopped(count);
            }
            drop(permit);
            return;
        }
        let sender = self.inner.sender.clone();
        let stats = self.inner.stats.clone();
        let deadline = deadline.unwrap_or_else(|| Instant::now() + self.inner.timeout);

        add_saturating(&stats.inner.in_flight, count);
        increment_saturating(&stats.inner.active_handovers);

        let guard = HandoverBatchGuard {
            remaining: count,
            stats,
            observer,
            _permit: permit,
        };

        tokio::spawn(run_handover_batch(
            nodes,
            sender,
            stop_rx,
            deadline,
            before_reserve,
            guard,
        ));
    }

    /// Signal all active handover tasks to stop immediately and refuse any
    /// further offers. Idempotent and synchronous.
    ///
    /// Uses `send_replace(true)` so the stop signal is retained in the watch
    /// channel even when zero receivers exist (e.g., while a concurrent offer
    /// holds a permit and is about to subscribe).
    pub(crate) fn stop(&self) {
        self.inner.stop_tx.send_replace(true);
    }

    /// Signal stop and wait until every active handover task has exited,
    /// accounted for its remaining nodes, released its permit, and dropped its
    /// discovery sender clone.
    pub async fn stop_and_drain(&self) {
        self.stop();
        let total = u32::try_from(self.inner.max_handovers.get())
            .expect("max_handovers validated to fit in u32");
        // Acquiring all permits proves every active handover task has finished
        // its `HandoverBatchGuard::drop` and released its permit.
        if let Ok(all) = self.inner.permits.acquire_many(total).await {
            drop(all);
        }
    }
}

/// RAII guard owned by one spawned handover task.
///
/// Field declaration order guarantees `remaining`, `in_flight`, and
/// `active_handovers` are updated BEFORE `_permit` is dropped, so any caller
/// unblocking from `stop_and_drain` observes settled, conserved counters.
struct HandoverBatchGuard {
    remaining: usize,
    stats: NodeHandoverStatsHandle,
    observer: Option<Arc<dyn NodeHandoverObserver>>,
    _permit: OwnedSemaphorePermit,
}

impl HandoverBatchGuard {
    fn queued_one(&mut self) {
        debug_assert!(self.remaining > 0);
        self.remaining -= 1;
        sub_saturating(&self.stats.inner.in_flight, 1);
        increment_saturating(&self.stats.inner.queued);
        if let Some(observer) = &self.observer {
            observer.on_went_back(WentBack::Queued, self.remaining);
        }
    }

    fn timed_out(&mut self) {
        let rem = std::mem::take(&mut self.remaining);
        if rem == 0 {
            return;
        }
        sub_saturating(&self.stats.inner.in_flight, rem);
        add_saturating(&self.stats.inner.dropped_timed_out, rem);
        if let Some(observer) = &self.observer {
            observer.on_went_back(WentBack::TooLate, rem);
        }
    }

    fn closed(&mut self) {
        let rem = std::mem::take(&mut self.remaining);
        if rem == 0 {
            return;
        }
        sub_saturating(&self.stats.inner.in_flight, rem);
        add_saturating(&self.stats.inner.dropped_closed, rem);
        if let Some(observer) = &self.observer {
            observer.on_went_back(WentBack::Closed, rem);
        }
    }

    fn stopped(&mut self) {
        let rem = std::mem::take(&mut self.remaining);
        if rem == 0 {
            return;
        }
        sub_saturating(&self.stats.inner.in_flight, rem);
        add_saturating(&self.stats.inner.dropped_stopped, rem);
        if let Some(observer) = &self.observer {
            observer.on_dropped_stopped(rem);
        }
    }
}

impl Drop for HandoverBatchGuard {
    fn drop(&mut self) {
        if self.remaining > 0 {
            self.stopped();
        }
        sub_saturating(&self.stats.inner.active_handovers, 1);
    }
}

async fn wait_stopped(stop_rx: &mut watch::Receiver<bool>) {
    loop {
        if *stop_rx.borrow_and_update() {
            return;
        }
        if stop_rx.changed().await.is_err() {
            if *stop_rx.borrow_and_update() {
                return;
            }
            // The last `NodeHandover` handle was dropped without calling `stop()`;
            // let this bounded batch finish within its own deadline.
            std::future::pending::<()>().await;
        }
    }
}

async fn run_handover_batch(
    nodes: Vec<RoutingNode>,
    sender: DhtDiscoverySender,
    mut stop_rx: watch::Receiver<bool>,
    deadline: Instant,
    before_reserve: Option<BeforeHandoverReserve>,
    mut guard: HandoverBatchGuard,
) {
    for (index, node) in nodes.into_iter().enumerate() {
        if *stop_rx.borrow() {
            guard.stopped();
            return;
        }
        if let Some(before) = &before_reserve {
            #[expect(
                clippy::disallowed_methods,
                reason = "a time limit for handing discovered nodes back"
            )]
            let time_is_up = sleep_until(deadline);
            tokio::select! {
                biased;
                () = wait_stopped(&mut stop_rx) => {
                    guard.stopped();
                    return;
                }
                () = time_is_up => {
                    guard.timed_out();
                    return;
                }
                () = before(index, node) => {}
            }
        }
        let outcome = tokio::select! {
            biased;
            () = wait_stopped(&mut stop_rx) => {
                guard.stopped();
                return;
            }
            outcome = offer_way_back(&sender, node, deadline) => outcome,
        };
        match outcome {
            WentBack::Queued => guard.queued_one(),
            WentBack::TooLate => {
                guard.timed_out();
                return;
            }
            WentBack::Closed => {
                guard.closed();
                return;
            }
        }
    }
}

fn increment_saturating(counter: &AtomicU64) {
    let _ = counter.try_update(Ordering::Release, Ordering::Relaxed, |current| {
        Some(current.saturating_add(1))
    });
}

fn add_saturating(counter: &AtomicU64, amount: usize) {
    let amount = u64::try_from(amount).unwrap_or(u64::MAX);
    let _ = counter.try_update(Ordering::Release, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

fn sub_saturating(counter: &AtomicU64, amount: usize) {
    let amount = u64::try_from(amount).unwrap_or(u64::MAX);
    let _ = counter.try_update(Ordering::Release, Ordering::Relaxed, |current| {
        Some(current.saturating_sub(amount))
    });
}

#[cfg(test)]
#[path = "node_handover_drive.rs"]
mod drive;

#[cfg(test)]
#[path = "node_handover_campaign.rs"]
mod campaign;

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use super::*;
    use crate::{dht_discovery_channel, NodeId};

    fn node(value: u8) -> RoutingNode {
        let mut bytes = [0_u8; 20];
        bytes[19] = value;
        RoutingNode {
            id: NodeId::from(bytes),
            addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, value)), 6881),
        }
    }

    fn assert_conserved(stats: NodeHandoverStats) {
        assert_eq!(
            stats.offered,
            stats.queued
                + stats.dropped_full
                + stats.dropped_timed_out
                + stats.dropped_closed
                + stats.dropped_stopped
                + stats.in_flight,
            "conservation violated: {stats:?}"
        );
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

    #[tokio::test]
    async fn empty_offer_is_a_noop() {
        let (sender, _receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let handover = NodeHandover::new(sender);
        handover.offer(Vec::new());
        assert_eq!(handover.stats(), NodeHandoverStats::default());
        handover.stop_and_drain().await;
        handover.offer(Vec::new());
        assert_eq!(handover.stats(), NodeHandoverStats::default());
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_concurrency_drops_excess_and_times_out_waiting_batches() {
        let (sender, mut receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let handover =
            NodeHandover::with_config(sender, NonZeroUsize::new(2).unwrap(), NODE_HANDOVER_TIMEOUT);

        // Fill the 1-slot discovery channel.
        handover.offer(vec![node(1), node(2)]);
        yield_until(|| handover.stats().queued == 1 && handover.stats().active_handovers == 1)
            .await;

        // Second handover occupies permit 2.
        handover.offer(vec![node(3), node(4)]);
        yield_until(|| handover.stats().active_handovers == 2).await;

        // Third handover exceeds MAX_HANDOVERS=2 and drops synchronously into dropped_full.
        handover.offer(vec![node(5), node(6), node(7)]);
        let mid = handover.stats();
        assert_eq!(mid.active_handovers, 2);
        assert_eq!(mid.dropped_full, 3);
        assert_eq!(mid.in_flight, 3);
        assert_conserved(mid);

        // Advance past the 1s handover deadline.
        tokio::time::advance(NODE_HANDOVER_TIMEOUT + Duration::from_millis(1)).await;
        yield_until(|| handover.stats().active_handovers == 0).await;

        let end = handover.stats();
        assert_eq!(
            end,
            NodeHandoverStats {
                offered: 7,
                queued: 1,
                dropped_full: 3,
                dropped_timed_out: 3,
                dropped_closed: 0,
                dropped_stopped: 0,
                in_flight: 0,
                active_handovers: 0,
            }
        );
        assert_eq!(end.dropped_total(), 6);
        assert_conserved(end);
        assert_eq!(receiver.try_recv(), Ok(node(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn stop_and_drain_cancels_active_handovers_immediately_and_releases_discovery_sender() {
        let (sender, mut receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let handover = NodeHandover::with_config(
            sender,
            NonZeroUsize::new(2).unwrap(),
            Duration::from_secs(60),
        );

        // Occupy discovery channel and both handover permits.
        handover.offer(vec![node(1), node(2), node(3)]);
        yield_until(|| handover.stats().queued == 1 && handover.stats().active_handovers == 1)
            .await;
        handover.offer(vec![node(4), node(5)]);
        yield_until(|| handover.stats().active_handovers == 2).await;

        // Stop must complete immediately without advancing the 60s clock.
        let start = Instant::now();
        handover.stop_and_drain().await;
        assert_eq!(start.elapsed(), Duration::ZERO);

        // Offers after stop drop immediately into dropped_stopped.
        handover.offer(vec![node(6), node(7)]);

        let stats = handover.stats();
        assert_eq!(
            stats,
            NodeHandoverStats {
                offered: 7,
                queued: 1,
                dropped_full: 0,
                dropped_timed_out: 0,
                dropped_closed: 0,
                dropped_stopped: 6,
                in_flight: 0,
                active_handovers: 0,
            }
        );
        assert_conserved(stats);

        // Dropping handover closes discovery channel (no leaked sender in tasks).
        drop(handover);
        assert_eq!(receiver.recv().await, Some(node(1)));
        assert_eq!(receiver.recv().await, None);
    }

    #[tokio::test]
    async fn receiver_close_drains_active_handovers_into_dropped_closed() {
        let (sender, mut receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        let handover = NodeHandover::with_config(
            sender,
            NonZeroUsize::new(2).unwrap(),
            Duration::from_secs(60),
        );

        handover.offer(vec![node(1), node(2), node(3)]);
        yield_until(|| handover.stats().queued == 1 && handover.stats().active_handovers == 1)
            .await;

        receiver.close();
        yield_until(|| handover.stats().active_handovers == 0).await;

        let stats = handover.stats();
        assert_eq!(
            stats,
            NodeHandoverStats {
                offered: 3,
                queued: 1,
                dropped_full: 0,
                dropped_timed_out: 0,
                dropped_closed: 2,
                dropped_stopped: 0,
                in_flight: 0,
                active_handovers: 0,
            }
        );
        assert_conserved(stats);
    }

    #[tokio::test(start_paused = true)]
    async fn late_subscriber_retains_stop_when_discovery_has_room() {
        let (sender, mut receiver) = dht_discovery_channel(NonZeroUsize::new(4).unwrap());
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let entered_tx = std::sync::Mutex::new(Some(entered_tx));
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let release_rx = std::sync::Mutex::new(release_rx);

        let handover = NodeHandover::with_before_subscribe(
            sender,
            NonZeroUsize::new(2).unwrap(),
            Duration::from_secs(60),
            Arc::new(move || {
                if let Some(tx) = entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                    let _ = release_rx.lock().unwrap().recv();
                }
            }),
        );

        assert_eq!(
            handover.stop_receiver_count(),
            0,
            "must start with zero active stop receivers"
        );

        let handle = tokio::runtime::Handle::current();
        let offer_handover = handover.clone();
        let offer_thread = std::thread::spawn(move || {
            let _enter = handle.enter();
            offer_handover.offer(vec![node(1), node(2)]);
        });

        entered_rx.await.unwrap();
        assert_eq!(
            handover.stop_receiver_count(),
            0,
            "raced offer paused before subscribe must still leave zero active receivers"
        );

        let start = Instant::now();
        let mut stop_fut = Box::pin(handover.stop_and_drain());
        let mut stop_done = false;
        tokio::select! {
            biased;
            () = &mut stop_fut => {
                stop_done = true;
            }
            () = tokio::task::yield_now() => {}
        }
        assert!(
            !stop_done,
            "stop_and_drain must wait while the raced offer holds its permit"
        );

        release_tx.send(()).unwrap();
        offer_thread.join().unwrap();

        for _ in 0..1_000 {
            tokio::select! {
                biased;
                () = &mut stop_fut => {
                    stop_done = true;
                    break;
                }
                () = tokio::task::yield_now() => {}
            }
        }
        assert!(
            stop_done,
            "stop_and_drain must complete immediately without advancing the paused clock"
        );
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert!(
            receiver.try_recv().is_err(),
            "raced batch must enqueue nothing after stop"
        );
        assert_eq!(
            handover.inner.permits.available_permits(),
            2,
            "all handover permits must be released"
        );

        let stats = handover.stats();
        assert_eq!(
            stats,
            NodeHandoverStats {
                offered: 2,
                queued: 0,
                dropped_full: 0,
                dropped_timed_out: 0,
                dropped_closed: 0,
                dropped_stopped: 2,
                in_flight: 0,
                active_handovers: 0,
            }
        );
        assert_eq!(stats.dropped_total(), 2);
        assert_conserved(stats);
    }

    #[tokio::test(start_paused = true)]
    async fn late_subscriber_drains_without_timeout_when_discovery_is_full() {
        let (sender, mut receiver) = dht_discovery_channel(NonZeroUsize::MIN);
        // Pre-fill the 1-slot discovery channel directly so NodeHandover still has
        // zero active stop receivers when the raced offer subscribes.
        assert_eq!(sender.offer(node(99)), DhtDiscoveryOffer::Queued);

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let entered_tx = std::sync::Mutex::new(Some(entered_tx));
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let release_rx = std::sync::Mutex::new(release_rx);

        let handover = NodeHandover::with_before_subscribe(
            sender,
            NonZeroUsize::new(2).unwrap(),
            Duration::from_secs(60),
            Arc::new(move || {
                if let Some(tx) = entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                    let _ = release_rx.lock().unwrap().recv();
                }
            }),
        );

        assert_eq!(handover.stop_receiver_count(), 0);

        let handle = tokio::runtime::Handle::current();
        let offer_handover = handover.clone();
        let offer_thread = std::thread::spawn(move || {
            let _enter = handle.enter();
            offer_handover.offer(vec![node(1), node(2)]);
        });

        entered_rx.await.unwrap();
        assert_eq!(handover.stop_receiver_count(), 0);

        let start = Instant::now();
        let mut stop_fut = Box::pin(handover.stop_and_drain());
        let mut stop_done = false;
        tokio::select! {
            biased;
            () = &mut stop_fut => {
                stop_done = true;
            }
            () = tokio::task::yield_now() => {}
        }
        assert!(
            !stop_done,
            "stop_and_drain must wait while the raced offer holds its permit"
        );

        release_tx.send(()).unwrap();
        offer_thread.join().unwrap();

        for _ in 0..1_000 {
            tokio::select! {
                biased;
                () = &mut stop_fut => {
                    stop_done = true;
                    break;
                }
                () = tokio::task::yield_now() => {}
            }
        }
        assert!(
            stop_done,
            "stop_and_drain must drain the raced batch immediately without advancing to its 60s timeout"
        );
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(receiver.try_recv(), Ok(node(99)));
        assert!(receiver.try_recv().is_err());
        assert_eq!(handover.inner.permits.available_permits(), 2);

        let stats = handover.stats();
        assert_eq!(
            stats,
            NodeHandoverStats {
                offered: 2,
                queued: 0,
                dropped_full: 0,
                dropped_timed_out: 0,
                dropped_closed: 0,
                dropped_stopped: 2,
                in_flight: 0,
                active_handovers: 0,
            }
        );
        assert_eq!(stats.dropped_total(), 2);
        assert_conserved(stats);
    }

    #[tokio::test(start_paused = true)]
    async fn positive_control_forwards_nodes_normally_before_stop() {
        let (sender, mut receiver) = dht_discovery_channel(NonZeroUsize::new(4).unwrap());
        let handover = NodeHandover::with_config(
            sender,
            NonZeroUsize::new(2).unwrap(),
            Duration::from_secs(60),
        );

        assert_eq!(handover.stop_receiver_count(), 0);
        handover.offer(vec![node(1), node(2)]);
        yield_until(|| handover.stats().queued == 2 && handover.stats().active_handovers == 0)
            .await;

        assert_eq!(receiver.try_recv(), Ok(node(1)));
        assert_eq!(receiver.try_recv(), Ok(node(2)));
        assert!(receiver.try_recv().is_err());

        // Zero active receivers again; stop_and_drain must still retain the stop
        // for any subsequent offer.
        assert_eq!(handover.stop_receiver_count(), 0);
        let start = Instant::now();
        handover.stop_and_drain().await;
        assert_eq!(start.elapsed(), Duration::ZERO);

        handover.offer(vec![node(3)]);
        assert!(receiver.try_recv().is_err());

        let stats = handover.stats();
        assert_eq!(
            stats,
            NodeHandoverStats {
                offered: 3,
                queued: 2,
                dropped_full: 0,
                dropped_timed_out: 0,
                dropped_closed: 0,
                dropped_stopped: 1,
                in_flight: 0,
                active_handovers: 0,
            }
        );
        assert_conserved(stats);
    }
}
