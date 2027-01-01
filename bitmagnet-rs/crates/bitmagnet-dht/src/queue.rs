//! The queues between the stages of the crawler, and the ways back.
//!
//! Each queue has a limit, any number of senders and one receiver, and starts no task. If it is
//! full, whoever sends waits. A circle of stages that wait for each other would never get out of
//! that again. So there is none:
//!
//! - **Work goes forward.** [`QUEUES`] lists every queue between two stages. A stage can only put
//!   something into a queue of that list ([`QueueInput::sent_by`]), and each of them leads to a
//!   stage with a higher rank ([`Position::rank`]). Something else does not compile. The last
//!   stage waits for the database only.
//! - **A way back has an end.** The nodes that an answer names go back to the maintenance, which
//!   finds more hashes there ([`WAYS_BACK`]). [`WayBack::offer`] waits for room until a given
//!   moment, and no longer.
//!
//! The maintenance itself is not a stage. Its workers send nodes to each other in a circle, and
//! wait for room without an end. That is safe for another reason: the scheduler gives a node to
//! any worker that has room, and the one that only pings nodes sends nothing on.
//!
//! What the compiler can't see: a stage that waits for something else than a queue, such as a
//! lock, or that keeps the input of a queue from before `sent_by`.

use std::fmt;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::sync::Arc;

use thiserror::Error;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;
#[cfg(not(test))]
use tokio::time::Instant;
#[cfg(test)]
use tokio::time::{sleep_until, Instant};

pub use crate::node_handover::WentBack;
#[cfg(any(test, kani))]
use crate::DhtDiscoveryOffer;
use crate::{
    assert_dht_channel_capacity, BeforeHandoverReserve, DhtDiscoverySender, NodeHandover,
    NodeHandoverObserver, RoutingNode,
};

mod sealed {
    pub trait Sealed {}
}

/// A [`Position`] as a type, so that the compiler can compare two of them.
pub trait At: sealed::Sealed + Send + Sync + 'static {
    const POSITION: Position;
}

/// Whether there is a queue from `From` to this position. Only [`QUEUES`] says so.
pub trait After<From: At>: At {}

/// Whether nodes go back to the maintenance from here. Only [`WAYS_BACK`] says so.
pub trait GivesNodesBack: At {}

macro_rules! positions {
    ($($(#[$about:meta])* $position:ident = $rank:literal,)+) => {
        /// Where a request of the crawler comes from, or goes to.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Position {
            $($(#[$about])* $position,)+
        }

        impl Position {
            pub const ALL: &'static [Self] = &[$(Self::$position),+];

            /// Work goes from a lower rank to a higher one. No two positions have the same.
            #[must_use]
            pub const fn rank(self) -> u8 {
                match self {
                    $(Self::$position => $rank,)+
                }
            }
        }

        $(
            $(#[$about])*
            #[derive(Clone, Copy, Debug)]
            pub enum $position {}

            impl sealed::Sealed for $position {}

            impl At for $position {
                const POSITION: Position = Position::$position;
            }
        )+
    };
}
positions! {
    /// The workers that ask nodes for hashes and for other nodes.
    Maintenance = 0,
    /// Finds out what the database lacks of a hash.
    Triage = 1,
    /// Asks a node who has the torrent.
    GetPeers = 2,
    /// Fetches the metadata from a peer.
    RequestMetaInfo = 3,
    /// Saves the torrents.
    PersistTorrent = 4,
    /// Asks a node how many have the torrent.
    Scrape = 5,
    /// Saves these numbers.
    PersistSource = 6,
}

macro_rules! queues {
    ($($from:ident => $to:ident,)+) => {
        /// All queues between the stages: from where, and to where.
        pub const QUEUES: &[(Position, Position)] = &[$((Position::$from, Position::$to)),+];

        $(impl After<$from> for $to {})+
    };
}
queues! {
    Maintenance => Triage,
    Triage => GetPeers,
    Triage => Scrape,
    GetPeers => RequestMetaInfo,
    RequestMetaInfo => PersistTorrent,
    PersistTorrent => Scrape,
    Scrape => PersistSource,
}

macro_rules! ways_back {
    ($($from:ident => $to:ident,)+) => {
        /// All ways back: from where, and to where.
        pub const WAYS_BACK: &[(Position, Position)] = &[$((Position::$from, Position::$to)),+];

        $(impl GivesNodesBack for $from {})+
    };
}
ways_back! {
    GetPeers => Maintenance,
    Scrape => Maintenance,
}

/// Whether every position in `Position::ALL` has a distinct rank.
const fn distinct_ranks() -> bool {
    let mut i = 0;
    while i < Position::ALL.len() {
        let mut j = 0;
        while j < i {
            if Position::ALL[j].rank() == Position::ALL[i].rank() {
                return false;
            }
            j += 1;
        }
        i += 1;
    }
    true
}

/// Whether every edge in `queues` strictly increases [`Position::rank`].
const fn all_forward(queues: &[(Position, Position)]) -> bool {
    let mut i = 0;
    while i < queues.len() {
        let (from, to) = queues[i];
        if from.rank() >= to.rank() {
            return false;
        }
        i += 1;
    }
    true
}

/// Whether every edge in `ways_back` strictly decreases [`Position::rank`] and
/// returns to [`Position::Maintenance`].
const fn all_ways_back(ways_back: &[(Position, Position)]) -> bool {
    let mut i = 0;
    while i < ways_back.len() {
        let (from, to) = ways_back[i];
        if from.rank() <= to.rank() || to.rank() != Position::Maintenance.rank() {
            return false;
        }
        i += 1;
    }
    true
}

const _: () = {
    assert!(distinct_ranks(), "two positions have the same rank");
    assert!(all_forward(QUEUES), "a queue does not lead forward");
    assert!(all_ways_back(WAYS_BACK), "a way back leads forward");
};

/// Makes the queue in front of the stage `To`.
///
/// # Panics
///
/// If the limit is more than [`crate::DHT_CHANNEL_MAX_CAPACITY`].
#[must_use]
pub fn queue<To: At, T>(limit: NonZeroUsize) -> (QueueInput<To, T>, QueueReceiver<To, T>) {
    assert_dht_channel_capacity(limit);
    let (sender, receiver) = mpsc::channel(limit.get());
    let input = QueueInput {
        sender,
        ways: PhantomData,
    };
    let receiver = QueueReceiver {
        weak_sender: input.sender.downgrade(),
        receiver,
        at: PhantomData,
    };
    (input, receiver)
}

/// The sending end of the queue in front of `To`, for a stage that stands at `From`. The
/// receiver has seen everything once the last clone of it is gone and the queue is empty.
///
/// As long as nobody has said who sends, `From` is `()`. Whoever puts the crawler together
/// has inputs like this, and so do tests.
pub struct QueueInput<To, T, From = ()> {
    sender: mpsc::Sender<T>,
    ways: PhantomData<fn() -> (To, From)>,
}

impl<To, T, From> Clone for QueueInput<To, T, From> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            ways: PhantomData,
        }
    }
}

impl<To: At, T> QueueInput<To, T> {
    /// The input as a stage at `From` may use it.
    ///
    /// Triage can send to get-peers:
    ///
    /// ```
    /// use bitmagnet_dht::queue::{queue, GetPeers, Triage};
    /// let (input, _receiver) = queue::<GetPeers, u8>(std::num::NonZeroUsize::MIN);
    /// let _ = input.sent_by::<Triage>();
    /// ```
    ///
    /// Get-peers can't send back to triage:
    ///
    /// ```compile_fail,E0277
    /// use bitmagnet_dht::queue::{queue, GetPeers, Triage};
    /// let (input, _receiver) = queue::<Triage, u8>(std::num::NonZeroUsize::MIN);
    /// let _ = input.sent_by::<GetPeers>();
    /// ```
    ///
    /// Nor can a stage send to itself:
    ///
    /// ```compile_fail,E0277
    /// use bitmagnet_dht::queue::{queue, Triage};
    /// let (input, _receiver) = queue::<Triage, u8>(std::num::NonZeroUsize::MIN);
    /// let _ = input.sent_by::<Triage>();
    /// ```
    ///
    /// Nobody else can add a way:
    ///
    /// ```compile_fail,E0117
    /// use bitmagnet_dht::queue::{After, GetPeers, Triage};
    /// impl After<GetPeers> for Triage {}
    /// ```
    #[must_use]
    pub fn sent_by<From: At>(self) -> QueueInput<To, T, From>
    where
        To: After<From>,
    {
        QueueInput {
            sender: self.sender,
            ways: PhantomData,
        }
    }
}

impl<To, T, From> QueueInput<To, T, From> {
    /// Waits for room, and queues the request. If this is dropped before it ends, nothing is
    /// queued.
    ///
    /// # Errors
    ///
    /// If the receiver is closed or gone. The error has the request.
    pub async fn send(&self, request: T) -> Result<(), QueueClosed<T>> {
        let sent = self.sender.send(request).await;
        sent.map_err(|error| QueueClosed(error.0))
    }
}

/// A request that was not queued, as the receiver is closed or gone.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("the stage behind this queue has ended")]
pub struct QueueClosed<T>(T);

impl<T> QueueClosed<T> {
    #[must_use]
    pub fn into_request(self) -> T {
        self.0
    }
}

/// The receiving end of the queue in front of `To`.
pub struct QueueReceiver<To, T> {
    receiver: mpsc::Receiver<T>,
    weak_sender: mpsc::WeakSender<T>,
    at: PhantomData<fn() -> To>,
}

impl<To, T> QueueReceiver<To, T> {
    /// The requests in the order in which they were queued, and then `None` once nobody can
    /// send any more.
    pub async fn recv(&mut self) -> Option<T> {
        self.receiver.recv().await
    }

    /// The next request, if there is one now.
    ///
    /// # Errors
    ///
    /// If there is none now, or if there will be none any more.
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        self.receiver.try_recv()
    }

    /// Lets nobody send any more. What is in the queue stays there.
    pub fn close(&mut self) {
        self.receiver.close();
    }
}

impl<To, T: Send + 'static> QueueReceiver<To, T> {
    /// For whoever wants to know how much waits in the queue. It keeps nothing open.
    #[must_use]
    pub fn length(&self) -> QueueLength {
        QueueLength::from_mpsc(self.weak_sender.clone(), self.receiver.max_capacity())
    }
}

/// How much waits in a queue.
#[derive(Clone)]
pub struct QueueLength {
    limit: usize,
    waiting: Arc<dyn Fn() -> Option<usize> + Send + Sync>,
}

impl QueueLength {
    /// Tracks how many items wait in a Tokio bounded `mpsc` channel without keeping it open.
    #[must_use]
    pub(crate) fn from_mpsc<T: Send + 'static>(sender: mpsc::WeakSender<T>, limit: usize) -> Self {
        Self {
            limit,
            waiting: Arc::new(move || {
                let sender = sender.upgrade()?;
                Some(sender.max_capacity() - sender.capacity())
            }),
        }
    }

    /// How many requests have a place in the queue. If they are as many as [`Self::limit`],
    /// whoever sends one more waits. `None` once nobody can send any more.
    #[must_use]
    pub fn waiting(&self) -> Option<usize> {
        (self.waiting)()
    }

    #[must_use]
    pub const fn limit(&self) -> usize {
        self.limit
    }
}

impl fmt::Debug for QueueLength {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueueLength")
            .field("waiting", &self.waiting())
            .field("limit", &self.limit)
            .finish()
    }
}

/// The way of a node from a stage at `From` back to the maintenance.
///
/// The last stage has none:
///
/// ```compile_fail,E0277
/// use bitmagnet_dht::queue::{PersistSource, WayBack};
/// fn no_way(sender: bitmagnet_dht::DhtDiscoverySender) -> WayBack<PersistSource> {
///     WayBack::new(sender)
/// }
/// ```
pub struct WayBack<From> {
    #[cfg(test)]
    sender: DhtDiscoverySender,
    handover: NodeHandover,
    from: PhantomData<fn() -> From>,
}

/// Maps the result of delivering a node into a reserved maintenance slot (or
/// failing to reserve because maintenance is closed) to [`WentBack`].
#[cfg(any(test, kani))]
fn classify_way_back_delivery(delivery: Result<DhtDiscoveryOffer, ()>) -> WentBack {
    match delivery {
        Ok(DhtDiscoveryOffer::Queued) => WentBack::Queued,
        Ok(DhtDiscoveryOffer::ReceiverClosed) | Err(()) => WentBack::Closed,
        Ok(DhtDiscoveryOffer::FullDropped) => unreachable!("there was room for the node"),
    }
}

impl<From: GivesNodesBack> WayBack<From> {
    #[must_use]
    pub fn new(sender: DhtDiscoverySender) -> Self {
        let handover = NodeHandover::new(sender.clone());
        Self {
            #[cfg(test)]
            sender,
            handover,
            from: PhantomData,
        }
    }

    /// Construct a way back backed by a shared bounded [`NodeHandover`].
    #[must_use]
    pub fn with_handover(handover: NodeHandover) -> Self {
        Self {
            #[cfg(test)]
            sender: handover.sender().clone(),
            handover,
            from: PhantomData,
        }
    }

    /// Hands a batch of discovered nodes to the bounded non-blocking handover
    /// without blocking the caller's stage place.
    pub fn offer_nodes(
        &self,
        nodes: Vec<RoutingNode>,
        observer: Option<Arc<dyn NodeHandoverObserver>>,
        deadline: Option<Instant>,
        before_reserve: Option<BeforeHandoverReserve>,
    ) {
        self.handover
            .offer_observed(nodes, observer, deadline, before_reserve);
    }

    /// Waits for room until this moment, and no longer. If it has passed already, the node
    /// does not go back, even if there is room.
    #[cfg(test)]
    pub(crate) async fn offer(&self, node: RoutingNode, until: Instant) -> WentBack {
        #[expect(clippy::disallowed_methods, reason = "a time limit")]
        let time_is_up = sleep_until(until);
        let room = tokio::select! {
            biased;
            () = time_is_up => return WentBack::TooLate,
            room = self.sender.reserve() => room,
        };
        classify_way_back_delivery(room.map(|room| room.deliver(node)).map_err(|_| ()))
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn any_position() -> Position {
        let idx: usize = kani::any();
        kani::assume(idx < Position::ALL.len());
        Position::ALL[idx]
    }

    /// For any arbitrary edge table that passes `all_forward`, every nonempty
    /// walk strictly increases rank and therefore can never return to its start.
    #[kani::proof]
    #[kani::unwind(9)]
    fn forward_graph_check_rules_out_every_cycle() {
        let edges = [
            (any_position(), any_position()),
            (any_position(), any_position()),
            (any_position(), any_position()),
            (any_position(), any_position()),
        ];
        let valid = all_forward(&edges);

        let steps: usize = kani::any();
        kani::assume(steps >= 1 && steps <= 7);

        let start = any_position();
        let mut at = start;
        let mut walk_exists = true;
        for _ in 0..steps {
            let pick: usize = kani::any();
            kani::assume(pick < edges.len());
            let (from, to) = edges[pick];
            if from != at {
                walk_exists = false;
                break;
            }
            at = to;
        }

        if valid && walk_exists {
            assert!(
                at.rank() > start.rank(),
                "a valid forward walk must strictly raise rank"
            );
            assert!(at != start, "a valid forward walk cannot form a cycle");
        }

        kani::cover!(valid && walk_exists && steps == 1);
        kani::cover!(valid && walk_exists && steps >= 3);
        kani::cover!(!valid && walk_exists && at == start);
    }

    /// The compiled `QUEUES` and `WAYS_BACK` tables pass `distinct_ranks`,
    /// `all_forward`, and `all_ways_back`; every closed walk over declared edges
    /// must take at least one `WAYS_BACK` edge; and every position reaches
    /// `PersistSource` along `QUEUES` in bounded steps.
    #[kani::proof]
    #[kani::unwind(9)]
    fn declared_queues_are_acyclic_and_every_cycle_uses_a_way_back() {
        assert!(
            distinct_ranks(),
            "all declared positions have distinct ranks"
        );
        assert!(
            all_forward(QUEUES),
            "all declared forward queues raise rank"
        );
        assert!(
            all_ways_back(WAYS_BACK),
            "all declared ways back lower rank to maintenance"
        );

        // 1. Every declared position reaches PersistSource along forward QUEUES.
        let origin = any_position();
        let mut cur = origin;
        let mut hops = 0usize;
        while cur != Position::PersistSource {
            let mut next = None;
            let mut i = 0;
            while i < QUEUES.len() {
                if QUEUES[i].0 == cur {
                    next = Some(QUEUES[i].1);
                    break;
                }
                i += 1;
            }
            let to = next.expect("every non-final position must have an outgoing forward queue");
            assert!(to.rank() > cur.rank(), "forward step must raise rank");
            cur = to;
            hops += 1;
            assert!(
                hops < Position::ALL.len(),
                "forward path must reach PersistSource in fewer steps than positions"
            );
        }

        // 2. Any nonempty closed walk in QUEUES ∪ WAYS_BACK must include a WAYS_BACK edge.
        let steps: usize = kani::any();
        kani::assume(steps >= 1 && steps <= 7);
        let start = any_position();
        let mut at = start;
        let mut valid_walk = true;
        let mut used_way_back = false;
        let total_edges = QUEUES.len() + WAYS_BACK.len();
        for _ in 0..steps {
            let pick: usize = kani::any();
            kani::assume(pick < total_edges);
            let (from, to, is_back) = if pick < QUEUES.len() {
                (QUEUES[pick].0, QUEUES[pick].1, false)
            } else {
                let b = pick - QUEUES.len();
                (WAYS_BACK[b].0, WAYS_BACK[b].1, true)
            };
            if from != at {
                valid_walk = false;
                break;
            }
            at = to;
            used_way_back |= is_back;
        }
        if valid_walk && at == start {
            assert!(
                used_way_back,
                "every cycle in declared crawler edges must pass through a timed way back"
            );
        }

        kani::cover!(valid_walk && at == start && used_way_back);
        kani::cover!(valid_walk && !used_way_back && at == Position::PersistSource);
        kani::cover!(origin == Position::Maintenance && hops >= 4);
    }

    /// Every reachable outcome of delivering to a reserved way-back slot maps to
    /// the exact `WentBack` verdict (`Queued` or `Closed`).
    #[kani::proof]
    fn way_back_delivery_maps_every_reachable_outcome() {
        let kind: u8 = kani::any();
        kani::assume(kind < 3);
        let delivery = match kind {
            0 => Ok(DhtDiscoveryOffer::Queued),
            1 => Ok(DhtDiscoveryOffer::ReceiverClosed),
            _ => Err(()),
        };
        let verdict = classify_way_back_delivery(delivery);
        match kind {
            0 => assert_eq!(verdict, WentBack::Queued, "queued delivery returns Queued"),
            _ => assert_eq!(verdict, WentBack::Closed, "closed channel returns Closed"),
        }
        kani::cover!(verdict == WentBack::Queued);
        kani::cover!(verdict == WentBack::Closed);
    }
}

#[cfg(test)]
mod tests {
    use std::future::{poll_fn, Future};
    use std::pin::Pin;
    use std::task::Poll;
    use std::time::Duration;

    use super::*;
    use crate::{dht_discovery_channel, NodeId};

    type Ends = (QueueInput<GetPeers, u16>, QueueReceiver<GetPeers, u16>);

    fn room_for(limit: usize) -> Ends {
        queue(NonZeroUsize::new(limit).unwrap())
    }

    async fn assert_pending<F: Future>(mut future: Pin<&mut F>) {
        poll_fn(|context| match future.as_mut().poll(context) {
            Poll::Pending => Poll::Ready(()),
            Poll::Ready(_) => panic!("it does not wait"),
        })
        .await;
    }

    #[test]
    fn its_ends_can_go_to_other_threads() {
        fn assert_send<T: Send>(_: T) {}
        fn assert_sync<T: Sync>(_: &T) {}
        let (input, mut receiver) = room_for(1);
        assert_send(input.send(1));
        assert_send(receiver.recv());
        assert_sync(&input);
        assert_sync(&receiver.length());
        assert_send((input, receiver));
    }

    #[test]
    #[should_panic(expected = "exceeds Tokio's maximum")]
    fn a_limit_that_is_too_large_panics() {
        let _ = room_for(crate::DHT_CHANNEL_MAX_CAPACITY + 1);
    }

    #[tokio::test]
    async fn a_sender_waits_for_room_and_the_order_stays() {
        let (input, mut receiver) = room_for(2);
        input.send(1).await.unwrap();
        input.send(2).await.unwrap();
        let mut waits = Box::pin(input.send(3));
        assert_pending(waits.as_mut()).await;
        assert_eq!(receiver.recv().await, Some(1));
        waits.await.unwrap();
        assert_eq!(receiver.recv().await, Some(2));
        assert_eq!(receiver.recv().await, Some(3));
        assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));
    }

    #[tokio::test]
    async fn a_dropped_send_queues_nothing() {
        let (input, mut receiver) = room_for(1);
        input.send(1).await.unwrap();
        let mut dropped = Box::pin(input.send(2));
        assert_pending(dropped.as_mut()).await;
        drop(dropped);
        assert_eq!(receiver.recv().await, Some(1));
        assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));
        input.send(3).await.unwrap();
        assert_eq!(receiver.recv().await, Some(3));
    }

    #[tokio::test]
    async fn it_ends_with_its_last_sender() {
        let (input, mut receiver) = room_for(1);
        let stage = input.clone().sent_by::<Triage>();
        input.send(1).await.unwrap();
        drop(input);
        assert_eq!(receiver.recv().await, Some(1));
        let mut end = Box::pin(receiver.recv());
        assert_pending(end.as_mut()).await;
        drop(stage);
        assert_eq!(end.await, None);
        assert_eq!(receiver.try_recv(), Err(TryRecvError::Disconnected));
    }

    #[tokio::test]
    async fn a_closed_queue_gives_a_request_back_and_keeps_the_others() {
        let (input, mut receiver) = room_for(1);
        input.send(1).await.unwrap();
        let mut waits = Box::pin(input.send(2));
        assert_pending(waits.as_mut()).await;
        receiver.close();
        assert_eq!(waits.await.unwrap_err().into_request(), 2);
        assert_eq!(input.send(3).await.unwrap_err().into_request(), 3);
        assert_eq!(receiver.recv().await, Some(1));
        assert_eq!(receiver.recv().await, None);
    }

    #[tokio::test]
    async fn a_dropped_receiver_gives_a_request_back() {
        let (input, receiver) = room_for(1);
        input.send(1).await.unwrap();
        let mut waits = Box::pin(input.send(2));
        assert_pending(waits.as_mut()).await;
        drop(receiver);
        assert_eq!(waits.await.unwrap_err().into_request(), 2);
    }

    #[tokio::test]
    async fn its_length_is_what_waits_in_it() {
        let (input, mut receiver) = room_for(2);
        let length = receiver.length();
        assert_eq!((length.waiting(), length.limit()), (Some(0), 2));
        input.send(1).await.unwrap();
        assert_eq!(length.waiting(), Some(1));
        input.send(2).await.unwrap();
        let mut waits = Box::pin(input.send(3));
        assert_pending(waits.as_mut()).await;
        assert_eq!(length.waiting(), Some(2), "one that waits is not in it");
        drop(waits);
        receiver.recv().await.unwrap();
        assert_eq!(length.waiting(), Some(1));
        drop(input);
        assert_eq!(length.waiting(), None);
        assert_eq!(receiver.recv().await, Some(2));
        assert_eq!(receiver.recv().await, None, "it kept the queue open");
    }

    #[test]
    fn each_position_has_a_way_to_the_last_one() {
        for &from in Position::ALL {
            let mut at = from;
            while let Some((_, to)) = QUEUES.iter().find(|(from, _)| *from == at) {
                at = *to;
            }
            assert_eq!(at, Position::PersistSource, "from {from:?}");
        }
    }

    fn node() -> RoutingNode {
        RoutingNode {
            id: NodeId::from_slice(&[7; 20]).unwrap(),
            addr: "192.0.2.1:6881".parse().unwrap(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_way_back_waits_until_its_end_and_no_longer() {
        let (sender, mut maintenance) = dht_discovery_channel(NonZeroUsize::MIN);
        let way_back = WayBack::<Scrape>::new(sender);
        let start = Instant::now();
        let until = start + Duration::from_secs(1);
        assert_eq!(way_back.offer(node(), until).await, WentBack::Queued);
        assert_eq!(way_back.offer(node(), until).await, WentBack::TooLate);
        assert_eq!(start.elapsed(), until - start, "it waits for too long");
        maintenance.recv().await.unwrap();
        assert_eq!(
            way_back.offer(node(), until).await,
            WentBack::TooLate,
            "there is room, but the time is over"
        );
        let later = until + Duration::from_secs(1);
        maintenance.close();
        assert_eq!(way_back.offer(node(), later).await, WentBack::Closed);
    }
}
