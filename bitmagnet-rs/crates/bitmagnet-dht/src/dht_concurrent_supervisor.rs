use std::fmt::Display;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::Arc;

use bitmagnet_common::seldom::Seldom;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;

use crate::failed_receive::wait_after;
use crate::{
    send_dht_reply, DatagramReceiver, DatagramSender, DhtDispatchOutcome, DhtDispatcher,
    DhtInboundRateLimitDenial, DhtInboundRateLimiter, DhtInboundStats, DhtReply, DhtResponderTable,
    DhtSendError, KTable, ReceiveDispatchError, ReceiveDispatchOutcome, ReceiveDispatcher,
    TransactionIdIssuer, TransactionRegistry,
};

/// A synchronous receive-order admission boundary for inbound DHT queries.
///
/// Implementations run on the supervisor task before responder dispatch. They
/// must therefore return promptly and must not retain the source address. A
/// typed denial selects the matching monotonic counter and Go-compatible 201
/// rejection; it never reaches the responder.
pub trait DhtInboundAdmissionPolicy: Send + Sync + 'static {
    fn admit(&self, source: SocketAddr) -> Result<(), DhtInboundRateLimitDenial>;
}

impl DhtInboundAdmissionPolicy for DhtInboundRateLimiter {
    fn admit(&self, source: SocketAddr) -> Result<(), DhtInboundRateLimitDenial> {
        DhtInboundRateLimiter::admit(self, source)
    }
}

/// How the bounded concurrent DHT supervisor ended.
///
/// There is no end for a reply that could not be sent. Anybody can bring that about: who asks has a
/// say in where the reply goes and how long it gets.
#[derive(Debug)]
pub enum DhtConcurrentSupervisorExit<R> {
    /// Shutdown won before another receive or joined handler was processed.
    Shutdown,
    /// So many receives in a row have failed that the socket must be gone. This is the last error.
    Failed(ReceiveDispatchError<R>),
}

/// The one way in which the supervisor sends a reply.
struct Replies {
    stats: DhtInboundStats,
    unsent: Seldom,
    failed_here: Seldom,
}

impl Replies {
    fn new(stats: DhtInboundStats) -> Self {
        Self {
            stats,
            unsent: Seldom::new(),
            failed_here: Seldom::new(),
        }
    }

    /// Answers an admitted query. It returns nothing, so nobody can stop because of a failure. That
    /// is counted, and the log has it at most once a minute.
    async fn answer<S>(&self, sender: &mut S, prepared: &DhtDispatchOutcome)
    where
        S: DatagramSender,
        S::Error: Display,
    {
        if let DhtDispatchOutcome::LocalFailure { cause, .. } = prepared {
            if let Some(failures) = self.failed_here.count() {
                tracing::error!(%cause, failures, "could not answer a query because of an error here");
            }
        }
        if let Err(error) = send_dht_reply(sender, prepared.reply()).await {
            match &error {
                DhtSendError::Encode(_) => self.stats.record_reply_encode_failed(),
                DhtSendError::Transport(_) => self.stats.record_reply_transport_failed(),
            }
            self.warn(&error);
        }
    }

    /// The same for a query that was not admitted.
    async fn refuse<S>(&self, sender: &mut S, refusal: &DhtReply)
    where
        S: DatagramSender,
        S::Error: Display,
    {
        match send_dht_reply(sender, refusal).await {
            Ok(()) => self.stats.record_rejection_sent(),
            Err(error) => {
                match &error {
                    DhtSendError::Encode(_) => self.stats.record_rejection_encode_failed(),
                    DhtSendError::Transport(_) => self.stats.record_rejection_transport_failed(),
                }
                self.warn(&error);
            }
        }
    }

    fn warn<E: Display>(&self, error: &DhtSendError<E>) {
        if let Some(failures) = self.unsent.count() {
            tracing::warn!(%error, failures, "could not send a reply; the others go on");
        }
    }
}

/// What the loop does after a failed receive.
#[derive(Default)]
struct FailedReceives {
    in_a_row: u32,
    /// A moment and not a length: the loop asks again whenever something else has happened.
    next_try: Option<Instant>,
    warnings: Seldom,
}

impl FailedReceives {
    /// The next datagram, once it is time to ask for one. Dropping this loses nothing.
    async fn outlast<R, I>(
        &self,
        receiver: &mut ReceiveDispatcher<R, I>,
    ) -> Result<ReceiveDispatchOutcome, ReceiveDispatchError<R::Error>>
    where
        R: DatagramReceiver,
        I: TransactionIdIssuer,
    {
        if let Some(next_try) = self.next_try {
            #[expect(clippy::disallowed_methods, reason = "the shared wait after a failure")]
            tokio::time::sleep_until(next_try).await;
        }
        receiver.receive_one().await
    }

    fn forget(&mut self) {
        self.in_a_row = 0;
        self.next_try = None;
    }

    /// Gives the error back if the socket is gone.
    fn count<E: Display>(&mut self, error: E) -> Result<(), E> {
        self.in_a_row = self.in_a_row.saturating_add(1);
        let Some(wait) = wait_after(self.in_a_row) else {
            return Err(error);
        };
        self.next_try = Some(Instant::now() + wait);
        if let Some(failures) = self.warnings.count() {
            tracing::warn!(%error, failures, "could not receive a datagram; trying again");
        }
        Ok(())
    }
}

struct RejectionWork {
    refusal: DhtReply,
    _outstanding: OwnedSemaphorePermit,
}

enum QueueRejectionOutcome {
    Queued,
    Full,
    WorkerClosed,
}

/// A continuous receive supervisor with bounded concurrent query handlers.
///
/// Responses and errors are delivered inline by [`ReceiveDispatcher`] and do
/// not consume query capacity. Each query passes a capacity-first gate, then a
/// synchronous receive-order policy. Exact 201 rejections go through one owned
/// bounded FIFO worker. Capacity denial deliberately preserves the peer's next
/// rate-policy admission.
pub struct DhtConcurrentSupervisor<R, S, I, T = KTable>
where
    S: DatagramSender,
{
    receiver: ReceiveDispatcher<R, I>,
    sender: S,
    dispatcher: Arc<DhtDispatcher<T>>,
    handler_permits: Arc<Semaphore>,
    policy: Arc<dyn DhtInboundAdmissionPolicy>,
    max_outstanding_rejections: NonZeroUsize,
    inbound_stats: DhtInboundStats,
    replies: Arc<Replies>,
    handlers: JoinSet<()>,
}

impl<R, S, I, T> DhtConcurrentSupervisor<R, S, I, T>
where
    S: DatagramSender,
{
    /// Construct a bounded supervisor around one dispatcher.
    ///
    /// `max_outstanding_rejections` counts both the rejection currently being
    /// sent and every queued rejection. Once that total is reached, the newest
    /// rejection is dropped without cloning or polling another sender. Handler
    /// capacity is checked before `policy`, so local saturation consumes no
    /// per-peer or global policy token.
    #[must_use]
    pub fn new<P>(
        receiver: R,
        registry: TransactionRegistry<I>,
        sender: S,
        dispatcher: DhtDispatcher<T>,
        policy: P,
        max_inflight_queries: NonZeroUsize,
        max_outstanding_rejections: NonZeroUsize,
    ) -> Self
    where
        P: DhtInboundAdmissionPolicy,
    {
        let inbound_stats = DhtInboundStats::new();
        Self {
            receiver: ReceiveDispatcher::new(receiver, registry),
            sender,
            dispatcher: Arc::new(dispatcher),
            handler_permits: Arc::new(Semaphore::new(max_inflight_queries.get())),
            policy: Arc::new(policy),
            max_outstanding_rejections,
            replies: Arc::new(Replies::new(inbound_stats.clone())),
            inbound_stats,
            handlers: JoinSet::new(),
        }
    }

    /// Clone the shared monotonic inbound admission and rejection counters.
    #[must_use]
    pub fn inbound_stats(&self) -> DhtInboundStats {
        self.inbound_stats.clone()
    }

    async fn abort_and_drain_all(&mut self, rejection_workers: &mut JoinSet<()>) {
        self.handlers.abort_all();
        rejection_workers.abort_all();
        while self.handlers.join_next().await.is_some() {}
        while rejection_workers.join_next().await.is_some() {}
    }
}

/// The rejection worker runs for as long as the supervisor. So its end is always an error here.
fn pass_on_the_end_of_the_rejection_worker(joined: Result<(), JoinError>) -> ! {
    match joined {
        Err(error) if error.is_panic() => resume_unwind(error.into_panic()),
        Err(_) => panic!("DHT rejection worker was cancelled outside supervisor cleanup"),
        Ok(()) => panic!("DHT rejection worker exited while its queue sender remained live"),
    }
}

impl<R, S, I, T> DhtConcurrentSupervisor<R, S, I, T>
where
    R: DatagramReceiver,
    R::Error: Display,
    S: DatagramSender + Clone + Send + 'static,
    S::Error: Display + Send + 'static,
    I: TransactionIdIssuer,
    T: DhtResponderTable + 'static,
{
    /// Continuously receive datagrams while bounding admitted queries.
    ///
    /// Shutdown is biased ahead of an admitted-handler join, which is biased
    /// ahead of the rejection-worker join and the next receive. Response and
    /// error envelopes therefore reach the shared registry even while every
    /// send is backpressured. A reply that cannot be sent is counted, and costs
    /// nobody else anything. After a failed receive the loop tries again, and
    /// everything else goes on in the meantime. Only a socket that is gone ends
    /// it: several receives in a row have failed then. That aborts and fully
    /// drains both owned lanes before the last error is returned. A child panic
    /// is resumed with its original payload after the same cleanup; an externally
    /// cancelled child is an invariant violation.
    pub async fn run<F>(&mut self, shutdown: F) -> DhtConcurrentSupervisorExit<R::Error>
    where
        F: Future<Output = ()>,
    {
        tokio::pin!(shutdown);

        let mut rejection_workers = JoinSet::new();
        let capacity = self.max_outstanding_rejections.get();
        let (tx, rx) = mpsc::channel(capacity);
        let rejection_lane = (tx, Arc::new(Semaphore::new(capacity)));
        let sender = match catch_unwind(AssertUnwindSafe(|| self.sender.clone())) {
            Ok(sender) => sender,
            Err(payload) => {
                self.abort_and_drain_all(&mut rejection_workers).await;
                resume_unwind(payload);
            }
        };
        rejection_workers.spawn(rejection_worker(sender, rx, Arc::clone(&self.replies)));
        let mut failed_receives = FailedReceives::default();

        loop {
            enum Next<R, H, W> {
                Shutdown,
                HandlerJoined(H),
                RejectionJoined(W),
                Received(R),
            }

            let next = tokio::select! {
                biased;
                () = &mut shutdown => Next::Shutdown,
                joined = self.handlers.join_next(), if !self.handlers.is_empty() => {
                    Next::HandlerJoined(joined.expect("guarded handler join remains present"))
                }
                joined = rejection_workers.join_next(), if !rejection_workers.is_empty() => {
                    Next::RejectionJoined(joined.expect("guarded rejection worker remains present"))
                }
                received = failed_receives.outlast(&mut self.receiver) => Next::Received(received),
            };

            if matches!(next, Next::Received(Ok(_))) {
                failed_receives.forget();
            }
            match next {
                Next::Shutdown => {
                    self.abort_and_drain_all(&mut rejection_workers).await;
                    return DhtConcurrentSupervisorExit::Shutdown;
                }
                Next::HandlerJoined(Ok(())) => {}
                Next::HandlerJoined(Err(error)) if error.is_panic() => {
                    let payload = error.into_panic();
                    self.abort_and_drain_all(&mut rejection_workers).await;
                    resume_unwind(payload);
                }
                Next::HandlerJoined(Err(error)) => {
                    debug_assert!(error.is_cancelled());
                    self.abort_and_drain_all(&mut rejection_workers).await;
                    panic!("DHT concurrent handler was cancelled outside supervisor cleanup");
                }
                Next::RejectionJoined(joined) => {
                    self.abort_and_drain_all(&mut rejection_workers).await;
                    pass_on_the_end_of_the_rejection_worker(joined);
                }
                Next::Received(Err(error)) => {
                    self.inbound_stats.record_receive_failed();
                    if let Err(error) = failed_receives.count(error) {
                        self.abort_and_drain_all(&mut rejection_workers).await;
                        return DhtConcurrentSupervisorExit::Failed(error);
                    }
                }
                Next::Received(Ok(ReceiveDispatchOutcome::Query { source, message })) => {
                    let permit = match Arc::clone(&self.handler_permits).try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(_) => {
                            self.inbound_stats.record_denied_handler_capacity();
                            let outcome = queue_rejection(
                                &rejection_lane,
                                source,
                                message.transaction_id.clone(),
                                &self.inbound_stats,
                            );
                            if matches!(outcome, QueueRejectionOutcome::WorkerClosed) {
                                let joined = rejection_workers
                                    .join_next()
                                    .await
                                    .expect("closed rejection queue retains its worker result");
                                self.abort_and_drain_all(&mut rejection_workers).await;
                                pass_on_the_end_of_the_rejection_worker(joined);
                            }
                            continue;
                        }
                    };

                    let admission =
                        match catch_unwind(AssertUnwindSafe(|| self.policy.admit(source))) {
                            Ok(admission) => admission,
                            Err(payload) => {
                                drop(permit);
                                self.abort_and_drain_all(&mut rejection_workers).await;
                                resume_unwind(payload);
                            }
                        };
                    if let Err(denial) = admission {
                        drop(permit);
                        match denial {
                            DhtInboundRateLimitDenial::PerIp => {
                                self.inbound_stats.record_denied_per_ip();
                            }
                            DhtInboundRateLimitDenial::Global => {
                                self.inbound_stats.record_denied_global();
                            }
                        }
                        let outcome = queue_rejection(
                            &rejection_lane,
                            source,
                            message.transaction_id.clone(),
                            &self.inbound_stats,
                        );
                        if matches!(outcome, QueueRejectionOutcome::WorkerClosed) {
                            let joined = rejection_workers
                                .join_next()
                                .await
                                .expect("closed rejection queue retains its worker result");
                            self.abort_and_drain_all(&mut rejection_workers).await;
                            pass_on_the_end_of_the_rejection_worker(joined);
                        }
                        continue;
                    }
                    self.inbound_stats.record_admitted();

                    let dispatcher = Arc::clone(&self.dispatcher);
                    let mut sender = match catch_unwind(AssertUnwindSafe(|| self.sender.clone())) {
                        Ok(sender) => sender,
                        Err(payload) => {
                            drop(permit);
                            self.abort_and_drain_all(&mut rejection_workers).await;
                            resume_unwind(payload);
                        }
                    };
                    let replies = Arc::clone(&self.replies);
                    self.handlers.spawn(async move {
                        let _permit = permit;
                        let prepared = dispatcher.dispatch(source, &message);
                        replies.answer(&mut sender, &prepared).await;
                    });
                }
                Next::Received(Ok(_)) => {}
            }
        }
    }
}

fn queue_rejection(
    rejection_lane: &(mpsc::Sender<RejectionWork>, Arc<Semaphore>),
    source: SocketAddr,
    transaction_id: crate::ByteString,
    stats: &DhtInboundStats,
) -> QueueRejectionOutcome {
    let outstanding = match Arc::clone(&rejection_lane.1).try_acquire_owned() {
        Ok(outstanding) => outstanding,
        Err(_) => {
            stats.record_rejection_queue_full_dropped();
            return QueueRejectionOutcome::Full;
        }
    };
    match rejection_lane.0.try_send(RejectionWork {
        refusal: DhtReply::too_many_requests(source, transaction_id),
        _outstanding: outstanding,
    }) {
        Ok(()) => {
            stats.record_rejection_queued();
            QueueRejectionOutcome::Queued
        }
        Err(mpsc::error::TrySendError::Full(_)) => {
            stats.record_rejection_queue_full_dropped();
            QueueRejectionOutcome::Full
        }
        Err(mpsc::error::TrySendError::Closed(_)) => QueueRejectionOutcome::WorkerClosed,
    }
}

async fn rejection_worker<S>(
    mut sender: S,
    mut receiver: mpsc::Receiver<RejectionWork>,
    replies: Arc<Replies>,
) where
    S: DatagramSender,
    S::Error: Display,
{
    while let Some(work) = receiver.recv().await {
        replies.refuse(&mut sender, &work.refusal).await;
    }
}

#[cfg(test)]
#[path = "dht_loop_drive.rs"]
mod drive;

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::future::pending;
    use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
    use std::panic::panic_any;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::sync::{mpsc, oneshot};

    use crate::{
        dht_discovery_channel, ByteString, CompactAddr, CompactNode, DhtDiscoveryStats,
        DhtInboundStatsSnapshot, DhtResponder, DhtResponderLookup, DhtResponderSample, Id20,
        KTableCommand, KrpcMessage, MessageArgs, MessageReturn, ReceivedDatagram, RoutingNode,
        TransactionId, TransactionIdSourceError, TransactionWaitOutcome,
        MAX_INBOUND_DATAGRAM_BYTES,
    };

    use super::*;

    const QUERY_SOURCE: SocketAddr =
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6_881));
    const REMOTE: SocketAddr =
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 2), 6_882));

    #[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
    #[error("{0}")]
    struct TestReceiveError(&'static str);

    #[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
    #[error("{0}")]
    struct TestSendError(&'static str);

    struct Datagram {
        source: SocketAddr,
        wire: Vec<u8>,
    }

    struct ChannelReceiver {
        datagrams: mpsc::UnboundedReceiver<Result<Datagram, TestReceiveError>>,
    }

    impl DatagramReceiver for ChannelReceiver {
        type Error = TestReceiveError;

        fn receive<'a>(
            &'a mut self,
            buffer: &'a mut [u8],
        ) -> Pin<Box<dyn Future<Output = Result<ReceivedDatagram, Self::Error>> + Send + 'a>>
        {
            Box::pin(async move {
                let datagram = self
                    .datagrams
                    .recv()
                    .await
                    .ok_or(TestReceiveError("input closed"))??;
                buffer[..datagram.wire.len()].copy_from_slice(&datagram.wire);
                Ok(ReceivedDatagram {
                    length: datagram.wire.len(),
                    source: datagram.source,
                })
            })
        }
    }

    fn channel_receiver() -> (
        mpsc::UnboundedSender<Result<Datagram, TestReceiveError>>,
        ChannelReceiver,
    ) {
        let (datagram_tx, datagram_rx) = mpsc::unbounded_channel();
        (
            datagram_tx,
            ChannelReceiver {
                datagrams: datagram_rx,
            },
        )
    }

    enum SendAction {
        Wait {
            release: oneshot::Receiver<Result<(), TestSendError>>,
            dropped: Arc<AtomicBool>,
        },
        Pending {
            dropped: Arc<AtomicBool>,
        },
        Return(Result<(), TestSendError>),
        Panic(&'static str),
    }

    struct SendState {
        actions: Mutex<VecDeque<SendAction>>,
        started: mpsc::UnboundedSender<usize>,
        calls: AtomicUsize,
        records: Mutex<Vec<(SocketAddr, Vec<u8>)>>,
    }

    #[derive(Clone)]
    struct ScriptedSender(Arc<SendState>);

    impl ScriptedSender {
        fn new(
            actions: impl IntoIterator<Item = SendAction>,
        ) -> (Self, mpsc::UnboundedReceiver<usize>) {
            let (started_tx, started_rx) = mpsc::unbounded_channel();
            (
                Self(Arc::new(SendState {
                    actions: Mutex::new(actions.into_iter().collect()),
                    started: started_tx,
                    calls: AtomicUsize::new(0),
                    records: Mutex::new(Vec::new()),
                })),
                started_rx,
            )
        }

        fn records(&self) -> Vec<(SocketAddr, Vec<u8>)> {
            self.0.records.lock().unwrap().clone()
        }
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl DatagramSender for ScriptedSender {
        type Error = TestSendError;

        fn send<'a>(
            &'a mut self,
            destination: SocketAddr,
            datagram: &'a [u8],
        ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
            self.0
                .records
                .lock()
                .unwrap()
                .push((destination, datagram.to_vec()));
            let call = self.0.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let action = self
                .0
                .actions
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(SendAction::Return(Ok(())));
            let _ = self.0.started.send(call);
            Box::pin(async move {
                match action {
                    SendAction::Wait { release, dropped } => {
                        let _drop_flag = DropFlag(dropped);
                        release.await.expect("scripted release remains live")
                    }
                    SendAction::Pending { dropped } => {
                        let _drop_flag = DropFlag(dropped);
                        pending().await
                    }
                    SendAction::Return(result) => result,
                    SendAction::Panic(payload) => panic_any(payload),
                }
            })
        }
    }

    #[derive(Clone)]
    struct TestTable {
        batch_calls: Arc<AtomicUsize>,
    }

    impl TestTable {
        fn new() -> Self {
            Self {
                batch_calls: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    impl DhtResponderTable for TestTable {
        fn origin(&self) -> Id20 {
            local_id()
        }

        fn closest_nodes(&self, _id: Id20) -> Vec<RoutingNode> {
            Vec::new()
        }

        fn get_hash_or_closest_nodes(&self, _id: Id20) -> DhtResponderLookup {
            DhtResponderLookup::ClosestNodes(Vec::new())
        }

        fn batch_command(&self, _commands: &[KTableCommand]) {
            self.batch_calls.fetch_add(1, Ordering::SeqCst);
        }

        fn sample_hashes_and_nodes(&self) -> DhtResponderSample {
            DhtResponderSample {
                hashes: Vec::new(),
                nodes: Vec::new(),
                total_hashes: 0,
            }
        }
    }

    struct TestIssuer(u16);

    impl TransactionIdIssuer for TestIssuer {
        fn issue(&mut self) -> Result<TransactionId, TransactionIdSourceError> {
            let id = self.0.to_be_bytes();
            self.0 = self.0.wrapping_add(1);
            Ok(TransactionId::from(id))
        }
    }

    #[derive(Clone)]
    struct ScriptedPolicy {
        state: Arc<Mutex<ScriptedPolicyState>>,
    }

    struct ScriptedPolicyState {
        outcomes: VecDeque<Result<(), DhtInboundRateLimitDenial>>,
        calls: Vec<SocketAddr>,
    }

    impl ScriptedPolicy {
        fn new(outcomes: impl IntoIterator<Item = Result<(), DhtInboundRateLimitDenial>>) -> Self {
            Self {
                state: Arc::new(Mutex::new(ScriptedPolicyState {
                    outcomes: outcomes.into_iter().collect(),
                    calls: Vec::new(),
                })),
            }
        }

        fn calls(&self) -> Vec<SocketAddr> {
            self.state.lock().unwrap().calls.clone()
        }
    }

    impl DhtInboundAdmissionPolicy for ScriptedPolicy {
        fn admit(&self, source: SocketAddr) -> Result<(), DhtInboundRateLimitDenial> {
            let mut state = self.state.lock().unwrap();
            state.calls.push(source);
            state
                .outcomes
                .pop_front()
                .unwrap_or(Err(DhtInboundRateLimitDenial::PerIp))
        }
    }

    #[tokio::test]
    async fn inbound_policy_denials_are_typed_and_evaluated_in_receive_order() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let policy = ScriptedPolicy::new([
            Err(DhtInboundRateLimitDenial::PerIp),
            Err(DhtInboundRateLimitDenial::Global),
            Ok(()),
        ]);
        let policy_observer = policy.clone();
        let (sender, mut started) = ScriptedSender::new([
            SendAction::Return(Ok(())),
            SendAction::Return(Ok(())),
            SendAction::Return(Ok(())),
        ]);
        let sender_observer = sender.clone();
        let mut supervisor =
            supervisor_with_policy(receiver, registry, sender, TestTable::new(), policy, 3, 3);
        let stats = supervisor.inbound_stats();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, QUERY_SOURCE, ping_query(b"P1"));
        feed(&input, REMOTE, ping_query(b"G1"));
        feed(&input, QUERY_SOURCE, ping_query(b"A1"));
        for _ in 0..3 {
            started.recv().await.expect("three reply sends start");
        }
        wait_for_stats(&stats, |snapshot| {
            snapshot.rejection_sent == 2 && snapshot.admitted == 1
        })
        .await;

        assert_eq!(
            policy_observer.calls(),
            vec![QUERY_SOURCE, REMOTE, QUERY_SOURCE]
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.admitted, 1);
        assert_eq!(snapshot.denied_per_ip, 1);
        assert_eq!(snapshot.denied_global, 1);
        assert_eq!(snapshot.rejection_queued, 2);
        assert_eq!(snapshot.rejection_sent, 2);
        let records = sender_observer.records();
        assert_eq!(records.len(), 3);
        assert_rejection_for_tid(&records, b"P1");
        assert_rejection_for_tid(&records, b"G1");
        let admitted = record_for_tid(&records, b"A1");
        assert!(admitted.response.is_some());
        assert!(admitted.error.is_none());

        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
    }

    #[tokio::test]
    async fn capacity_denial_precedes_policy_and_preserves_its_next_admission() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let policy = ScriptedPolicy::new([Ok(()), Ok(())]);
        let policy_observer = policy.clone();
        let (release_tx, release_rx) = oneshot::channel();
        let blocked_dropped = Arc::new(AtomicBool::new(false));
        let (sender, mut started) = ScriptedSender::new([
            SendAction::Wait {
                release: release_rx,
                dropped: Arc::clone(&blocked_dropped),
            },
            SendAction::Return(Ok(())),
            SendAction::Return(Ok(())),
        ]);
        let sender_observer = sender.clone();
        let (discovery, mut discovered) =
            dht_discovery_channel(NonZeroUsize::new(3).expect("nonzero discovery capacity"));
        let responder =
            DhtResponder::with_token_secret(TestTable::new(), *b"0123456789abcdefghij", 10);
        let dispatcher = DhtDispatcher::from_responder(responder).with_discovery(discovery.clone());
        let mut supervisor = DhtConcurrentSupervisor::new(
            receiver,
            registry,
            sender,
            dispatcher,
            policy,
            NonZeroUsize::new(1).expect("nonzero handler capacity"),
            NonZeroUsize::new(2).expect("nonzero rejection capacity"),
        );
        let handler_permits = Arc::clone(&supervisor.handler_permits);
        let stats = supervisor.inbound_stats();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, QUERY_SOURCE, ping_query(b"H1"));
        assert_eq!(started.recv().await, Some(1));
        feed(&input, QUERY_SOURCE, ping_query(b"C1"));
        assert_eq!(started.recv().await, Some(2));
        wait_for_stats(&stats, |snapshot| snapshot.rejection_sent == 1).await;
        assert_eq!(policy_observer.calls(), vec![QUERY_SOURCE]);
        assert_eq!(
            discovery.stats(),
            DhtDiscoveryStats {
                offered: 1,
                queued: 1,
                full_dropped: 0,
                receiver_closed_dropped: 0,
            }
        );

        release_tx.send(Ok(())).unwrap();
        wait_for_permit(&handler_permits).await;
        feed(&input, QUERY_SOURCE, ping_query(b"A2"));
        assert_eq!(started.recv().await, Some(3));
        wait_for_stats(&stats, |snapshot| snapshot.admitted == 2).await;
        assert_eq!(policy_observer.calls(), vec![QUERY_SOURCE, QUERY_SOURCE]);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.denied_handler_capacity, 1);
        assert_eq!(snapshot.denied_per_ip, 0);
        assert_eq!(snapshot.denied_global, 0);
        let records = sender_observer.records();
        assert_rejection_for_tid(&records, b"C1");
        assert!(record_for_tid(&records, b"A2").response.is_some());
        assert_eq!(
            discovery.stats(),
            DhtDiscoveryStats {
                offered: 2,
                queued: 2,
                full_dropped: 0,
                receiver_closed_dropped: 0,
            }
        );
        let expected = RoutingNode {
            id: requester_id(),
            addr: QUERY_SOURCE,
        };
        assert_eq!(discovered.try_recv().unwrap(), expected);
        assert_eq!(discovered.try_recv().unwrap(), expected);
        assert_eq!(discovered.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
        assert!(blocked_dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn rate_denied_announce_sends_exact_go_201_without_mutation() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let source: SocketAddr = "203.0.113.9:6999".parse().unwrap();
        let policy = ScriptedPolicy::new([Err(DhtInboundRateLimitDenial::PerIp)]);
        let (sender, mut started) = ScriptedSender::new([SendAction::Return(Ok(()))]);
        let sender_observer = sender.clone();
        let table = TestTable::new();
        let batch_calls = Arc::clone(&table.batch_calls);
        let mut supervisor =
            supervisor_with_policy(receiver, registry, sender, table, policy, 1, 1);
        let stats = supervisor.inbound_stats();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, source, announce_query(b"L1"));
        assert_eq!(started.recv().await, Some(1));
        wait_for_stats(&stats, |snapshot| snapshot.rejection_sent == 1).await;
        assert_eq!(batch_calls.load(Ordering::SeqCst), 0);
        let records = sender_observer.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, source);
        assert_eq!(
            records[0].1,
            b"d1:eli201e17:too many requestse1:t2:L11:y1:re"
        );
        assert_eq!(
            stats.snapshot(),
            DhtInboundStatsSnapshot {
                denied_per_ip: 1,
                rejection_queued: 1,
                rejection_sent: 1,
                ..DhtInboundStatsSnapshot::default()
            }
        );

        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
    }

    #[tokio::test]
    async fn blocked_rejection_keeps_response_delivery_and_allowed_query_live() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let registered = registry
            .register(REMOTE, ByteString::new(b"ping"), ping_args())
            .unwrap();
        let transaction_id = *registered.transaction_id().as_bytes();
        let pending_query = registered.mark_sent();
        let (input, receiver) = channel_receiver();
        let policy = ScriptedPolicy::new([Err(DhtInboundRateLimitDenial::PerIp), Ok(())]);
        let rejection_dropped = Arc::new(AtomicBool::new(false));
        let (sender, mut started) = ScriptedSender::new([
            SendAction::Pending {
                dropped: Arc::clone(&rejection_dropped),
            },
            SendAction::Return(Ok(())),
        ]);
        let sender_observer = sender.clone();
        let mut supervisor =
            supervisor_with_policy(receiver, registry, sender, TestTable::new(), policy, 1, 1);
        let stats = supervisor.inbound_stats();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, QUERY_SOURCE, ping_query(b"D1"));
        assert_eq!(started.recv().await, Some(1));
        feed(&input, QUERY_SOURCE, ping_query(b"A1"));
        assert_eq!(started.recv().await, Some(2));
        feed(&input, REMOTE, response(&transaction_id));
        assert!(matches!(
            tokio::time::timeout(
                Duration::from_secs(1),
                pending_query.wait(Duration::from_secs(60))
            )
            .await
            .expect("registered response bypasses blocked rejection"),
            TransactionWaitOutcome::Response { source: REMOTE, .. }
        ));
        wait_for_stats(&stats, |snapshot| snapshot.admitted == 1).await;
        let records = sender_observer.records();
        assert_rejection_for_tid(&records, b"D1");
        assert!(record_for_tid(&records, b"A1").response.is_some());

        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
        assert!(rejection_dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn bound_one_rejection_lane_drops_newest_then_recovers_with_exact_counters() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let policy = ScriptedPolicy::new([Ok(())]);
        let policy_observer = policy.clone();
        let admitted_dropped = Arc::new(AtomicBool::new(false));
        let rejection_dropped = Arc::new(AtomicBool::new(false));
        let (rejection_release_tx, rejection_release_rx) = oneshot::channel();
        let (sender, mut started) = ScriptedSender::new([
            SendAction::Pending {
                dropped: Arc::clone(&admitted_dropped),
            },
            SendAction::Wait {
                release: rejection_release_rx,
                dropped: Arc::clone(&rejection_dropped),
            },
            SendAction::Return(Ok(())),
        ]);
        let mut supervisor =
            supervisor_with_policy(receiver, registry, sender, TestTable::new(), policy, 1, 1);
        let stats = supervisor.inbound_stats();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, QUERY_SOURCE, ping_query(b"H1"));
        assert_eq!(started.recv().await, Some(1));
        feed(&input, QUERY_SOURCE, ping_query(b"R1"));
        assert_eq!(started.recv().await, Some(2));
        feed(&input, QUERY_SOURCE, ping_query(b"R2"));
        wait_for_stats(&stats, |snapshot| {
            snapshot.rejection_queue_full_dropped == 1
        })
        .await;
        assert!(matches!(
            started.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        rejection_release_tx.send(Ok(())).unwrap();
        wait_for_stats(&stats, |snapshot| snapshot.rejection_sent == 1).await;
        feed(&input, QUERY_SOURCE, ping_query(b"R3"));
        assert_eq!(started.recv().await, Some(3));
        wait_for_stats(&stats, |snapshot| snapshot.rejection_sent == 2).await;
        assert_eq!(policy_observer.calls(), vec![QUERY_SOURCE]);
        assert_eq!(
            stats.snapshot(),
            DhtInboundStatsSnapshot {
                admitted: 1,
                denied_handler_capacity: 3,
                rejection_queued: 2,
                rejection_queue_full_dropped: 1,
                rejection_sent: 2,
                ..DhtInboundStatsSnapshot::default()
            }
        );

        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
        assert!(admitted_dropped.load(Ordering::SeqCst));
        assert!(rejection_dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_refusal_that_cannot_be_sent_is_counted_and_the_next_one_goes_out() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let policy = ScriptedPolicy::new([Ok(())]);
        let admitted_dropped = Arc::new(AtomicBool::new(false));
        let (sender, mut started) = ScriptedSender::new([
            SendAction::Pending {
                dropped: Arc::clone(&admitted_dropped),
            },
            SendAction::Return(Err(TestSendError("nobody gets there"))),
        ]);
        let table = TestTable::new();
        let batch_calls = Arc::clone(&table.batch_calls);
        let mut supervisor =
            supervisor_with_policy(receiver, registry, sender, table, policy, 2, 1);
        let stats = supervisor.inbound_stats();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, QUERY_SOURCE, announce_query(b"A1"));
        assert_eq!(started.recv().await, Some(1));
        feed(&input, QUERY_SOURCE, announce_query(b"D1"));
        assert_eq!(started.recv().await, Some(2));
        wait_for_stats(&stats, |snapshot| snapshot.rejection_transport_failed == 1).await;
        // There is room for one refusal. It is free again.
        feed(&input, QUERY_SOURCE, announce_query(b"D2"));
        assert_eq!(started.recv().await, Some(3));
        wait_for_stats(&stats, |snapshot| snapshot.rejection_sent == 1).await;

        assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
        assert!(!admitted_dropped.load(Ordering::SeqCst));
        assert_eq!(
            stats.snapshot(),
            DhtInboundStatsSnapshot {
                admitted: 1,
                denied_per_ip: 2,
                rejection_queued: 2,
                rejection_sent: 1,
                rejection_transport_failed: 1,
                ..DhtInboundStatsSnapshot::default()
            }
        );
        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
    }

    /// The responder makes no such reply, so no query brings this about.
    #[tokio::test]
    async fn a_reply_that_cannot_be_encoded_is_counted_apart() {
        let mut reply = DhtReply::too_many_requests(QUERY_SOURCE, ByteString::new(b"E1"));
        reply.message.response = Some(MessageReturn {
            id: Id20::ZERO,
            nodes: Some(vec![CompactNode {
                id: Id20::ZERO,
                addr: CompactAddr {
                    ip: "2001:db8::1".parse().unwrap(),
                    port: 6881,
                },
            }]),
            nodes6: None,
            token: None,
            values: None,
            interval: None,
            num: None,
            samples: None,
            seeders_bloom: None,
            peers_bloom: None,
        });
        let stats = DhtInboundStats::new();
        let replies = Replies::new(stats.clone());
        let (mut sender, _started) = ScriptedSender::new([]);
        replies.refuse(&mut sender, &reply).await;
        replies
            .answer(&mut sender, &DhtDispatchOutcome::Reply(reply))
            .await;
        assert!(sender.records().is_empty());
        assert_eq!(
            stats.snapshot(),
            DhtInboundStatsSnapshot {
                rejection_encode_failed: 1,
                reply_encode_failed: 1,
                ..DhtInboundStatsSnapshot::default()
            }
        );
    }

    #[tokio::test]
    async fn rejection_sender_panic_preserves_payload_and_drains_admitted_sibling() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let policy = ScriptedPolicy::new([Ok(()), Err(DhtInboundRateLimitDenial::Global)]);
        let admitted_dropped = Arc::new(AtomicBool::new(false));
        let (sender, mut started) = ScriptedSender::new([
            SendAction::Pending {
                dropped: Arc::clone(&admitted_dropped),
            },
            SendAction::Panic("exact rejection panic"),
        ]);
        let mut supervisor =
            supervisor_with_policy(receiver, registry, sender, TestTable::new(), policy, 2, 1);
        let stats = supervisor.inbound_stats();
        let task = tokio::spawn(async move { supervisor.run(pending()).await });

        feed(&input, QUERY_SOURCE, ping_query(b"A1"));
        assert_eq!(started.recv().await, Some(1));
        feed(&input, QUERY_SOURCE, ping_query(b"D1"));
        assert_eq!(started.recv().await, Some(2));

        let join_error = task.await.unwrap_err();
        assert!(join_error.is_panic());
        let payload = join_error.into_panic();
        assert_eq!(
            payload.downcast_ref::<&'static str>(),
            Some(&"exact rejection panic")
        );
        assert!(admitted_dropped.load(Ordering::SeqCst));
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.admitted, 1);
        assert_eq!(snapshot.denied_global, 1);
        assert_eq!(snapshot.rejection_queued, 1);
        assert_eq!(snapshot.rejection_sent, 0);
        assert_eq!(snapshot.rejection_transport_failed, 0);
    }

    #[tokio::test]
    async fn blocked_query_send_does_not_block_registered_response_delivery() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let registered = registry
            .register(REMOTE, ByteString::new(b"ping"), ping_args())
            .unwrap();
        let transaction_id = *registered.transaction_id().as_bytes();
        let pending_query = registered.mark_sent();
        let (input, receiver) = channel_receiver();
        let send_dropped = Arc::new(AtomicBool::new(false));
        let (sender, mut started) = ScriptedSender::new([SendAction::Pending {
            dropped: Arc::clone(&send_dropped),
        }]);
        let mut supervisor = supervisor(receiver, registry, sender, TestTable::new(), 1);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, QUERY_SOURCE, ping_query(b"Q1"));
        assert_eq!(started.recv().await, Some(1));
        feed(&input, REMOTE, response(&transaction_id));

        assert!(matches!(
            tokio::time::timeout(
                Duration::from_secs(1),
                pending_query.wait(Duration::from_secs(60))
            )
            .await
            .expect("registered response is delivered while send blocks"),
            TransactionWaitOutcome::Response { source: REMOTE, .. }
        ));

        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
        assert!(send_dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn capacity_refuses_newest_before_mutation_then_allows_later_query() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let (release_tx, release_rx) = oneshot::channel();
        let first_dropped = Arc::new(AtomicBool::new(false));
        let (sender, mut started) = ScriptedSender::new([
            SendAction::Wait {
                release: release_rx,
                dropped: Arc::clone(&first_dropped),
            },
            SendAction::Return(Ok(())),
            SendAction::Return(Ok(())),
        ]);
        let sender_observer = sender.clone();
        let table = TestTable::new();
        let batch_calls = Arc::clone(&table.batch_calls);
        let mut supervisor = supervisor(receiver, registry, sender, table, 1);
        let handler_permits = Arc::clone(&supervisor.handler_permits);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, QUERY_SOURCE, announce_query(b"A1"));
        assert_eq!(started.recv().await, Some(1));
        assert_eq!(batch_calls.load(Ordering::SeqCst), 1);

        feed(&input, QUERY_SOURCE, announce_query(b"A2"));
        assert_eq!(started.recv().await, Some(2));
        assert_rejection_for_tid(&sender_observer.records(), b"A2");
        assert_eq!(batch_calls.load(Ordering::SeqCst), 1);

        release_tx.send(Ok(())).unwrap();
        wait_for_permit(&handler_permits).await;
        feed(&input, QUERY_SOURCE, announce_query(b"A3"));
        assert_eq!(started.recv().await, Some(3));
        assert_eq!(batch_calls.load(Ordering::SeqCst), 2);

        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
        assert!(first_dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_reply_that_cannot_be_sent_is_counted_and_gives_its_place_back() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let sibling_dropped = Arc::new(AtomicBool::new(false));
        let (sender, mut started) = ScriptedSender::new([
            SendAction::Pending {
                dropped: Arc::clone(&sibling_dropped),
            },
            SendAction::Return(Err(TestSendError("nobody gets there"))),
        ]);
        let sender_observer = sender.clone();
        let mut supervisor = supervisor(receiver, registry, sender, TestTable::new(), 2);
        let handler_permits = Arc::clone(&supervisor.handler_permits);
        let stats = supervisor.inbound_stats();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, QUERY_SOURCE, ping_query(b"F1"));
        assert_eq!(started.recv().await, Some(1));
        feed(&input, QUERY_SOURCE, ping_query(b"F2"));
        assert_eq!(started.recv().await, Some(2));
        wait_for_permit(&handler_permits).await;
        feed(&input, QUERY_SOURCE, ping_query(b"F3"));
        assert_eq!(started.recv().await, Some(3));

        let third = record_for_tid(&sender_observer.records(), b"F3");
        assert!(third.response.is_some(), "it is answered, not refused");
        assert!(!sibling_dropped.load(Ordering::SeqCst));
        assert_eq!(
            stats.snapshot(),
            DhtInboundStatsSnapshot {
                admitted: 3,
                reply_transport_failed: 1,
                ..DhtInboundStatsSnapshot::default()
            }
        );
        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
    }

    #[tokio::test]
    async fn handler_panic_resumes_the_original_payload_after_cleanup() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let (sender, _started) = ScriptedSender::new([SendAction::Panic("exact handler panic")]);
        let mut supervisor = supervisor(receiver, registry, sender, TestTable::new(), 1);
        let task = tokio::spawn(async move { supervisor.run(pending()).await });

        feed(&input, QUERY_SOURCE, ping_query(b"P1"));
        let join_error = task.await.unwrap_err();
        assert!(join_error.is_panic());
        let payload = join_error.into_panic();
        assert_eq!(
            payload.downcast_ref::<&'static str>(),
            Some(&"exact handler panic")
        );
    }

    #[tokio::test]
    async fn shutdown_aborts_and_fully_drains_blocked_handler() {
        let registry = TransactionRegistry::new(TestIssuer(1));
        let (input, receiver) = channel_receiver();
        let handler_dropped = Arc::new(AtomicBool::new(false));
        let (sender, mut started) = ScriptedSender::new([SendAction::Pending {
            dropped: Arc::clone(&handler_dropped),
        }]);
        let mut supervisor = supervisor(receiver, registry, sender, TestTable::new(), 1);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        feed(&input, QUERY_SOURCE, ping_query(b"S1"));
        assert_eq!(started.recv().await, Some(1));
        shutdown_tx.send(()).unwrap();
        assert!(matches!(
            task.await.unwrap(),
            DhtConcurrentSupervisorExit::Shutdown
        ));
        assert!(handler_dropped.load(Ordering::SeqCst));
    }

    fn supervisor_with_policy(
        receiver: ChannelReceiver,
        registry: TransactionRegistry<TestIssuer>,
        sender: ScriptedSender,
        table: TestTable,
        policy: ScriptedPolicy,
        max_inflight_queries: usize,
        max_outstanding_rejections: usize,
    ) -> DhtConcurrentSupervisor<ChannelReceiver, ScriptedSender, TestIssuer, TestTable> {
        let responder = DhtResponder::with_token_secret(table, *b"0123456789abcdefghij", 10);
        DhtConcurrentSupervisor::new(
            receiver,
            registry,
            sender,
            DhtDispatcher::from_responder(responder),
            policy,
            NonZeroUsize::new(max_inflight_queries).unwrap(),
            NonZeroUsize::new(max_outstanding_rejections).unwrap(),
        )
    }

    async fn wait_for_stats(
        stats: &DhtInboundStats,
        predicate: impl Fn(DhtInboundStatsSnapshot) -> bool,
    ) {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if predicate(stats.snapshot()) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("inbound stats reach the expected state");
    }

    async fn wait_for_permit(permits: &Semaphore) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while permits.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("handler permit becomes available");
    }

    fn record_for_tid(records: &[(SocketAddr, Vec<u8>)], transaction_id: &[u8]) -> KrpcMessage {
        records
            .iter()
            .map(|(_, wire)| KrpcMessage::decode_inbound(wire).expect("decode captured reply"))
            .find(|message| message.transaction_id.as_bytes() == transaction_id)
            .unwrap_or_else(|| panic!("missing captured reply for transaction {transaction_id:?}"))
    }

    fn assert_rejection_for_tid(records: &[(SocketAddr, Vec<u8>)], transaction_id: &[u8]) {
        let message = record_for_tid(records, transaction_id);
        assert_eq!(message.message_type.as_bytes(), b"r");
        assert!(message.response.is_none());
        let error = message.error.expect("201 rejection contains an error");
        assert_eq!(error.code, 201);
        assert_eq!(error.message.as_bytes(), b"too many requests");
        assert!(message.query.is_empty());
        assert!(message.args.is_none());
        assert!(message.observed_addr.is_none());
        assert!(!message.read_only);
        assert!(message.client_id.is_empty());
    }

    fn supervisor(
        receiver: ChannelReceiver,
        registry: TransactionRegistry<TestIssuer>,
        sender: ScriptedSender,
        table: TestTable,
        max_inflight_queries: usize,
    ) -> DhtConcurrentSupervisor<ChannelReceiver, ScriptedSender, TestIssuer, TestTable> {
        let admit_all = ScriptedPolicy::new(std::iter::repeat_n(Ok(()), 16));
        supervisor_with_policy(
            receiver,
            registry,
            sender,
            table,
            admit_all,
            max_inflight_queries,
            1,
        )
    }

    fn feed(
        input: &mpsc::UnboundedSender<Result<Datagram, TestReceiveError>>,
        source: SocketAddr,
        message: KrpcMessage,
    ) {
        let wire = message.encode().unwrap();
        assert!(wire.len() <= MAX_INBOUND_DATAGRAM_BYTES);
        input.send(Ok(Datagram { source, wire })).unwrap();
    }

    fn ping_query(transaction_id: &[u8]) -> KrpcMessage {
        query(transaction_id, b"ping", ping_args())
    }

    fn announce_query(transaction_id: &[u8]) -> KrpcMessage {
        let mut args = ping_args();
        args.info_hash = Some(info_hash());
        args.token = ByteString::new(b"266127f80b327ff927362ec21a79e923");
        args.port = Some(51_413);
        query(transaction_id, b"announce_peer", args)
    }

    fn query(transaction_id: &[u8], method: &[u8], args: MessageArgs) -> KrpcMessage {
        KrpcMessage {
            transaction_id: ByteString::new(transaction_id),
            message_type: ByteString::new(b"q"),
            query: ByteString::new(method),
            args: Some(args),
            response: None,
            error: None,
            observed_addr: None,
            read_only: false,
            client_id: ByteString::default(),
        }
    }

    fn response(transaction_id: &[u8]) -> KrpcMessage {
        KrpcMessage {
            transaction_id: ByteString::new(transaction_id),
            message_type: ByteString::new(b"r"),
            query: ByteString::default(),
            args: None,
            response: Some(MessageReturn {
                id: local_id(),
                nodes: None,
                nodes6: None,
                token: None,
                values: None,
                interval: None,
                num: None,
                samples: None,
                seeders_bloom: None,
                peers_bloom: None,
            }),
            error: None,
            observed_addr: None,
            read_only: false,
            client_id: ByteString::default(),
        }
    }

    fn ping_args() -> MessageArgs {
        MessageArgs {
            id: requester_id(),
            info_hash: None,
            target: None,
            token: ByteString::default(),
            port: None,
            implied_port: false,
            want: None,
            no_seed: 0,
            scrape: 0,
        }
    }

    fn local_id() -> Id20 {
        Id20::from_hex("00112233445566778899aabbccddeeff10203040").unwrap()
    }

    fn requester_id() -> Id20 {
        Id20::from_hex("ffeeddccbbaa0099887766554433221100abcdef").unwrap()
    }

    fn info_hash() -> Id20 {
        Id20::from_hex("11223344556677889900aabbccddeeff01020304").unwrap()
    }
}
