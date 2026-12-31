use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroUsize;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};

use crate::outbound::QueryWayOut;
use crate::{
    assert_dht_channel_capacity, dht_discovery_channel, CryptoTransactionIdIssuer, DhtAddressBusy,
    DhtClientError, DhtConcurrentSupervisor, DhtConcurrentSupervisorExit, DhtDiscoveryReceiver,
    DhtDiscoveryStatsHandle, DhtDispatcher, DhtInboundRateLimiter, DhtInboundStats,
    DhtOutboundRateLimiter, DhtRateLimitWaitError, DhtResponder, DhtRuntimeHealthHandle,
    FindNodeResult, GetPeersResult, GetPeersScrapeResult, InfoHash, KTable, NodeId, NotAsked,
    NotPublic, PingResult, Reach, ReceiveDispatchError, SampleInfoHashesResult, TokioIpv4UdpError,
    TokioIpv4UdpTransport, TokioIpv4UdpWeakSendError, TransactionRegistry,
};

pub use admitted::DhtAdmittedQuery;

const CLIENT_SUFFIX: &[u8; 8] = b"-BM0001-";
const MAX_INFLIGHT_QUERIES: NonZeroUsize = NonZeroUsize::new(64).unwrap();
const MAX_OUTSTANDING_REJECTIONS: NonZeroUsize = NonZeroUsize::new(64).unwrap();
/// Default production discovery ingress capacity, matching Go's
/// `100 * ScalingFactor` with its default scaling factor of ten.
pub const DHT_DISCOVERY_QUEUE_CAPACITY: usize = 1_000;

/// Configuration for the initial owned IPv4 DHT runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtRuntimeConfig {
    /// The IPv4 UDP address to bind.
    pub bind_addr: SocketAddrV4,
    /// Time to await a response after an outbound query has been sent.
    pub query_timeout: Duration,
    /// BEP-51 interval advertised by `sample_infohashes` responses.
    pub sample_infohashes_interval: i64,
    /// Capacity of the discovery ingress shared by the responder and recursive
    /// crawler producers. The production default is exactly 1,000; configured
    /// values must not exceed [`crate::DHT_CHANNEL_MAX_CAPACITY`].
    pub discovery_capacity: NonZeroUsize,
    /// Whom queries are sent to. Replies go to wherever a query came from.
    pub reach: Reach,
}

impl Default for DhtRuntimeConfig {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 3334),
            query_timeout: crate::transaction::USUAL_QUERY_TIMEOUT,
            sample_infohashes_interval: 10,
            discovery_capacity: NonZeroUsize::new(DHT_DISCOVERY_QUEUE_CAPACITY)
                .expect("production discovery capacity is nonzero"),
            reach: Reach::default(),
        }
    }
}

impl DhtRuntimeConfig {
    /// Validate the runtime's bounded-route policy without binding a socket or
    /// constructing any runtime-owned state.
    pub fn validate(&self) -> Result<(), DhtRuntimeConfigError> {
        if self.discovery_capacity.get() > crate::DHT_CHANNEL_MAX_CAPACITY {
            return Err(DhtRuntimeConfigError::DiscoveryCapacityOutOfRange {
                capacity: self.discovery_capacity,
                maximum: crate::DHT_CHANNEL_MAX_CAPACITY,
            });
        }
        Ok(())
    }
}

/// Invalid taskless DHT runtime policy.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum DhtRuntimeConfigError {
    /// The Tokio-backed discovery ingress cannot represent the requested bound.
    #[error("the discovery capacity {capacity} exceeds Tokio's maximum of {maximum}")]
    DiscoveryCapacityOutOfRange {
        capacity: NonZeroUsize,
        maximum: usize,
    },
}

/// Failures while constructing the owned runtime before its task is spawned.
#[derive(Debug, thiserror::Error)]
pub enum DhtRuntimeStartError {
    /// The process could not generate the random portion of its local node ID.
    #[error("could not generate DHT local node ID: {0}")]
    LocalId(getrandom::Error),
    /// The production responder could not generate its announce-token secret.
    #[error("could not generate DHT announce-token secret: {0}")]
    TokenSecret(getrandom::Error),
    /// The IPv4 UDP transport could not bind its configured address.
    #[error("could not start DHT IPv4 UDP transport: {0}")]
    Transport(#[source] TokioIpv4UdpError),
}

/// A terminal result from the owned DHT task.
#[derive(Debug)]
pub enum DhtRuntimeExit {
    /// Graceful shutdown won before another receive or joined query handler.
    Shutdown,
    /// The socket is gone: several receives in a row have failed.
    Failed(ReceiveDispatchError<TokioIpv4UdpError>),
}

/// The typed query failure surfaced by a runtime client handle.
pub type DhtRuntimeClientError = DhtClientError<TokioIpv4UdpWeakSendError>;

/// A controlled runtime query failed before or after outbound admission.
#[derive(Debug, thiserror::Error)]
pub enum DhtRuntimeControlledQueryError {
    /// The caller's admission cancellation or deadline prevented a query.
    #[error("DHT outbound admission failed: {0}")]
    Admission(
        #[from]
        #[source]
        DhtRateLimitWaitError,
    ),
    /// The node has an address that nothing is sent to.
    #[error("DHT query was not sent: {0}")]
    Refused(
        #[from]
        #[source]
        NotPublic,
    ),
    /// Admission succeeded and the existing typed query path failed.
    #[error("DHT runtime query failed after admission: {0}")]
    Query(
        #[from]
        #[source]
        DhtRuntimeClientError,
    ),
}

/// What became of a question to a node.
#[must_use]
#[derive(Debug)]
pub enum DhtAsked<T, E = DhtRuntimeControlledQueryError> {
    Answer(T),
    /// The node didn't answer, or nobody can be at its address and nothing was sent. The node can be
    /// forgotten.
    NoAnswer(E),
    /// Too many wait already for their turn to ask this address, so nothing was sent. That says
    /// nothing about the node.
    NotSent,
}

#[cfg(test)]
impl<T, E> DhtAsked<T, E> {
    pub(crate) fn unwrap_err(self) -> E {
        match self {
            Self::NoAnswer(error) => error,
            Self::Answer(_) => panic!("the node has answered"),
            Self::NotSent => panic!("too many wait for their turn"),
        }
    }
}

/// What a worker gets for its question. The outcome of a query alone is not enough for that,
/// because it can't say that nothing was sent.
pub(crate) trait DhtQuestionOutcome {
    type Answer;

    fn asked(self) -> DhtAsked<Self::Answer, ()>;
}

impl<T, E> DhtQuestionOutcome for DhtAsked<T, E> {
    type Answer = T;

    fn asked(self) -> DhtAsked<T, ()> {
        match self {
            Self::Answer(answer) => DhtAsked::Answer(answer),
            Self::NoAnswer(_) => DhtAsked::NoAnswer(()),
            Self::NotSent => DhtAsked::NotSent,
        }
    }
}

/// The nodes of most tests are always asked.
#[cfg(test)]
impl<T, E> DhtQuestionOutcome for Result<T, E> {
    type Answer = T;

    fn asked(self) -> DhtAsked<T, ()> {
        self.map_or(DhtAsked::NoAnswer(()), DhtAsked::Answer)
    }
}

/// A cloneable typed query client that does not own the runtime's UDP socket.
///
/// Clones share the production transaction registry and outbound rate limiter.
/// The weak sender upgrades the socket only for the duration of an admitted
/// send, so retained client handles cannot keep the runtime's bound port open.
/// Each convenience method waits for its turn as long as the limiter lets it. The
/// corresponding `*_with_admission` method exposes only the admission wait's
/// deadline and cancellation: once admission succeeds, that cancellation
/// future is dropped and the configured response timeout starts only after the
/// datagram send succeeds. Dropping or selecting away the whole method still
/// cancels whichever admission reservation or query registration it then owns.
#[derive(Clone)]
pub struct DhtRuntimeClient {
    gate: admitted::QueryGate,
    outbound_rate_limiter: DhtOutboundRateLimiter,
}

impl DhtRuntimeClient {
    fn new(
        local_id: NodeId,
        registry: &TransactionRegistry<CryptoTransactionIdIssuer>,
        query_timeout: Duration,
        way_out: QueryWayOut,
    ) -> Self {
        Self {
            gate: admitted::QueryGate::new(local_id, registry, query_timeout, way_out),
            outbound_rate_limiter: DhtOutboundRateLimiter::new(),
        }
    }

    /// The cached local address from which this client sends while the runtime
    /// remains live. The value itself is not a liveness check.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddrV4 {
        self.gate.local_addr()
    }

    /// Clone sender-free outbound query health observations.
    #[must_use]
    pub fn health(&self) -> DhtRuntimeHealthHandle {
        self.gate.health()
    }

    /// Whom this client and its clones did not ask. It does not keep the socket open.
    #[must_use]
    pub fn not_asked(&self) -> NotAsked {
        NotAsked::new(&self.outbound_rate_limiter, self.gate.door())
    }

    /// Wait until one more query to `remote` may go out. This is for a caller that has to
    /// tell this wait from the wait for the answer.
    ///
    /// Dropping the wait cancels its reservation.
    pub async fn admit(&self, remote: SocketAddr) -> Result<DhtAdmittedQuery, DhtAddressBusy> {
        let turn = self.outbound_rate_limiter.wait_turn(remote).await?;
        Ok(self.gate.admit(turn))
    }

    async fn admit_with<F>(
        &self,
        remote: SocketAddr,
        deadline: Option<tokio::time::Instant>,
        cancellation: F,
    ) -> Result<DhtAdmittedQuery, DhtRateLimitWaitError>
    where
        F: Future<Output = ()>,
    {
        let limiter = &self.outbound_rate_limiter;
        let turn = limiter
            .wait_turn_with(remote, deadline, cancellation)
            .await?;
        Ok(self.gate.admit(turn))
    }

    async fn ask<T, F>(
        &self,
        remote: SocketAddr,
        question: impl FnOnce(DhtAdmittedQuery) -> F,
    ) -> DhtAsked<T>
    where
        F: Future<Output = Result<T, DhtRuntimeControlledQueryError>>,
    {
        match self.admit(remote).await {
            Ok(query) => question(query)
                .await
                .map_or_else(DhtAsked::NoAnswer, DhtAsked::Answer),
            Err(DhtAddressBusy) => DhtAsked::NotSent,
        }
    }

    /// Admit, send, and await one typed `ping` query.
    pub async fn ping(&self, remote: SocketAddr) -> DhtAsked<PingResult> {
        self.ask(remote, |query| query.ping()).await
    }

    /// Admit with caller controls, then immediately send and await `ping`.
    pub async fn ping_with_admission<F>(
        &self,
        remote: SocketAddr,
        admission_deadline: Option<tokio::time::Instant>,
        admission_cancellation: F,
    ) -> Result<PingResult, DhtRuntimeControlledQueryError>
    where
        F: Future<Output = ()>,
    {
        let query = self.admit_with(remote, admission_deadline, admission_cancellation);
        query.await?.ping().await
    }

    /// Admit, send, and await one typed `find_node` query.
    pub async fn find_node(&self, remote: SocketAddr, target: NodeId) -> DhtAsked<FindNodeResult> {
        self.ask(remote, |query| query.find_node(target)).await
    }

    /// Admit with caller controls, then immediately send and await `find_node`.
    pub async fn find_node_with_admission<F>(
        &self,
        remote: SocketAddr,
        target: NodeId,
        admission_deadline: Option<tokio::time::Instant>,
        admission_cancellation: F,
    ) -> Result<FindNodeResult, DhtRuntimeControlledQueryError>
    where
        F: Future<Output = ()>,
    {
        let query = self.admit_with(remote, admission_deadline, admission_cancellation);
        query.await?.find_node(target).await
    }

    /// Admit, send, and await one typed `get_peers` query.
    pub async fn get_peers(
        &self,
        remote: SocketAddr,
        info_hash: InfoHash,
    ) -> DhtAsked<GetPeersResult> {
        self.ask(remote, |query| query.get_peers(info_hash)).await
    }

    /// Admit with caller controls, then immediately send and await `get_peers`.
    pub async fn get_peers_with_admission<F>(
        &self,
        remote: SocketAddr,
        info_hash: InfoHash,
        admission_deadline: Option<tokio::time::Instant>,
        admission_cancellation: F,
    ) -> Result<GetPeersResult, DhtRuntimeControlledQueryError>
    where
        F: Future<Output = ()>,
    {
        let query = self.admit_with(remote, admission_deadline, admission_cancellation);
        query.await?.get_peers(info_hash).await
    }

    /// Admit, send, and await one typed BEP-33 scrape query.
    pub async fn get_peers_scrape(
        &self,
        remote: SocketAddr,
        info_hash: InfoHash,
    ) -> DhtAsked<GetPeersScrapeResult> {
        self.ask(remote, |query| query.get_peers_scrape(info_hash))
            .await
    }

    /// Admit with caller controls, then immediately send and await BEP-33 scrape.
    pub async fn get_peers_scrape_with_admission<F>(
        &self,
        remote: SocketAddr,
        info_hash: InfoHash,
        admission_deadline: Option<tokio::time::Instant>,
        admission_cancellation: F,
    ) -> Result<GetPeersScrapeResult, DhtRuntimeControlledQueryError>
    where
        F: Future<Output = ()>,
    {
        let query = self.admit_with(remote, admission_deadline, admission_cancellation);
        query.await?.get_peers_scrape(info_hash).await
    }

    /// Admit, send, and await one typed BEP-51 query.
    pub async fn sample_infohashes(
        &self,
        remote: SocketAddr,
        target: NodeId,
    ) -> DhtAsked<SampleInfoHashesResult> {
        self.ask(remote, |query| query.sample_infohashes(target))
            .await
    }

    /// Admit with caller controls, then immediately send and await BEP-51.
    pub async fn sample_infohashes_with_admission<F>(
        &self,
        remote: SocketAddr,
        target: NodeId,
        admission_deadline: Option<tokio::time::Instant>,
        admission_cancellation: F,
    ) -> Result<SampleInfoHashesResult, DhtRuntimeControlledQueryError>
    where
        F: Future<Output = ()>,
    {
        let query = self.admit_with(remote, admission_deadline, admission_cancellation);
        query.await?.sample_infohashes(target).await
    }
}

/// Sealed access to the underlying `DhtClient`: a query can leave only with a
/// one-shot `DhtOutboundTurn` issued by `DhtOutboundRateLimiter`.
mod admitted {
    use std::net::{SocketAddr, SocketAddrV4};
    use std::time::Duration;

    use super::{
        go_server_query_was_successful, DhtRuntimeClientError, DhtRuntimeControlledQueryError,
    };
    use crate::outbound::QueryWayOut;
    use crate::rate_limit::DhtOutboundTurn;
    use crate::{
        CryptoTransactionIdIssuer, DhtClient, DhtRuntimeHealthHandle, Door, FindNodeResult,
        GetPeersResult, GetPeersScrapeResult, InfoHash, NodeId, NotPublic, PingResult,
        SampleInfoHashesResult, TokioIpv4UdpWeakSender, TransactionRegistry,
    };

    #[derive(Clone)]
    pub(super) struct QueryGate {
        client: DhtClient<CryptoTransactionIdIssuer>,
        way_out: QueryWayOut,
        health: DhtRuntimeHealthHandle,
    }

    impl QueryGate {
        pub(super) fn new(
            local_id: NodeId,
            registry: &TransactionRegistry<CryptoTransactionIdIssuer>,
            query_timeout: Duration,
            way_out: QueryWayOut,
        ) -> Self {
            Self {
                client: DhtClient::new(local_id, registry, query_timeout),
                way_out,
                health: DhtRuntimeHealthHandle::new(),
            }
        }

        pub(super) const fn local_addr(&self) -> SocketAddrV4 {
            self.way_out.local_addr()
        }

        pub(super) fn health(&self) -> DhtRuntimeHealthHandle {
            self.health.clone()
        }

        pub(super) fn door(&self) -> &Door {
            self.way_out.door()
        }

        #[cfg(test)]
        pub(super) fn clone_way_out(&self) -> QueryWayOut {
            self.way_out.clone()
        }

        /// Pair one granted rate-limiter turn with this client's sealed sender.
        pub(super) fn admit(&self, turn: DhtOutboundTurn) -> DhtAdmittedQuery {
            DhtAdmittedQuery {
                gate: self.clone(),
                turn,
            }
        }
    }

    /// One query that may go out now. Whichever it is, it uses this up.
    #[must_use = "the rate limiter has counted this query"]
    pub struct DhtAdmittedQuery {
        gate: QueryGate,
        turn: DhtOutboundTurn,
    }

    impl DhtAdmittedQuery {
        /// Send and await one typed `ping` query.
        pub async fn ping(self) -> Result<PingResult, DhtRuntimeControlledQueryError> {
            let (client, mut sender, remote) = self.way_out()?;
            let result = client.ping(&mut sender, remote).await;
            self.done(result)
        }

        /// Send and await one typed `find_node` query.
        pub async fn find_node(
            self,
            target: NodeId,
        ) -> Result<FindNodeResult, DhtRuntimeControlledQueryError> {
            let (client, mut sender, remote) = self.way_out()?;
            let result = client.find_node(&mut sender, remote, target).await;
            self.done(result)
        }

        /// Send and await one typed `get_peers` query.
        pub async fn get_peers(
            self,
            info_hash: InfoHash,
        ) -> Result<GetPeersResult, DhtRuntimeControlledQueryError> {
            let (client, mut sender, remote) = self.way_out()?;
            let result = client.get_peers(&mut sender, remote, info_hash).await;
            self.done(result)
        }

        /// Send and await one typed BEP-33 scrape query.
        pub async fn get_peers_scrape(
            self,
            info_hash: InfoHash,
        ) -> Result<GetPeersScrapeResult, DhtRuntimeControlledQueryError> {
            let (client, mut sender, remote) = self.way_out()?;
            let result = client
                .get_peers_scrape(&mut sender, remote, info_hash)
                .await;
            self.done(result)
        }

        /// Send and await one typed BEP-51 query.
        pub async fn sample_infohashes(
            self,
            target: NodeId,
        ) -> Result<SampleInfoHashesResult, DhtRuntimeControlledQueryError> {
            let (client, mut sender, remote) = self.way_out()?;
            let result = client.sample_infohashes(&mut sender, remote, target).await;
            self.done(result)
        }

        /// Every query leaves through here, so none goes to an address that isn't public.
        fn way_out(
            &self,
        ) -> Result<
            (
                &DhtClient<CryptoTransactionIdIssuer>,
                TokioIpv4UdpWeakSender,
                SocketAddr,
            ),
            NotPublic,
        > {
            let (sender, remote) = self.gate.way_out.to(self.turn.addr())?;
            Ok((&self.gate.client, sender, remote))
        }

        fn done<T>(
            &self,
            result: Result<T, DhtRuntimeClientError>,
        ) -> Result<T, DhtRuntimeControlledQueryError> {
            self.gate
                .health
                .record_query_completion(go_server_query_was_successful(&result));
            result.map_err(DhtRuntimeControlledQueryError::Query)
        }
    }
}

// Go observes `server.Query` below its typed adapter. A structurally accepted
// scrape response therefore counts as server success even when the adapter
// later rejects its missing bloom filters.
fn go_server_query_was_successful<T>(result: &Result<T, DhtRuntimeClientError>) -> bool {
    matches!(
        result,
        Ok(_) | Err(DhtClientError::MissingScrapeBloomFilters { .. })
    )
}

/// The initial owned production DHT composition over one shared IPv4 socket.
///
/// The background task checks its fixed 64-handler capacity before consulting
/// the production inbound limiter. A capacity denial therefore preserves the
/// peer and global limiter tokens; an admitted rate-policy check still precedes
/// responder dispatch and every table effect. Both denial paths queue Go's
/// exact `y=r`, error-201 response through one FIFO lane bounded to 64 total
/// active-plus-queued rejections. A saturated lane drops the newest rejection.
/// Response and error envelopes bypass both query lanes and are delivered inline
/// to the transaction registry even while sends are backpressured.
/// Successful responder calls offer their exact requester node to the configured
/// bounded discovery queue (1,000 items by default). The offer owns no task and
/// never waits for queue capacity; saturation or a dropped receiver discards the
/// newest event without changing the reply. The take-once receiver is intentionally
/// not a crawler:
/// batching, known-node filtering, and query scheduling remain downstream.
///
/// A reply that cannot be sent is counted and logged, and the task goes on, as in
/// Go. A receive that fails is tried again a few times, where Go ends the
/// process at once. No outer responder timeout is applied by this runtime yet.
pub struct DhtRuntime {
    local_addr: SocketAddrV4,
    local_id: NodeId,
    table: KTable,
    client: DhtRuntimeClient,
    registry: TransactionRegistry<CryptoTransactionIdIssuer>,
    inbound_stats: DhtInboundStats,
    discovery_stats: DhtDiscoveryStatsHandle,
    discovered_nodes: Option<DhtDiscoveryReceiver>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<DhtRuntimeExit>>,
}

impl DhtRuntime {
    /// Construct the production table/responder/registry/supervisor composition,
    /// bind its shared IPv4 UDP socket, and spawn the owned bounded-concurrent
    /// task.
    ///
    /// # Panics
    ///
    /// Panics before generating runtime entropy or binding the socket if
    /// [`DhtRuntimeConfig::discovery_capacity`] exceeds
    /// [`crate::DHT_CHANNEL_MAX_CAPACITY`].
    pub async fn start(config: DhtRuntimeConfig) -> Result<Self, DhtRuntimeStartError> {
        assert_dht_channel_capacity(config.discovery_capacity);
        let local_id = random_local_id().map_err(DhtRuntimeStartError::LocalId)?;
        let table = KTable::new(local_id);
        let registry = TransactionRegistry::default();
        let responder = DhtResponder::new(&table, config.sample_infohashes_interval)
            .map_err(DhtRuntimeStartError::TokenSecret)?;
        let (discovery, discovered_nodes) = dht_discovery_channel(config.discovery_capacity);
        let discovery_stats = discovery.stats_handle();
        let dispatcher = DhtDispatcher::from_responder(responder).with_discovery(discovery);

        let transport = TokioIpv4UdpTransport::bind(config.bind_addr)
            .await
            .map_err(DhtRuntimeStartError::Transport)?;
        let local_addr = transport.local_addr();
        let (receiver, sender) = transport.into_parts();
        let client = DhtRuntimeClient::new(
            local_id,
            &registry,
            config.query_timeout,
            QueryWayOut::new(sender.downgrade(), config.reach),
        );
        let health = client.health();

        let mut supervisor = DhtConcurrentSupervisor::new(
            receiver,
            registry.clone(),
            sender,
            dispatcher,
            DhtInboundRateLimiter::new(),
            MAX_INFLIGHT_QUERIES,
            MAX_OUTSTANDING_REJECTIONS,
        );
        let inbound_stats = supervisor.inbound_stats();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let task_registry = registry.clone();
        let task_health = health.clone();
        health.mark_started();
        let task = tokio::spawn(async move {
            let _registry_guard = RegistryCloseGuard(task_registry);
            let _health_guard = RuntimeHealthStopGuard(task_health);
            match supervisor.run(wait_for_shutdown(&mut shutdown_rx)).await {
                DhtConcurrentSupervisorExit::Shutdown => DhtRuntimeExit::Shutdown,
                DhtConcurrentSupervisorExit::Failed(error) => DhtRuntimeExit::Failed(error),
            }
        });

        Ok(Self {
            local_addr,
            local_id,
            table,
            client,
            registry,
            inbound_stats,
            discovery_stats,
            discovered_nodes: Some(discovered_nodes),
            shutdown_tx,
            task: Some(task),
        })
    }

    /// The actual bound IPv4 address, including an OS-assigned port.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddrV4 {
        self.local_addr
    }

    /// The random local node ID, including the Bitmagnet client suffix.
    #[must_use]
    pub const fn local_id(&self) -> NodeId {
        self.local_id
    }

    /// Borrow the shared production routing/hash table.
    #[must_use]
    pub const fn table(&self) -> &KTable {
        &self.table
    }

    /// Clone the live monotonic inbound admission and rejection counters.
    ///
    /// Each snapshot loads its fields independently and is not transactional
    /// across counters.
    #[must_use]
    pub fn inbound_stats(&self) -> DhtInboundStats {
        self.inbound_stats.clone()
    }

    /// Clone live discovery counters without retaining a queue sender.
    #[must_use]
    pub fn discovery_stats(&self) -> DhtDiscoveryStatsHandle {
        self.discovery_stats.clone()
    }

    /// Clone sender-free outbound query health observations.
    #[must_use]
    pub fn health(&self) -> DhtRuntimeHealthHandle {
        self.client.health()
    }

    /// Whom the runtime's clients did not ask.
    #[must_use]
    pub fn not_asked(&self) -> NotAsked {
        self.client.not_asked()
    }

    /// Take exclusive ownership of the production discovered-node stream.
    ///
    /// The first call returns the receiver; later calls return `None`. Once the
    /// runtime task exits, the receiver drains any queued nodes and then reaches
    /// EOF even while a discovery-stats handle remains alive.
    pub fn take_discovered_nodes(&mut self) -> Option<DhtDiscoveryReceiver> {
        self.discovered_nodes.take()
    }

    /// Clone a non-owning typed query handle.
    #[must_use]
    pub fn client(&self) -> DhtRuntimeClient {
        self.client.clone()
    }

    /// Observe natural task termination until the caller requests graceful
    /// shutdown, then await the exact owned-task result.
    ///
    /// External shutdown has deterministic priority when it and the runtime
    /// task are ready in the same poll. The task's exact terminal result is
    /// still preserved: an already-failed or panicked task is never rewritten
    /// as a graceful [`DhtRuntimeExit::Shutdown`]. The shutdown future is
    /// dropped before the runtime task is joined after an external request.
    ///
    /// Cancelling this consuming future drops the runtime, which closes the
    /// registry, requests shutdown, and aborts the task instead of detaching
    /// it. Abort is not an asynchronous join: non-yielding task code may run
    /// until its next yield.
    pub async fn run_until_shutdown<F>(mut self, shutdown: F) -> Result<DhtRuntimeExit, JoinError>
    where
        F: Future<Output = ()>,
    {
        let task_result = {
            tokio::pin!(shutdown);
            let task = self
                .task
                .as_mut()
                .expect("DHT runtime task is present until the runtime is consumed");
            tokio::select! {
                biased;
                _ = &mut shutdown => None,
                result = task => Some(result),
            }
        };

        match task_result {
            Some(result) => {
                self.task.take();
                result
            }
            None => {
                let _ = self.shutdown_tx.send(true);
                self.take_task().await
            }
        }
    }

    /// Request graceful shutdown and await the exact task terminal result.
    ///
    /// Cancelling this consuming future drops the runtime, which closes the
    /// registry and aborts the task instead of detaching it.
    pub async fn shutdown(self) -> Result<DhtRuntimeExit, JoinError> {
        self.run_until_shutdown(std::future::ready(())).await
    }

    /// Await a natural task exit without requesting shutdown.
    ///
    /// Cancelling this consuming future drops the runtime and therefore closes
    /// the registry and aborts the owned task.
    pub async fn wait(self) -> Result<DhtRuntimeExit, JoinError> {
        self.run_until_shutdown(std::future::pending()).await
    }

    async fn take_task(&mut self) -> Result<DhtRuntimeExit, JoinError> {
        let result = self
            .task
            .as_mut()
            .expect("DHT runtime task is present until the runtime is consumed")
            .await;
        self.task.take();
        result
    }
}

impl Drop for DhtRuntime {
    fn drop(&mut self) {
        self.client.health().mark_stopped();
        self.registry.close();
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

struct RuntimeHealthStopGuard(DhtRuntimeHealthHandle);

impl Drop for RuntimeHealthStopGuard {
    fn drop(&mut self) {
        self.0.mark_stopped();
    }
}

struct RegistryCloseGuard(TransactionRegistry<CryptoTransactionIdIssuer>);

impl Drop for RegistryCloseGuard {
    fn drop(&mut self) {
        self.0.close();
    }
}

async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown_rx.borrow_and_update() {
            return;
        }
        if shutdown_rx.changed().await.is_err() {
            return;
        }
    }
}

fn random_local_id() -> Result<NodeId, getrandom::Error> {
    let mut bytes = [0; 20];
    getrandom::fill(&mut bytes)?;
    let suffix_start = bytes.len() - CLIENT_SUFFIX.len();
    bytes[suffix_start..].copy_from_slice(CLIENT_SUFFIX);
    Ok(NodeId::from(bytes))
}

#[cfg(test)]
mod tests {
    use std::future::{pending, poll_fn, ready, Future};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::task::Context;
    use std::task::Poll;
    use std::time::Instant as WallInstant;

    use tokio::net::UdpSocket;
    use tokio::sync::oneshot;

    use crate::{
        ByteString, DhtDiscoveryOffer, DhtDiscoveryStats, DhtInboundStatsSnapshot,
        DhtRuntimeHealthSnapshot, DhtRuntimeHealthStatus, KrpcMessage, MessageArgs,
        NotAskedSnapshot, QuerySendError, RegisterError, RoutingNode, TokioIpv4UdpWeakSendError,
        TransactionRegistry, MAX_INBOUND_DATAGRAM_BYTES,
    };

    use super::*;

    #[test]
    fn defaults_and_random_local_id_match_production_contract() {
        let config = DhtRuntimeConfig::default();
        assert_eq!(config.validate(), Ok(()));
        assert_eq!(
            config.bind_addr,
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 3334)
        );
        assert_eq!(config.query_timeout, Duration::from_secs(4));
        assert_eq!(config.sample_infohashes_interval, 10);
        assert_eq!(
            config.discovery_capacity,
            NonZeroUsize::new(DHT_DISCOVERY_QUEUE_CAPACITY).unwrap()
        );
        assert_eq!(MAX_INFLIGHT_QUERIES.get(), 64);
        assert_eq!(MAX_OUTSTANDING_REJECTIONS.get(), 64);
        assert_eq!(DHT_DISCOVERY_QUEUE_CAPACITY, 1_000);

        let first = random_local_id().unwrap();
        assert_eq!(&first.as_bytes()[12..], CLIENT_SUFFIX);
    }

    #[tokio::test]
    #[should_panic(expected = "exceeds Tokio's maximum")]
    async fn over_max_discovery_capacity_panics_before_runtime_construction() {
        let over_max = NonZeroUsize::new(crate::DHT_CHANNEL_MAX_CAPACITY + 1).unwrap();
        let config = DhtRuntimeConfig {
            discovery_capacity: over_max,
            ..DhtRuntimeConfig::default()
        };
        assert_eq!(
            config.validate(),
            Err(DhtRuntimeConfigError::DiscoveryCapacityOutOfRange {
                capacity: over_max,
                maximum: crate::DHT_CHANNEL_MAX_CAPACITY,
            })
        );
        let _ = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            discovery_capacity: over_max,
            ..DhtRuntimeConfig::default()
        })
        .await;
    }

    #[tokio::test]
    async fn configured_discovery_capacity_is_used_by_the_live_runtime() {
        let mut runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            discovery_capacity: NonZeroUsize::new(2).unwrap(),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let mut discovered = runtime
            .take_discovered_nodes()
            .expect("runtime exposes its discovery receiver once");
        let discovery = discovered
            .try_sender()
            .expect("the live runtime retains its discovery sender");
        let node = |byte| RoutingNode {
            id: id(byte),
            addr: SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::LOCALHOST,
                10_000 + u16::from(byte),
            )),
        };

        assert_eq!(discovery.offer(node(1)), DhtDiscoveryOffer::Queued);
        assert_eq!(discovery.offer(node(2)), DhtDiscoveryOffer::Queued);
        assert_eq!(discovery.offer(node(3)), DhtDiscoveryOffer::FullDropped);
        assert_eq!(
            runtime.discovery_stats().snapshot(),
            DhtDiscoveryStats {
                offered: 3,
                queued: 2,
                full_dropped: 1,
                receiver_closed_dropped: 0,
            }
        );
        assert_eq!(discovered.recv().await, Some(node(1)));
        assert_eq!(discovered.recv().await, Some(node(2)));

        drop((discovery, discovered));
        assert!(matches!(
            runtime.shutdown().await.unwrap(),
            DhtRuntimeExit::Shutdown
        ));
    }

    #[tokio::test]
    async fn controlled_admission_precedes_closed_registry_and_query_errors_remain_nested() {
        let (closed_client, closed_registry, remote) = stopped_runtime_client().await;
        closed_registry.close();
        closed_client.health().mark_started();
        let health = closed_client.health();

        assert!(matches!(
            closed_client
                .ping_with_admission(remote, None, ready(()))
                .await,
            Err(DhtRuntimeControlledQueryError::Admission(
                DhtRateLimitWaitError::Cancelled
            ))
        ));
        assert_eq!(closed_registry.pending_count(), 0);
        assert_eq!(health.snapshot().last_response_ago, None);

        let expired = tokio::time::Instant::now()
            .checked_sub(Duration::from_nanos(1))
            .expect("Tokio instant has a predecessor");
        assert!(matches!(
            closed_client
                .find_node_with_admission(remote, id(1), Some(expired), pending())
                .await,
            Err(DhtRuntimeControlledQueryError::Admission(
                DhtRateLimitWaitError::WouldExceedDeadline
            ))
        ));
        assert_eq!(closed_registry.pending_count(), 0);
        assert_eq!(health.snapshot().last_response_ago, None);

        assert!(matches!(
            closed_client
                .get_peers_with_admission(remote, info_hash(2), None, pending())
                .await,
            Err(DhtRuntimeControlledQueryError::Query(
                DhtClientError::QuerySend(QuerySendError::Register(RegisterError::RegistryClosed))
            ))
        ));
        assert_eq!(closed_registry.pending_count(), 0);
        assert!(health.snapshot().last_response_ago.is_some());
        assert_eq!(health.snapshot().last_success_ago, None);

        let (stopped_client, open_registry, remote) = stopped_runtime_client().await;
        assert!(matches!(
            stopped_client
                .ping_with_admission(remote, None, pending())
                .await,
            Err(DhtRuntimeControlledQueryError::Query(
                DhtClientError::QuerySend(QuerySendError::Transport(
                    TokioIpv4UdpWeakSendError::Stopped
                ))
            ))
        ));
        assert_eq!(open_registry.pending_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_query_to_a_busy_address_is_not_sent() {
        let (client, registry, remote) = stopped_runtime_client().await;
        client.health().mark_started();
        let mut waits = tokio::task::JoinSet::new();
        for _ in 0..24 {
            let client = client.clone();
            waits.spawn(async move { client.outbound_rate_limiter.wait(remote).await });
        }
        tokio::task::yield_now().await;

        assert!(matches!(client.ping(remote).await, DhtAsked::NotSent));
        assert!(matches!(
            client.find_node(remote, id(2)).await,
            DhtAsked::NotSent
        ));
        assert!(matches!(
            client.sample_infohashes(remote, id(2)).await,
            DhtAsked::NotSent
        ));
        assert!(matches!(client.admit(remote).await, Err(DhtAddressBusy)));
        assert_eq!(registry.pending_count(), 0);
        assert_eq!(client.health().snapshot().last_response_ago, None);
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_controlled_admission_never_registers_and_cancellation_rolls_back() {
        let (client, registry, remote) = stopped_runtime_client().await;
        for _ in 0..4 {
            client.outbound_rate_limiter.wait(remote).await.unwrap();
        }

        let (cancel_tx, cancel_rx) = oneshot::channel();
        let mut blocked = Box::pin(client.ping_with_admission(remote, None, async move {
            let _ = cancel_rx.await;
        }));
        let first_poll = poll_fn(|cx| Poll::Ready(blocked.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());
        assert_eq!(registry.pending_count(), 0);

        cancel_tx.send(()).unwrap();
        assert!(matches!(
            blocked.await,
            Err(DhtRuntimeControlledQueryError::Admission(
                DhtRateLimitWaitError::Cancelled
            ))
        ));
        assert_eq!(registry.pending_count(), 0);

        let mut replacement = Box::pin(client.ping_with_admission(remote, None, pending()));
        let first_poll = poll_fn(|cx| Poll::Ready(replacement.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());
        tokio::time::advance(Duration::from_millis(999)).await;
        let early_poll = poll_fn(|cx| Poll::Ready(replacement.as_mut().poll(cx))).await;
        assert!(early_poll.is_pending());
        assert_eq!(registry.pending_count(), 0);

        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(matches!(
            replacement.await,
            Err(DhtRuntimeControlledQueryError::Query(
                DhtClientError::QuerySend(QuerySendError::Transport(
                    TokioIpv4UdpWeakSendError::Stopped
                ))
            ))
        ));
        assert_eq!(registry.pending_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn admitted_control_drops_its_cancellation_and_whole_query_drop_cleans_registration() {
        let registry = TransactionRegistry::default();
        let transport = TokioIpv4UdpTransport::bind_loopback().await.unwrap();
        let (_receiver, sender) = transport.into_parts();
        let client = DhtRuntimeClient::new(
            id(1),
            &registry,
            Duration::from_secs(60),
            QueryWayOut::new(sender.downgrade(), Reach::Anybody),
        );
        client.health().mark_started();
        let health = client.health();
        let blackhole = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote = blackhole.local_addr().unwrap();
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let mut query = Box::pin(client.ping_with_admission(remote, None, async move {
            let _ = cancel_rx.await;
        }));

        let first_poll = poll_fn(|cx| Poll::Ready(query.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());
        assert_eq!(registry.pending_count(), 1);
        assert_eq!(health.snapshot().last_response_ago, None);
        assert!(cancel_tx.send(()).is_err());

        drop(query);
        assert_eq!(registry.pending_count(), 0);
        assert_eq!(health.snapshot().last_response_ago, None);

        // The successful admission remains committed even though the query was
        // later dropped: only the other three burst tokens are still ready.
        for _ in 0..3 {
            client.outbound_rate_limiter.wait(remote).await.unwrap();
        }
        let mut fifth = Box::pin(client.outbound_rate_limiter.wait(remote));
        let fifth_poll = poll_fn(|cx| Poll::Ready(fifth.as_mut().poll(cx))).await;
        assert!(fifth_poll.is_pending());
    }

    #[tokio::test]
    async fn controlled_methods_forward_all_five_typed_queries() {
        let runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            query_timeout: Duration::from_secs(1),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let remote = SocketAddr::V4(runtime.local_addr());
        let local_id = runtime.local_id();
        let client = runtime.client();
        let second_client = DhtRuntimeClient::new(
            local_id,
            &runtime.registry,
            Duration::from_secs(1),
            client.gate.clone_way_out(),
        );
        second_client.health().mark_started();
        let second_health = second_client.health();

        assert_eq!(
            client
                .ping_with_admission(remote, None, pending())
                .await
                .unwrap(),
            PingResult { id: local_id }
        );
        assert_eq!(
            client
                .find_node_with_admission(remote, id(2), None, pending())
                .await
                .unwrap(),
            FindNodeResult {
                id: local_id,
                nodes: Vec::new(),
            }
        );
        assert_eq!(
            client
                .get_peers_with_admission(remote, info_hash(3), None, pending())
                .await
                .unwrap(),
            GetPeersResult {
                id: local_id,
                values: Vec::new(),
                nodes: Vec::new(),
            }
        );
        assert_eq!(
            client
                .sample_infohashes_with_admission(remote, id(4), None, pending())
                .await
                .unwrap(),
            SampleInfoHashesResult {
                id: local_id,
                samples: Some(Vec::new()),
                nodes: Vec::new(),
                num: 0,
                interval: 10,
            }
        );

        assert!(matches!(
            second_client
                .get_peers_scrape_with_admission(remote, info_hash(5), None, pending())
                .await,
            Err(DhtRuntimeControlledQueryError::Query(
                DhtClientError::MissingScrapeBloomFilters {
                    response_source,
                    missing_peers: true,
                    missing_seeders: true,
                    ..
                }
            )) if response_source == remote
        ));
        assert!(second_health.snapshot().last_response_ago.is_some());
        assert!(second_health.snapshot().last_success_ago.is_some());

        assert!(matches!(
            runtime.shutdown().await.unwrap(),
            DhtRuntimeExit::Shutdown
        ));
    }

    /// This machine stands for all addresses that nobody on the public network has.
    #[tokio::test]
    async fn no_query_goes_to_an_address_that_is_not_public() {
        let runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let here = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote = here.local_addr().unwrap();
        let client = runtime.client();

        for error in [
            client.ping(remote).await.unwrap_err(),
            client.find_node(remote, id(1)).await.unwrap_err(),
            client.get_peers(remote, info_hash(1)).await.unwrap_err(),
            client
                .get_peers_scrape(remote, info_hash(1))
                .await
                .unwrap_err(),
            client.sample_infohashes(remote, id(1)).await.unwrap_err(),
        ] {
            assert!(
                matches!(error, DhtRuntimeControlledQueryError::Refused(NotPublic(addr)) if addr == remote),
                "{error}"
            );
        }
        assert_eq!(runtime.registry.pending_count(), 0);
        assert_eq!(
            runtime.not_asked().snapshot(),
            NotAskedSnapshot {
                not_public: 5,
                ..NotAskedSnapshot::default()
            }
        );

        // The first that comes is a reply: those still go to where the query came from.
        here.send_to(&fixed_ping_query(b"aa"), runtime.local_addr())
            .await
            .unwrap();
        let mut bytes = [0; 1_024];
        let (length, _) = here.recv_from(&mut bytes).await.unwrap();
        let reply = KrpcMessage::decode_inbound(&bytes[..length]).unwrap();
        assert_eq!(reply.transaction_id.as_bytes(), b"aa");
        assert!(reply.response.is_some());
    }

    #[tokio::test]
    async fn raw_loopback_burst_allows_ten_then_sends_exact_go_201_and_releases_port() {
        const ALLOWED_TIDS: [[u8; 2]; 10] = [
            *b"A0", *b"A1", *b"A2", *b"A3", *b"A4", *b"A5", *b"A6", *b"A7", *b"A8", *b"A9",
        ];
        const DENIAL_WIRE: &[u8] = b"d1:eli201e17:too many requestse1:t2:L11:y1:re";

        let mut runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            query_timeout: Duration::from_secs(1),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let local_addr = runtime.local_addr();
        let local_id = runtime.local_id();
        let stats = runtime.inbound_stats();
        let discovery_stats = runtime.discovery_stats();
        let mut discovered = runtime
            .take_discovered_nodes()
            .expect("production discovery receiver");
        assert!(runtime.take_discovered_nodes().is_none());
        let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let peer_addr = peer.local_addr().unwrap();

        // Freeze only the Tokio clock. The raw nonblocking receive helper below
        // uses a wall-clock deadline, so this gate cannot accidentally refill
        // the one-token-per-second inbound bucket or auto-advance to a timeout.
        tokio::time::pause();

        for transaction_id in ALLOWED_TIDS {
            let wire = fixed_ping_query(&transaction_id);
            assert_eq!(peer.send_to(&wire, local_addr).await.unwrap(), wire.len());
        }

        let mut observed_tids = Vec::with_capacity(ALLOWED_TIDS.len());
        let mut buffer = [0; MAX_INBOUND_DATAGRAM_BYTES];
        for _ in ALLOWED_TIDS {
            let (length, source) = recv_raw_while_time_paused(&peer, &mut buffer).await;
            assert_eq!(source, SocketAddr::V4(local_addr));
            let message = KrpcMessage::decode_inbound(&buffer[..length]).unwrap();
            assert_eq!(message.message_type.as_bytes(), b"r");
            assert_eq!(message.response.as_ref().unwrap().id, local_id);
            assert!(message.error.is_none());
            observed_tids.push(message.transaction_id.as_bytes().to_vec());
        }
        observed_tids.sort();
        assert_eq!(
            observed_tids,
            ALLOWED_TIDS.into_iter().map(Vec::from).collect::<Vec<_>>()
        );
        assert_eq!(
            stats.snapshot(),
            DhtInboundStatsSnapshot {
                admitted: 10,
                ..DhtInboundStatsSnapshot::default()
            }
        );
        for _ in ALLOWED_TIDS {
            assert_eq!(
                discovered.recv().await,
                Some(RoutingNode {
                    id: NodeId::from_hex("0000000000000000000000000000000000000044").unwrap(),
                    addr: peer_addr,
                })
            );
        }
        assert_eq!(
            discovery_stats.snapshot(),
            DhtDiscoveryStats {
                offered: 10,
                queued: 10,
                full_dropped: 0,
                receiver_closed_dropped: 0,
            }
        );

        let denied_query = fixed_ping_query(b"L1");
        assert_eq!(
            peer.send_to(&denied_query, local_addr).await.unwrap(),
            denied_query.len()
        );
        let (length, source) = recv_raw_while_time_paused(&peer, &mut buffer).await;
        assert_eq!(source, SocketAddr::V4(local_addr));
        assert_eq!(&buffer[..length], DENIAL_WIRE);
        wait_for_rejection_sent_while_time_paused(&stats).await;
        assert_eq!(
            stats.snapshot(),
            DhtInboundStatsSnapshot {
                admitted: 10,
                denied_per_ip: 1,
                rejection_queued: 1,
                rejection_sent: 1,
                ..DhtInboundStatsSnapshot::default()
            }
        );
        assert_eq!(
            discovered.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );
        assert_eq!(
            discovery_stats.snapshot(),
            DhtDiscoveryStats {
                offered: 10,
                queued: 10,
                full_dropped: 0,
                receiver_closed_dropped: 0,
            }
        );

        tokio::time::resume();
        assert!(matches!(
            runtime.shutdown().await.unwrap(),
            DhtRuntimeExit::Shutdown
        ));
        assert_eq!(discovered.recv().await, None);
        assert_eq!(discovery_stats.snapshot().queued, 10);
        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn shared_socket_self_query_shutdown_and_weak_client_lifecycle() {
        let runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            query_timeout: Duration::from_secs(1),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let local_addr = runtime.local_addr();
        let local_id = runtime.local_id();
        let client = runtime.client();
        let health = runtime.health();

        assert_eq!(runtime.table().origin(), local_id);
        assert_eq!(client.local_addr(), local_addr);
        assert_eq!(health.snapshot().status(), DhtRuntimeHealthStatus::Up);
        assert_eq!(health.snapshot().last_response_ago, None);
        assert_eq!(
            client
                .admit(SocketAddr::V4(local_addr))
                .await
                .unwrap()
                .ping()
                .await
                .unwrap(),
            PingResult { id: local_id }
        );
        assert!(health.snapshot().last_response_ago.is_some());
        assert!(health.snapshot().last_success_ago.is_some());

        assert!(matches!(
            runtime.shutdown().await.unwrap(),
            DhtRuntimeExit::Shutdown
        ));
        assert_eq!(health.snapshot(), DhtRuntimeHealthSnapshot::default());
        assert_eq!(health.snapshot().status(), DhtRuntimeHealthStatus::Inactive);

        let stopped = client
            .admit(SocketAddr::V4(local_addr))
            .await
            .unwrap()
            .ping()
            .await;
        assert!(matches!(
            stopped,
            Err(DhtRuntimeControlledQueryError::Query(
                DhtClientError::QuerySend(QuerySendError::Register(RegisterError::RegistryClosed))
            ))
        ));
        assert_eq!(health.snapshot(), DhtRuntimeHealthSnapshot::default());

        let rebound = TokioIpv4UdpTransport::bind(local_addr).await.unwrap();
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn dropping_discovery_receiver_never_terminates_or_changes_runtime_replies() {
        let mut runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            query_timeout: Duration::from_secs(1),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let local_addr = runtime.local_addr();
        let client = runtime.client();
        let discovery_stats = runtime.discovery_stats();
        drop(
            runtime
                .take_discovered_nodes()
                .expect("production discovery receiver"),
        );

        assert_eq!(
            client
                .admit(SocketAddr::V4(local_addr))
                .await
                .unwrap()
                .ping()
                .await
                .unwrap(),
            PingResult {
                id: runtime.local_id()
            }
        );
        assert_eq!(
            discovery_stats.snapshot(),
            DhtDiscoveryStats {
                offered: 1,
                queued: 0,
                full_dropped: 0,
                receiver_closed_dropped: 1,
            }
        );
        assert!(matches!(
            runtime.shutdown().await.unwrap(),
            DhtRuntimeExit::Shutdown
        ));
        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn runtime_drop_closes_taken_discovery_receiver_while_stats_remain_readable() {
        let mut runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            query_timeout: Duration::from_secs(1),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let local_addr = runtime.local_addr();
        let stats = runtime.discovery_stats();
        let mut discovered = runtime
            .take_discovered_nodes()
            .expect("production discovery receiver");

        drop(runtime);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), discovered.recv())
                .await
                .expect("runtime abort closes discovery promptly"),
            None
        );
        assert_eq!(stats.snapshot(), DhtDiscoveryStats::default());
        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn drop_closes_registry_for_retained_weak_client() {
        let runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            query_timeout: Duration::from_secs(1),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let remote = SocketAddr::V4(runtime.local_addr());
        let local_addr = runtime.local_addr();
        let client = runtime.client();

        drop(runtime);
        tokio::task::yield_now().await;

        let rebound = tokio::time::timeout(
            Duration::from_secs(1),
            TokioIpv4UdpTransport::bind(local_addr),
        )
        .await
        .expect("aborted runtime task releases its socket promptly")
        .unwrap();
        assert_eq!(rebound.local_addr(), local_addr);

        assert!(matches!(
            client.admit(remote).await.unwrap().ping().await,
            Err(DhtRuntimeControlledQueryError::Query(
                DhtClientError::QuerySend(QuerySendError::Register(RegisterError::RegistryClosed))
            ))
        ));
    }

    #[tokio::test]
    async fn run_until_shutdown_ready_signal_joins_and_releases_owned_resources() {
        let mut runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            query_timeout: Duration::from_secs(1),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let local_addr = runtime.local_addr();
        let remote = SocketAddr::V4(local_addr);
        let client = runtime.client();
        let mut discovered = runtime
            .take_discovered_nodes()
            .expect("production discovery receiver");

        let future = runtime.run_until_shutdown(ready(()));
        assert_send(&future);
        assert!(matches!(future.await.unwrap(), DhtRuntimeExit::Shutdown));
        assert_eq!(discovered.recv().await, None);
        assert_registry_closed(&client, remote).await;

        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn run_until_shutdown_observes_natural_failure_and_panic_exactly() {
        let failed = DhtRuntimeExit::Failed(ReceiveDispatchError::Transport(
            TokioIpv4UdpError::ReceiveIo(std::io::Error::other(
                "synthetic runtime receive failure",
            )),
        ));
        let (runtime, client, registry, local_addr) =
            synthetic_runtime(async move { failed }).await;
        let remote = SocketAddr::V4(local_addr);
        let exit = runtime.run_until_shutdown(pending()).await.unwrap();
        match exit {
            DhtRuntimeExit::Failed(ReceiveDispatchError::Transport(
                TokioIpv4UdpError::ReceiveIo(error),
            )) => assert_eq!(error.to_string(), "synthetic runtime receive failure"),
            other => panic!("unexpected natural runtime exit: {other:?}"),
        }
        assert_eq!(registry.pending_count(), 0);
        assert_registry_closed(&client, remote).await;
        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);

        let (runtime, client, registry, local_addr) = synthetic_runtime(async {
            panic!("synthetic run_until_shutdown panic");
        })
        .await;
        let remote = SocketAddr::V4(local_addr);
        let join_error = runtime.run_until_shutdown(pending()).await.unwrap_err();
        assert!(join_error.is_panic());
        assert_eq!(
            join_error
                .into_panic()
                .downcast::<&'static str>()
                .map(|message| *message)
                .unwrap(),
            "synthetic run_until_shutdown panic"
        );
        assert_eq!(registry.pending_count(), 0);
        assert_registry_closed(&client, remote).await;
        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);

        let (runtime, client, registry, local_addr) =
            synthetic_runtime(async { pending::<DhtRuntimeExit>().await }).await;
        let remote = SocketAddr::V4(local_addr);
        runtime
            .task
            .as_ref()
            .expect("synthetic runtime task")
            .abort();
        let join_error = runtime.run_until_shutdown(pending()).await.unwrap_err();
        assert!(join_error.is_cancelled());
        assert_eq!(registry.pending_count(), 0);
        assert_registry_closed(&client, remote).await;
        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn run_until_shutdown_biases_equal_ready_signal_and_preserves_task_result() {
        let (finished_tx, finished_rx) = oneshot::channel();
        let failed = DhtRuntimeExit::Failed(ReceiveDispatchError::Transport(
            TokioIpv4UdpError::ReceiveIo(std::io::Error::other("equal-ready runtime failure")),
        ));
        let (runtime, _client, _registry, local_addr) = synthetic_runtime(async move {
            finished_tx.send(()).unwrap();
            failed
        })
        .await;
        finished_rx.await.unwrap();
        tokio::task::yield_now().await;

        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let shutdown = ReadyShutdownProbe {
            polled: Arc::clone(&polled),
            dropped: Arc::clone(&dropped),
        };
        let exit = runtime.run_until_shutdown(shutdown).await.unwrap();

        assert!(polled.load(Ordering::SeqCst));
        assert!(dropped.load(Ordering::SeqCst));
        match exit {
            DhtRuntimeExit::Failed(ReceiveDispatchError::Transport(
                TokioIpv4UdpError::ReceiveIo(error),
            )) => assert_eq!(error.to_string(), "equal-ready runtime failure"),
            other => panic!("unexpected equal-ready runtime exit: {other:?}"),
        }
        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn run_until_shutdown_drops_signal_future_before_joining_task() {
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let task_observer = Arc::clone(&dropped);
        let (runtime, _client, _registry, local_addr) = synthetic_runtime(async move {
            while !task_observer.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
            DhtRuntimeExit::Shutdown
        })
        .await;
        let shutdown = ReadyShutdownProbe {
            polled: Arc::clone(&polled),
            dropped: Arc::clone(&dropped),
        };

        let exit =
            tokio::time::timeout(Duration::from_secs(1), runtime.run_until_shutdown(shutdown))
                .await
                .expect("shutdown future is dropped before joining the task")
                .unwrap();
        assert!(matches!(exit, DhtRuntimeExit::Shutdown));
        assert!(polled.load(Ordering::SeqCst));
        assert!(dropped.load(Ordering::SeqCst));
        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn cancelling_run_until_shutdown_aborts_instead_of_detaching() {
        let (runtime, client, local_addr) = stubborn_runtime().await;
        let remote = SocketAddr::V4(local_addr);
        let mut future = Box::pin(runtime.run_until_shutdown(pending()));
        let first_poll = poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());

        drop(future);
        assert_registry_closed(&client, remote).await;
        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn cancelling_consuming_wait_and_shutdown_abort_instead_of_detaching() {
        for shutdown in [false, true] {
            let (runtime, client, local_addr) = stubborn_runtime().await;
            let remote = SocketAddr::V4(local_addr);

            if shutdown {
                let mut future = Box::pin(runtime.shutdown());
                let first_poll = poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await;
                assert!(first_poll.is_pending());
                drop(future);
            } else {
                let mut future = Box::pin(runtime.wait());
                let first_poll = poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await;
                assert!(first_poll.is_pending());
                drop(future);
            }

            tokio::task::yield_now().await;
            let rebound = tokio::time::timeout(
                Duration::from_secs(1),
                TokioIpv4UdpTransport::bind(local_addr),
            )
            .await
            .expect("cancelled consuming runtime future releases its socket promptly")
            .unwrap();
            assert_eq!(rebound.local_addr(), local_addr);

            assert!(matches!(
                client.admit(remote).await.unwrap().ping().await,
                Err(DhtRuntimeControlledQueryError::Query(
                    DhtClientError::QuerySend(QuerySendError::Register(
                        RegisterError::RegistryClosed
                    ))
                ))
            ));
        }
    }

    #[tokio::test]
    async fn pending_blackhole_query_closes_on_graceful_shutdown_and_drop() {
        for graceful in [true, false] {
            let PendingBlackhole {
                runtime,
                registry,
                retained_client,
                query,
                local_addr,
                remote,
                _blackhole,
            } = pending_blackhole_query().await;

            assert_eq!(registry.pending_count(), 1);
            if graceful {
                assert!(matches!(
                    runtime.shutdown().await.unwrap(),
                    DhtRuntimeExit::Shutdown
                ));
            } else {
                drop(runtime);
            }

            assert!(matches!(
                query.await.unwrap(),
                Err(DhtRuntimeControlledQueryError::Query(
                    DhtClientError::RegistryClosed
                ))
            ));
            assert_eq!(registry.pending_count(), 0);
            assert_registry_closed(&retained_client, remote).await;

            let rebound = rebind_after_task_drop(local_addr).await;
            assert_eq!(rebound.local_addr(), local_addr);
        }
    }

    #[tokio::test]
    async fn task_panic_closes_pending_query_registry_and_socket() {
        let registry = TransactionRegistry::default();
        let local_id = NodeId::ZERO;
        let table = KTable::new(local_id);
        let transport = TokioIpv4UdpTransport::bind_loopback().await.unwrap();
        let local_addr = transport.local_addr();
        let (receiver, sender) = transport.into_parts();
        let client = DhtRuntimeClient::new(
            local_id,
            &registry,
            Duration::from_secs(1),
            QueryWayOut::new(sender.downgrade(), Reach::Anybody),
        );
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let (panic_tx, panic_rx) = oneshot::channel();
        let task_registry = registry.clone();
        let task: JoinHandle<DhtRuntimeExit> = tokio::spawn(async move {
            let _registry_guard = RegistryCloseGuard(task_registry);
            let socket_owners = (receiver, sender);
            panic_rx.await.expect("panic trigger remains live");
            let _ = &socket_owners;
            panic!("synthetic DHT runtime task panic");
        });
        let (discovery_stats, discovered_nodes) = empty_discovery_state();
        let runtime = DhtRuntime {
            local_addr,
            local_id,
            table,
            client: client.clone(),
            registry: registry.clone(),
            inbound_stats: DhtInboundStats::new(),
            discovery_stats,
            discovered_nodes,
            shutdown_tx,
            task: Some(task),
        };

        let blackhole = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote = blackhole.local_addr().unwrap();
        let query_client = client.clone();
        let query =
            tokio::spawn(async move { query_client.admit(remote).await.unwrap().ping().await });
        receive_blackhole_query(&blackhole).await;
        wait_for_pending(&registry, 1).await;

        panic_tx.send(()).unwrap();
        let join_error = runtime.wait().await.unwrap_err();
        assert_eq!(classify_join_error(&join_error), "panic");
        assert!(matches!(
            query.await.unwrap(),
            Err(DhtRuntimeControlledQueryError::Query(
                DhtClientError::RegistryClosed
            ))
        ));
        assert_eq!(registry.pending_count(), 0);
        assert_registry_closed(&client, remote).await;

        let rebound = rebind_after_task_drop(local_addr).await;
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[test]
    fn runtime_public_error_surfaces_remain_exhaustive() {
        let _: fn(DhtRuntimeStartError) -> &'static str = classify_start_error;
        let _: fn(DhtRuntimeExit) -> &'static str = classify_runtime_exit;
        let _: fn(DhtRuntimeClientError) -> &'static str = classify_client_error;
        let _: fn(DhtRuntimeControlledQueryError) -> &'static str = classify_controlled_query_error;
        let _: fn(&JoinError) -> &'static str = classify_join_error;

        assert_eq!(classify_runtime_exit(DhtRuntimeExit::Shutdown), "shutdown");
    }

    fn classify_start_error(error: DhtRuntimeStartError) -> &'static str {
        match error {
            DhtRuntimeStartError::LocalId(_) => "local_id",
            DhtRuntimeStartError::TokenSecret(_) => "token_secret",
            DhtRuntimeStartError::Transport(_) => "transport",
        }
    }

    fn classify_runtime_exit(exit: DhtRuntimeExit) -> &'static str {
        match exit {
            DhtRuntimeExit::Shutdown => "shutdown",
            DhtRuntimeExit::Failed(_) => "failed",
        }
    }

    fn classify_client_error(error: DhtRuntimeClientError) -> &'static str {
        match error {
            DhtClientError::QuerySend(error) => match error {
                QuerySendError::Register(_) => "query_register",
                QuerySendError::Encode(_) => "query_encode",
                QuerySendError::Transport(error) => match error {
                    TokioIpv4UdpWeakSendError::Stopped => "transport_stopped",
                    TokioIpv4UdpWeakSendError::Transport(_) => "transport_live",
                },
            },
            DhtClientError::RemoteError { .. } => "remote",
            DhtClientError::MissingReturnBody { .. } => "missing_return",
            DhtClientError::MissingErrorBody { .. } => "missing_error",
            DhtClientError::MissingScrapeBloomFilters { .. } => "missing_blooms",
            DhtClientError::Timeout => "timeout",
            DhtClientError::RegistryClosed => "registry_closed",
        }
    }

    fn classify_controlled_query_error(error: DhtRuntimeControlledQueryError) -> &'static str {
        match error {
            DhtRuntimeControlledQueryError::Admission(error) => match error {
                DhtRateLimitWaitError::Cancelled => "admission_cancelled",
                DhtRateLimitWaitError::WouldExceedDeadline => "admission_deadline",
            },
            DhtRuntimeControlledQueryError::Refused(_) => "refused",
            DhtRuntimeControlledQueryError::Query(error) => classify_client_error(error),
        }
    }

    fn classify_join_error(error: &JoinError) -> &'static str {
        if error.is_panic() {
            "panic"
        } else if error.is_cancelled() {
            "cancelled"
        } else {
            "unknown"
        }
    }

    struct PendingBlackhole {
        runtime: DhtRuntime,
        registry: TransactionRegistry<CryptoTransactionIdIssuer>,
        retained_client: DhtRuntimeClient,
        query: JoinHandle<Result<PingResult, DhtRuntimeControlledQueryError>>,
        local_addr: SocketAddrV4,
        remote: SocketAddr,
        _blackhole: UdpSocket,
    }

    async fn pending_blackhole_query() -> PendingBlackhole {
        let runtime = DhtRuntime::start(DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            reach: Reach::Anybody,
            query_timeout: Duration::from_secs(60),
            ..DhtRuntimeConfig::default()
        })
        .await
        .unwrap();
        let local_addr = runtime.local_addr();
        let registry = runtime.registry.clone();
        let retained_client = runtime.client();
        let blackhole = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote = blackhole.local_addr().unwrap();
        let query_client = runtime.client();
        let query =
            tokio::spawn(async move { query_client.admit(remote).await.unwrap().ping().await });

        receive_blackhole_query(&blackhole).await;
        wait_for_pending(&registry, 1).await;

        PendingBlackhole {
            runtime,
            registry,
            retained_client,
            query,
            local_addr,
            remote,
            _blackhole: blackhole,
        }
    }

    async fn receive_blackhole_query(blackhole: &UdpSocket) {
        let mut buffer = [0; MAX_INBOUND_DATAGRAM_BYTES];
        let (length, _) =
            tokio::time::timeout(Duration::from_secs(1), blackhole.recv_from(&mut buffer))
                .await
                .expect("runtime client sends to blackhole promptly")
                .unwrap();
        assert!(length > 0);
    }

    fn fixed_ping_query(transaction_id: &[u8]) -> Vec<u8> {
        KrpcMessage {
            transaction_id: ByteString::new(transaction_id),
            message_type: ByteString::new(b"q"),
            query: ByteString::new(b"ping"),
            args: Some(MessageArgs {
                id: NodeId::from_hex("0000000000000000000000000000000000000044").unwrap(),
                info_hash: None,
                target: None,
                token: ByteString::default(),
                port: None,
                implied_port: false,
                want: None,
                no_seed: 0,
                scrape: 0,
            }),
            response: None,
            error: None,
            observed_addr: None,
            read_only: false,
            client_id: ByteString::default(),
        }
        .encode()
        .unwrap()
    }

    async fn recv_raw_while_time_paused(
        socket: &UdpSocket,
        buffer: &mut [u8],
    ) -> (usize, SocketAddr) {
        let deadline = WallInstant::now() + Duration::from_secs(5);
        loop {
            match socket.try_recv_from(buffer) {
                Ok(received) => return received,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        WallInstant::now() < deadline,
                        "raw loopback reply did not arrive before wall-clock deadline"
                    );
                    tokio::task::yield_now().await;
                }
                Err(error) => panic!("raw loopback receive failed: {error}"),
            }
        }
    }

    async fn wait_for_rejection_sent_while_time_paused(stats: &DhtInboundStats) {
        let deadline = WallInstant::now() + Duration::from_secs(5);
        loop {
            if stats.snapshot().rejection_sent == 1 {
                return;
            }
            assert!(
                WallInstant::now() < deadline,
                "rejection send counter did not settle before wall-clock deadline"
            );
            tokio::task::yield_now().await;
        }
    }

    async fn wait_for_pending(
        registry: &TransactionRegistry<CryptoTransactionIdIssuer>,
        expected: usize,
    ) {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if registry.pending_count() == expected {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("registry reaches expected pending cardinality");
    }

    async fn assert_registry_closed(client: &DhtRuntimeClient, remote: SocketAddr) {
        assert!(matches!(
            client.admit(remote).await.unwrap().ping().await,
            Err(DhtRuntimeControlledQueryError::Query(
                DhtClientError::QuerySend(QuerySendError::Register(RegisterError::RegistryClosed))
            ))
        ));
    }

    async fn rebind_after_task_drop(local_addr: SocketAddrV4) -> TokioIpv4UdpTransport {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                match TokioIpv4UdpTransport::bind(local_addr).await {
                    Ok(transport) => return transport,
                    Err(TokioIpv4UdpError::Bind(error))
                        if error.kind() == std::io::ErrorKind::AddrInUse =>
                    {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => panic!("unexpected rebind failure: {error}"),
                }
            }
        })
        .await
        .expect("runtime task releases its socket promptly")
    }

    fn empty_discovery_state() -> (DhtDiscoveryStatsHandle, Option<DhtDiscoveryReceiver>) {
        let (sender, receiver) = dht_discovery_channel(NonZeroUsize::new(1).expect("nonzero"));
        let stats = sender.stats_handle();
        drop(sender);
        (stats, Some(receiver))
    }

    fn assert_send<T: Send>(_: &T) {}

    struct ReadyShutdownProbe {
        polled: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
    }

    impl Future for ReadyShutdownProbe {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.polled.store(true, Ordering::SeqCst);
            Poll::Ready(())
        }
    }

    impl Drop for ReadyShutdownProbe {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    async fn synthetic_runtime<F>(
        task_future: F,
    ) -> (
        DhtRuntime,
        DhtRuntimeClient,
        TransactionRegistry<CryptoTransactionIdIssuer>,
        SocketAddrV4,
    )
    where
        F: Future<Output = DhtRuntimeExit> + Send + 'static,
    {
        let local_id = NodeId::ZERO;
        let table = KTable::new(local_id);
        let registry = TransactionRegistry::default();
        let transport = TokioIpv4UdpTransport::bind_loopback().await.unwrap();
        let local_addr = transport.local_addr();
        let (receiver, sender) = transport.into_parts();
        let client = DhtRuntimeClient::new(
            local_id,
            &registry,
            Duration::from_secs(1),
            QueryWayOut::new(sender.downgrade(), Reach::Anybody),
        );
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let task_registry = registry.clone();
        let task = tokio::spawn(async move {
            let _registry_guard = RegistryCloseGuard(task_registry);
            let socket_owners = (receiver, sender);
            let exit = task_future.await;
            drop(socket_owners);
            exit
        });
        let (discovery_stats, discovered_nodes) = empty_discovery_state();

        (
            DhtRuntime {
                local_addr,
                local_id,
                table,
                client: client.clone(),
                registry: registry.clone(),
                inbound_stats: DhtInboundStats::new(),
                discovery_stats,
                discovered_nodes,
                shutdown_tx,
                task: Some(task),
            },
            client,
            registry,
            local_addr,
        )
    }

    async fn stubborn_runtime() -> (DhtRuntime, DhtRuntimeClient, SocketAddrV4) {
        let local_id = NodeId::ZERO;
        let table = KTable::new(local_id);
        let registry = TransactionRegistry::default();
        let transport = TokioIpv4UdpTransport::bind_loopback().await.unwrap();
        let local_addr = transport.local_addr();
        let (receiver, sender) = transport.into_parts();
        let client = DhtRuntimeClient::new(
            local_id,
            &registry,
            Duration::from_secs(1),
            QueryWayOut::new(sender.downgrade(), Reach::Anybody),
        );
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            let socket_owners = (receiver, sender);
            pending::<()>().await;
            drop(socket_owners);
            DhtRuntimeExit::Shutdown
        });
        let (discovery_stats, discovered_nodes) = empty_discovery_state();

        (
            DhtRuntime {
                local_addr,
                local_id,
                table,
                client: client.clone(),
                registry,
                inbound_stats: DhtInboundStats::new(),
                discovery_stats,
                discovered_nodes,
                shutdown_tx,
                task: Some(task),
            },
            client,
            local_addr,
        )
    }

    async fn stopped_runtime_client() -> (
        DhtRuntimeClient,
        TransactionRegistry<CryptoTransactionIdIssuer>,
        SocketAddr,
    ) {
        let registry = TransactionRegistry::default();
        let transport = TokioIpv4UdpTransport::bind_loopback().await.unwrap();
        let remote = SocketAddr::V4(transport.local_addr());
        let (receiver, sender) = transport.into_parts();
        let client = DhtRuntimeClient::new(
            id(9),
            &registry,
            Duration::from_secs(4),
            QueryWayOut::new(sender.downgrade(), Reach::Anybody),
        );
        drop(receiver);
        drop(sender);
        (client, registry, remote)
    }

    fn id(byte: u8) -> NodeId {
        NodeId::from([byte; 20])
    }

    fn info_hash(byte: u8) -> InfoHash {
        InfoHash::from([byte; 20])
    }
}
