//! Go's recorded server behaviour and the life of the DHT supervisor, on the
//! loop that the runtime runs.

use std::collections::VecDeque;
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::fs::File;
use std::future::{pending, ready, Future};
use std::io::{self, BufRead, BufReader, Write};
use std::net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::NonZeroUsize;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bitmagnet_dht::{
    ByteString, DatagramReceiver, DatagramSender, DhtConcurrentSupervisor,
    DhtConcurrentSupervisorExit, DhtDispatcher, DhtInboundAdmissionPolicy,
    DhtInboundRateLimitDenial, DhtInboundStats, DhtInboundStatsSnapshot, DhtResponder,
    DhtResponderLookup, DhtResponderSample, DhtResponderTable, KTable, KTableCommand,
    KTableHashPeer, KrpcError, KrpcMessage, MessageArgs, MessageReturn, NodeId,
    ReceiveDispatchError, ReceivedDatagram, RoutingNode, RoutingPutResult, TransactionId,
    TransactionIdIssuer, TransactionIdSourceError, TransactionRegistry, TransactionWaitOutcome,
    MAX_INBOUND_DATAGRAM_BYTES,
};
use serde::Deserialize;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// Far more than any step needs. It only ends a test that would hang.
const LIMIT: Duration = Duration::from_secs(30);

/// So many receives in a row that fail end the supervisor.
const GONE_AFTER: usize = 5;

const TOKEN_SECRET: [u8; 20] = [0x5a; 20];

const RUNTIME_BRIDGE_FIXTURE_IDS: [&str; 12] = [
    "ping_success_empty_tid_mixed_fields",
    "find_node_populated_mapped_source",
    "get_peers_found_values_token",
    "get_peers_miss_nodes_token",
    "announce_peer_valid_mutates_before_send",
    "sample_infohashes_populated_scoped_source",
    "unknown_method_204",
    "missing_args_precedes_unknown_203",
    "unsorted_duplicate_query_decode",
    "announce_send_transport_failure_mutation_survives",
    "receive_transport_error_panics",
    "overreported_length_panics",
];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BridgeFixture {
    id: String,
    subsystem: String,
    runtime: BridgeRuntime,
    input: BridgeInput,
    expected: BridgeExpected,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BridgeRuntime {
    int_bits: u32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BridgeInput {
    wire_hex: String,
    source: BridgeAddr,
    config: BridgeConfig,
    table: BridgeTableScript,
    socket: BridgeSocketScript,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BridgeConfig {
    node_id: NodeId,
    token_secret_hex: String,
    sample_info_hashes_interval: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BridgeSocketScript {
    receive_kind: String,
    send_kind: String,
    reported_length: usize,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BridgeExpected {
    classification: String,
    go_terminal: String,
    rust_terminal: String,
    receive_calls: usize,
    responder_calls: usize,
    responder_input_exact: bool,
    send_calls: usize,
    destination_present: bool,
    destination: BridgeAddr,
    wire_present: bool,
    wire_hex: String,
    continuation_receive_entered: bool,
    send_after_responder_return: bool,
    send_failure_logged: bool,
    send_failure_identity_exact: bool,
    receive_panic_retains_transport: bool,
    panic_class: String,
    table_calls: Vec<BridgeTableCall>,
    state: BridgeExpectedState,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct BridgeExpectedState {
    before: Vec<BridgePutHash>,
    #[serde(rename = "atSend")]
    at_send: Vec<BridgePutHash>,
    after: Vec<BridgePutHash>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BridgeTableScript {
    closest_nodes: Vec<BridgeNode>,
    lookup_found: bool,
    lookup_hash_id: String,
    lookup_peers: Vec<BridgeAddr>,
    lookup_closest_nodes: Vec<BridgeNode>,
    sample_hashes: Vec<bitmagnet_dht::InfoHash>,
    sample_nodes: Vec<BridgeNode>,
    sample_total_hashes: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct BridgeAddr {
    ip: String,
    port: u16,
    scope: u32,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct BridgeNode {
    id: NodeId,
    addr: BridgeAddr,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BridgeTableCall {
    method: String,
    id: String,
    command_count: usize,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BridgePutHash {
    id: bitmagnet_dht::InfoHash,
    peers: Vec<BridgeAddr>,
    options_count: usize,
}

#[derive(Clone, Debug)]
struct Sentinel(Arc<()>);

impl Display for Sentinel {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("supervisor sentinel")
    }
}

impl Error for Sentinel {}

struct Issuer(VecDeque<TransactionId>);

impl TransactionIdIssuer for Issuer {
    fn issue(&mut self) -> Result<TransactionId, TransactionIdSourceError> {
        self.0
            .pop_front()
            .ok_or_else(|| TransactionIdSourceError::new("scripted issuer exhausted"))
    }
}

#[derive(Clone)]
struct Packet {
    wire: Vec<u8>,
    source: SocketAddr,
    reported: Option<usize>,
}

/// What the scripted socket saw.
#[derive(Default)]
struct Observations {
    /// Calls of `receive`, also those that the supervisor gave up again.
    receive_calls: usize,
    /// Datagrams and receive errors that the supervisor took.
    taken: usize,
    receive_cancellations: usize,
    sends: Vec<Sent>,
    send_completions: usize,
    send_cancellations: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Sent {
    destination: SocketAddr,
    wire: Vec<u8>,
    /// The announcements that the table had taken when the send began.
    puts: Vec<BridgePutHash>,
}

struct QueueReceiver {
    packets: mpsc::UnboundedReceiver<Result<Packet, Sentinel>>,
    observations: Arc<Mutex<Observations>>,
}

/// Belongs to the future of one call, and counts how that call ended.
struct Call {
    observations: Arc<Mutex<Observations>>,
    has_ended: bool,
    count: fn(&mut Observations, has_ended: bool),
}

impl Call {
    fn begin(
        observations: &Arc<Mutex<Observations>>,
        count: fn(&mut Observations, has_ended: bool),
    ) -> Self {
        Self {
            observations: Arc::clone(observations),
            has_ended: false,
            count,
        }
    }

    /// Takes all of it, as a future that only sets a field would leave the rest behind.
    fn end(mut self) {
        self.has_ended = true;
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        (self.count)(&mut self.observations.lock().unwrap(), self.has_ended);
    }
}

impl DatagramReceiver for QueueReceiver {
    type Error = Sentinel;

    fn receive<'a>(
        &'a mut self,
        buffer: &'a mut [u8],
    ) -> Pin<Box<dyn Future<Output = Result<ReceivedDatagram, Self::Error>> + Send + 'a>> {
        self.observations.lock().unwrap().receive_calls += 1;
        let call = Call::begin(&self.observations, |observations, has_ended| {
            if has_ended {
                observations.taken += 1;
            } else {
                observations.receive_cancellations += 1;
            }
        });
        Box::pin(async move {
            let packet = self
                .packets
                .recv()
                .await
                .expect("the test keeps its end of the socket");
            call.end();
            let packet = packet?;
            let copied = packet.wire.len().min(buffer.len());
            buffer[..copied].copy_from_slice(&packet.wire[..copied]);
            Ok(ReceivedDatagram {
                length: packet.reported.unwrap_or(packet.wire.len()),
                source: packet.source,
            })
        })
    }
}

enum SendAction {
    Fail(Sentinel),
    Pending,
    Gate(oneshot::Receiver<()>),
    PanicConstruction(&'static str),
    PanicPoll(&'static str),
}

/// Follows the script, and once that is used up sends without trouble.
#[derive(Clone)]
struct QueueSender {
    actions: Arc<Mutex<VecDeque<SendAction>>>,
    observations: Arc<Mutex<Observations>>,
    bridge_table: Option<Arc<Mutex<BridgeObserved>>>,
}

impl DatagramSender for QueueSender {
    type Error = Sentinel;

    fn send<'a>(
        &'a mut self,
        destination: SocketAddr,
        datagram: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
        let action = self.actions.lock().unwrap().pop_front();
        let puts = self
            .bridge_table
            .as_ref()
            .map(|table| table.lock().unwrap().put_hashes.clone())
            .unwrap_or_default();
        self.observations.lock().unwrap().sends.push(Sent {
            destination,
            wire: datagram.to_vec(),
            puts,
        });
        if let Some(SendAction::PanicConstruction(message)) = action {
            panic!("{message}");
        }
        let call = Call::begin(&self.observations, |observations, has_ended| {
            if has_ended {
                observations.send_completions += 1;
            } else {
                observations.send_cancellations += 1;
            }
        });
        Box::pin(async move {
            let result = match action {
                None => Ok(()),
                Some(SendAction::Fail(error)) => Err(error),
                Some(SendAction::Pending) => pending().await,
                Some(SendAction::Gate(release)) => {
                    release.await.expect("the test opens the gate");
                    Ok(())
                }
                Some(SendAction::PanicPoll(message)) => panic!("{message}"),
                Some(SendAction::PanicConstruction(_)) => {
                    unreachable!("a panic at construction has no future")
                }
            };
            call.end();
            result
        })
    }
}

struct AdmitAll;

impl DhtInboundAdmissionPolicy for AdmitAll {
    fn admit(&self, _source: SocketAddr) -> Result<(), DhtInboundRateLimitDenial> {
        Ok(())
    }
}

type Exit = DhtConcurrentSupervisorExit<Sentinel>;

/// The supervisor as a task of its own, as the runtime runs it, on a scripted
/// socket.
struct Running {
    packets: mpsc::UnboundedSender<Result<Packet, Sentinel>>,
    observations: Arc<Mutex<Observations>>,
    stats: DhtInboundStats,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<Exit>,
}

impl Running {
    fn start<T: DhtResponderTable + 'static>(
        registry: TransactionRegistry<Issuer>,
        table: T,
        actions: impl IntoIterator<Item = SendAction>,
    ) -> Self {
        let responder = DhtResponder::with_token_secret(table, TOKEN_SECRET, 300);
        Self::start_bridged(registry, responder, actions, None)
    }

    fn start_bridged<T: DhtResponderTable + 'static>(
        registry: TransactionRegistry<Issuer>,
        responder: DhtResponder<T>,
        actions: impl IntoIterator<Item = SendAction>,
        bridge_table: Option<Arc<Mutex<BridgeObserved>>>,
    ) -> Self {
        let (packets, observations, mut supervisor) =
            supervisor(registry, responder, actions, bridge_table);
        let stats = supervisor.inbound_stats();
        let (shutdown, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            supervisor
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        Self {
            packets,
            observations,
            stats,
            shutdown,
            task,
        }
    }

    fn receive(&self, packet: Result<Packet, Sentinel>) {
        self.packets
            .send(packet)
            .expect("supervisor still receives");
    }

    fn see<R>(&self, read: impl FnOnce(&Observations) -> R) -> R {
        read(&self.observations.lock().unwrap())
    }

    async fn until(&self, what: &str, condition: impl Fn(&Observations) -> bool) {
        tokio::time::timeout(LIMIT, async {
            while !self.see(&condition) {
                // Not only a turn for the others: a paused clock moves when everybody waits.
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("never happened: {what}"));
    }

    /// Feed one query and give back the reply that it gets.
    async fn answer(&self, query: Packet) -> KrpcMessage {
        let before = self.see(|observations| observations.sends.len());
        self.receive(Ok(query));
        self.until("one more finished reply", |observations| {
            observations.send_completions > before
        })
        .await;
        self.see(|observations| {
            assert_eq!(observations.sends.len(), before + 1, "one query, one reply");
            KrpcMessage::decode_inbound(&observations.sends[before].wire).unwrap()
        })
    }

    /// Each receive ends like this one, until the supervisor gives up.
    async fn end_after_failed_receives(
        self,
        failed: Result<Packet, Sentinel>,
    ) -> ReceiveDispatchError<Sentinel> {
        for _ in 0..GONE_AFTER {
            self.receive(failed.clone());
        }
        let exit = tokio::time::timeout(LIMIT, self.task)
            .await
            .expect("the supervisor ends")
            .expect("the supervisor does not panic");
        let DhtConcurrentSupervisorExit::Failed(error) = exit else {
            panic!("nobody has told it to stop")
        };
        error
    }

    /// The supervisor ends because it is told to.
    async fn stop(self) {
        let Self {
            packets,
            shutdown,
            task,
            ..
        } = self;
        shutdown.send(()).expect("supervisor still runs");
        let exit = tokio::time::timeout(LIMIT, task)
            .await
            .expect("the supervisor stops")
            .expect("the supervisor does not panic");
        assert!(matches!(exit, DhtConcurrentSupervisorExit::Shutdown));
        drop(packets);
    }
}

type Scripted<T> = (
    mpsc::UnboundedSender<Result<Packet, Sentinel>>,
    Arc<Mutex<Observations>>,
    DhtConcurrentSupervisor<QueueReceiver, QueueSender, Issuer, T>,
);

fn supervisor<T: DhtResponderTable>(
    registry: TransactionRegistry<Issuer>,
    responder: DhtResponder<T>,
    actions: impl IntoIterator<Item = SendAction>,
    bridge_table: Option<Arc<Mutex<BridgeObserved>>>,
) -> Scripted<T> {
    let (packets, inbox) = mpsc::unbounded_channel();
    let observations = Arc::new(Mutex::new(Observations::default()));
    let supervisor = DhtConcurrentSupervisor::new(
        QueueReceiver {
            packets: inbox,
            observations: Arc::clone(&observations),
        },
        registry,
        QueueSender {
            actions: Arc::new(Mutex::new(actions.into_iter().collect())),
            observations: Arc::clone(&observations),
            bridge_table,
        },
        DhtDispatcher::from_responder(responder),
        AdmitAll,
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(1).unwrap(),
    );
    (packets, observations, supervisor)
}

fn no_queries() -> TransactionRegistry<Issuer> {
    TransactionRegistry::new(Issuer(VecDeque::new()))
}

fn id(last: u8) -> NodeId {
    let mut bytes = [0; 20];
    bytes[19] = last;
    NodeId::from_slice(&bytes).unwrap()
}

fn source() -> SocketAddr {
    "192.0.2.1:6881".parse().unwrap()
}

fn args() -> MessageArgs {
    MessageArgs {
        id: id(2),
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

fn message(
    transaction_id: &[u8],
    message_type: &[u8],
    method: &[u8],
    args: Option<MessageArgs>,
) -> KrpcMessage {
    KrpcMessage {
        transaction_id: ByteString::new(transaction_id),
        message_type: ByteString::new(message_type),
        query: ByteString::new(method),
        args,
        response: None,
        error: None,
        observed_addr: None,
        read_only: false,
        client_id: ByteString::default(),
    }
}

fn empty_return(local_id: NodeId) -> MessageReturn {
    MessageReturn {
        id: local_id,
        nodes: None,
        nodes6: None,
        token: None,
        values: None,
        interval: None,
        num: None,
        samples: None,
        seeders_bloom: None,
        peers_bloom: None,
    }
}

fn packet(message: KrpcMessage) -> Packet {
    Packet {
        wire: message.encode().unwrap(),
        source: source(),
        reported: None,
    }
}

#[derive(Default)]
struct BridgeObserved {
    calls: Vec<BridgeTableCall>,
    put_hashes: Vec<BridgePutHash>,
}

#[derive(Clone)]
struct BridgeTable {
    origin: NodeId,
    script: BridgeTableScript,
    observed: Arc<Mutex<BridgeObserved>>,
}

impl BridgeTable {
    fn new(origin: NodeId, script: BridgeTableScript) -> Self {
        Self {
            origin,
            script,
            observed: Arc::new(Mutex::new(BridgeObserved::default())),
        }
    }

    fn calls(&self) -> Vec<BridgeTableCall> {
        self.observed.lock().unwrap().calls.clone()
    }

    fn put_hashes(&self) -> Vec<BridgePutHash> {
        self.observed.lock().unwrap().put_hashes.clone()
    }

    fn record_call(&self, method: &str, id: String, command_count: usize) {
        self.observed.lock().unwrap().calls.push(BridgeTableCall {
            method: method.to_owned(),
            id,
            command_count,
        });
    }
}

impl DhtResponderTable for BridgeTable {
    fn origin(&self) -> NodeId {
        self.origin
    }

    fn closest_nodes(&self, id: NodeId) -> Vec<RoutingNode> {
        self.record_call("GetClosestNodes", id.to_hex(), 0);
        self.script
            .closest_nodes
            .iter()
            .map(bridge_routing_node)
            .collect()
    }

    fn get_hash_or_closest_nodes(&self, id: bitmagnet_dht::InfoHash) -> DhtResponderLookup {
        self.record_call("GetHashOrClosestNodes", id.to_string(), 0);
        if self.script.lookup_found {
            assert_eq!(
                self.script
                    .lookup_hash_id
                    .parse::<bitmagnet_dht::InfoHash>()
                    .expect("bridge lookup hash ID"),
                id,
                "bridge lookup hash identity"
            );
            DhtResponderLookup::Found {
                peers: self
                    .script
                    .lookup_peers
                    .iter()
                    .map(|addr| KTableHashPeer {
                        addr: bridge_socket_addr(addr),
                    })
                    .collect(),
            }
        } else {
            assert!(self.script.lookup_hash_id.is_empty());
            assert!(self.script.lookup_peers.is_empty());
            DhtResponderLookup::ClosestNodes(
                self.script
                    .lookup_closest_nodes
                    .iter()
                    .map(bridge_routing_node)
                    .collect(),
            )
        }
    }

    fn batch_command(&self, commands: &[KTableCommand]) {
        self.record_call("BatchCommand", String::new(), commands.len());
        let mut observed = self.observed.lock().unwrap();
        for command in commands {
            let KTableCommand::PutHash { id, peers } = command else {
                panic!("bridge responder emitted a non-PutHash command: {command:?}")
            };
            observed.put_hashes.push(BridgePutHash {
                id: *id,
                peers: peers
                    .iter()
                    .map(|peer| bridge_fixture_addr(peer.addr))
                    .collect(),
                options_count: 0,
            });
        }
    }

    fn sample_hashes_and_nodes(&self) -> DhtResponderSample {
        self.record_call("SampleHashesAndNodes", String::new(), 0);
        DhtResponderSample {
            hashes: self.script.sample_hashes.clone(),
            nodes: self
                .script
                .sample_nodes
                .iter()
                .map(bridge_routing_node)
                .collect(),
            total_hashes: self.script.sample_total_hashes,
        }
    }
}

fn json_lines<T: for<'de> Deserialize<'de>>(name: &str) -> Vec<T> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../testdata/parity/dht")
        .join(name);
    BufReader::new(File::open(path).expect("recorded Go rows"))
        .lines()
        .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
        .collect()
}

fn bridge_socket_addr(value: &BridgeAddr) -> SocketAddr {
    let ip: IpAddr = value.ip.parse().expect("nonempty bridge IP address");
    match ip {
        IpAddr::V4(ip) => {
            assert_eq!(value.scope, 0, "IPv4 bridge address scope");
            SocketAddr::V4(SocketAddrV4::new(ip, value.port))
        }
        IpAddr::V6(ip) => SocketAddr::V6(SocketAddrV6::new(ip, value.port, 0, value.scope)),
    }
}

fn bridge_fixture_addr(value: SocketAddr) -> BridgeAddr {
    match value {
        SocketAddr::V4(value) => BridgeAddr {
            ip: value.ip().to_string(),
            port: value.port(),
            scope: 0,
        },
        SocketAddr::V6(value) => BridgeAddr {
            ip: value.ip().to_string(),
            port: value.port(),
            scope: value.scope_id(),
        },
    }
}

fn bridge_routing_node(value: &BridgeNode) -> RoutingNode {
    RoutingNode {
        id: value.id,
        addr: bridge_socket_addr(&value.addr),
    }
}

fn assert_bridge_addr(value: &BridgeAddr, allow_absent: bool, fixture_id: &str) {
    let BridgeAddr { ip, port, scope } = value;
    if ip.is_empty() {
        assert!(allow_absent, "{fixture_id}: empty present address");
        assert_eq!((*port, *scope), (0, 0), "{fixture_id}: absent address");
        return;
    }
    let parsed: IpAddr = ip.parse().expect("bridge fixture IP address");
    if parsed.is_ipv4() {
        assert_eq!(*scope, 0, "{fixture_id}: IPv4 scope");
    }
    let projected = bridge_fixture_addr(bridge_socket_addr(value));
    assert_eq!(&projected, value, "{fixture_id}: address projection");
}

fn assert_bridge_node(value: &BridgeNode, fixture_id: &str) {
    let BridgeNode { id, addr } = value;
    assert_eq!(
        NodeId::from_hex(&id.to_hex()).unwrap(),
        *id,
        "{fixture_id}: node ID"
    );
    assert_bridge_addr(addr, false, fixture_id);
}

fn assert_bridge_call(value: &BridgeTableCall, fixture_id: &str) {
    let BridgeTableCall {
        method,
        id,
        command_count,
    } = value;
    match method.as_str() {
        "GetClosestNodes" | "GetHashOrClosestNodes" => {
            NodeId::from_hex(id).expect("bridge table-call ID");
            assert_eq!(*command_count, 0, "{fixture_id}: lookup command count");
        }
        "BatchCommand" => {
            assert!(id.is_empty(), "{fixture_id}: batch ID");
            assert_eq!(*command_count, 1, "{fixture_id}: batch command count");
        }
        "SampleHashesAndNodes" => {
            assert!(id.is_empty(), "{fixture_id}: sample ID");
            assert_eq!(*command_count, 0, "{fixture_id}: sample command count");
        }
        other => panic!("{fixture_id}: unknown table method {other}"),
    }
}

fn assert_bridge_put(value: &BridgePutHash, fixture_id: &str) {
    let BridgePutHash {
        id,
        peers,
        options_count,
    } = value;
    assert_eq!(
        id.to_string().parse::<bitmagnet_dht::InfoHash>().unwrap(),
        *id,
        "{fixture_id}: put ID"
    );
    assert_eq!(*options_count, 0, "{fixture_id}: put options");
    for peer in peers {
        assert_bridge_addr(peer, false, fixture_id);
    }
}

fn assert_bridge_fixture_contract(fixture: &BridgeFixture) {
    let BridgeFixture {
        id,
        subsystem,
        runtime,
        input,
        expected,
    } = fixture;
    assert_eq!(subsystem, "dht_runtime_bridge", "{id}: subsystem");
    let BridgeRuntime { int_bits } = runtime;
    assert_eq!(*int_bits, 64, "{id}: deterministic Go int width");

    let BridgeInput {
        wire_hex,
        source,
        config,
        table,
        socket,
    } = input;
    let wire = hex::decode(wire_hex).expect("bridge input wire hex");
    assert_bridge_addr(source, false, id);
    let BridgeConfig {
        node_id,
        token_secret_hex,
        sample_info_hashes_interval,
    } = config;
    assert_eq!(node_id.to_hex(), "00112233445566778899aabbccddeeff10203040");
    assert_eq!(
        hex::decode(token_secret_hex).unwrap().len(),
        20,
        "{id}: token secret"
    );
    assert_eq!(*sample_info_hashes_interval, 10, "{id}: sample interval");
    let BridgeTableScript {
        closest_nodes,
        lookup_found,
        lookup_hash_id,
        lookup_peers,
        lookup_closest_nodes,
        sample_hashes,
        sample_nodes,
        sample_total_hashes,
    } = table;
    for node in closest_nodes
        .iter()
        .chain(lookup_closest_nodes)
        .chain(sample_nodes)
    {
        assert_bridge_node(node, id);
    }
    for peer in lookup_peers {
        assert_bridge_addr(peer, false, id);
    }
    for hash in sample_hashes {
        assert_eq!(
            hash.to_string().parse::<bitmagnet_dht::InfoHash>().unwrap(),
            *hash,
            "{id}: sample hash"
        );
    }
    if *lookup_found {
        NodeId::from_hex(lookup_hash_id).expect("found bridge lookup hash ID");
        assert!(lookup_closest_nodes.is_empty(), "{id}: found lookup nodes");
    } else {
        assert!(lookup_hash_id.is_empty(), "{id}: missing lookup hash ID");
        assert!(lookup_peers.is_empty(), "{id}: missing lookup peers");
    }
    assert!(*sample_total_hashes >= 0, "{id}: sample total");

    let BridgeSocketScript {
        receive_kind,
        send_kind,
        reported_length,
    } = socket;
    let datagram = receive_kind == "datagram";
    assert!(
        datagram || matches!(receive_kind.as_str(), "error" | "overreported"),
        "{id}: receive kind"
    );
    assert!(
        matches!(send_kind.as_str(), "success" | "error"),
        "{id}: send kind"
    );
    assert_eq!(
        *reported_length,
        if receive_kind == "overreported" {
            MAX_INBOUND_DATAGRAM_BYTES + 1
        } else {
            0
        },
        "{id}: reported length"
    );
    assert_eq!(wire.is_empty(), !datagram, "{id}: input wire presence");

    let BridgeExpected {
        classification,
        go_terminal,
        rust_terminal,
        receive_calls,
        responder_calls,
        responder_input_exact,
        send_calls,
        destination_present,
        destination,
        wire_present,
        wire_hex: expected_wire_hex,
        continuation_receive_entered,
        send_after_responder_return,
        send_failure_logged,
        send_failure_identity_exact,
        receive_panic_retains_transport,
        panic_class,
        table_calls,
        state,
    } = expected;
    let expected_classification = match id.as_str() {
        "unknown_method_204" => "protocol_204",
        "missing_args_precedes_unknown_203" | "unsorted_duplicate_query_decode" => "protocol_203",
        "receive_transport_error_panics" => "receive_transport",
        "overreported_length_panics" => "overreported_length",
        _ => "success",
    };
    assert_eq!(
        classification, expected_classification,
        "{id}: classification"
    );
    let expected_go_terminal = if !datagram {
        "panicked"
    } else if send_kind == "error" {
        "send_failure_swallowed"
    } else {
        "reply_sent"
    };
    assert_eq!(go_terminal, expected_go_terminal, "{id}: Go terminal");
    let expected_rust_terminal = match receive_kind.as_str() {
        "error" => "failed_receive",
        "overreported" => "failed_overreported_length",
        _ if send_kind == "error" => "send_failure_swallowed",
        _ => "reply_sent",
    };
    assert_eq!(rust_terminal, expected_rust_terminal, "{id}: Rust terminal");
    assert_eq!(
        *receive_calls,
        if datagram { 2 } else { 1 },
        "{id}: Go receive calls"
    );
    assert_eq!(
        *responder_calls,
        usize::from(datagram),
        "{id}: responder calls"
    );
    assert_eq!(
        *responder_input_exact, datagram,
        "{id}: responder input identity"
    );
    assert_eq!(*send_calls, usize::from(datagram), "{id}: Go send calls");
    assert_eq!(*destination_present, datagram, "{id}: destination presence");
    assert_bridge_addr(destination, !datagram, id);
    if datagram {
        assert_eq!(destination, source, "{id}: destination");
    }
    assert_eq!(*wire_present, datagram, "{id}: output wire presence");
    assert_eq!(
        hex::decode(expected_wire_hex).unwrap().is_empty(),
        !datagram,
        "{id}: output wire"
    );
    assert_eq!(
        *continuation_receive_entered, datagram,
        "{id}: Go continuation receive"
    );
    assert_eq!(
        *send_after_responder_return, datagram,
        "{id}: Go send order"
    );
    let send_failure = id == "announce_send_transport_failure_mutation_survives";
    assert_eq!(*send_failure_logged, send_failure, "{id}: Go send log");
    assert_eq!(
        *send_failure_identity_exact, send_failure,
        "{id}: Go send identity"
    );
    let receive_failure = id == "receive_transport_error_panics";
    assert_eq!(
        *receive_panic_retains_transport, receive_failure,
        "{id}: Go receive identity"
    );
    assert_eq!(
        panic_class,
        match receive_kind.as_str() {
            "error" => "receive_transport",
            "overreported" => "overreported_length",
            _ => "",
        },
        "{id}: panic class"
    );
    for call in table_calls {
        assert_bridge_call(call, id);
    }
    let BridgeExpectedState {
        before,
        at_send,
        after,
    } = state;
    assert!(before.is_empty(), "{id}: initial state");
    assert_eq!(at_send, after, "{id}: Go send-time state");
    for put in before.iter().chain(at_send).chain(after) {
        assert_bridge_put(put, id);
    }
    let mutates = matches!(
        id.as_str(),
        "announce_peer_valid_mutates_before_send"
            | "announce_send_transport_failure_mutation_survives"
    );
    assert_eq!(
        after.len(),
        usize::from(mutates),
        "{id}: mutation cardinality"
    );
}

#[tokio::test(start_paused = true)]
async fn recorded_go_runtime_rows_replay_with_table_effects_before_the_send() {
    let fixtures = json_lines::<BridgeFixture>("dht_runtime_bridge.jsonl");
    assert_eq!(fixtures.len(), RUNTIME_BRIDGE_FIXTURE_IDS.len());
    assert_eq!(
        fixtures
            .iter()
            .map(|fixture| fixture.id.as_str())
            .collect::<Vec<_>>(),
        RUNTIME_BRIDGE_FIXTURE_IDS
    );

    for fixture in fixtures {
        assert_bridge_fixture_contract(&fixture);
        let BridgeFixture {
            id,
            subsystem: _,
            runtime: _,
            input,
            expected,
        } = fixture;
        let BridgeInput {
            wire_hex,
            source,
            config,
            table: table_script,
            socket,
        } = input;
        let BridgeConfig {
            node_id,
            token_secret_hex,
            sample_info_hashes_interval,
        } = config;
        let token_secret: [u8; 20] = hex::decode(token_secret_hex)
            .unwrap()
            .try_into()
            .expect("20-byte bridge token secret");
        let source = bridge_socket_addr(&source);
        let table = BridgeTable::new(node_id, table_script);
        assert_eq!(
            table.put_hashes(),
            expected.state.before,
            "{id}: Rust before state"
        );
        let sentinel = Sentinel(Arc::new(()));
        let packet = match socket.receive_kind.as_str() {
            "datagram" => Ok(Packet {
                wire: hex::decode(wire_hex).unwrap(),
                source,
                reported: None,
            }),
            "error" => Err(sentinel.clone()),
            "overreported" => Ok(Packet {
                wire: hex::decode(wire_hex).unwrap(),
                source,
                reported: Some(socket.reported_length),
            }),
            other => panic!("{id}: unsupported bridge receive kind {other}"),
        };
        let failing_send = socket.receive_kind == "datagram" && socket.send_kind == "error";
        let running = Running::start_bridged(
            no_queries(),
            DhtResponder::with_token_secret(
                table.clone(),
                token_secret,
                sample_info_hashes_interval,
            ),
            failing_send.then(|| SendAction::Fail(sentinel.clone())),
            Some(Arc::clone(&table.observed)),
        );
        let observations = Arc::clone(&running.observations);
        let stats = running.stats.clone();

        match expected.rust_terminal.as_str() {
            "reply_sent" | "send_failure_swallowed" => {
                running.receive(packet);
                running
                    .until("the reply is sent and the next receive waits", |seen| {
                        seen.send_completions == 1
                            && seen.receive_calls == seen.taken + seen.receive_cancellations + 1
                    })
                    .await;
                assert!(expected.continuation_receive_entered, "{id}: Go goes on");
                running.stop().await;
            }
            "failed_receive" => {
                let ReceiveDispatchError::Transport(actual) =
                    running.end_after_failed_receives(packet).await
                else {
                    panic!("{id}: expected receive transport error")
                };
                assert!(
                    Arc::ptr_eq(&actual.0, &sentinel.0),
                    "{id}: receive identity"
                );
            }
            "failed_overreported_length" => assert!(
                matches!(
                    running.end_after_failed_receives(packet).await,
                    ReceiveDispatchError::OverreportedLength {
                        reported,
                        capacity: MAX_INBOUND_DATAGRAM_BYTES,
                    } if reported == socket.reported_length
                ),
                "{id}: overreported boundary"
            ),
            other => panic!("{id}: unsupported Rust terminal {other}"),
        }

        let observations = observations.lock().unwrap();
        let received = usize::from(expected.continuation_receive_entered);
        let failed = if received == 1 { 0 } else { GONE_AFTER };
        assert_eq!(observations.taken, received + failed, "{id}: receives");
        assert_eq!(
            stats.snapshot(),
            DhtInboundStatsSnapshot {
                admitted: received as u64,
                reply_transport_failed: u64::from(expected.send_failure_logged),
                receive_failed: failed as u64,
                ..DhtInboundStatsSnapshot::default()
            },
            "{id}: counters"
        );
        assert_eq!(
            observations.sends,
            if expected.wire_present {
                assert!(expected.destination_present, "{id}: destination");
                assert_eq!(expected.send_calls, 1, "{id}: Go sends once");
                vec![Sent {
                    destination: bridge_socket_addr(&expected.destination),
                    wire: hex::decode(&expected.wire_hex).unwrap(),
                    puts: expected.state.at_send,
                }]
            } else {
                assert_eq!(expected.send_calls, 0, "{id}: Go sends nothing");
                Vec::new()
            },
            "{id}: exact destination, bytes and table state of the send"
        );
        drop(observations);
        assert_eq!(
            table.calls(),
            expected.table_calls,
            "{id}: table call trace"
        );
        assert_eq!(
            table.put_hashes(),
            expected.state.after,
            "{id}: final table state"
        );
    }
}

#[derive(Deserialize)]
struct PingFixture {
    id: String,
    subsystem: String,
    input: PingInput,
    expected: PingExpected,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PingInput {
    wire_hex: String,
    source: PingAddr,
    origin: NodeId,
    #[serde(default)]
    nodes: Vec<PingNode>,
    #[serde(default)]
    pending_tid_hex: String,
    expected_source: Option<PingAddr>,
    #[serde(default)]
    send_fails: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PingExpected {
    go_outcome: String,
    rust_outcome: String,
    events: Vec<String>,
    rust_events: Vec<String>,
    destination: Option<PingAddr>,
    #[serde(default)]
    wire_hex: String,
    send_calls: usize,
    receive_calls: usize,
    #[serde(default)]
    pending_after: bool,
    #[serde(default)]
    send_failure_logged: bool,
}

#[derive(Clone, Copy, Deserialize)]
struct PingAddr {
    ip: IpAddr,
    port: u16,
    #[serde(default)]
    scope: u32,
}

#[derive(Clone, Copy, Deserialize)]
struct PingNode {
    id: NodeId,
    addr: PingAddr,
}

fn ping_addr(value: PingAddr) -> SocketAddr {
    match value.ip {
        IpAddr::V4(ip) => SocketAddr::V4(SocketAddrV4::new(ip, value.port)),
        IpAddr::V6(ip) => SocketAddr::V6(SocketAddrV6::new(ip, value.port, 0, value.scope)),
    }
}

/// A ping whose reply shows that the supervisor went on after what came before.
fn ping(transaction_id: &[u8]) -> Packet {
    packet(message(transaction_id, b"q", b"ping", Some(args())))
}

#[tokio::test]
async fn recorded_go_ping_and_find_node_rows_replay() {
    let fixtures = json_lines::<PingFixture>("ping_find_node_driver.jsonl");
    assert_eq!(fixtures.len(), 12);

    for PingFixture {
        id,
        subsystem,
        input,
        expected,
    } in fixtures
    {
        assert_eq!(subsystem, "dht_ping_find_node_driver");
        assert_eq!(expected.receive_calls, 1, "{id}");
        assert_eq!(expected.rust_events.len(), 1 + expected.send_calls, "{id}");
        assert_eq!(
            expected.events,
            if expected.send_calls == 0 {
                vec!["receive"]
            } else {
                vec!["receive", "respond", "send"]
            },
            "{id}: what Go did"
        );
        assert_eq!(expected.go_outcome, expected.rust_outcome, "{id}");
        assert_eq!(expected.send_failure_logged, input.send_fails, "{id}");

        let transaction_id =
            TransactionId::from_slice(&hex::decode(&input.pending_tid_hex).unwrap()).ok();
        let registry = TransactionRegistry::new(Issuer(transaction_id.into_iter().collect()));
        let waiting = input.expected_source.map(|source| {
            registry
                .register(ping_addr(source), ByteString::new(b"ping"), args())
                .unwrap()
                .mark_sent()
        });
        let table = KTable::new(input.origin);
        for node in &input.nodes {
            let node = RoutingNode {
                id: node.id,
                addr: ping_addr(node.addr),
            };
            assert_eq!(table.put_node(node), RoutingPutResult::Accepted, "{id}");
        }
        let failing_send = input
            .send_fails
            .then(|| SendAction::Fail(Sentinel(Arc::new(()))));
        let running = Running::start(registry.clone(), table, failing_send);
        let observations = Arc::clone(&running.observations);
        let stats = running.stats.clone();
        running.receive(Ok(Packet {
            wire: hex::decode(&input.wire_hex).unwrap(),
            source: ping_addr(input.source),
            reported: None,
        }));

        running
            .until("the recorded reply, if there is one", |seen| {
                seen.taken == 1 && seen.send_completions == expected.send_calls
            })
            .await;
        // Before the answer is picked up, its transaction is still there.
        assert_eq!(
            registry.pending_count() != 0,
            expected.pending_after,
            "{id}"
        );
        match (expected.rust_outcome.as_str(), waiting) {
            ("response_delivered", Some(waiting)) => assert!(matches!(
                waiting.wait(Duration::ZERO).await,
                TransactionWaitOutcome::Response { .. }
            )),
            ("error_delivered", Some(waiting)) => assert!(matches!(
                waiting.wait(Duration::ZERO).await,
                TransactionWaitOutcome::RemoteError { .. }
            )),
            (
                "zero" | "decode_rejected" | "ignored" | "reply_sent" | "send_error_swallowed",
                None,
            ) => {}
            (other, _) => panic!("{id}: unexpected outcome {other}"),
        }
        assert_eq!(registry.pending_count(), 0, "{id}");
        let after = running.answer(ping(b"after")).await;
        assert_eq!(after.transaction_id.as_bytes(), b"after", "{id}");
        running.stop().await;

        let observations = observations.lock().unwrap();
        let recorded = observations
            .sends
            .iter()
            .take(expected.send_calls)
            .map(|sent| (sent.destination, hex::encode(&sent.wire)))
            .collect::<Vec<_>>();
        assert_eq!(
            recorded,
            expected
                .destination
                .map(|destination| (ping_addr(destination), expected.wire_hex))
                .into_iter()
                .collect::<Vec<_>>(),
            "{id}: exact destination and bytes"
        );
        // A datagram that is no query never reaches the responder, however it looks.
        assert_eq!(
            stats.snapshot(),
            DhtInboundStatsSnapshot {
                admitted: expected.send_calls as u64 + 1,
                reply_transport_failed: u64::from(input.send_fails),
                ..DhtInboundStatsSnapshot::default()
            },
            "{id}: only queries count"
        );
    }
}

#[derive(Deserialize)]
struct StopFixture {
    id: String,
    subsystem: String,
    input: StopInput,
    expected: StopExpected,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StopInput {
    #[serde(default)]
    wire_hex: String,
    source: PingAddr,
    #[serde(default)]
    receive_fails: bool,
    #[serde(default)]
    send_fails: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StopExpected {
    go_terminal: String,
    rust_terminal: String,
    go_receive_calls: usize,
    go_send_calls: usize,
    #[serde(default)]
    go_reply_wire_hex: String,
    #[serde(default)]
    go_panicked: bool,
    #[serde(default)]
    panic_retained_transport: bool,
    #[serde(default)]
    send_failure_logged: bool,
    #[serde(default)]
    send_failure_retained_transport: bool,
}

/// After a failed send both go on. Go panics at the first receive that fails. Rust
/// tries again, and stops with the error itself if that does not help. The bytes of
/// the replies are the same.
#[tokio::test(start_paused = true)]
async fn recorded_go_failures_end_the_loop_only_if_the_socket_is_gone() {
    let fixtures = json_lines::<StopFixture>("ping_find_node_supervisor.jsonl");
    assert_eq!(fixtures.len(), 3);

    for StopFixture {
        id: name,
        subsystem,
        input,
        expected,
    } in fixtures
    {
        assert_eq!(subsystem, "dht_ping_find_node_supervisor");
        let receives = !input.receive_fails;
        assert!(!expected.go_terminal.is_empty(), "{name}");
        assert_eq!(
            expected.go_receive_calls,
            1 + usize::from(receives),
            "{name}"
        );
        assert_eq!(expected.go_send_calls, usize::from(receives), "{name}");
        assert_eq!(expected.go_panicked, input.receive_fails, "{name}");
        assert_eq!(
            expected.panic_retained_transport, input.receive_fails,
            "{name}"
        );
        assert_eq!(
            expected.send_failure_retained_transport, input.send_fails,
            "{name}"
        );

        let marker = Sentinel(Arc::new(()));
        let running = Running::start(
            no_queries(),
            KTable::new(id(0x90)),
            input.send_fails.then(|| SendAction::Fail(marker.clone())),
        );
        let observations = Arc::clone(&running.observations);
        let packet = if input.receive_fails {
            Err(marker.clone())
        } else {
            Ok(Packet {
                wire: hex::decode(&input.wire_hex).unwrap(),
                source: ping_addr(input.source),
                reported: None,
            })
        };
        match expected.rust_terminal.as_str() {
            "reply_sent" | "send_failure_swallowed" => {
                assert_eq!(expected.send_failure_logged, input.send_fails, "{name}");
                running.receive(packet);
                running
                    .until("the reply", |seen| seen.send_completions == 1)
                    .await;
                running.stop().await;
            }
            "failed_receive" => {
                let ReceiveDispatchError::Transport(error) =
                    running.end_after_failed_receives(packet).await
                else {
                    panic!("{name}: expected the receive failure")
                };
                assert!(Arc::ptr_eq(&error.0, &marker.0), "{name}");
            }
            other => panic!("{name}: unexpected terminal {other}"),
        }
        let wires = observations
            .lock()
            .unwrap()
            .sends
            .iter()
            .map(|sent| hex::encode(&sent.wire))
            .collect::<Vec<_>>();
        assert_eq!(
            wires,
            receives
                .then_some(expected.go_reply_wire_hex)
                .into_iter()
                .collect::<Vec<_>>(),
            "{name}: the bytes that Go sent"
        );
    }
}

#[tokio::test]
async fn every_query_gets_one_answer_and_nothing_else_gets_any() {
    let table = KTable::new(id(0x90));
    let info_hash = bitmagnet_dht::InfoHash::from(*id(4).as_bytes());
    let mut find_args = args();
    find_args.target = Some(id(3));
    let mut peer_args = args();
    peer_args.info_hash = Some(info_hash);
    let mut announce_args = peer_args.clone();
    announce_args.token = ByteString::new(b"bad token");
    let announce_args = Some(announce_args);
    let running = Running::start(no_queries(), table.clone(), None);

    let queries: [(&[u8], Option<MessageArgs>, Option<i64>); 11] = [
        (b"ping", Some(args()), None),
        (b"find_node", Some(find_args), None),
        (b"get_peers", Some(peer_args), None),
        (b"announce_peer", announce_args.clone(), Some(203)),
        (b"sample_infohashes", Some(args()), None),
        (b"unknown", Some(args()), Some(204)),
        (b"", Some(args()), Some(204)),
        (b"PING", Some(args()), Some(204)),
        (&[0, 255], Some(args()), Some(204)),
        (b"ping", None, Some(203)),
        (b"unknown", None, Some(203)),
    ];
    let query_count = queries.len();
    for (index, (method, args, code)) in queries.into_iter().enumerate() {
        let transaction_id = [0, 255, u8::try_from(index).unwrap()];
        let reply = running
            .answer(packet(message(&transaction_id, b"q", method, args)))
            .await;
        assert_eq!(reply.transaction_id.as_bytes(), transaction_id);
        assert_eq!(reply.message_type.as_bytes(), b"r");
        assert_eq!(reply.response.is_some(), code.is_none(), "{method:?}");
        assert_eq!(reply.error.map(|error| error.code), code, "{method:?}");
    }

    // These name a method and carry its arguments, but `y` is not `q`.
    let mixed = |transaction_id: &[u8], kind: &[u8]| {
        let mut value = message(
            transaction_id,
            kind,
            b"announce_peer",
            announce_args.clone(),
        );
        value.response = Some(empty_return(id(0xee)));
        value.error = Some(KrpcError {
            code: 999,
            message: ByteString::new(b"mixed"),
        });
        packet(value)
    };
    let raw = |wire: &[u8]| Packet {
        wire: wire.to_vec(),
        source: source(),
        reported: None,
    };
    for other in [
        mixed(b"R1", b"r"),
        mixed(b"E1", b"e"),
        mixed(b"X1", b"x"),
        raw(b"not-bencode"),
    ] {
        running.receive(Ok(other));
    }
    for _ in 0..u8::MAX {
        running.receive(Ok(raw(b"")));
    }
    let last = running.answer(ping(b"L1")).await;
    assert_eq!(last.transaction_id.as_bytes(), b"L1");

    assert_eq!(
        running.stats.snapshot(),
        DhtInboundStatsSnapshot {
            admitted: query_count as u64 + 1,
            ..DhtInboundStatsSnapshot::default()
        }
    );
    assert_eq!(
        running.see(|seen| (seen.taken, seen.sends.len())),
        (query_count + 4 + usize::from(u8::MAX) + 1, query_count + 1)
    );
    assert!(table.hash(info_hash).is_none());
    running.stop().await;
}

#[tokio::test]
async fn responses_and_errors_reach_the_waiting_queries_without_a_send() {
    let registry = TransactionRegistry::new(Issuer(VecDeque::from([
        TransactionId::from_slice(b"R1").unwrap(),
        TransactionId::from_slice(b"E1").unwrap(),
    ])));
    let register = || {
        registry
            .register(source(), ByteString::new(b"ping"), args())
            .unwrap()
            .mark_sent()
    };
    let (response_wait, error_wait) = (register(), register());
    let running = Running::start(registry.clone(), KTable::new(id(0x90)), None);

    let mut error = message(b"E1", b"e", b"", None);
    error.error = Some(KrpcError {
        code: 201,
        message: ByteString::new(b"remote"),
    });
    running.receive(Ok(packet(error)));
    let mut response = message(b"R1", b"r", b"", None);
    response.response = Some(empty_return(id(0x90)));
    running.receive(Ok(packet(response)));

    assert!(matches!(
        response_wait.wait(LIMIT).await,
        TransactionWaitOutcome::Response { .. }
    ));
    assert!(matches!(
        error_wait.wait(LIMIT).await,
        TransactionWaitOutcome::RemoteError { .. }
    ));
    assert_eq!(registry.pending_count(), 0);
    assert_eq!(running.stats.snapshot(), DhtInboundStatsSnapshot::default());
    assert!(running.see(|seen| seen.sends.is_empty()));
    running.stop().await;
}

/// A node with a native IPv6 address cannot stand in a compact IPv4 list.
#[derive(Clone)]
struct NativeTable {
    origin: NodeId,
    node: RoutingNode,
}

impl DhtResponderTable for NativeTable {
    fn origin(&self) -> NodeId {
        self.origin
    }

    fn closest_nodes(&self, _id: NodeId) -> Vec<RoutingNode> {
        vec![self.node]
    }

    fn get_hash_or_closest_nodes(&self, _id: bitmagnet_dht::InfoHash) -> DhtResponderLookup {
        DhtResponderLookup::ClosestNodes(vec![self.node])
    }

    fn batch_command(&self, _commands: &[KTableCommand]) {}

    fn sample_hashes_and_nodes(&self) -> DhtResponderSample {
        DhtResponderSample {
            hashes: Vec::new(),
            nodes: vec![self.node],
            total_hashes: 0,
        }
    }
}

/// What the log has while this lives. Each test runs on a thread of its own.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Log {
    fn keep(&self) -> tracing::subscriber::DefaultGuard {
        let log = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || log.clone())
            .finish();
        tracing::subscriber::set_default(subscriber)
    }

    fn lines(&self) -> Vec<String> {
        let bytes = self.0.lock().unwrap().clone();
        let text = String::from_utf8(bytes).unwrap();
        text.lines().map(|line| line.trim().to_owned()).collect()
    }
}

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_local_failure_is_a_202_and_the_log_has_its_cause() {
    let node = RoutingNode {
        id: id(0x41),
        addr: SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0x41),
            6881,
            17,
            9,
        )),
    };
    let table = NativeTable {
        origin: id(0x90),
        node,
    };
    let mut find_args = args();
    find_args.target = Some(id(3));
    let query = packet(message(b"N1", b"q", b"find_node", Some(find_args)));

    let log = Log::default();
    let _kept = log.keep();
    let running = Running::start(no_queries(), table, None);
    for _ in 0..2 {
        let reply = running.answer(query.clone()).await;
        assert!(reply.response.is_none());
        assert_eq!(reply.error.unwrap().code, 202);
    }
    running.stop().await;
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "one line a minute: {lines:?}");
    assert!(lines[0].starts_with("ERROR "), "{lines:?}");
    assert!(lines[0].contains("2001:db8::41"), "{lines:?}");
}

#[tokio::test(start_paused = true)]
async fn failed_replies_are_in_the_log_once_a_minute_with_their_number() {
    let marker = Sentinel(Arc::new(()));
    let log = Log::default();
    let _kept = log.keep();
    let fail = || SendAction::Fail(marker.clone());
    let running = Running::start(
        no_queries(),
        KTable::new(id(0x90)),
        [fail(), fail(), fail()],
    );
    for _ in 0..2 {
        running.receive(Ok(ping(b"F1")));
    }
    running
        .until("two failed replies", |seen| seen.send_completions == 2)
        .await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    running.receive(Ok(ping(b"F2")));
    running
        .until("one more", |seen| seen.send_completions == 3)
        .await;
    running.stop().await;
    let lines = log.lines();
    assert_eq!(lines.len(), 2, "{lines:?}");
    for (line, failures) in lines.iter().zip(["failures=1", "failures=2"]) {
        assert!(line.starts_with("WARN "), "{line}");
        assert!(line.contains("supervisor sentinel"), "{line}");
        assert!(line.contains(failures), "{line}");
    }
}

/// An announcement that the responder accepts, for a table that knows nothing.
fn announce(table: &KTable) -> Packet {
    let responder = DhtResponder::with_token_secret(table.clone(), TOKEN_SECRET, 300);
    let hash = bitmagnet_dht::InfoHash::from(*id(4).as_bytes());
    let mut get_args = args();
    get_args.info_hash = Some(hash);
    let get = message(b"G1", b"q", b"get_peers", Some(get_args));
    let token = responder.respond(source(), &get).unwrap().token.unwrap();
    let mut announce_args = args();
    announce_args.info_hash = Some(hash);
    announce_args.token = token;
    packet(message(b"A1", b"q", b"announce_peer", Some(announce_args)))
}

fn announced(table: &KTable) -> Vec<SocketAddr> {
    table
        .hash(bitmagnet_dht::InfoHash::from(*id(4).as_bytes()))
        .map(|hash| hash.peers.iter().map(|peer| peer.addr).collect())
        .unwrap_or_default()
}

#[tokio::test]
async fn an_announcement_is_stored_before_its_reply_and_no_end_of_the_send_undoes_it() {
    // The reply waits: stored already. Then it goes out.
    let table = KTable::new(id(0x90));
    let (open, gate) = oneshot::channel();
    let running = Running::start(no_queries(), table.clone(), [SendAction::Gate(gate)]);
    running.receive(Ok(announce(&table)));
    running
        .until("the send begins", |seen| seen.sends.len() == 1)
        .await;
    assert_eq!(announced(&table), [source()]);
    assert_eq!(running.see(|seen| seen.send_completions), 0);
    open.send(()).unwrap();
    running
        .until("the send ends", |seen| seen.send_completions == 1)
        .await;
    running.stop().await;
    assert_eq!(announced(&table), [source()]);

    // Shutdown while the reply waits: the send is dropped once and not repeated.
    let table = KTable::new(id(0x90));
    let running = Running::start(no_queries(), table.clone(), [SendAction::Pending]);
    let observations = Arc::clone(&running.observations);
    running.receive(Ok(announce(&table)));
    running
        .until("the send begins", |seen| seen.sends.len() == 1)
        .await;
    running.stop().await;
    assert_one_dropped_send(&observations);
    assert_eq!(announced(&table), [source()]);

    // The task of the supervisor is aborted instead: no send outlives it.
    let table = KTable::new(id(0x90));
    let running = Running::start(no_queries(), table.clone(), [SendAction::Pending]);
    let observations = Arc::clone(&running.observations);
    running.receive(Ok(announce(&table)));
    running
        .until("the send begins", |seen| seen.sends.len() == 1)
        .await;
    running.task.abort();
    assert!(running.task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(LIMIT, async {
        while observations.lock().unwrap().send_cancellations == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the send is dropped");
    assert_one_dropped_send(&observations);
    assert_eq!(announced(&table), [source()]);

    // The send fails.
    let table = KTable::new(id(0x90));
    let marker = Sentinel(Arc::new(()));
    let running = Running::start(no_queries(), table.clone(), [SendAction::Fail(marker)]);
    running.receive(Ok(announce(&table)));
    running
        .until("the send ends", |seen| seen.send_completions == 1)
        .await;
    running.stop().await;
    assert_eq!(announced(&table), [source()]);

    // The send panics, before or after it has a future.
    for (action, payload) in [
        (SendAction::PanicConstruction("no future"), "no future"),
        (SendAction::PanicPoll("first poll"), "first poll"),
    ] {
        let table = KTable::new(id(0x90));
        let running = Running::start(no_queries(), table.clone(), [action]);
        running.receive(Ok(announce(&table)));
        let panic = tokio::time::timeout(LIMIT, running.task)
            .await
            .expect("the supervisor ends")
            .unwrap_err()
            .into_panic();
        assert_eq!(panic.downcast_ref::<String>().unwrap(), payload);
        assert_eq!(running.observations.lock().unwrap().sends.len(), 1);
        assert_eq!(announced(&table), [source()]);
    }
}

fn assert_one_dropped_send(observations: &Mutex<Observations>) {
    let observations = observations.lock().unwrap();
    assert_eq!(observations.sends.len(), 1, "no second try");
    assert_eq!(observations.send_completions, 0);
    assert_eq!(observations.send_cancellations, 1);
}

#[tokio::test]
async fn a_shutdown_that_is_already_there_wins_and_the_supervisor_can_run_again() {
    let responder = DhtResponder::with_token_secret(KTable::new(id(0x90)), TOKEN_SECRET, 300);
    let (packets, observations, mut supervisor) = supervisor(no_queries(), responder, None, None);
    packets.send(Ok(ping(b"P1"))).unwrap();
    assert!(matches!(
        supervisor.run(ready(())).await,
        DhtConcurrentSupervisorExit::Shutdown
    ));
    assert_eq!(observations.lock().unwrap().receive_calls, 0);

    let sent = async {
        while observations.lock().unwrap().send_completions == 0 {
            tokio::task::yield_now().await;
        }
    };
    let exit = tokio::time::timeout(LIMIT, supervisor.run(sent))
        .await
        .expect("the second run answers");
    assert!(matches!(exit, DhtConcurrentSupervisorExit::Shutdown));
    assert_eq!(observations.lock().unwrap().sends.len(), 1);
}

#[tokio::test]
async fn every_end_drops_the_receive_that_waits() {
    for aborted in [false, true] {
        let running = Running::start(no_queries(), KTable::new(id(0x90)), None);
        let observations = Arc::clone(&running.observations);
        running
            .until("the supervisor waits for a datagram", |seen| {
                seen.receive_calls == 1
            })
            .await;
        assert_eq!(running.see(|seen| seen.receive_cancellations), 0);
        if aborted {
            running.task.abort();
            assert!(running.task.await.unwrap_err().is_cancelled());
        } else {
            running.stop().await;
        }
        let observations = observations.lock().unwrap();
        assert_eq!(observations.receive_calls, 1);
        assert_eq!(observations.receive_cancellations, 1);
        assert_eq!(observations.taken, 0);
    }
}

/// The loop does not give up a socket that works again, however often that happens.
#[tokio::test(start_paused = true)]
async fn only_failed_receives_in_a_row_end_the_loop() {
    let marker = Sentinel(Arc::new(()));
    let log = Log::default();
    let _kept = log.keep();
    let running = Running::start(no_queries(), KTable::new(id(0x90)), None);
    let stats = running.stats.clone();
    let start = Instant::now();
    for round in 1..=3 {
        for _ in 1..GONE_AFTER {
            running.receive(Err(marker.clone()));
        }
        let answer = running.answer(ping(b"P1")).await;
        assert!(answer.response.is_some(), "{answer:?}");
        // 100, 200, 400 and 800 ms. The test looks once in a millisecond.
        let waited = start.elapsed().as_millis();
        assert!((1500 * round..1510 * round).contains(&waited), "{waited}");
    }
    let start = Instant::now();
    let ReceiveDispatchError::Transport(error) =
        running.end_after_failed_receives(Err(marker.clone())).await
    else {
        panic!("expected the receive failure")
    };
    assert!(Arc::ptr_eq(&error.0, &marker.0));
    assert_eq!(start.elapsed(), Duration::from_millis(1500));
    assert_eq!(
        stats.snapshot(),
        DhtInboundStatsSnapshot {
            admitted: 3,
            receive_failed: 3 * 4 + 5,
            ..DhtInboundStatsSnapshot::default()
        }
    );
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "one line a minute: {lines:?}");
    assert!(lines[0].contains("supervisor sentinel"), "{lines:?}");
}
