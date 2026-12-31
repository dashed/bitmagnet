use std::fmt;
use std::net::{IpAddr, SocketAddr, SocketAddrV6};

use crate::announce_token::AnnounceToken;
use crate::{
    ByteString, CompactAddr, CompactNode, InfoHash, KTable, KTableCommand, KTableHashPeer,
    KTableLookup, KrpcError, KrpcMessage, MessageArgs, MessageReturn, NodeId, RoutingNode,
};

const PROTOCOL_ERROR: i64 = 203;
const METHOD_UNKNOWN: i64 = 204;

/// A protocol response error or a local projection failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DhtResponderError {
    Protocol(KrpcError),
    /// Go later panics while encoding native IPv6 nodes in its compact-IPv4
    /// response field. Rust stops at this typed boundary instead.
    NativeIpv6Node(RoutingNode),
}

impl fmt::Display for DhtResponderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(error) => write!(
                formatter,
                "KRPC error {}: {}",
                error.code,
                String::from_utf8_lossy(error.message.as_bytes())
            ),
            Self::NativeIpv6Node(node) => write!(
                formatter,
                "native IPv6 node cannot be projected into compact IPv4 response: {node:?}"
            ),
        }
    }
}

impl std::error::Error for DhtResponderError {}

/// Responder-specific projection of Go's hash-or-closest-nodes query.
///
/// Implementations preserve their own ordering and duplicates. The production
/// [`KTable`] implementation exposes its deliberately normalized snapshots;
/// parity backends can expose exact scripted Go results.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DhtResponderLookup {
    Found { peers: Vec<KTableHashPeer> },
    ClosestNodes(Vec<RoutingNode>),
}

/// Responder-specific projection of Go's `SampleHashesAndNodes` query.
///
/// `total_hashes` remains signed because the injected Go table interface can
/// return any native 64-bit `int`, independent of production KTable bounds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DhtResponderSample {
    pub hashes: Vec<InfoHash>,
    pub nodes: Vec<RoutingNode>,
    pub total_hashes: i64,
}

/// The synchronous KTable surface consumed by the pure responder.
///
/// This mirrors Go's injected `ktable.Table` boundary without exposing the
/// rest of either implementation. Methods may be called concurrently through
/// cloned responders and must not re-enter the responder.
pub trait DhtResponderTable: Send + Sync {
    fn origin(&self) -> NodeId;
    fn closest_nodes(&self, id: NodeId) -> Vec<RoutingNode>;
    fn get_hash_or_closest_nodes(&self, id: InfoHash) -> DhtResponderLookup;
    fn batch_command(&self, commands: &[KTableCommand]);
    fn sample_hashes_and_nodes(&self) -> DhtResponderSample;
}

impl DhtResponderTable for KTable {
    fn origin(&self) -> NodeId {
        KTable::origin(self)
    }

    fn closest_nodes(&self, id: NodeId) -> Vec<RoutingNode> {
        KTable::closest_nodes(self, id)
            .into_iter()
            .map(|node| node.routing_node())
            .collect()
    }

    fn get_hash_or_closest_nodes(&self, id: InfoHash) -> DhtResponderLookup {
        match KTable::get_hash_or_closest_nodes(self, id) {
            KTableLookup::Found(hash) => DhtResponderLookup::Found { peers: hash.peers },
            KTableLookup::ClosestNodes(nodes) => DhtResponderLookup::ClosestNodes(
                nodes.into_iter().map(|node| node.routing_node()).collect(),
            ),
        }
    }

    fn batch_command(&self, commands: &[KTableCommand]) {
        KTable::batch_command(self, commands);
    }

    fn sample_hashes_and_nodes(&self) -> DhtResponderSample {
        let sample = KTable::sample_hashes_and_nodes(self);
        DhtResponderSample {
            hashes: sample.hashes.into_iter().map(|hash| hash.id).collect(),
            nodes: sample
                .nodes
                .into_iter()
                .map(|node| node.routing_node())
                .collect(),
            total_hashes: sample.total_hashes as i64,
        }
    }
}

/// Pure, cloneable responder for the deployed BEP-5 and BEP-51 query surface.
///
/// The production responder owns a clone of the shared KTable; generic parity
/// backends mirror Go's injected table interface. It performs no I/O, async
/// work, rate limiting, discovery notification, or response-envelope routing.
#[derive(Clone)]
pub struct DhtResponder<T = KTable> {
    table: T,
    local_id: NodeId,
    announce_token: AnnounceToken,
    sample_infohashes_interval: i64,
}

impl DhtResponder<KTable> {
    /// Construct a production responder with a fresh process-lifetime secret.
    pub fn new(table: &KTable, sample_infohashes_interval: i64) -> Result<Self, getrandom::Error> {
        let local_id = table.origin();
        let mut token_secret = [0; 20];
        getrandom::fill(&mut token_secret)?;
        Ok(Self::from_parts(
            table.clone(),
            local_id,
            token_secret,
            sample_infohashes_interval,
        ))
    }
}

impl<T: DhtResponderTable> DhtResponder<T> {
    /// Construct a deterministic responder for parity tests and embedding.
    #[must_use]
    pub fn with_token_secret(
        table: T,
        token_secret: [u8; 20],
        sample_infohashes_interval: i64,
    ) -> Self {
        let local_id = table.origin();
        Self::from_parts(table, local_id, token_secret, sample_infohashes_interval)
    }

    fn from_parts(
        table: T,
        local_id: NodeId,
        token_secret: [u8; 20],
        sample_infohashes_interval: i64,
    ) -> Self {
        Self {
            table,
            local_id,
            announce_token: AnnounceToken::new(token_secret),
            sample_infohashes_interval,
        }
    }

    /// Respond to all five deployed query methods or return Go's protocol
    /// error for an unknown raw method.
    ///
    /// Argument presence is checked before method dispatch, so every method,
    /// including an unknown one, returns `missing arguments` when `a` is absent.
    pub fn respond(
        &self,
        source: SocketAddr,
        message: &KrpcMessage,
    ) -> Result<MessageReturn, DhtResponderError> {
        self.respond_with_requester(source, message)
            .map(|(response, _)| response)
    }

    pub(crate) fn respond_with_requester(
        &self,
        source: SocketAddr,
        message: &KrpcMessage,
    ) -> Result<(MessageReturn, NodeId), DhtResponderError> {
        self.respond_with_token(
            source,
            message,
            |local_id, info_hash, requester_id, source| {
                self.announce_token
                    .issue(local_id, info_hash, requester_id, source)
            },
        )
    }

    fn respond_with_token(
        &self,
        source: SocketAddr,
        message: &KrpcMessage,
        issue_token: impl FnOnce(NodeId, InfoHash, NodeId, SocketAddr) -> ByteString,
    ) -> Result<(MessageReturn, NodeId), DhtResponderError> {
        let args = message.args.as_ref().ok_or_else(missing_arguments)?;
        let response = match message.query.as_bytes() {
            b"ping" => Ok(empty_return(self.local_id)),
            b"find_node" => self.respond_find_node(args),
            b"get_peers" => self.respond_get_peers(source, args, issue_token),
            b"announce_peer" => self.respond_announce_peer(source, args, issue_token),
            b"sample_infohashes" => self.respond_sample_infohashes(),
            _ => Err(method_unknown()),
        }?;
        Ok((response, args.id))
    }

    fn respond_find_node(&self, args: &MessageArgs) -> Result<MessageReturn, DhtResponderError> {
        let target = required_node_id(args.target)?;
        let nodes = project_nodes(self.table.closest_nodes(target))?;
        Ok(MessageReturn {
            nodes,
            ..empty_return(self.local_id)
        })
    }

    fn respond_get_peers(
        &self,
        source: SocketAddr,
        args: &MessageArgs,
        issue_token: impl FnOnce(NodeId, InfoHash, NodeId, SocketAddr) -> ByteString,
    ) -> Result<MessageReturn, DhtResponderError> {
        let info_hash = required_info_hash(args.info_hash)?;
        let mut response = empty_return(self.local_id);
        match self.table.get_hash_or_closest_nodes(info_hash) {
            DhtResponderLookup::Found { peers } => {
                let mut values = Vec::with_capacity(peers.len());
                for peer in peers {
                    values.push(compact_addr(peer.addr));
                }
                response.values = Some(values);
            }
            DhtResponderLookup::ClosestNodes(nodes) => {
                response.nodes = project_nodes(nodes)?;
            }
        }
        response.token = Some(issue_token(self.local_id, info_hash, args.id, source));
        Ok(response)
    }

    fn respond_announce_peer(
        &self,
        source: SocketAddr,
        args: &MessageArgs,
        issue_token: impl FnOnce(NodeId, InfoHash, NodeId, SocketAddr) -> ByteString,
    ) -> Result<MessageReturn, DhtResponderError> {
        let info_hash = required_info_hash(args.info_hash)?;
        let expected_token = issue_token(self.local_id, info_hash, args.id, source);
        if args.token != expected_token {
            return Err(invalid_token());
        }

        let port = if args.implied_port {
            source.port()
        } else {
            args.port.map_or(source.port(), |port| port as u16)
        };
        self.table.batch_command(&[KTableCommand::PutHash {
            id: info_hash,
            peers: vec![KTableHashPeer {
                addr: source_with_port(source, port),
            }],
        }]);
        Ok(empty_return(self.local_id))
    }

    fn respond_sample_infohashes(&self) -> Result<MessageReturn, DhtResponderError> {
        let sample = self.table.sample_hashes_and_nodes();
        let nodes = project_nodes(sample.nodes)?;
        Ok(MessageReturn {
            nodes,
            interval: Some(self.sample_infohashes_interval),
            num: Some(sample.total_hashes),
            samples: Some(sample.hashes),
            ..empty_return(self.local_id)
        })
    }
}

fn required_node_id(id: Option<NodeId>) -> Result<NodeId, DhtResponderError> {
    id.filter(|id| *id != NodeId::ZERO)
        .ok_or_else(missing_arguments)
}

fn required_info_hash(hash: Option<InfoHash>) -> Result<InfoHash, DhtResponderError> {
    hash.filter(|hash| *hash != InfoHash::ZERO)
        .ok_or_else(missing_arguments)
}

fn project_nodes(nodes: Vec<RoutingNode>) -> Result<Option<Vec<CompactNode>>, DhtResponderError> {
    if nodes.is_empty() {
        return Ok(None);
    }
    let mut projected = Vec::with_capacity(nodes.len());
    for node in nodes {
        projected.push(compact_ipv4_node(node)?);
    }
    Ok(Some(projected))
}

fn compact_ipv4_node(node: RoutingNode) -> Result<CompactNode, DhtResponderError> {
    let ip = match node.addr {
        SocketAddr::V4(addr) => IpAddr::V4(*addr.ip()),
        SocketAddr::V6(addr) => match addr.ip().to_ipv4_mapped() {
            Some(ip) => IpAddr::V4(ip),
            None => return Err(DhtResponderError::NativeIpv6Node(node)),
        },
    };
    Ok(CompactNode {
        id: node.id,
        addr: CompactAddr {
            ip,
            port: node.addr.port(),
        },
    })
}

fn compact_addr(addr: SocketAddr) -> CompactAddr {
    CompactAddr {
        ip: addr.ip(),
        port: addr.port(),
    }
}

fn source_with_port(source: SocketAddr, port: u16) -> SocketAddr {
    match source {
        SocketAddr::V4(source) => SocketAddr::new(IpAddr::V4(*source.ip()), port),
        SocketAddr::V6(source) => {
            SocketAddr::V6(SocketAddrV6::new(*source.ip(), port, 0, source.scope_id()))
        }
    }
}

fn missing_arguments() -> DhtResponderError {
    protocol_error(PROTOCOL_ERROR, b"missing arguments")
}

fn invalid_token() -> DhtResponderError {
    protocol_error(PROTOCOL_ERROR, b"invalid token")
}

fn method_unknown() -> DhtResponderError {
    protocol_error(METHOD_UNKNOWN, b"method Unknown")
}

fn protocol_error(code: i64, message: &[u8]) -> DhtResponderError {
    DhtResponderError::Protocol(KrpcError {
        code,
        message: ByteString::new(message.to_vec()),
    })
}

fn empty_return(id: NodeId) -> MessageReturn {
    MessageReturn {
        id,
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

#[cfg(kani)]
mod proofs {
    use std::cell::Cell;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4};

    use super::*;

    struct ProofTable<
        const HAS_NODE: bool,
        const HAS_PEER: bool = false,
        const HAS_SAMPLE: bool = false,
    > {
        origin: NodeId,
        node: RoutingNode,
        found_peer: KTableHashPeer,
        lookup_is_found: bool,
        sample_hash: InfoHash,
        total_hashes: i64,
        closest_calls: Cell<usize>,
        lookup_calls: Cell<usize>,
        batch_calls: Cell<usize>,
        last_put_hash: Cell<Option<(InfoHash, SocketAddr)>>,
    }

    // SAFETY: Kani proofs run single-threaded; DhtResponderTable requires Sync.
    unsafe impl<const N: bool, const P: bool, const S: bool> Sync for ProofTable<N, P, S> {}

    impl<const N: bool, const P: bool, const S: bool> ProofTable<N, P, S> {
        fn new(origin: NodeId) -> Self {
            Self {
                origin,
                node: RoutingNode {
                    id: NodeId::ZERO,
                    addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
                },
                found_peer: KTableHashPeer {
                    addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
                },
                lookup_is_found: false,
                sample_hash: InfoHash::ZERO,
                total_hashes: 0,
                closest_calls: Cell::new(0),
                lookup_calls: Cell::new(0),
                batch_calls: Cell::new(0),
                last_put_hash: Cell::new(None),
            }
        }
    }

    impl<const HAS_NODE: bool, const HAS_PEER: bool, const HAS_SAMPLE: bool> DhtResponderTable
        for ProofTable<HAS_NODE, HAS_PEER, HAS_SAMPLE>
    {
        fn origin(&self) -> NodeId {
            self.origin
        }

        fn closest_nodes(&self, _id: NodeId) -> Vec<RoutingNode> {
            self.closest_calls.set(self.closest_calls.get() + 1);
            if HAS_NODE {
                vec![self.node]
            } else {
                Vec::new()
            }
        }

        fn get_hash_or_closest_nodes(&self, _id: InfoHash) -> DhtResponderLookup {
            self.lookup_calls.set(self.lookup_calls.get() + 1);
            if self.lookup_is_found {
                DhtResponderLookup::Found {
                    peers: if HAS_PEER {
                        vec![self.found_peer]
                    } else {
                        Vec::new()
                    },
                }
            } else {
                DhtResponderLookup::ClosestNodes(if HAS_NODE {
                    vec![self.node]
                } else {
                    Vec::new()
                })
            }
        }

        fn batch_command(&self, commands: &[KTableCommand]) {
            self.batch_calls.set(self.batch_calls.get() + 1);
            if let [KTableCommand::PutHash { id, peers }] = commands {
                if let [peer] = peers.as_slice() {
                    self.last_put_hash.set(Some((*id, peer.addr)));
                }
            }
        }

        fn sample_hashes_and_nodes(&self) -> DhtResponderSample {
            DhtResponderSample {
                hashes: if HAS_SAMPLE {
                    vec![self.sample_hash]
                } else {
                    Vec::new()
                },
                nodes: if HAS_NODE {
                    vec![self.node]
                } else {
                    Vec::new()
                },
                total_hashes: self.total_hashes,
            }
        }
    }

    fn any_id() -> NodeId {
        let mut bytes = [0_u8; 20];
        bytes[0] = kani::any();
        bytes[19] = kani::any();
        NodeId::from(bytes)
    }

    fn any_info_hash() -> InfoHash {
        let mut bytes = [0_u8; 20];
        bytes[0] = kani::any();
        bytes[19] = kani::any();
        InfoHash::from(bytes)
    }

    fn any_source_addr(is_v6: bool) -> SocketAddr {
        if !is_v6 {
            SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::new(kani::any(), kani::any(), kani::any(), kani::any()),
                kani::any(),
            ))
        } else {
            SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::new(
                    kani::any(),
                    kani::any(),
                    0,
                    0,
                    0,
                    0,
                    kani::any(),
                    kani::any(),
                ),
                kani::any(),
                kani::any(),
                kani::any(),
            ))
        }
    }

    fn any_present_node(kind: u8) -> RoutingNode {
        match kind {
            0 => RoutingNode {
                id: any_id(),
                addr: SocketAddr::V4(SocketAddrV4::new(
                    Ipv4Addr::new(kani::any(), kani::any(), kani::any(), kani::any()),
                    kani::any(),
                )),
            },
            1 => RoutingNode {
                id: any_id(),
                addr: SocketAddr::V6(SocketAddrV6::new(
                    Ipv4Addr::new(kani::any(), kani::any(), kani::any(), kani::any())
                        .to_ipv6_mapped(),
                    kani::any(),
                    kani::any(),
                    kani::any(),
                )),
            },
            _ => {
                let first: u16 = kani::any_where(|&s: &u16| s != 0);
                RoutingNode {
                    id: any_id(),
                    addr: SocketAddr::V6(SocketAddrV6::new(
                        Ipv6Addr::new(first, kani::any(), 0, 0, 0, 0, kani::any(), kani::any()),
                        kani::any(),
                        kani::any(),
                        kani::any(),
                    )),
                }
            }
        }
    }

    fn optional_id_for_kind(kind: u8) -> Option<NodeId> {
        match kind {
            0 => None,
            1 => Some(NodeId::ZERO),
            _ => {
                let id = any_id();
                kani::assume(id != NodeId::ZERO);
                Some(id)
            }
        }
    }

    fn optional_hash_for_kind(kind: u8) -> Option<InfoHash> {
        match kind {
            0 => None,
            1 => Some(InfoHash::ZERO),
            _ => {
                let hash = any_info_hash();
                kani::assume(hash != InfoHash::ZERO);
                Some(hash)
            }
        }
    }

    fn is_protocol_err(err: &DhtResponderError, code: i64, msg: &[u8]) -> bool {
        matches!(
            err,
            DhtResponderError::Protocol(error)
                if error.code == code && error.message.as_bytes() == msg
        )
    }

    fn base_args(requester_id: NodeId) -> MessageArgs {
        MessageArgs {
            id: requester_id,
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

    fn query_message(query: &[u8], args: Option<MessageArgs>) -> KrpcMessage {
        KrpcMessage {
            transaction_id: ByteString::default(),
            message_type: ByteString::new(b"q".to_vec()),
            query: ByteString::new(query.to_vec()),
            args,
            response: None,
            error: None,
            observed_addr: None,
            read_only: false,
            client_id: ByteString::default(),
        }
    }

    #[kani::proof]
    #[kani::unwind(21)]
    fn missing_args_and_unknown_methods_never_panic_or_mutate_table() {
        let local_id = any_id();
        let requester_id = any_id();
        let source = any_source_addr(kani::any());
        let responder =
            DhtResponder::with_token_secret(ProofTable::<false>::new(local_id), [0; 20], 10);

        let method: u8 = kani::any_where(|&m: &u8| m < 7);
        let query: &[u8] = match method {
            0 => b"ping",
            1 => b"find_node",
            2 => b"get_peers",
            3 => b"announce_peer",
            4 => b"sample_infohashes",
            5 => b"",
            _ => b"vote",
        };
        let has_args: bool = kani::any();
        kani::assume(!has_args || method == 0 || method >= 5);

        let args = has_args.then(|| base_args(requester_id));
        let message = query_message(query, args);
        let mut token_called = false;
        let result = responder.respond_with_token(source, &message, |_, _, _, _| {
            token_called = true;
            ByteString::default()
        });

        assert!(
            responder.table.batch_calls.get() == 0,
            "missing args, ping, and unknown methods never mutate the table"
        );
        assert!(!token_called, "no token is issued");
        if !has_args {
            assert!(
                matches!(&result, Err(err) if is_protocol_err(err, PROTOCOL_ERROR, b"missing arguments")),
                "missing arguments takes precedence over every method"
            );
            kani::cover!(method == 0, "missing args on ping");
            kani::cover!(method == 6, "missing args on unknown method");
        } else if method == 0 {
            let Ok((response, got_requester)) = &result else {
                panic!("ping returns local id and requester id");
            };
            assert!(*got_requester == requester_id, "requester id preserved");
            assert!(response.id == local_id, "ping returns local id");
            assert!(response.nodes.is_none(), "ping returns no nodes");
            assert!(response.values.is_none(), "ping returns no values");
            assert!(response.token.is_none(), "ping returns no token");
            kani::cover!(true, "ping succeeds");
        } else {
            assert!(
                matches!(&result, Err(err) if is_protocol_err(err, METHOD_UNKNOWN, b"method Unknown")),
                "unknown methods return protocol error 204"
            );
            kani::cover!(method == 5, "empty method unknown");
            kani::cover!(method == 6, "non-empty method unknown");
        }
        std::mem::forget(result);
        std::mem::forget(message);
    }

    fn expected_node_projection(node: RoutingNode) -> Result<CompactNode, RoutingNode> {
        match node.addr {
            SocketAddr::V4(addr) => Ok(CompactNode {
                id: node.id,
                addr: CompactAddr {
                    ip: IpAddr::V4(*addr.ip()),
                    port: addr.port(),
                },
            }),
            SocketAddr::V6(addr) => match addr.ip().to_ipv4_mapped() {
                Some(ip) => Ok(CompactNode {
                    id: node.id,
                    addr: CompactAddr {
                        ip: IpAddr::V4(ip),
                        port: addr.port(),
                    },
                }),
                None => Err(node),
            },
        }
    }

    #[kani::proof]
    #[kani::unwind(21)]
    fn find_node_projects_nodes_or_returns_ipv6_error() {
        let local_id = any_id();
        let requester_id = any_id();
        let source = any_source_addr(false);
        let target_kind: u8 = kani::any_where(|&k: &u8| k < 3);
        let node_kind: u8 = kani::any_where(|&k: &u8| k < 3);
        let node = any_present_node(node_kind);

        let mut table = ProofTable::<true>::new(local_id);
        table.node = node;
        let responder = DhtResponder::with_token_secret(table, [0; 20], 10);

        let mut args = base_args(requester_id);
        args.target = optional_id_for_kind(target_kind);
        let message = query_message(b"find_node", Some(args));
        let result = responder.respond_with_token(source, &message, |_, _, _, _| {
            unreachable!("find_node never issues announce tokens")
        });

        assert!(
            responder.table.batch_calls.get() == 0,
            "find_node never mutates the table"
        );
        if target_kind < 2 {
            assert!(
                matches!(&result, Err(err) if is_protocol_err(err, PROTOCOL_ERROR, b"missing arguments")),
                "missing or zero target fails before table lookup"
            );
            assert!(
                responder.table.closest_calls.get() == 0,
                "table is not queried on invalid target"
            );
            kani::cover!(target_kind == 0, "find_node missing target");
            kani::cover!(target_kind == 1, "find_node zero target");
        } else {
            match (&result, expected_node_projection(node)) {
                (Ok((response, got_requester)), Ok(expected)) => {
                    assert!(*got_requester == requester_id, "requester id preserved");
                    assert!(response.id == local_id, "local id preserved");
                    assert!(response.interval.is_none(), "find_node has no interval");
                    assert!(response.samples.is_none(), "find_node has no samples");
                    let Some([actual]) = response.nodes.as_deref() else {
                        panic!("projected nodes match");
                    };
                    assert!(*actual == expected, "projected node matches");
                    kani::cover!(node_kind == 0, "find_node ipv4");
                    kani::cover!(node_kind == 1, "find_node ipv4-mapped ipv6");
                }
                (Err(DhtResponderError::NativeIpv6Node(actual)), Err(expected)) => {
                    assert!(*actual == expected, "native IPv6 node returns typed error");
                    kani::cover!(node_kind == 2, "find_node native ipv6 error");
                }
                _ => panic!("projection outcome must match node address family"),
            }
        }
        std::mem::forget(result);
        std::mem::forget(message);
    }

    #[kani::proof]
    #[kani::unwind(21)]
    fn sample_infohashes_projects_nodes_or_returns_ipv6_error() {
        let local_id = any_id();
        let requester_id = any_id();
        let source = any_source_addr(false);
        let interval: i64 = kani::any();
        let total_hashes: i64 = kani::any();
        let node_kind: u8 = kani::any_where(|&k: &u8| k < 3);
        let node = any_present_node(node_kind);
        let sample_hash = any_info_hash();

        let mut table = ProofTable::<true, false, true>::new(local_id);
        table.node = node;
        table.sample_hash = sample_hash;
        table.total_hashes = total_hashes;
        let responder = DhtResponder::with_token_secret(table, [0; 20], interval);

        let message = query_message(b"sample_infohashes", Some(base_args(requester_id)));
        let result = responder.respond_with_token(source, &message, |_, _, _, _| {
            unreachable!("sample_infohashes never issues announce tokens")
        });

        assert!(
            responder.table.batch_calls.get() == 0,
            "sample_infohashes never mutates the table"
        );
        match (&result, expected_node_projection(node)) {
            (Ok((response, got_requester)), Ok(expected)) => {
                assert!(*got_requester == requester_id, "requester id preserved");
                assert!(response.id == local_id, "local id preserved");
                assert!(response.interval == Some(interval), "interval preserved");
                assert!(response.num == Some(total_hashes), "num preserved");
                let Some([actual]) = response.nodes.as_deref() else {
                    panic!("projected nodes match");
                };
                assert!(*actual == expected, "projected node matches");
                let Some([actual_sample]) = response.samples.as_deref() else {
                    panic!("samples preserved");
                };
                assert!(*actual_sample == sample_hash, "sample hash preserved");
                kani::cover!(node_kind == 0, "sample ipv4");
                kani::cover!(node_kind == 1, "sample ipv4-mapped ipv6");
            }
            (Err(DhtResponderError::NativeIpv6Node(actual)), Err(expected)) => {
                assert!(*actual == expected, "native IPv6 node returns typed error");
                kani::cover!(node_kind == 2, "sample_infohashes native ipv6 error");
            }
            _ => panic!("projection outcome must match node address family"),
        }
        std::mem::forget(result);
        std::mem::forget(message);
    }

    #[kani::proof]
    #[kani::unwind(21)]
    fn get_peers_found_returns_peers_with_issued_token() {
        let local_id = any_id();
        let requester_id = any_id();
        let source = any_source_addr(kani::any());
        let hash_kind: u8 = kani::any_where(|&k: &u8| k < 3);
        let peer = KTableHashPeer {
            addr: any_source_addr(kani::any()),
        };

        let mut table = ProofTable::<false, true>::new(local_id);
        table.lookup_is_found = true;
        table.found_peer = peer;
        let responder = DhtResponder::with_token_secret(table, [0; 20], 10);

        let mut args = base_args(requester_id);
        let info_hash = optional_hash_for_kind(hash_kind);
        args.info_hash = info_hash;
        let message = query_message(b"get_peers", Some(args));
        let token_bytes = [kani::any::<u8>(), kani::any::<u8>()];
        let mut issued_for = None;

        let result = responder.respond_with_token(source, &message, |l, ih, req, src| {
            issued_for = Some((l, ih, req, src));
            ByteString::new(token_bytes.to_vec())
        });

        assert!(
            responder.table.batch_calls.get() == 0,
            "get_peers never mutates the table"
        );
        if hash_kind < 2 {
            assert!(
                matches!(&result, Err(err) if is_protocol_err(err, PROTOCOL_ERROR, b"missing arguments")),
                "missing or zero info_hash returns missing arguments"
            );
            assert!(responder.table.lookup_calls.get() == 0, "no table lookup");
            assert!(issued_for.is_none(), "no token issued on invalid info_hash");
            kani::cover!(hash_kind == 0, "get_peers missing info_hash");
            kani::cover!(hash_kind == 1, "get_peers zero info_hash");
        } else {
            let valid_hash = info_hash.unwrap();
            let Ok((response, got_requester)) = &result else {
                panic!("valid get_peers lookup must succeed");
            };
            assert!(*got_requester == requester_id, "requester id preserved");
            assert!(response.id == local_id, "local id preserved");
            assert!(
                issued_for == Some((local_id, valid_hash, requester_id, source)),
                "token issued for exact query inputs"
            );
            assert!(
                response
                    .token
                    .as_ref()
                    .is_some_and(|t| t.as_bytes() == token_bytes.as_slice()),
                "get_peers response carries issued token"
            );
            assert!(response.nodes.is_none(), "found peers omits closest nodes");
            let Some([actual]) = response.values.as_deref() else {
                panic!("found peers projected into values");
            };
            assert!(
                actual.ip == peer.addr.ip() && actual.port == peer.addr.port(),
                "found peers projected into values"
            );
            kani::cover!(true, "get_peers found peer");
        }
        std::mem::forget(result);
        std::mem::forget(message);
    }

    #[kani::proof]
    #[kani::unwind(21)]
    fn get_peers_closest_nodes_projects_or_returns_ipv6_error() {
        let local_id = any_id();
        let requester_id = any_id();
        let source = any_source_addr(false);
        let node_kind: u8 = kani::any_where(|&k: &u8| k < 3);
        let node = any_present_node(node_kind);

        let mut table = ProofTable::<true, false>::new(local_id);
        table.lookup_is_found = false;
        table.node = node;
        let responder = DhtResponder::with_token_secret(table, [0; 20], 10);

        let mut args = base_args(requester_id);
        let valid_hash = optional_hash_for_kind(2).unwrap();
        args.info_hash = Some(valid_hash);
        let message = query_message(b"get_peers", Some(args));
        let token_bytes = [kani::any::<u8>(), kani::any::<u8>()];
        let mut issued_for = None;

        let result = responder.respond_with_token(source, &message, |l, ih, req, src| {
            issued_for = Some((l, ih, req, src));
            ByteString::new(token_bytes.to_vec())
        });

        assert!(
            responder.table.batch_calls.get() == 0,
            "get_peers never mutates the table"
        );
        match (&result, expected_node_projection(node)) {
            (Ok((response, got_requester)), Ok(expected)) => {
                assert!(*got_requester == requester_id, "requester id preserved");
                assert!(response.id == local_id, "local id preserved");
                assert!(response.values.is_none(), "closest nodes omits values");
                assert!(
                    issued_for == Some((local_id, valid_hash, requester_id, source)),
                    "token issued for exact query inputs"
                );
                assert!(
                    response
                        .token
                        .as_ref()
                        .is_some_and(|t| t.as_bytes() == token_bytes.as_slice()),
                    "get_peers response carries issued token"
                );
                let Some([actual]) = response.nodes.as_deref() else {
                    panic!("closest nodes projected");
                };
                assert!(*actual == expected, "closest node matches projection");
                kani::cover!(node_kind == 0, "get_peers closest node ipv4");
                kani::cover!(node_kind == 1, "get_peers closest node ipv4-mapped");
            }
            (Err(DhtResponderError::NativeIpv6Node(actual)), Err(expected)) => {
                assert!(
                    *actual == expected,
                    "native IPv6 closest node returns typed error"
                );
                kani::cover!(node_kind == 2, "get_peers native ipv6 node error");
            }
            _ => panic!("get_peers closest nodes outcome must match projection"),
        }
        std::mem::forget(result);
        std::mem::forget(message);
    }

    #[kani::proof]
    #[kani::unwind(21)]
    fn announce_peer_requires_matching_token_and_records_exact_endpoint() {
        let local_id = any_id();
        let requester_id = any_id();
        let is_v6: bool = kani::any();
        let source = any_source_addr(is_v6);
        let hash_kind: u8 = kani::any_where(|&k: &u8| k < 3);
        let info_hash = optional_hash_for_kind(hash_kind);
        let expected_bytes = [kani::any::<u8>(), kani::any::<u8>()];
        let token_matches: bool = kani::any();
        let supplied_bytes = if token_matches {
            expected_bytes
        } else {
            let other = [kani::any::<u8>(), kani::any::<u8>()];
            kani::assume(other != expected_bytes);
            other
        };
        let implied_port: bool = kani::any();
        let port: Option<i64> = kani::any::<bool>().then(kani::any);

        let responder =
            DhtResponder::with_token_secret(ProofTable::<false>::new(local_id), [0; 20], 10);
        let mut args = base_args(requester_id);
        args.info_hash = info_hash;
        args.token = ByteString::new(supplied_bytes.to_vec());
        args.implied_port = implied_port;
        args.port = port;
        let message = query_message(b"announce_peer", Some(args));

        let result = responder.respond_with_token(source, &message, |_, _, _, _| {
            ByteString::new(expected_bytes.to_vec())
        });

        if hash_kind < 2 {
            assert!(
                matches!(&result, Err(err) if is_protocol_err(err, PROTOCOL_ERROR, b"missing arguments")),
                "missing or zero info_hash rejected"
            );
            assert!(
                responder.table.batch_calls.get() == 0,
                "rejected announce never mutates table"
            );
            kani::cover!(hash_kind == 0, "announce missing info_hash");
        } else if !token_matches {
            assert!(
                responder.table.batch_calls.get() == 0,
                "invalid token never mutates table"
            );
            assert!(
                matches!(&result, Err(err) if is_protocol_err(err, PROTOCOL_ERROR, b"invalid token")),
                "invalid token rejected"
            );
            kani::cover!(true, "announce invalid token");
        } else {
            let valid_hash = info_hash.unwrap();
            let Ok((response, got_requester)) = &result else {
                panic!("valid announce succeeds with empty return");
            };
            assert!(*got_requester == requester_id, "requester id preserved");
            assert!(response.id == local_id, "local id preserved");
            assert!(
                responder.table.batch_calls.get() == 1,
                "valid announce writes exactly one batch command"
            );
            let expected_port = if implied_port {
                source.port()
            } else {
                port.map_or(source.port(), |p| p as u16)
            };
            let expected_addr = match source {
                SocketAddr::V4(v4) => SocketAddr::V4(SocketAddrV4::new(*v4.ip(), expected_port)),
                SocketAddr::V6(v6) => {
                    SocketAddr::V6(SocketAddrV6::new(*v6.ip(), expected_port, 0, v6.scope_id()))
                }
            };
            assert!(
                responder.table.last_put_hash.get() == Some((valid_hash, expected_addr)),
                "valid announce records authorized hash and exact endpoint"
            );
            kani::cover!(
                implied_port && port.is_some_and(|p| (p as u16) != source.port()),
                "implied_port overrides explicit port"
            );
            kani::cover!(
                !implied_port && port.is_some_and(|p| p < 0),
                "negative explicit port truncates without panic"
            );
            kani::cover!(
                !implied_port && port.is_none(),
                "omitted explicit port falls back to source port"
            );
            kani::cover!(
                matches!(source, SocketAddr::V6(v6) if v6.scope_id() != 0),
                "ipv6 scope id preserved"
            );
        }
        std::mem::forget(result);
        std::mem::forget(message);
    }
}
#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;
    use crate::ktable_core::MAX_HASH_PEERS;
    use crate::RoutingPutResult;

    const SECRET: [u8; 20] = [0x11; 20];

    fn id(byte: u8) -> NodeId {
        NodeId::from([byte; 20])
    }

    fn info_hash(byte: u8) -> InfoHash {
        InfoHash::from([byte; 20])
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

    fn message(method: &[u8], args: Option<MessageArgs>) -> KrpcMessage {
        KrpcMessage {
            transaction_id: ByteString::new([1, 2]),
            message_type: ByteString::new(b"q".to_vec()),
            query: ByteString::new(method.to_vec()),
            args,
            response: None,
            error: None,
            observed_addr: None,
            read_only: false,
            client_id: ByteString::default(),
        }
    }

    fn responder(table: &KTable, interval: i64) -> DhtResponder {
        DhtResponder::with_token_secret(table.clone(), SECRET, interval)
    }

    fn source() -> SocketAddr {
        "192.0.2.1:6881".parse().unwrap()
    }

    #[test]
    fn args_presence_precedes_dispatch_and_errors_match_go() {
        let table = KTable::new(id(1));
        let responder = responder(&table, 10);
        for method in [
            b"ping".as_slice(),
            b"find_node",
            b"get_peers",
            b"announce_peer",
            b"sample_infohashes",
            b"unknown",
        ] {
            assert_eq!(
                responder.respond(source(), &message(method, None)),
                Err(missing_arguments())
            );
        }
        for method in [b"".as_slice(), b"unknown", b"PING", &[0, 255]] {
            assert_eq!(
                responder.respond(source(), &message(method, Some(args()))),
                Err(method_unknown())
            );
        }
        assert_eq!(
            responder
                .respond(source(), &message(b"ping", Some(args())))
                .unwrap(),
            empty_return(id(1))
        );
        assert_eq!(
            missing_arguments().to_string(),
            "KRPC error 203: missing arguments"
        );
        assert_eq!(
            method_unknown().to_string(),
            "KRPC error 204: method Unknown"
        );
        assert_eq!(invalid_token().to_string(), "KRPC error 203: invalid token");
    }

    #[test]
    fn production_constructor_owns_a_clone_of_the_shared_table() {
        let table = KTable::new(id(1));
        let responder = DhtResponder::new(&table, 10).unwrap();
        let node = RoutingNode {
            id: id(3),
            addr: "192.0.2.3:3003".parse().unwrap(),
        };
        assert_eq!(table.put_node(node), RoutingPutResult::Accepted);
        let mut find_args = args();
        find_args.target = Some(id(3));
        assert_eq!(
            responder
                .respond(source(), &message(b"find_node", Some(find_args)))
                .unwrap()
                .nodes
                .unwrap()[0]
                .id,
            id(3)
        );
    }

    #[test]
    fn find_node_validates_target_and_hardens_native_ipv6_projection() {
        let table = KTable::new(id(1));
        let responder = responder(&table, 10);
        assert_eq!(
            responder.respond(source(), &message(b"find_node", Some(args()))),
            Err(missing_arguments())
        );

        let native = RoutingNode {
            id: id(3),
            addr: SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 3),
        };
        assert_eq!(table.put_node(native), RoutingPutResult::Accepted);
        let mut find_args = args();
        find_args.target = Some(id(3));
        assert_eq!(
            responder.respond(source(), &message(b"find_node", Some(find_args))),
            Err(DhtResponderError::NativeIpv6Node(native))
        );
    }

    #[test]
    fn get_peers_distinguishes_found_empty_and_ignores_scrape() {
        let table = KTable::new(id(1));
        let node = RoutingNode {
            id: id(3),
            addr: "198.51.100.3:3003".parse().unwrap(),
        };
        assert_eq!(table.put_node(node), RoutingPutResult::Accepted);
        let responder = responder(&table, 10);
        let mut get_args = args();
        get_args.info_hash = Some(info_hash(4));
        get_args.scrape = 1;
        let miss = responder
            .respond(source(), &message(b"get_peers", Some(get_args.clone())))
            .unwrap();
        assert_eq!(miss.nodes.unwrap()[0].id, id(3));
        assert_eq!(miss.values, None);
        assert!(miss.token.is_some());
        assert_eq!(miss.seeders_bloom, None);
        assert_eq!(miss.peers_bloom, None);

        assert_eq!(
            table.put_hash(info_hash(4), &[]),
            RoutingPutResult::Accepted
        );
        get_args.scrape = -1;
        let found = responder
            .respond(source(), &message(b"get_peers", Some(get_args)))
            .unwrap();
        assert_eq!(found.nodes, None);
        assert_eq!(found.values, Some(Vec::new()));
        assert_eq!(found.token, miss.token);
        assert_eq!(found.seeders_bloom, None);
        assert_eq!(found.peers_bloom, None);
    }

    #[test]
    fn announce_validation_and_go_port_rules_control_one_hash_put() {
        let table = KTable::new(id(1));
        let responder = responder(&table, 10);
        let mut announce_args = args();
        announce_args.token = ByteString::new(b"not-a-token".to_vec());
        assert_eq!(
            responder.respond(
                source(),
                &message(b"announce_peer", Some(announce_args.clone())),
            ),
            Err(missing_arguments())
        );
        assert_eq!(table.hash_count(), 0);

        announce_args.info_hash = Some(info_hash(4));
        assert_eq!(
            responder.respond(
                source(),
                &message(b"announce_peer", Some(announce_args.clone())),
            ),
            Err(invalid_token())
        );
        assert_eq!(table.hash_count(), 0);

        let mut get_args = args();
        get_args.info_hash = Some(info_hash(4));
        announce_args.token = responder
            .respond(source(), &message(b"get_peers", Some(get_args)))
            .unwrap()
            .token
            .unwrap();
        announce_args.port = Some(-1);
        assert_eq!(
            responder
                .respond(
                    source(),
                    &message(b"announce_peer", Some(announce_args.clone())),
                )
                .unwrap(),
            empty_return(id(1))
        );
        assert_eq!(
            table.hash(info_hash(4)).unwrap().peers[0].addr.port(),
            65535
        );

        announce_args.port = Some(65_536);
        responder
            .respond(
                source(),
                &message(b"announce_peer", Some(announce_args.clone())),
            )
            .unwrap();
        assert_eq!(table.hash(info_hash(4)).unwrap().peers[0].addr.port(), 0);

        announce_args.implied_port = true;
        announce_args.port = Some(1234);
        responder
            .respond(source(), &message(b"announce_peer", Some(announce_args)))
            .unwrap();
        assert_eq!(table.hash(info_hash(4)).unwrap().peers[0].addr.port(), 6881);
    }

    #[test]
    fn a_reply_with_all_peers_fits_one_packet() {
        let table = KTable::new(id(1));
        let peers = (0..200)
            .map(|n| KTableHashPeer {
                addr: SocketAddr::new(Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, n).into(), 6881),
            })
            .collect::<Vec<_>>();
        table.put_hash(info_hash(4), &peers);
        let mut get_args = args();
        get_args.info_hash = Some(info_hash(4));
        let response = responder(&table, 10)
            .respond(source(), &message(b"get_peers", Some(get_args)))
            .unwrap();
        assert_eq!(response.values.as_ref().unwrap().len(), MAX_HASH_PEERS);

        // Others choose the transaction ID, and don't make it long.
        let mut reply = message(b"", None);
        reply.transaction_id = ByteString::new(b"transaction id".to_vec());
        reply.message_type = ByteString::new(b"r".to_vec());
        reply.response = Some(response);
        assert!(reply.encode().unwrap().len() < 1280);
    }

    #[test]
    fn announce_ignores_void_batch_rejection_and_still_succeeds() {
        let table = KTable::new(id(1));
        let responder = responder(&table, 10);
        // The routing tree rejects its own origin ID.
        let rejected_hash = info_hash(1);
        let mut get_args = args();
        get_args.info_hash = Some(rejected_hash);
        let token = responder
            .respond(source(), &message(b"get_peers", Some(get_args)))
            .unwrap()
            .token
            .unwrap();
        let mut announce_args = args();
        announce_args.info_hash = Some(rejected_hash);
        announce_args.token = token;
        assert_eq!(
            responder
                .respond(source(), &message(b"announce_peer", Some(announce_args)),)
                .unwrap(),
            empty_return(id(1))
        );
        assert_eq!(table.hash_count(), 0);
        assert_eq!(table.hash(rejected_hash), None);
    }

    #[test]
    fn scoped_announce_preserves_scope_zeroes_flowinfo_and_defaults_port() {
        let table = KTable::new(id(1));
        let responder = responder(&table, 10);
        let scoped = SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 6882, 99, 7));
        let mut get_args = args();
        get_args.info_hash = Some(info_hash(4));
        let token = responder
            .respond(scoped, &message(b"get_peers", Some(get_args)))
            .unwrap()
            .token
            .unwrap();
        let mut announce_args = args();
        announce_args.info_hash = Some(info_hash(4));
        announce_args.token = token;
        responder
            .respond(scoped, &message(b"announce_peer", Some(announce_args)))
            .unwrap();
        let stored = table.hash(info_hash(4)).unwrap().peers[0].addr;
        assert_eq!(stored.port(), 6882);
        let SocketAddr::V6(stored) = stored else {
            panic!("scoped source must remain IPv6");
        };
        assert_eq!(stored.flowinfo(), 0);
        assert_eq!(stored.scope_id(), 7);
    }

    #[test]
    fn sample_is_always_present_and_target_is_ignored() {
        let table = KTable::new(id(1));
        let responder = responder(&table, -7);
        let mut sample_args = args();
        sample_args.target = Some(id(9));
        let empty = responder
            .respond(
                source(),
                &message(b"sample_infohashes", Some(sample_args.clone())),
            )
            .unwrap();
        assert_eq!(empty.nodes, None);
        assert_eq!(empty.samples, Some(Vec::new()));
        assert_eq!(empty.num, Some(0));
        assert_eq!(empty.interval, Some(-7));

        assert_eq!(
            table.put_hash(info_hash(4), &[]),
            RoutingPutResult::Accepted
        );
        sample_args.target = Some(NodeId::ZERO);
        let populated = responder
            .respond(source(), &message(b"sample_infohashes", Some(sample_args)))
            .unwrap();
        assert_eq!(populated.samples, Some(vec![info_hash(4)]));
        assert_eq!(populated.num, Some(1));
        assert_eq!(populated.interval, Some(-7));
    }

    #[test]
    fn mapped_nodes_project_as_ipv4_and_peer_values_preserve_address_family() {
        let table = KTable::new(id(1));
        let mapped = RoutingNode {
            id: id(3),
            addr: "[::ffff:192.0.2.3]:3003".parse().unwrap(),
        };
        assert_eq!(table.put_node(mapped), RoutingPutResult::Accepted);
        assert_eq!(
            table.put_hash(info_hash(4), &[KTableHashPeer { addr: mapped.addr }],),
            RoutingPutResult::Accepted
        );
        let responder = responder(&table, 10);
        let mut find_args = args();
        find_args.target = Some(id(3));
        assert_eq!(
            responder
                .respond(source(), &message(b"find_node", Some(find_args)))
                .unwrap()
                .nodes
                .unwrap()[0]
                .addr
                .ip,
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 3))
        );

        let mut get_args = args();
        get_args.info_hash = Some(info_hash(4));
        assert_eq!(
            responder
                .respond(source(), &message(b"get_peers", Some(get_args)))
                .unwrap()
                .values
                .unwrap()[0]
                .ip,
            mapped.addr.ip()
        );
        assert!(matches!(
            table.get_hash_or_closest_nodes(info_hash(4)),
            KTableLookup::Found(_)
        ));
    }
}
