use std::net::SocketAddr;

use crate::reply::{compose_error, compose_response, generic_server_error};
use crate::{
    DhtDiscoverySender, DhtReply, DhtResponder, DhtResponderError, DhtResponderTable, KTable,
    KrpcMessage, RoutingNode,
};

/// A complete DHT dispatch result.
///
/// Local responder failures retain their typed cause while exposing only
/// Go's generic server-error response envelope to the peer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DhtDispatchOutcome {
    Reply(DhtReply),
    LocalFailure {
        reply: DhtReply,
        cause: DhtResponderError,
    },
}

impl DhtDispatchOutcome {
    /// Borrow the reply to send for either outcome without discarding a local
    /// failure's cause.
    #[must_use]
    pub const fn reply(&self) -> &DhtReply {
        match self {
            Self::Reply(reply) | Self::LocalFailure { reply, .. } => reply,
        }
    }
}

/// Synchronous dispatch and response-envelope composition for all owned DHT methods.
///
/// [`Self::from_responder`] has no side effects beyond the configured responder.
/// [`Self::with_discovery`] additively enables one bounded best-effort offer on
/// each responder success.
#[derive(Clone)]
pub struct DhtDispatcher<T = KTable> {
    responder: DhtResponder<T>,
    discovery: Option<DhtDiscoverySender>,
}

impl<T> DhtDispatcher<T> {
    /// Construct a dispatcher around one already-configured responder.
    #[must_use]
    pub const fn from_responder(responder: DhtResponder<T>) -> Self {
        Self {
            responder,
            discovery: None,
        }
    }

    /// Add a bounded best-effort node-discovery handoff.
    ///
    /// The handoff is attempted only after an exact responder success. Queue
    /// pressure or receiver shutdown never changes the reply outcome.
    #[must_use]
    pub fn with_discovery(mut self, discovery: DhtDiscoverySender) -> Self {
        self.discovery = Some(discovery);
        self
    }
}

impl<T: DhtResponderTable> DhtDispatcher<T> {
    /// Dispatch one query already routed to the DHT query path.
    ///
    /// The caller must establish that `request` is a query before calling;
    /// this layer deliberately does not revalidate `y`. Every raw method is
    /// handled: unknown methods receive protocol error 204, so the result is
    /// total under that routing precondition.
    #[must_use]
    pub fn dispatch(&self, source: SocketAddr, request: &KrpcMessage) -> DhtDispatchOutcome {
        let outcome = self.responder.respond_with_requester(source, request);
        compose_outcome(source, request, outcome, |node| {
            if let Some(discovery) = &self.discovery {
                let _offer = discovery.offer(node);
            }
        })
    }
}

fn compose_outcome(
    source: SocketAddr,
    request: &KrpcMessage,
    outcome: Result<(crate::MessageReturn, crate::NodeId), DhtResponderError>,
    on_success: impl FnOnce(RoutingNode),
) -> DhtDispatchOutcome {
    match outcome {
        Ok((response, requester_id)) => {
            on_success(RoutingNode {
                id: requester_id,
                addr: source,
            });
            DhtDispatchOutcome::Reply(compose_response(source, request, response))
        }
        Err(DhtResponderError::Protocol(error)) => {
            DhtDispatchOutcome::Reply(compose_error(source, request, error))
        }
        Err(cause @ DhtResponderError::NativeIpv6Node(_)) => DhtDispatchOutcome::LocalFailure {
            reply: compose_error(source, request, generic_server_error()),
            cause,
        },
    }
}

#[cfg(kani)]
mod proofs {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

    use super::*;
    use crate::{ByteString, KrpcError, MessageReturn, NodeId};

    fn any_source(is_v6: bool) -> SocketAddr {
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

    fn any_id() -> NodeId {
        let mut bytes = [0_u8; 20];
        bytes[0] = kani::any();
        bytes[19] = kani::any();
        NodeId::from(bytes)
    }

    fn base_request(tx_bytes: [u8; 2]) -> KrpcMessage {
        KrpcMessage {
            transaction_id: ByteString::new(tx_bytes.to_vec()),
            message_type: ByteString::new(b"q".to_vec()),
            query: ByteString::new(b"p".to_vec()),
            args: None,
            response: None,
            error: None,
            observed_addr: None,
            read_only: kani::any(),
            client_id: ByteString::new(b"B".to_vec()),
        }
    }

    fn assert_common_envelope(reply: &DhtReply, source: SocketAddr, tx_bytes: &[u8; 2]) {
        assert!(
            reply.destination == source,
            "reply destination matches source"
        );
        assert!(
            reply.message.transaction_id.as_bytes() == tx_bytes.as_slice(),
            "transaction id preserved"
        );
        assert!(
            reply.message.message_type.as_bytes() == b"r",
            "reply envelope uses y=r"
        );
        assert!(reply.message.query.is_empty(), "request query cleared");
        assert!(reply.message.args.is_none(), "request args cleared");
        assert!(
            reply.message.observed_addr.is_none(),
            "observed_addr cleared"
        );
        assert!(!reply.message.read_only, "read_only cleared");
        assert!(reply.message.client_id.is_empty(), "client_id cleared");
    }

    #[kani::proof]
    #[kani::unwind(21)]
    fn dispatch_success_composes_response_and_offers_discovery() {
        let is_v6: bool = kani::any();
        let source = any_source(is_v6);
        let tx_bytes = [kani::any::<u8>(), kani::any::<u8>()];
        let request = base_request(tx_bytes);
        let requester_id = any_id();
        let local_id = any_id();
        let outcome = Ok((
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
            },
            requester_id,
        ));

        let mut offered = None;
        let dispatched = compose_outcome(source, &request, outcome, |node| {
            offered = Some(node);
        });
        assert_common_envelope(dispatched.reply(), source, &tx_bytes);
        let DhtDispatchOutcome::Reply(reply) = &dispatched else {
            panic!("dispatch outcome class must match responder outcome");
        };
        assert!(
            offered
                == Some(RoutingNode {
                    id: requester_id,
                    addr: source
                }),
            "discovery offered on responder success"
        );
        assert!(
            reply
                .message
                .response
                .as_ref()
                .is_some_and(|r| r.id == local_id),
            "success carries response body"
        );
        assert!(reply.message.error.is_none(), "success has no error body");
        kani::cover!(!is_v6, "responder success ipv4");
        kani::cover!(is_v6, "responder success ipv6");
        std::mem::forget(dispatched);
        std::mem::forget(request);
    }

    #[kani::proof]
    #[kani::unwind(21)]
    fn dispatch_protocol_error_composes_error_without_discovery() {
        let is_v6: bool = kani::any();
        let source = any_source(is_v6);
        let tx_bytes = [kani::any::<u8>(), kani::any::<u8>()];
        let request = base_request(tx_bytes);
        let err_code: i64 = kani::any();
        let outcome = Err(DhtResponderError::Protocol(KrpcError {
            code: err_code,
            message: ByteString::new(b"err".to_vec()),
        }));

        let mut offered = None;
        let dispatched = compose_outcome(source, &request, outcome, |node| {
            offered = Some(node);
        });
        assert_common_envelope(dispatched.reply(), source, &tx_bytes);
        let DhtDispatchOutcome::Reply(reply) = &dispatched else {
            panic!("dispatch outcome class must match responder outcome");
        };
        assert!(offered.is_none(), "protocol error never triggers discovery");
        assert!(
            reply.message.response.is_none(),
            "error has no response body"
        );
        assert!(
            reply
                .message
                .error
                .as_ref()
                .is_some_and(|e| e.code == err_code),
            "protocol error preserved"
        );
        kani::cover!(!is_v6, "protocol error ipv4");
        kani::cover!(is_v6, "protocol error ipv6");
        std::mem::forget(dispatched);
        std::mem::forget(request);
    }

    #[kani::proof]
    #[kani::unwind(21)]
    fn dispatch_local_failure_composes_server_error_without_discovery() {
        let is_v6: bool = kani::any();
        let source = any_source(is_v6);
        let tx_bytes = [kani::any::<u8>(), kani::any::<u8>()];
        let request = base_request(tx_bytes);
        let native_node = RoutingNode {
            id: any_id(),
            addr: source,
        };
        let outcome = Err(DhtResponderError::NativeIpv6Node(native_node));

        let mut offered = None;
        let dispatched = compose_outcome(source, &request, outcome, |node| {
            offered = Some(node);
        });
        assert_common_envelope(dispatched.reply(), source, &tx_bytes);
        let DhtDispatchOutcome::LocalFailure { reply, cause } = &dispatched else {
            panic!("dispatch outcome class must match responder outcome");
        };
        assert!(offered.is_none(), "local failure never triggers discovery");
        assert!(
            matches!(cause, DhtResponderError::NativeIpv6Node(node) if *node == native_node),
            "local failure cause retained"
        );
        assert!(
            reply.message.response.is_none(),
            "local failure has no response body"
        );
        assert!(
            reply
                .message
                .error
                .as_ref()
                .is_some_and(|e| e.code == 202 && e.message.as_bytes() == b"server error"),
            "local failure sends generic server error 202"
        );
        kani::cover!(!is_v6, "local failure ipv4");
        kani::cover!(is_v6, "local failure ipv6");
        std::mem::forget(dispatched);
        std::mem::forget(request);
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::net::{Ipv6Addr, SocketAddrV6};
    use std::num::NonZeroUsize;
    use std::pin::Pin;
    use std::sync::{Arc, Barrier};
    use std::thread;

    use super::*;
    use crate::{
        dht_discovery_channel, send_dht_reply, ByteString, DatagramSender, DhtDiscoveryOffer,
        DhtDiscoveryStats, DhtResponderLookup, DhtResponderSample, DhtSendError, InfoHash,
        KTableCommand, KTableHashPeer, KrpcError, MessageArgs, MessageReturn, NodeId, RoutingNode,
    };

    #[derive(Clone)]
    struct Table {
        node: Option<RoutingNode>,
    }

    #[derive(Debug, PartialEq, Eq)]
    struct SendFailure;

    struct FailingSender;

    impl DatagramSender for FailingSender {
        type Error = SendFailure;

        fn send<'a>(
            &'a mut self,
            _destination: SocketAddr,
            _datagram: &'a [u8],
        ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
            Box::pin(async { Err(SendFailure) })
        }
    }

    impl DhtResponderTable for Table {
        fn origin(&self) -> NodeId {
            NodeId::ZERO
        }

        fn closest_nodes(&self, _id: NodeId) -> Vec<RoutingNode> {
            self.node.into_iter().collect()
        }

        fn get_hash_or_closest_nodes(&self, _id: InfoHash) -> DhtResponderLookup {
            DhtResponderLookup::Found {
                peers: Vec::<KTableHashPeer>::new(),
            }
        }

        fn batch_command(&self, _commands: &[KTableCommand]) {}

        fn sample_hashes_and_nodes(&self) -> DhtResponderSample {
            DhtResponderSample {
                hashes: Vec::new(),
                nodes: Vec::new(),
                total_hashes: 0,
            }
        }
    }

    fn request(method: &[u8], args: Option<MessageArgs>) -> KrpcMessage {
        KrpcMessage {
            transaction_id: ByteString::new(vec![0, 255, 1]),
            message_type: ByteString::new(b"already-routed".to_vec()),
            query: ByteString::new(method.to_vec()),
            args,
            response: Some(MessageReturn {
                id: NodeId::ZERO,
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
            error: Some(KrpcError {
                code: 999,
                message: ByteString::new(b"request-only".to_vec()),
            }),
            observed_addr: None,
            read_only: true,
            client_id: ByteString::new(b"client".to_vec()),
        }
    }

    fn args(target: Option<NodeId>) -> MessageArgs {
        MessageArgs {
            id: NodeId::ZERO,
            info_hash: None,
            target,
            token: ByteString::default(),
            port: None,
            implied_port: false,
            want: None,
            no_seed: 0,
            scrape: 0,
        }
    }

    #[test]
    fn public_outcome_api_composes_a_clean_protocol_error_reply() {
        let dispatcher = DhtDispatcher::from_responder(DhtResponder::with_token_secret(
            Table { node: None },
            [0; 20],
            300,
        ));
        let source = "192.0.2.1:6881".parse().unwrap();
        let outcome = dispatcher.dispatch(source, &request(b"unknown", Some(args(None))));
        let DhtDispatchOutcome::Reply(reply) = &outcome else {
            panic!("expected protocol reply")
        };
        assert_eq!(outcome.reply(), reply);
        assert_eq!(reply.destination, source);
        assert_eq!(reply.message.transaction_id.as_bytes(), &[0, 255, 1]);
        assert_eq!(reply.message.message_type.as_bytes(), b"r");
        assert!(reply.message.query.is_empty());
        assert!(reply.message.args.is_none());
        assert!(reply.message.response.is_none());
        assert_eq!(reply.message.error.as_ref().unwrap().code, 204);
        assert!(reply.message.observed_addr.is_none());
        assert!(!reply.message.read_only);
        assert!(reply.message.client_id.is_empty());
    }

    #[test]
    fn native_ipv6_becomes_generic_reply_and_retains_exact_cause() {
        let node = RoutingNode {
            id: NodeId::from_hex("0000000000000000000000000000000000000001").unwrap(),
            addr: SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1),
                6881,
                0,
                0,
            )),
        };
        let (discovery, mut discovered) =
            dht_discovery_channel(NonZeroUsize::new(1).expect("nonzero"));
        let dispatcher = DhtDispatcher::from_responder(DhtResponder::with_token_secret(
            Table { node: Some(node) },
            [0; 20],
            300,
        ))
        .with_discovery(discovery.clone());
        let outcome = dispatcher.dispatch(
            "192.0.2.1:1".parse().unwrap(),
            &request(b"find_node", Some(args(Some(node.id)))),
        );
        let DhtDispatchOutcome::LocalFailure { reply, cause } = outcome else {
            panic!("expected local failure")
        };
        assert_eq!(cause, DhtResponderError::NativeIpv6Node(node));
        assert!(reply.message.response.is_none());
        assert_eq!(reply.message.error.unwrap().code, 202);
        assert_eq!(discovery.stats(), DhtDiscoveryStats::default());
        assert_eq!(
            discovered.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );
    }

    #[test]
    fn successful_dispatch_offers_exact_node_without_queue_or_receiver_backpressure() {
        let (discovery, mut discovered) =
            dht_discovery_channel(NonZeroUsize::new(1).expect("nonzero"));
        let dispatcher = DhtDispatcher::from_responder(DhtResponder::with_token_secret(
            Table { node: None },
            [0; 20],
            300,
        ))
        .with_discovery(discovery.clone());
        let source = "[fe80::1%7]:6881".parse().unwrap();
        let mut first_args = args(None);
        first_args.id = NodeId::from_hex("0000000000000000000000000000000000000001").unwrap();

        assert!(matches!(
            dispatcher.dispatch(source, &request(b"ping", Some(first_args))),
            DhtDispatchOutcome::Reply(DhtReply { .. })
        ));
        assert!(matches!(
            dispatcher.dispatch(source, &request(b"ping", Some(args(None)))),
            DhtDispatchOutcome::Reply(DhtReply { .. })
        ));
        assert_eq!(
            discovered.try_recv().unwrap(),
            RoutingNode {
                id: NodeId::from_hex("0000000000000000000000000000000000000001").unwrap(),
                addr: source,
            }
        );
        assert_eq!(
            discovery.stats(),
            DhtDiscoveryStats {
                offered: 2,
                queued: 1,
                full_dropped: 1,
                receiver_closed_dropped: 0,
            }
        );

        drop(discovered);
        assert!(matches!(
            dispatcher.dispatch(source, &request(b"ping", Some(args(None)))),
            DhtDispatchOutcome::Reply(DhtReply { .. })
        ));
        assert_eq!(
            discovery.stats(),
            DhtDiscoveryStats {
                offered: 3,
                queued: 1,
                full_dropped: 1,
                receiver_closed_dropped: 1,
            }
        );
        assert_eq!(
            discovery.offer(RoutingNode {
                id: NodeId::ZERO,
                addr: source,
            }),
            DhtDiscoveryOffer::ReceiverClosed
        );
    }

    #[test]
    fn concurrent_dispatcher_clones_queue_every_success_without_drops() {
        const WORKERS: u8 = 16;
        let (discovery, mut discovered) = dht_discovery_channel(
            NonZeroUsize::new(usize::from(WORKERS)).expect("nonzero workers"),
        );
        let dispatcher = DhtDispatcher::from_responder(DhtResponder::with_token_secret(
            Table { node: None },
            [0; 20],
            300,
        ))
        .with_discovery(discovery.clone());
        let barrier = Arc::new(Barrier::new(usize::from(WORKERS)));
        let handles = (1..=WORKERS)
            .map(|value| {
                let dispatcher = dispatcher.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    let source: SocketAddr =
                        format!("192.0.2.{value}:{}", 6_880 + u16::from(value))
                            .parse()
                            .unwrap();
                    let mut request_args = args(None);
                    let mut bytes = [0_u8; 20];
                    bytes[19] = value;
                    request_args.id = NodeId::from_slice(&bytes).unwrap();
                    barrier.wait();
                    assert!(matches!(
                        dispatcher.dispatch(source, &request(b"ping", Some(request_args))),
                        DhtDispatchOutcome::Reply(DhtReply { .. })
                    ));
                    RoutingNode {
                        id: NodeId::from_slice(&bytes).unwrap(),
                        addr: source,
                    }
                })
            })
            .collect::<Vec<_>>();

        let mut expected = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        let mut actual = (0..WORKERS)
            .map(|_| discovered.try_recv().expect("one event per worker"))
            .collect::<Vec<_>>();
        expected.sort_by_key(|node| node.id);
        actual.sort_by_key(|node| node.id);
        assert_eq!(actual, expected);
        assert_eq!(
            discovery.stats(),
            DhtDiscoveryStats {
                offered: u64::from(WORKERS),
                queued: u64::from(WORKERS),
                full_dropped: 0,
                receiver_closed_dropped: 0,
            }
        );
    }

    #[test]
    fn receiver_closes_only_after_the_last_dispatcher_clone_drops() {
        let (discovery, mut discovered) =
            dht_discovery_channel(NonZeroUsize::new(1).expect("nonzero"));
        let dispatcher = DhtDispatcher::from_responder(DhtResponder::with_token_secret(
            Table { node: None },
            [0; 20],
            300,
        ))
        .with_discovery(discovery);
        let retained = dispatcher.clone();
        let source = "192.0.2.1:6881".parse().unwrap();
        assert!(matches!(
            dispatcher.dispatch(source, &request(b"ping", Some(args(None)))),
            DhtDispatchOutcome::Reply(DhtReply { .. })
        ));

        drop(dispatcher);
        assert_eq!(discovered.try_recv().unwrap().addr, source);
        assert_eq!(
            discovered.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );
        drop(retained);
        assert_eq!(
            discovered.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        );
    }

    #[tokio::test]
    async fn discovery_survives_exact_reply_transport_failure() {
        let (discovery, mut discovered) =
            dht_discovery_channel(NonZeroUsize::new(1).expect("nonzero"));
        let dispatcher = DhtDispatcher::from_responder(DhtResponder::with_token_secret(
            Table { node: None },
            [0; 20],
            300,
        ))
        .with_discovery(discovery.clone());
        let source = "192.0.2.1:6881".parse().unwrap();
        let mut request_args = args(None);
        request_args.id = NodeId::from_hex("0000000000000000000000000000000000000042").unwrap();
        let prepared = dispatcher.dispatch(source, &request(b"ping", Some(request_args)));
        assert!(matches!(prepared, DhtDispatchOutcome::Reply(_)));
        assert!(matches!(
            send_dht_reply(&mut FailingSender, prepared.reply()).await,
            Err(DhtSendError::Transport(SendFailure))
        ));
        assert_eq!(
            discovered.try_recv().unwrap(),
            RoutingNode {
                id: NodeId::from_hex("0000000000000000000000000000000000000042").unwrap(),
                addr: source,
            }
        );
        assert_eq!(
            discovery.stats(),
            DhtDiscoveryStats {
                offered: 1,
                queued: 1,
                full_dropped: 0,
                receiver_closed_dropped: 0,
            }
        );
    }
}
