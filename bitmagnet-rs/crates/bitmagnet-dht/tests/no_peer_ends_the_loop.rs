//! What one peer can bring about costs nobody else anything: the loop that takes every datagram goes
//! on. Each test ends with a good query and its answer over a real socket.

use std::future::{pending, Future};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::Duration;

use bitmagnet_dht::{
    ByteString, DatagramReceiver, DhtAsked, DhtConcurrentSupervisor, DhtDispatcher,
    DhtInboundAdmissionPolicy, DhtInboundRateLimitDenial, DhtInboundStats, DhtInboundStatsSnapshot,
    DhtResponder, DhtRuntime, DhtRuntimeConfig, DhtRuntimeExit, KTable, KrpcMessage, MessageArgs,
    NodeId, Reach, ReceivedDatagram, TokioIpv4UdpError, TokioIpv4UdpTransport, TransactionRegistry,
    MAX_INBOUND_DATAGRAM_BYTES,
};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Far more than any step needs. It only ends a test that would hang.
const LIMIT: Duration = Duration::from_secs(30);

/// The kernel sends nothing there: no socket can listen on port 0, and a broadcast needs a permission
/// that the DHT's socket does not have.
const NOWHERE: [SocketAddrV4; 2] = [
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
    SocketAddrV4::new(Ipv4Addr::BROADCAST, 6881),
];

/// Any packet can claim any source, but a test cannot send such a packet without extra rights. So
/// this says where the datagrams come from. The replies go out through the real socket.
struct Claimed(mpsc::UnboundedReceiver<(SocketAddr, Vec<u8>)>);

impl DatagramReceiver for Claimed {
    type Error = TokioIpv4UdpError;

    fn receive<'a>(
        &'a mut self,
        buffer: &'a mut [u8],
    ) -> Pin<Box<dyn Future<Output = Result<ReceivedDatagram, Self::Error>> + Send + 'a>> {
        Box::pin(async move {
            let Some((source, wire)) = self.0.recv().await else {
                return pending().await;
            };
            buffer[..wire.len()].copy_from_slice(&wire);
            Ok(ReceivedDatagram {
                length: wire.len(),
                source,
            })
        })
    }
}

struct Always(Result<(), DhtInboundRateLimitDenial>);

impl DhtInboundAdmissionPolicy for Always {
    fn admit(&self, _source: SocketAddr) -> Result<(), DhtInboundRateLimitDenial> {
        self.0
    }
}

struct Loop {
    datagrams: mpsc::UnboundedSender<(SocketAddr, Vec<u8>)>,
    stats: DhtInboundStats,
    task: JoinHandle<()>,
}

impl Loop {
    /// With room for one query and one refusal.
    async fn start(policy: Always) -> Self {
        let (_receiver, sender) = TokioIpv4UdpTransport::bind_loopback()
            .await
            .unwrap()
            .into_parts();
        let (datagrams, claimed) = mpsc::unbounded_channel();
        let table = KTable::new(id(b'l'));
        let mut supervisor = DhtConcurrentSupervisor::new(
            Claimed(claimed),
            TransactionRegistry::default(),
            sender,
            DhtDispatcher::from_responder(DhtResponder::new(&table, 10).unwrap()),
            policy,
            NonZeroUsize::MIN,
            NonZeroUsize::MIN,
        );
        let stats = supervisor.inbound_stats();
        let task = tokio::spawn(async move {
            let exit = supervisor.run(pending()).await;
            panic!("the loop has ended: {exit:?}");
        });
        Self {
            datagrams,
            stats,
            task,
        }
    }

    fn receive(&self, source: SocketAddr, wire: Vec<u8>) {
        self.datagrams
            .send((source, wire))
            .expect("the loop still receives");
    }

    async fn until(&mut self, condition: impl Fn(DhtInboundStatsSnapshot) -> bool) {
        let seen = async {
            while !condition(self.stats.snapshot()) {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            ended = &mut self.task => panic!("{}", ended.unwrap_err()),
            seen = tokio::time::timeout(LIMIT, seen) => seen.expect("it is counted"),
        }
    }
}

fn id(byte: u8) -> NodeId {
    NodeId::from_slice(&[byte; 20]).unwrap()
}

fn query(method: &[u8], transaction_id: &[u8]) -> Vec<u8> {
    let args = MessageArgs {
        id: id(b'b'),
        info_hash: None,
        target: None,
        token: ByteString::default(),
        port: None,
        implied_port: false,
        want: None,
        no_seed: 0,
        scrape: 0,
    };
    let message = KrpcMessage {
        transaction_id: ByteString::new(transaction_id),
        message_type: ByteString::new(b"q"),
        query: ByteString::new(method),
        args: Some(args),
        response: None,
        error: None,
        observed_addr: None,
        read_only: false,
        client_id: ByteString::default(),
    };
    message.encode().unwrap()
}

async fn a_peer() -> (UdpSocket, SocketAddr) {
    let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = peer.local_addr().unwrap();
    (peer, address)
}

async fn answer_to(peer: &UdpSocket) -> KrpcMessage {
    let mut buffer = vec![0; MAX_INBOUND_DATAGRAM_BYTES];
    let length = tokio::time::timeout(LIMIT, peer.recv(&mut buffer))
        .await
        .expect("the good query gets its answer")
        .unwrap();
    KrpcMessage::decode_inbound(&buffer[..length]).unwrap()
}

#[tokio::test]
async fn a_reply_that_the_kernel_does_not_send_costs_the_next_query_nothing() {
    for nowhere in NOWHERE {
        let mut dht = Loop::start(Always(Ok(()))).await;
        dht.receive(nowhere.into(), query(b"ping", b"x1"));
        // There is room for one query. It is free again.
        dht.until(|stats| stats.reply_transport_failed == 1).await;
        let (peer, address) = a_peer().await;
        dht.receive(address, query(b"ping", b"x2"));

        let answer = answer_to(&peer).await;
        assert_eq!(answer.transaction_id.as_bytes(), b"x2", "{nowhere}");
        assert!(answer.response.is_some(), "{nowhere}: {answer:?}");
        assert_eq!(
            dht.stats.snapshot(),
            DhtInboundStatsSnapshot {
                admitted: 2,
                reply_transport_failed: 1,
                ..DhtInboundStatsSnapshot::default()
            },
            "{nowhere}"
        );
    }
}

#[tokio::test]
async fn a_refusal_that_the_kernel_does_not_send_costs_the_next_one_nothing() {
    for nowhere in NOWHERE {
        let mut dht = Loop::start(Always(Err(DhtInboundRateLimitDenial::PerIp))).await;
        dht.receive(nowhere.into(), query(b"ping", b"x1"));
        // There is room for one refusal. It is free again.
        dht.until(|stats| stats.rejection_transport_failed == 1)
            .await;
        let (peer, address) = a_peer().await;
        dht.receive(address, query(b"ping", b"x2"));

        let answer = answer_to(&peer).await;
        assert_eq!(answer.transaction_id.as_bytes(), b"x2", "{nowhere}");
        assert_eq!(answer.error.unwrap().code, 201, "{nowhere}");
    }
}

async fn runtime() -> DhtRuntime {
    DhtRuntime::start(DhtRuntimeConfig {
        bind_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        reach: Reach::Anybody,
        ..DhtRuntimeConfig::default()
    })
    .await
    .unwrap()
}

/// It answers one more peer, and stops when it is told to.
async fn still_works(runtime: DhtRuntime) {
    let (peer, _) = a_peer().await;
    peer.send_to(&query(b"ping", b"ok"), runtime.local_addr())
        .await
        .unwrap();
    let answer = answer_to(&peer).await;
    assert_eq!(answer.transaction_id.as_bytes(), b"ok");
    assert!(answer.response.is_some(), "{answer:?}");
    let exit = runtime.shutdown().await.unwrap();
    assert!(matches!(exit, DhtRuntimeExit::Shutdown), "{exit:?}");
}

/// The reply repeats the transaction id, and what is around it is longer than in the query.
#[tokio::test]
async fn a_reply_that_is_too_long_costs_the_next_query_nothing() {
    let runtime = runtime().await;
    let stats = runtime.inbound_stats();
    let around = query(b"sample_infohashes", &[b'x'; 10_000]).len() - 10_000;
    let longest = query(
        b"sample_infohashes",
        &vec![b'x'; MAX_INBOUND_DATAGRAM_BYTES - around],
    );
    assert_eq!(longest.len(), MAX_INBOUND_DATAGRAM_BYTES);
    let (peer, _) = a_peer().await;
    peer.send_to(&longest, runtime.local_addr()).await.unwrap();
    tokio::time::timeout(LIMIT, async {
        while stats.snapshot().reply_transport_failed == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the reply does not fit into a datagram");
    still_works(runtime).await;
}

/// The system tells the sender that nobody listens there any more.
#[tokio::test]
async fn a_peer_that_has_gone_costs_the_next_query_nothing() {
    let runtime = runtime().await;
    let stats = runtime.inbound_stats();
    for asked in 1..=8 {
        let (peer, _) = a_peer().await;
        peer.send_to(&query(b"ping", b"x1"), runtime.local_addr())
            .await
            .unwrap();
        drop(peer);
        tokio::time::timeout(LIMIT, async {
            while stats.snapshot().admitted < asked {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("each query arrives");
    }
    let seen = stats.snapshot();
    still_works(runtime).await;
    assert_eq!((seen.reply_transport_failed, seen.receive_failed), (0, 0));
}

#[tokio::test]
async fn a_query_of_ours_that_the_kernel_does_not_send_fails_alone() {
    let runtime = runtime().await;
    for nowhere in NOWHERE {
        let client = runtime.client();
        let refused = tokio::time::timeout(LIMIT, client.ping(nowhere.into())).await;
        let refused = refused.expect("it does not wait");
        assert!(matches!(refused, DhtAsked::NoAnswer(_)), "{nowhere}");
    }
    still_works(runtime).await;
}
