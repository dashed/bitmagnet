use std::net::SocketAddr;
use std::time::Duration;

use crate::{
    register_and_send_query, ByteString, CompactAddr, CompactNode, DatagramSender, Id20, KrpcError,
    KrpcMessage, MessageArgs, MessageReturn, QuerySendError, RoutingNode, ScrapeBloomFilter,
    TransactionIdIssuer, TransactionRegistry, TransactionWaitOutcome,
};

/// The Go-compatible projection of a successful `ping` response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PingResult {
    pub id: Id20,
}

/// The Go-compatible projection of a successful `find_node` response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FindNodeResult {
    pub id: Id20,
    pub nodes: Vec<RoutingNode>,
}

/// The projection of a successful `get_peers` response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GetPeersResult {
    pub id: Id20,
    /// 200 peers of the response at most, chosen at random and in a random order.
    pub values: Vec<SocketAddr>,
    pub nodes: Vec<RoutingNode>,
}

/// The projection of a successful BEP-33 scrape response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GetPeersScrapeResult {
    pub id: Id20,
    /// Chosen as in [`GetPeersResult`].
    pub values: Vec<SocketAddr>,
    pub nodes: Vec<RoutingNode>,
    pub peers_bloom: ScrapeBloomFilter,
    pub seeders_bloom: ScrapeBloomFilter,
}

/// The projection of a successful `sample_infohashes` response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SampleInfoHashesResult {
    pub id: Id20,
    /// `None` is an absent `samples` field; `Some(empty)` advertises BEP-51. They are in a random
    /// order, so that whoever takes only some of them takes others each time.
    pub samples: Option<Vec<Id20>>,
    pub nodes: Vec<RoutingNode>,
    pub num: i64,
    pub interval: i64,
}

/// Typed failures from query registration/send, response waiting, and typed
/// response semantics.
#[derive(Debug, thiserror::Error)]
pub enum DhtClientError<E> {
    /// Registration, encoding, or the exact underlying transport failure.
    #[error("DHT query failed: {0}")]
    QuerySend(
        #[from]
        #[source]
        QuerySendError<E>,
    ),
    /// An address-verified KRPC error envelope from the queried node.
    #[error("remote KRPC error {error:?}")]
    RemoteError {
        response_source: SocketAddr,
        message: Box<KrpcMessage>,
        error: KrpcError,
    },
    /// An address-verified `y=r` envelope omitted its return dictionary.
    #[error("return data missing from response")]
    MissingReturnBody {
        response_source: SocketAddr,
        message: Box<KrpcMessage>,
    },
    /// An address-verified `y=e` envelope omitted its error body.
    #[error("error missing from response")]
    MissingErrorBody {
        response_source: SocketAddr,
        message: Box<KrpcMessage>,
    },
    /// A successful BEP-33 scrape response omitted one or both filters.
    #[error(
        "missing bloom filter in scrape response (missing peers: {missing_peers}, missing seeders: {missing_seeders})"
    )]
    MissingScrapeBloomFilters {
        response_source: SocketAddr,
        message: Box<KrpcMessage>,
        missing_peers: bool,
        missing_seeders: bool,
    },
    /// The configured query timeout elapsed after the datagram send succeeded.
    #[error("query timed out")]
    Timeout,
    /// The shared transaction registry closed while the query was pending.
    #[error("transaction registry closed")]
    RegistryClosed,
}

/// Why a question has no answer.
pub trait Unanswered {
    /// Whether it says something about the node that was asked. If not, the node
    /// stays in the table.
    fn is_about_the_node(&self) -> bool;
}

#[cfg(test)]
impl Unanswered for () {
    fn is_about_the_node(&self) -> bool {
        true
    }
}

#[cfg(test)]
impl Unanswered for &'static str {
    fn is_about_the_node(&self) -> bool {
        *self != "not asked"
    }
}

struct AcceptedQueryResponse {
    response_source: SocketAddr,
    message: Box<KrpcMessage>,
    response: Box<MessageReturn>,
}

/// A typed client for production Go's outbound DHT adapter methods.
///
/// Clones share the transaction registry while retaining the same local ID and
/// post-send query timeout.
pub struct DhtClient<I> {
    local_id: Id20,
    registry: TransactionRegistry<I>,
    query_timeout: Duration,
}

impl<I> Clone for DhtClient<I> {
    fn clone(&self) -> Self {
        Self {
            local_id: self.local_id,
            registry: self.registry.clone(),
            query_timeout: self.query_timeout,
        }
    }
}

impl<I> DhtClient<I>
where
    I: TransactionIdIssuer,
{
    #[must_use]
    pub fn new(local_id: Id20, registry: &TransactionRegistry<I>, query_timeout: Duration) -> Self {
        Self {
            local_id,
            registry: registry.clone(),
            query_timeout,
        }
    }

    /// Send one `ping`, await its response, and project only the responder ID.
    pub async fn ping<S>(
        &self,
        sender: &mut S,
        remote: SocketAddr,
    ) -> Result<PingResult, DhtClientError<S::Error>>
    where
        S: DatagramSender,
    {
        let accepted = self
            .query(
                sender,
                remote,
                ByteString::new(b"ping"),
                self.args(None, None, 0),
            )
            .await?;
        Ok(PingResult {
            id: accepted.response.id,
        })
    }

    /// Send one `find_node` and preserve only ordered `r.nodes` entries.
    pub async fn find_node<S>(
        &self,
        sender: &mut S,
        remote: SocketAddr,
        target: Id20,
    ) -> Result<FindNodeResult, DhtClientError<S::Error>>
    where
        S: DatagramSender,
    {
        let accepted = self
            .query(
                sender,
                remote,
                ByteString::new(b"find_node"),
                self.args(None, Some(target), 0),
            )
            .await?;
        let response = *accepted.response;
        Ok(FindNodeResult {
            id: response.id,
            nodes: project_nodes(response.nodes),
        })
    }

    /// Send one `get_peers` query, and take some of the peers and all nodes of the response.
    pub async fn get_peers<S>(
        &self,
        sender: &mut S,
        remote: SocketAddr,
        info_hash: Id20,
    ) -> Result<GetPeersResult, DhtClientError<S::Error>>
    where
        S: DatagramSender,
    {
        let accepted = self
            .query(
                sender,
                remote,
                ByteString::new(b"get_peers"),
                self.args(Some(info_hash), None, 0),
            )
            .await?;
        let response = *accepted.response;
        Ok(GetPeersResult {
            id: response.id,
            values: some_peers(response.values.unwrap_or_default()),
            nodes: project_nodes(response.nodes),
        })
    }

    /// Send one BEP-33 scrape query and require both response bloom filters.
    pub async fn get_peers_scrape<S>(
        &self,
        sender: &mut S,
        remote: SocketAddr,
        info_hash: Id20,
    ) -> Result<GetPeersScrapeResult, DhtClientError<S::Error>>
    where
        S: DatagramSender,
    {
        let accepted = self
            .query(
                sender,
                remote,
                ByteString::new(b"get_peers"),
                self.args(Some(info_hash), None, 1),
            )
            .await?;
        let response = *accepted.response;
        let missing_peers = response.peers_bloom.is_none();
        let missing_seeders = response.seeders_bloom.is_none();
        let (peers_bloom, seeders_bloom) = match (response.peers_bloom, response.seeders_bloom) {
            (Some(peers_bloom), Some(seeders_bloom)) => (peers_bloom, seeders_bloom),
            _ => {
                return Err(DhtClientError::MissingScrapeBloomFilters {
                    response_source: accepted.response_source,
                    message: accepted.message,
                    missing_peers,
                    missing_seeders,
                });
            }
        };
        Ok(GetPeersScrapeResult {
            id: response.id,
            values: some_peers(response.values.unwrap_or_default()),
            nodes: project_nodes(response.nodes),
            peers_bloom,
            seeders_bloom,
        })
    }

    /// Send one BEP-51 query, preserving samples-field presence and signed
    /// counter/interval values.
    pub async fn sample_infohashes<S>(
        &self,
        sender: &mut S,
        remote: SocketAddr,
        target: Id20,
    ) -> Result<SampleInfoHashesResult, DhtClientError<S::Error>>
    where
        S: DatagramSender,
    {
        let accepted = self
            .query(
                sender,
                remote,
                ByteString::new(b"sample_infohashes"),
                self.args(None, Some(target), 0),
            )
            .await?;
        let response = *accepted.response;
        let mut samples = response.samples;
        if let Some(samples) = &mut samples {
            fastrand::shuffle(samples);
        }
        Ok(SampleInfoHashesResult {
            id: response.id,
            samples,
            nodes: project_nodes(response.nodes),
            num: response.num.unwrap_or_default(),
            interval: response.interval.unwrap_or_default(),
        })
    }

    fn args(&self, info_hash: Option<Id20>, target: Option<Id20>, scrape: i64) -> MessageArgs {
        MessageArgs {
            id: self.local_id,
            info_hash,
            target,
            token: ByteString::default(),
            port: None,
            implied_port: false,
            want: None,
            no_seed: 0,
            scrape,
        }
    }

    async fn query<S>(
        &self,
        sender: &mut S,
        remote: SocketAddr,
        query: ByteString,
        args: MessageArgs,
    ) -> Result<AcceptedQueryResponse, DhtClientError<S::Error>>
    where
        S: DatagramSender,
    {
        let pending = register_and_send_query(&self.registry, sender, remote, query, args)
            .await
            .map_err(DhtClientError::QuerySend)?;

        match pending.wait(self.query_timeout).await {
            TransactionWaitOutcome::Response {
                source,
                message,
                response,
            } => Ok(AcceptedQueryResponse {
                response_source: source,
                message,
                response,
            }),
            TransactionWaitOutcome::RemoteError {
                source,
                message,
                error,
            } => Err(DhtClientError::RemoteError {
                response_source: source,
                message,
                error,
            }),
            TransactionWaitOutcome::MissingReturnBody { source, message } => {
                Err(DhtClientError::MissingReturnBody {
                    response_source: source,
                    message,
                })
            }
            TransactionWaitOutcome::MissingErrorBody { source, message } => {
                Err(DhtClientError::MissingErrorBody {
                    response_source: source,
                    message,
                })
            }
            TransactionWaitOutcome::Timeout => Err(DhtClientError::Timeout),
            TransactionWaitOutcome::RegistryClosed => Err(DhtClientError::RegistryClosed),
            TransactionWaitOutcome::Cancelled => {
                unreachable!("PendingTransaction::wait never returns cancellation")
            }
        }
    }
}

fn project_nodes(nodes: Option<Vec<CompactNode>>) -> Vec<RoutingNode> {
    nodes
        .unwrap_or_default()
        .into_iter()
        .map(|node| RoutingNode {
            id: node.id,
            addr: SocketAddr::new(node.addr.ip, node.addr.port),
        })
        .collect()
}

/// How many peers we take from one response. An ordinary packet of up to 1,500 bytes has fewer:
/// a peer takes 8 of them.
const MOST_PEERS: usize = 200;

/// A random choice of the peers, in a random order, so that no order of the response decides
/// which of them we connect to. A peer that is named twice counts twice.
fn some_peers(mut peers: Vec<CompactAddr>) -> Vec<SocketAddr> {
    fastrand::shuffle(&mut peers);
    peers
        .iter()
        .take(MOST_PEERS)
        .map(|peer| SocketAddr::new(peer.ip, peer.port))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::Future;
    use std::pin::Pin;

    use crate::{DeliveryOutcome, TransactionId, TransactionIdSourceError};

    use super::*;

    fn numbered(number: usize) -> CompactAddr {
        let [.., high, low] = number.to_be_bytes();
        CompactAddr {
            ip: std::net::Ipv4Addr::new(10, 0, high, low).into(),
            port: 1,
        }
    }

    fn times_taken(peers: &[CompactAddr]) -> std::collections::HashMap<SocketAddr, usize> {
        let mut times = std::collections::HashMap::new();
        for peer in some_peers(peers.to_vec()) {
            *times.entry(peer).or_default() += 1;
        }
        times
    }

    #[test]
    fn a_response_gives_200_peers_at_most() {
        for named in [0, 1, 199, 200, 201, 8_000] {
            let peers: Vec<_> = (0..named).map(numbered).collect();
            let taken = times_taken(&peers);
            assert!(taken.values().all(|times| *times == 1), "{named} peers");
            assert_eq!(taken.len(), named.min(200), "{named} peers");
        }
        // Each peer is named twice.
        for named in [99, 100, 101, 4_000] {
            let peers: Vec<_> = (0..named).chain(0..named).map(numbered).collect();
            let taken = times_taken(&peers);
            assert!(taken.values().all(|times| *times <= 2), "{named} twice");
            let all: usize = taken.values().sum();
            assert_eq!(all, (2 * named).min(200), "{named} twice");
        }
    }

    #[test]
    fn no_order_of_a_response_decides_which_peers_are_taken() {
        // About half of them are from the second half of the response.
        let peers: Vec<_> = (0..8_000).map(numbered).collect();
        let late = SocketAddr::new(numbered(4_000).ip, 1);
        let taken: Vec<_> = (0..20).flat_map(|_| some_peers(peers.clone())).collect();
        assert_eq!(taken.len(), 4_000);
        let from_the_second_half = taken.iter().filter(|peer| **peer >= late).count();
        assert!(
            (1_500..2_500).contains(&from_the_second_half),
            "{from_the_second_half} of 4000 are from the second half"
        );

        // The first of 100 comes first in 2 of 200 responses, more or less.
        let first = SocketAddr::new(numbered(0).ip, 1);
        let comes_first = |_: &i32| some_peers(peers[..100].to_vec())[0] == first;
        let times = (0..200).filter(comes_first).count();
        assert!(times < 20, "it comes first in {times} of 200");
    }

    #[test]
    fn the_same_seed_takes_the_same_peers_in_the_same_order() {
        let peers: Vec<_> = (0..300).map(numbered).collect();
        let with_seed = |seed| {
            fastrand::seed(seed);
            some_peers(peers.clone())
        };
        let taken = with_seed(1);
        assert_eq!(taken.len(), 200);
        assert_eq!(taken, with_seed(1));
        assert_ne!(taken, with_seed(2));
        let first_200 = peers[..200].iter();
        let first_200: Vec<_> = first_200.map(|p| SocketAddr::new(p.ip, p.port)).collect();
        assert_ne!(taken, first_200, "that is the order of the response");
    }

    struct NonCloneIssuer(u16);

    impl TransactionIdIssuer for NonCloneIssuer {
        fn issue(&mut self) -> Result<TransactionId, TransactionIdSourceError> {
            let value = self.0;
            self.0 = self.0.wrapping_add(1);
            Ok(TransactionId::from(value.to_be_bytes()))
        }
    }

    struct RespondingSender<I> {
        registry: TransactionRegistry<I>,
        source: SocketAddr,
        response: MessageReturn,
        queries: Vec<KrpcMessage>,
    }

    impl<I> DatagramSender for RespondingSender<I>
    where
        I: TransactionIdIssuer,
    {
        type Error = Infallible;

        fn send<'a>(
            &'a mut self,
            _destination: SocketAddr,
            datagram: &'a [u8],
        ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
            let query = KrpcMessage::decode_inbound(datagram).expect("typed client query decodes");
            let response = KrpcMessage {
                transaction_id: query.transaction_id.clone(),
                message_type: ByteString::new(b"r"),
                query: ByteString::default(),
                args: None,
                response: Some(self.response.clone()),
                error: None,
                observed_addr: None,
                read_only: false,
                client_id: ByteString::default(),
            };
            assert_eq!(
                self.registry.deliver(self.source, response),
                DeliveryOutcome::Delivered
            );
            self.queries.push(query);
            Box::pin(async { Ok(()) })
        }
    }

    fn id(last: u8) -> Id20 {
        let mut value = [0; 20];
        value[19] = last;
        Id20::from_slice(&value).expect("twenty bytes")
    }

    fn response(id: Id20) -> MessageReturn {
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

    fn harness(
        response: MessageReturn,
    ) -> (
        DhtClient<NonCloneIssuer>,
        RespondingSender<NonCloneIssuer>,
        SocketAddr,
    ) {
        let registry = TransactionRegistry::new(NonCloneIssuer(1));
        let remote = "192.0.2.1:6881".parse().expect("test address");
        let client = DhtClient::new(id(1), &registry, Duration::from_secs(4));
        let sender = RespondingSender {
            registry,
            source: remote,
            response,
            queries: Vec::new(),
        };
        (client, sender, remote)
    }

    #[tokio::test]
    async fn clones_share_a_registry_without_requiring_the_issuer_to_clone() {
        let (client, mut sender, remote) = harness(response(id(2)));
        let clone = client.clone();
        assert_eq!(
            clone
                .ping(&mut sender, remote)
                .await
                .expect("ping response"),
            PingResult { id: id(2) }
        );
        assert_eq!(sender.queries.len(), 1);
    }

    #[tokio::test]
    async fn peer_and_sample_methods_build_exact_arguments_and_preserve_projections() {
        let node = CompactNode {
            id: id(3),
            addr: CompactAddr {
                ip: "192.0.2.3".parse().expect("test IP"),
                port: 0,
            },
        };
        let value = CompactAddr {
            ip: "2001:db8::4".parse().expect("test IP"),
            port: u16::MAX,
        };
        let mut get_response = response(id(2));
        get_response.nodes = Some(vec![node, node]);
        get_response.nodes6 = Some(vec![node]);
        get_response.values = Some(vec![value, value]);
        get_response.samples = Some(vec![id(9)]);
        let (client, mut sender, remote) = harness(get_response);
        let result = client
            .get_peers(&mut sender, remote, Id20::ZERO)
            .await
            .expect("get_peers response");
        assert_eq!(result.nodes.len(), 2);
        assert_eq!(result.nodes[0], result.nodes[1]);
        assert_eq!(result.values.len(), 2);
        assert_eq!(result.values[0], result.values[1]);
        let query = &sender.queries[0];
        assert_eq!(query.query.as_bytes(), b"get_peers");
        let args = query.args.as_ref().expect("query args");
        assert_eq!(args.info_hash, None, "zero info hash is omitted by codec");
        assert_eq!(args.target, None);
        assert_eq!(args.want, None);
        assert_eq!(args.no_seed, 0);
        assert_eq!(args.scrape, 0);

        let mut sample_response = response(id(5));
        sample_response.samples = Some(Vec::new());
        sample_response.num = Some(i64::MIN);
        sample_response.interval = Some(i64::MAX);
        sender.response = sample_response;
        let result = client
            .sample_infohashes(&mut sender, remote, Id20::ZERO)
            .await
            .expect("sample_infohashes response");
        assert_eq!(result.samples, Some(Vec::new()));
        assert_eq!(result.num, i64::MIN);
        assert_eq!(result.interval, i64::MAX);
        let query = &sender.queries[1];
        assert_eq!(query.query.as_bytes(), b"sample_infohashes");
        let args = query.args.as_ref().expect("query args");
        assert_eq!(args.target, None, "zero target is omitted by codec");
        assert_eq!(args.info_hash, None);
        assert_eq!(args.want, None);
        assert_eq!(args.no_seed, 0);
        assert_eq!(args.scrape, 0);
    }

    #[tokio::test]
    async fn samples_come_in_a_random_order() {
        let sent: Vec<_> = (0..100).map(id).collect();
        let mut sample_response = response(id(200));
        sample_response.samples = Some(sent.clone());
        let (client, mut sender, remote) = harness(sample_response);
        let mut with_seed = async |seed| {
            fastrand::seed(seed);
            let result = client.sample_infohashes(&mut sender, remote, id(7)).await;
            result.expect("a sample").samples.expect("hashes")
        };
        let mut samples = with_seed(1).await;
        assert_eq!(samples, with_seed(1).await);
        assert_ne!(samples, with_seed(2).await);
        assert_ne!(samples, sent);
        samples.sort_unstable();
        assert_eq!(samples, sent);
    }

    #[tokio::test]
    async fn scrape_requires_both_filters_and_retains_the_accepted_envelope() {
        let (client, mut sender, remote) = harness(response(id(2)));
        let error = client
            .get_peers_scrape(&mut sender, remote, id(7))
            .await
            .expect_err("missing scrape filters");
        let DhtClientError::MissingScrapeBloomFilters {
            response_source,
            message,
            missing_peers,
            missing_seeders,
        } = error
        else {
            panic!("unexpected scrape error")
        };
        assert_eq!(response_source, remote);
        assert!(missing_peers);
        assert!(missing_seeders);
        assert_eq!(message.response.as_ref().expect("return body").id, id(2));
        assert!(error_message_prefix(missing_peers, missing_seeders)
            .starts_with("missing bloom filter in scrape response"));
        let args = sender.queries[0].args.as_ref().expect("query args");
        assert_eq!(args.info_hash, Some(id(7)));
        assert_eq!(args.scrape, 1);
        assert_eq!(args.want, None);
        assert_eq!(args.no_seed, 0);

        let mut complete = response(id(8));
        complete.peers_bloom = Some(ScrapeBloomFilter::EMPTY);
        complete.seeders_bloom = Some(ScrapeBloomFilter::EMPTY);
        sender.response = complete;
        let result = client
            .get_peers_scrape(&mut sender, remote, id(7))
            .await
            .expect("all-zero scrape filters are valid");
        assert_eq!(result.peers_bloom, ScrapeBloomFilter::EMPTY);
        assert_eq!(result.seeders_bloom, ScrapeBloomFilter::EMPTY);
    }

    fn error_message_prefix(missing_peers: bool, missing_seeders: bool) -> String {
        DhtClientError::<Infallible>::MissingScrapeBloomFilters {
            response_source: "192.0.2.1:1".parse().expect("test address"),
            message: Box::new(KrpcMessage {
                transaction_id: ByteString::default(),
                message_type: ByteString::new(b"r"),
                query: ByteString::default(),
                args: None,
                response: None,
                error: None,
                observed_addr: None,
                read_only: false,
                client_id: ByteString::default(),
            }),
            missing_peers,
            missing_seeders,
        }
        .to_string()
    }
}
