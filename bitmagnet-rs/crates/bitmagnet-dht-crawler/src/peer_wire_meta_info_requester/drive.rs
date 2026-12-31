//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/metadata_exchange.spock` with the real
//! requester. `drive-metadata-exchange.sh` starts it.
//!
//! What is real: the requester, from the connection to the parsed metadata, and TCP. What is not: the peer. It
//! listens on 127.0.0.1 and sends what the steps say. The requester refuses such an address, so the driver opens the
//! connection. `dht_addresses.spock` is about whom it connects to.
//!
//! Each step plays the whole conversation again, with a new connection, and then the peer closes its side. A
//! requester that wants to hear more finds the end of the stream, and so nobody has to guess how long to wait for it.

use std::future::ready;
use std::io::{BufRead as _, ErrorKind, Write as _};
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use bitmagnet_dht::{Door, InfoHash, Reach};
use bitmagnet_metadata_exchange::PIECE_SIZE;
use bitmagnet_metainfo::ParseInfoError;
use serde_json::{json, Value};
use sha1::{Digest as _, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::{
    DhtPeerWireMetaInfoRequester, DhtPeerWireMetaInfoRequesterConfig,
    DhtPeerWireMetaInfoRequesterError as Error, DhtPeerWireMetaInfoRequesterStage as Stage,
    EXTENSION_HANDSHAKE_REQUEST, HANDSHAKE_SIZE,
};
use crate::budget::{Budget, DhtHeldInfo, HELD_LIMIT};
use crate::request_meta_info::DhtMetaInfoFailure;

const US: [u8; 20] = *b"-XX0001-us0123456789";
const PEER: [u8; 20] = *b"-YY0001-peer01234567";

/// What the peer says it is, before its hash and its ID. It knows the extension protocol.
const GREETING: &[u8; 28] = b"\x13BitTorrent protocol\0\0\0\0\0\x10\0\0";

/// A torrent that may be saved, whose metadata has exactly this size. The key of its padding sorts after all others, as it has to.
pub(super) fn metadata(size: usize) -> Vec<u8> {
    let start =
        "d6:lengthi1024e4:name8:metadata12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaa2:zz";
    let all = |padding: usize| start.len() + padding.to_string().len() + 1 + padding + 1;
    let padding = (0..size).find(|padding| all(*padding) == size);
    let padding = padding.expect("no size here is one that a longer number skips");
    let mut info = format!("{start}{padding}:").into_bytes();
    // No piece looks like another.
    info.extend((0..padding).map(|at| b'a' + u8::try_from((at / 1000 + at) % 26).unwrap()));
    info.push(b'e');
    assert_eq!(info.len(), size);
    info
}

/// A BitTorrent message.
pub(crate) fn message(body: &[u8]) -> Vec<u8> {
    let mut message = u32::try_from(body.len()).unwrap().to_be_bytes().to_vec();
    message.extend(body);
    message
}

/// A message about metadata, under the number that the requester has given out for them.
pub(crate) fn about_metadata(header: &str, bytes: &[u8]) -> Vec<u8> {
    message(&[b"\x14\x01", header.as_bytes(), bytes].concat())
}

/// What the peer has got in the meantime.
pub(crate) struct Heard(Vec<u8>);

impl Heard {
    /// The numbers of the pieces that it was asked for, and under which number each time.
    pub(super) fn requests(&self, complete: bool) -> Vec<(u8, usize)> {
        let begin = HANDSHAKE_SIZE + EXTENSION_HANDSHAKE_REQUEST.len();
        let mut rest = self.0.get(begin..).unwrap_or_default();
        let mut requests = Vec::new();
        while let Some((length, after)) = rest.split_first_chunk::<4>() {
            let length = usize::try_from(u32::from_be_bytes(*length)).unwrap();
            let (body, after) = after.split_at(length);
            assert_eq!(body[0], 20, "an extension message");
            let header = std::str::from_utf8(&body[2..]).unwrap();
            let piece = header
                .strip_prefix("d8:msg_typei0e5:piecei")
                .and_then(|piece| piece.strip_suffix("ee"))
                .expect("a request for a piece");
            requests.push((body[1], piece.parse().unwrap()));
            rest = after;
        }
        assert!(!complete || rest.is_empty(), "a partial request length");
        requests
    }
}

/// What a peer does when it has said everything.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum PeerEnd {
    Closes,
    /// The connection stays until the other side leaves.
    FallsSilent,
}

/// A peer on this machine that sends these parts, one after the other.
pub(crate) struct Peer {
    pub(crate) address: SocketAddr,
    /// Ends with the connection.
    pub(crate) talk: JoinHandle<Heard>,
    /// Only for a complete script. A timeout or cancellation still drops its connection.
    drained: Option<oneshot::Receiver<std::io::Result<()>>>,
}

impl Peer {
    pub(crate) async fn start(parts: Vec<Vec<u8>>, end: PeerEnd) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        Self::listen(listener, parts, end)
    }

    pub(super) fn listen(listener: TcpListener, parts: Vec<Vec<u8>>, end: PeerEnd) -> Self {
        let address = listener.local_addr().unwrap();
        let (finished, drained) = oneshot::channel();
        let talk = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            stream.set_nodelay(true).unwrap();
            let (mut from, mut to) = stream.into_split();
            let says = async move {
                for part in parts {
                    // The requester may have left.
                    if to.write_all(&part).await.is_err() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                if end == PeerEnd::Closes {
                    let _ = to.shutdown().await;
                }
                to
            };
            let hears = async {
                let mut heard = Vec::new();
                let result = from.read_to_end(&mut heard).await.map(|_| ());
                let _ = finished.send(result);
                Heard(heard)
            };
            // The first one keeps its half of the connection until the other side has left.
            tokio::join!(says, hears).1
        });
        Self {
            address,
            talk,
            drained: (end == PeerEnd::Closes).then_some(drained),
        }
    }
}

impl DhtPeerWireMetaInfoRequester {
    /// As `request`, but the peer may be on this machine.
    pub(crate) async fn request_anybody(
        &self,
        info_hash: InfoHash,
        address: SocketAddr,
    ) -> Result<DhtHeldInfo, DhtMetaInfoFailure> {
        self.ask_anybody(info_hash, address, None)
            .await
            .map_err(DhtMetaInfoFailure::from)
    }

    async fn ask_anybody(
        &self,
        info_hash: InfoHash,
        address: SocketAddr,
        drained: Option<oneshot::Receiver<std::io::Result<()>>>,
    ) -> Result<DhtHeldInfo, Error> {
        let SocketAddr::V4(peer) = address else {
            panic!("{address} is not an IPv4 address");
        };
        if drained.is_none() {
            return self
                .request_ipv4_with_connector_factory(info_hash, peer, move || async move {
                    let passed = Door::new(Reach::Anybody).pass(address).unwrap();
                    passed
                        .connect()
                        .await
                        .map_err(|source| Error::Connect { peer, source })
                })
                .await;
        }
        let mut socket = None;
        let connection = async {
            let passed = Door::new(Reach::Anybody).pass(address).unwrap();
            let opened = passed.connect().await;
            let stream = opened.map_err(|source| Error::Connect { peer, source })?;
            Ok(socket.insert(stream))
        };
        let result = self
            .request_ipv4_with_connector(info_hash, peer, connection)
            .await;
        // A successful write can still be queued locally. When we need to see every
        // request, let the peer finish reading before a zero-linger close can reset it.
        // Its writer may still be busy, so wait only for the reader.
        if let (Some(mut socket), Some(drained)) = (socket, drained) {
            tokio::time::timeout(self.config.request_timeout, async {
                socket
                    .shutdown()
                    .await
                    .expect("finish writing the requests");
                drained
                    .await
                    .expect("the peer read the requests")
                    .expect("the peer reached EOF");
            })
            .await
            .expect("the peer drained the requests in time");
        }
        result
    }

    /// As `request`, with a peer at the other end of this stream.
    pub(crate) async fn request_through<S>(
        &self,
        info_hash: InfoHash,
        peer: SocketAddr,
        stream: S,
    ) -> Result<DhtHeldInfo, DhtMetaInfoFailure>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let SocketAddr::V4(peer) = peer else {
            panic!("{peer} is not an IPv4 address");
        };
        self.request_ipv4_with_connector(info_hash, peer, ready(Ok(stream)))
            .await
            .map_err(DhtMetaInfoFailure::from)
    }
}

/// What the real requester makes of the peer at this address, in the words of the model.
pub(super) async fn request(
    peer: &mut Peer,
    hash: [u8; 20],
    request_timeout: Duration,
) -> &'static str {
    let requester = DhtPeerWireMetaInfoRequester::with_config(
        bitmagnet_dht::NodeId::from(US),
        Budget::new(HELD_LIMIT),
        DhtPeerWireMetaInfoRequesterConfig {
            connect_timeout: Duration::from_secs(60),
            request_timeout,
            ..DhtPeerWireMetaInfoRequesterConfig::default()
        },
    );
    let hash_to_ask = InfoHash::from_slice(&hash).unwrap();
    let result = requester
        .ask_anybody(hash_to_ask, peer.address, peer.drained.take())
        .await;
    let outcome = match result {
        Ok(info) if info.info_hash_v1() == Some(hash) => "Got",
        Ok(_) => "it has got the metadata of another torrent",
        // It wanted to hear more, and the peer has closed its side.
        Err(Error::Io {
            stage:
                Stage::BitTorrentHandshakeRead | Stage::MessageLengthRead | Stage::MessageBodyRead,
            source,
            ..
        }) if source.kind() == ErrorKind::UnexpectedEof => "Waits",
        Err(Error::RequestTimeout { .. }) => "TimeIsUp",
        Err(Error::Parse(ParseInfoError::WrongHash)) => "WrongHash",
        Err(Error::InvalidHandshakeProtocol) => "Protocol",
        Err(Error::ExtensionProtocolUnsupported) => "Extensions",
        Err(Error::InfoHashMismatch) => "Torrent",
        Err(
            Error::InvalidMetadataSize(_)
            | Error::MissingExtensionHandshakeField {
                field: "metadata_size",
            },
        ) => "ItsSize",
        Err(
            Error::InvalidRemoteUtMetadataId(_)
            | Error::MissingExtensionHandshakeField {
                field: "m.ut_metadata",
            },
        ) => "ItsNumber",
        Err(Error::MetadataRejected { .. }) => "Rejected",
        Err(Error::MetadataTotalSizeMismatch { .. }) => "OtherSize",
        Err(Error::InvalidPieceIndex { .. }) => "NoSuchPiece",
        Err(Error::DuplicatePiece { .. }) => "Twice",
        Err(Error::InvalidPieceLength { .. }) => "ItsLength",
        Err(error) => panic!("no peer here causes this: {error}"),
    };
    // These conversations use valid info. Only two outcomes reach the raw check.
    assert_eq!(
        requester.checks.counters().map(|n| n.get()),
        [
            u64::from(outcome == "Got"),
            u64::from(outcome == "WrongHash")
        ],
        "info checks for {outcome}"
    );
    outcome
}

/// The hello of a peer that was asked for this torrent.
pub(crate) fn greeting(how: &str, hash: [u8; 20]) -> Vec<u8> {
    let mut greeting = [&GREETING[..], &hash, &PEER].concat();
    match how {
        "AsAsked" => {}
        "OfAnotherProtocol" => greeting[19] ^= 1,
        "WithoutExtensions" => greeting[25] = 0xef,
        "AboutAnotherTorrent" => greeting[47] ^= 1,
        _ => panic!("{how} is no greeting"),
    }
    greeting
}

struct Setup {
    pieces: usize,
    messages: usize,
    /// The bytes of the last piece.
    last: usize,
    bug: Option<String>,
}

impl Setup {
    fn parse(words: &str) -> Self {
        let mut setup = Self {
            pieces: 1,
            messages: 0,
            last: PIECE_SIZE,
            bug: None,
        };
        for word in words.split_whitespace() {
            let (name, value) = word.split_once('=').expect("NAME=VALUE");
            match name {
                "pieces" => setup.pieces = value.parse().unwrap(),
                "messages" => setup.messages = value.parse().unwrap(),
                "last" => setup.last = value.parse().unwrap(),
                "bug" => setup.bug = Some(value.to_owned()),
                _ => panic!("{name} is no setting"),
            }
        }
        setup
    }

    fn has_bug(&self, name: &str) -> bool {
        self.bug.as_deref() == Some(name)
    }
}

struct Crawler {
    setup: Setup,
    runtime: Runtime,
    metadata: Vec<u8>,
    /// What the peer has sent, as bytes and as the model calls it.
    parts: Vec<Vec<u8>>,
    greeting: Value,
    offer: Value,
    /// How the peer wants to be asked.
    number: Option<u8>,
    sent: Vec<Value>,
    late: usize,
    /// What the requester made of all that.
    asked: usize,
    end: Value,
}

impl Crawler {
    fn start(setup: Setup) -> Self {
        let metadata = metadata((setup.pieces - 1) * PIECE_SIZE + setup.last);
        Self {
            setup,
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
            metadata,
            parts: Vec::new(),
            greeting: Value::Null,
            offer: Value::Null,
            number: None,
            sent: Vec::new(),
            late: 0,
            asked: 0,
            end: Value::Null,
        }
    }

    fn state(&self) -> Value {
        json!({
            "greeting": self.greeting,
            "offer": self.offer,
            "asked": self.asked,
            "sent": self.sent,
            "late": self.late,
            "end": self.end,
        })
    }

    fn hash(&self) -> [u8; 20] {
        Sha1::digest(&self.metadata).into()
    }

    /// The peer sends one more part. So the requester hears everything again, and that part.
    fn send(&mut self, part: Vec<u8>) {
        self.parts.push(part);
        let hash = self.hash();
        let parts = self.parts.clone();
        let (outcome, heard) = self.runtime.block_on(async {
            let mut peer = Peer::start(parts, PeerEnd::Closes).await;
            let outcome = request(&mut peer, hash, Duration::from_secs(60)).await;
            (outcome, peer.talk.await.unwrap())
        });
        let requests = heard.requests(true);
        self.asked = requests.len();
        self.end = match outcome {
            "Waits" => Value::Null,
            "Got" | "WrongHash" => json!(outcome),
            why => json!({ "Refused": { "why": why } }),
        };
        // In the order of the pieces, and each under the number that the peer has given out.
        let in_order = requests
            .iter()
            .enumerate()
            .all(|(at, (number, piece))| *piece == at && Some(*number) == self.number);
        if !in_order {
            self.end = json!(format!("it has asked for {requests:?}"));
        }
    }

    fn offer_bytes(&self, size: &str) -> Vec<u8> {
        const LIMIT: usize = 10 * 1024 * 1024;
        let size = match size {
            "TheSize" => Some(self.metadata.len().to_string()),
            "Largest" => Some((LIMIT - 1).to_string()),
            "TooLarge" => Some(LIMIT.to_string()),
            "Zero" => Some("0".to_owned()),
            "Negative" => Some("-1".to_owned()),
            "NoSize" => None,
            _ => panic!("{size} is no size"),
        };
        let number = self.number;
        let number = number.map_or(String::new(), |number| format!("11:ut_metadatai{number}e"));
        let size = size.map_or(String::new(), |size| format!("13:metadata_sizei{size}e"));
        message(format!("\x14\0d1:md{number}e{size}e").as_bytes())
    }

    fn piece_bytes(&self, args: &[Value]) -> Vec<u8> {
        let at = args[0].as_i64().expect("a number");
        let number = if self.setup.has_bug("each-piece-gets-the-next-number") {
            i64::try_from(self.sent.len()).unwrap()
        } else {
            at
        };
        // A piece that there isn't has to be wrong for its number, and not for its length.
        let start = usize::try_from(at).unwrap_or(0) * PIECE_SIZE;
        let start = start.min(self.metadata.len() - 1) / PIECE_SIZE * PIECE_SIZE;
        let end = self.metadata.len().min(start + PIECE_SIZE);
        let mut bytes = self.metadata[start..end].to_vec();
        match args[1].as_str().expect("a length") {
            "Whole" => {}
            "Short" => drop(bytes.pop()),
            "Long" => bytes.push(b'e'),
            length => panic!("{length} is no length"),
        }
        if args[3] == false {
            bytes[0] ^= 1;
        }
        let all = self.metadata.len();
        let size = match args[2].as_str().expect("a word about the size") {
            "NothingMore" => String::new(),
            "TheSame" => format!("10:total_sizei{all}e"),
            "Another" => format!("10:total_sizei{}e", all + 1),
            says => panic!("{says} is nothing that it says"),
        };
        about_metadata(&format!("d8:msg_typei1e5:piecei{number}e{size}e"), &bytes)
    }

    /// Sends one more message about the metadata, or refuses the step if it is time for something else.
    fn send_message(&mut self, name: Value, part: Vec<u8>) -> bool {
        let can_send = self.offer == "TheSize"
            && self.asked > 0
            && self.sent.len() < self.setup.messages
            && self.late == 0;
        if can_send {
            self.late += usize::from(!self.end.is_null());
            self.sent.push(name);
            self.send(part);
        }
        can_send
    }

    /// Does what the step says, or refuses it if it can't be.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        if self.setup.has_bug("refuses-everything") {
            return false;
        }
        let word = |at: usize| args[at].as_str().expect("a word");
        match action {
            "greets" => {
                let is_new = self.greeting.is_null();
                if is_new {
                    self.greeting = args[0].clone();
                    self.send(greeting(word(0), self.hash()));
                }
                is_new
            }
            "offers" => {
                let can_offer =
                    !self.greeting.is_null() && self.offer.is_null() && self.end.is_null();
                if can_offer {
                    self.offer = args[0].clone();
                    self.number = match word(1) {
                        "First" => Some(1),
                        "Last" => Some(254),
                        "AfterTheLast" => Some(255),
                        "BeforeTheFirst" => Some(0),
                        "NoNumber" => None,
                        number => panic!("{number} is no number"),
                    };
                    self.send(self.offer_bytes(word(0)));
                }
                can_offer
            }
            "sends_a_piece" => {
                let (at, length, says, is_true) = (&args[0], &args[1], &args[2], &args[3]);
                let is_right = is_true == true && says == "NothingMore";
                let is_one = (0..self.setup.pieces).any(|piece| *at == piece);
                if (length != "Whole" && is_true == true)
                    || (!self.end.is_null() && !(is_right && is_one))
                {
                    return false;
                }
                let name = json!({
                    "Piece": { "at": at, "length": length, "says": says, "is_true": is_true }
                });
                self.send_message(name, self.piece_bytes(args))
            }
            "rejects" => {
                let part = if self.setup.has_bug("a-rejection-is-lost") {
                    Vec::new()
                } else {
                    about_metadata("d8:msg_typei2e5:piecei0ee", b"")
                };
                self.send_message(json!("Rejection"), part)
            }
            "sends_something_else" => {
                let part = match word(0) {
                    "Question" => about_metadata("d8:msg_typei0e5:piecei0ee", b""),
                    "OfUnknownKind" => about_metadata("d8:msg_typei3e5:piecei0ee", b"more"),
                    "OfAnotherExtension" => message(b"\x14\x02d8:msg_typei2e5:piecei0ee"),
                    "OfTheProtocol" => message(b"\x05\xff\xff"),
                    "KeepAlive" => message(b""),
                    what => panic!("{what} is no other message"),
                };
                self.send_message(json!({ "Passing": { "what": args[0] } }), part)
            }
            _ => panic!("{action} is no step"),
        }
    }
}

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_METADATA_EXCHANGE";

/// Answers `spock test`. Without it there is nothing to do here.
#[test]
fn drive() {
    let Some(replies) = std::env::var_os(REPLIES) else {
        println!("{REPLIES} is not set, run by spock test");
        return;
    };
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let setup = std::env::var(SETUP).expect("the model's constants");
    let mut crawler = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                let crawler = crawler.insert(Crawler::start(Setup::parse(&setup)));
                json!({ "state": crawler.state() })
            }
            "step" => {
                let crawler = crawler.as_mut().expect("a reset");
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = crawler.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": crawler.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}
