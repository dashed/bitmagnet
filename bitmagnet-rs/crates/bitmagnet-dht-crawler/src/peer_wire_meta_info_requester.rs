//! Bounded IPv4 BitTorrent peer-wire metadata requester.

use std::fmt;
use std::future::Future;
use std::io;
use std::net::{SocketAddr, SocketAddrV4};
use std::time::Duration;

use async_trait::async_trait;
use bendy::decoding::{Decoder, Object};
use bitmagnet_dht::{Door, InfoHash, NodeId, NotPublic};
use bitmagnet_metadata_exchange::{
    Asked, Assembly, Complete, Greeted, Header, Next, Refused, HELLO_SIZE, TOO_LARGE,
};
use bitmagnet_metadata_rules::{Reason, Unreadable};
use bitmagnet_metainfo::{Admitted, CheckedInfo, ParseInfoError, ShortText};
use prometheus::{IntCounter, IntCounterVec, Opts};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::{timeout, timeout_at, Instant};

use crate::budget::{Budget, BudgetError, DhtHeldInfo, Share};
use crate::mse::{self, MseError};
use crate::request_meta_info::DhtMetaInfoFailure;
use crate::DhtMetaInfoRequester;

/// Per-connect timeout used by [`DhtPeerWireMetaInfoRequesterConfig::default`].
pub(crate) const DHT_PEER_WIRE_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// Timeout budget checked at asynchronous yield points across one request.
///
/// Bounded synchronous decode, assembly, or final parsing already executing in
/// one poll cannot be preempted and may finish after this wall-clock budget.
pub(crate) const DHT_PEER_WIRE_REQUEST_TIMEOUT: Duration = Duration::from_secs(6);
/// Inclusive maximum BitTorrent frame body length and exclusive metadata-size upper bound.
/// See also [`MAX_EXTENSION_MESSAGE_SIZE`].
pub(crate) const DHT_PEER_WIRE_MAX_METADATA_SIZE: usize = TOO_LARGE;
/// Locally advertised extension-message ID for incoming `ut_metadata` responses.
pub(crate) const DHT_PEER_WIRE_LOCAL_UT_METADATA_ID: u8 = 1;

#[cfg(test)]
pub(crate) mod drive;
#[cfg(test)]
mod histories;
#[cfg(test)]
mod steps;
#[cfg(test)]
pub(super) use steps::*;

const METAINFO_PEER_ID_CLIENT_PREFIX: &[u8; 8] = b"-BM0001-";
pub(super) const HANDSHAKE_SIZE: usize = HELLO_SIZE;
const MAX_BENCODE_NESTING_DEPTH: usize = 64;
pub(super) const EXTENDED_MESSAGE_ID: u8 = 20;
/// How long an extension message may be after its first two bytes. That of a piece has 16 KiB and a header.
pub(super) const MAX_EXTENSION_MESSAGE_SIZE: usize = 64 * 1024;
const EXTENSION_HANDSHAKE_ID: u8 = 0;
/// The kind of a message that brings a piece of the metadata.
const PIECE: i64 = 1;
pub(super) const EXTENSION_HANDSHAKE_REQUEST: &[u8] =
    b"\x00\x00\x00\x1a\x14\x00d1:md11:ut_metadatai1eee";

/// Generates the process-local peer ID used by the metainfo requester.
///
/// The Azureus-style client marker is a prefix for this peer-wire identity,
/// unlike the suffix used by Bitmagnet's distinct DHT node identity.
/// Application composition should call this once and reuse the result for the
/// requester's full lifetime; each call intentionally creates a new identity.
pub(crate) fn random_metainfo_peer_id() -> Result<NodeId, getrandom::Error> {
    let mut bytes = [0; 20];
    getrandom::fill(&mut bytes)?;
    Ok(metainfo_peer_id_from_random_bytes(bytes))
}

fn metainfo_peer_id_from_random_bytes(mut bytes: [u8; 20]) -> NodeId {
    bytes[..METAINFO_PEER_ID_CLIENT_PREFIX.len()].copy_from_slice(METAINFO_PEER_ID_CLIENT_PREFIX);
    NodeId::from(bytes)
}

/// Memory budget reserved for an MSE/PE encrypted second try before opening the connection.
///
/// Covers the bounded 4 KiB RC4 write buffer, RC4 cipher state, DH keys, handshake buffers,
/// and padding discard scratch space.
pub(crate) const ENCRYPTION_TAKES: usize = 32 * 1024;

const RESULT_SUCCEEDED: &str = "succeeded";
const RESULT_STOPPED: &str = "stopped";
const RESULT_NO_ROOM_TO_BEGIN: &str = "no_room_to_begin";

/// All Prometheus `result` label values for `bitmagnet_meta_info_requester_second_tries_total`,
/// matching Go's `append(failureNames(encrypted), resultSucceeded)`.
const SECOND_TRY_RESULTS: &[&str] = &[
    RESULT_STOPPED,
    "address",
    RESULT_NO_ROOM_TO_BEGIN,
    "no_room",
    "too_large",
    "no_extensions",
    "other_hash",
    "no_metadata",
    "rejected",
    "wrong_info",
    "connect_timeout",
    "connect_refused",
    "connect_other",
    "encryption_timeout",
    "encryption_closed",
    "encryption_other",
    "handshake_timeout",
    "handshake_closed",
    "handshake_other",
    "extensions_timeout",
    "extensions_closed",
    "extensions_other",
    "pieces_timeout",
    "pieces_closed",
    "pieces_other",
    "bad_info",
    RESULT_SUCCEEDED,
];

/// Requester time limits and retry policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtPeerWireMetaInfoRequesterConfig {
    /// Maximum time spent establishing the IPv4 TCP connection.
    pub connect_timeout: Duration,
    /// Maximum request budget enforced at asynchronous yield points, including
    /// connection setup and every peer-wire I/O wait (shared across both tries).
    ///
    /// Bounded synchronous work already executing in one poll is not
    /// preemptible by Tokio's timeout.
    pub request_timeout: Duration,
    /// Whether a peer that closes the first connection before sending any byte
    /// is asked once more over an MSE/PE encrypted connection.
    pub encrypted_second_try: bool,
}

impl Default for DhtPeerWireMetaInfoRequesterConfig {
    fn default() -> Self {
        Self {
            connect_timeout: DHT_PEER_WIRE_CONNECT_TIMEOUT,
            request_timeout: DHT_PEER_WIRE_REQUEST_TIMEOUT,
            encrypted_second_try: false,
        }
    }
}

/// Wire step attached to an I/O failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DhtPeerWireMetaInfoRequesterStage {
    BitTorrentHandshakeWrite,
    BitTorrentHandshakeRead,
    ExtensionHandshakeWrite,
    MessageLengthRead,
    MessageBodyRead,
    MetadataRequestWrite,
}

impl fmt::Display for DhtPeerWireMetaInfoRequesterStage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::BitTorrentHandshakeWrite => "BitTorrent handshake write",
            Self::BitTorrentHandshakeRead => "BitTorrent handshake read",
            Self::ExtensionHandshakeWrite => "extension handshake write",
            Self::MessageLengthRead => "message length read",
            Self::MessageBodyRead => "message body read",
            Self::MetadataRequestWrite => "metadata request write",
        })
    }
}

/// Typed failure returned by [`DhtPeerWireMetaInfoRequester`]. What a peer has sent is only in it as a [`ShortText`].
#[derive(Debug, thiserror::Error)]
pub(crate) enum DhtPeerWireMetaInfoRequesterError {
    #[error("no connection was opened: {0}")]
    Refused(#[from] NotPublic),
    #[error("peer-wire metainfo request for {peer} timed out after {timeout:?}")]
    RequestTimeout {
        peer: SocketAddrV4,
        timeout: Duration,
    },
    #[error("TCP connect to {peer} timed out after {timeout:?}")]
    ConnectTimeout {
        peer: SocketAddrV4,
        timeout: Duration,
    },
    #[error("TCP connect to {peer} failed: {source}")]
    Connect {
        peer: SocketAddrV4,
        #[source]
        source: io::Error,
    },
    #[error("{stage} for {peer} failed: {source}")]
    Io {
        peer: SocketAddrV4,
        stage: DhtPeerWireMetaInfoRequesterStage,
        #[source]
        source: io::Error,
    },
    #[error("invalid BitTorrent handshake protocol")]
    InvalidHandshakeProtocol,
    #[error("peer does not advertise BEP 10 extension support")]
    ExtensionProtocolUnsupported,
    #[error("peer handshake returned a different info hash")]
    InfoHashMismatch,
    #[error("first peer extension message has ID {actual}, expected extension handshake ID 0")]
    FirstExtensionMessageNotHandshake { actual: u8 },
    #[error("invalid bencode: {0}")]
    Bencode(#[source] bendy::decoding::Error),
    #[error("invalid peer-wire bencode structure: {0}")]
    ProtocolBencode(&'static str),
    #[error("extension handshake is missing {field}")]
    MissingExtensionHandshakeField { field: &'static str },
    #[error("extension handshake field {field} must be an integer")]
    InvalidIntegerType { field: &'static str },
    #[error("extension handshake field {field} has invalid integer {value:?}")]
    InvalidIntegerValue {
        field: &'static str,
        value: ShortText,
    },
    #[error("metadata size {0} is outside 1..{DHT_PEER_WIRE_MAX_METADATA_SIZE}")]
    InvalidMetadataSize(i64),
    #[error("peer ut_metadata ID {0} is outside 1..=254")]
    InvalidRemoteUtMetadataId(i64),
    #[error("peer frame body length {length} exceeds inclusive maximum {DHT_PEER_WIRE_MAX_METADATA_SIZE}")]
    MessageTooLong { length: usize },
    #[error("peer sends an extension message of {length} bytes")]
    ExtensionMessageTooLong { length: usize },
    #[error("no room in memory budget to begin encrypted second try")]
    NoRoomToBegin,
    #[error("MSE/PE encryption handshake failed: {0}")]
    Encryption(#[source] MseError),
    #[error("no memory for the metadata: {0}")]
    Budget(#[from] BudgetError),
    #[error("ut_metadata message is missing {field}")]
    MissingMetadataMessageField { field: &'static str },
    #[error("peer rejected metadata piece {piece}")]
    MetadataRejected { piece: i64 },
    #[error("metadata piece index {piece} is outside 0..{piece_count}")]
    InvalidPieceIndex { piece: i64, piece_count: usize },
    #[error("metadata piece {piece} was received more than once")]
    DuplicatePiece { piece: usize },
    #[error("metadata piece {piece} has length {actual}, expected {expected}")]
    InvalidPieceLength {
        piece: usize,
        actual: usize,
        expected: usize,
    },
    #[error("metadata response total_size {actual} does not match negotiated size {expected}")]
    MetadataTotalSizeMismatch { actual: i64, expected: usize },
    #[error("metadata with the right hash is not taken: {0}")]
    Parse(#[source] ParseInfoError),
}

impl DhtPeerWireMetaInfoRequesterError {
    /// What the rules make of it. A new error has to be answered here, or this doesn't compile.
    pub(crate) const fn reason(&self) -> Reason {
        match self {
            Self::Parse(error) => error.reason(),
            Self::NoRoomToBegin | Self::Budget(BudgetError::NoRoom) => Reason::NoRoom,
            // The bytes themselves always fit, so this is about what they become.
            Self::Budget(BudgetError::NeverFits) => Reason::Unreadable(Unreadable::TooLarge),
            Self::Refused(_)
            | Self::RequestTimeout { .. }
            | Self::ConnectTimeout { .. }
            | Self::Connect { .. }
            | Self::Encryption(_)
            | Self::Io { .. }
            | Self::InvalidHandshakeProtocol
            | Self::ExtensionProtocolUnsupported
            | Self::InfoHashMismatch
            | Self::FirstExtensionMessageNotHandshake { .. }
            | Self::Bencode(_)
            | Self::ProtocolBencode(_)
            | Self::MissingExtensionHandshakeField { .. }
            | Self::InvalidIntegerType { .. }
            | Self::InvalidIntegerValue { .. }
            | Self::InvalidMetadataSize(_)
            | Self::InvalidRemoteUtMetadataId(_)
            | Self::MessageTooLong { .. }
            | Self::ExtensionMessageTooLong { .. }
            | Self::MissingMetadataMessageField { .. }
            | Self::MetadataRejected { .. }
            | Self::InvalidPieceIndex { .. }
            | Self::DuplicatePiece { .. }
            | Self::InvalidPieceLength { .. }
            | Self::MetadataTotalSizeMismatch { .. } => Reason::Peer,
        }
    }
}

impl From<DhtPeerWireMetaInfoRequesterError> for DhtMetaInfoFailure {
    fn from(error: DhtPeerWireMetaInfoRequesterError) -> Self {
        if matches!(error, DhtPeerWireMetaInfoRequesterError::Refused(_)) {
            return Self::before_request(error.reason(), error);
        }
        Self::new(error.reason(), error)
    }
}

/// A complete raw check stands even if decoding or reserving room fails later.
#[derive(Clone, Debug)]
pub(crate) struct InfoChecks {
    matched: IntCounter,
    mismatched: IntCounter,
}

impl Default for InfoChecks {
    fn default() -> Self {
        Self {
            matched: IntCounter::new(
                "bitmagnet_meta_info_requester_info_hash_matched_total",
                "Completed metadata checks where the raw info bytes match the requested hash.",
            )
            .expect("fixed counter name"),
            mismatched: IntCounter::new(
                "bitmagnet_meta_info_requester_info_hash_mismatched_total",
                "Completed metadata checks where the raw info bytes do not match the requested hash.",
            )
            .expect("fixed counter name"),
        }
    }
}

impl InfoChecks {
    pub(crate) fn counters(&self) -> [IntCounter; 2] {
        [self.matched.clone(), self.mismatched.clone()]
    }
}

/// Counts encrypted second tries after an unanswered plain connection, by how they ended.
#[derive(Clone, Debug)]
pub(crate) struct SecondTries(IntCounterVec);

impl SecondTries {
    pub(crate) fn new() -> Self {
        let opts = Opts::new(
            "bitmagnet_meta_info_requester_second_tries_total",
            "Total number of encrypted connections after a peer had closed the first one without an answer, by how they ended. If one fails, error_total has the reason of the first.",
        );
        let counter = IntCounterVec::new(opts, &["result"]).expect("fixed counter name");
        for &result in SECOND_TRY_RESULTS {
            let _ = counter.with_label_values(&[result]);
        }
        Self(counter)
    }

    fn record(&self, result: &str) {
        self.0.with_label_values(&[result]).inc();
    }

    pub(crate) fn collector(&self) -> IntCounterVec {
        self.0.clone()
    }

    #[cfg(test)]
    pub(crate) fn counts(&self) -> std::collections::BTreeMap<&'static str, u64> {
        SECOND_TRY_RESULTS
            .iter()
            .filter_map(|&name| {
                let count = self.0.with_label_values(&[name]).get();
                (count > 0).then_some((name, count))
            })
            .collect()
    }
}

struct SecondTryGuard<'a> {
    counter: &'a SecondTries,
    recorded: bool,
}

impl<'a> SecondTryGuard<'a> {
    const fn new(counter: &'a SecondTries) -> Self {
        Self {
            counter,
            recorded: false,
        }
    }

    fn record(&mut self, result: &'static str) {
        self.counter.record(result);
        self.recorded = true;
    }
}

impl Drop for SecondTryGuard<'_> {
    fn drop(&mut self) {
        if !self.recorded {
            self.counter.record(RESULT_STOPPED);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AttemptStep {
    Connect,
    Encryption,
    Handshake,
    Extensions,
    Pieces,
    Info,
}

impl AttemptStep {
    const fn names(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Connect => ("connect_timeout", "connect_refused", "connect_other"),
            Self::Encryption => (
                "encryption_timeout",
                "encryption_closed",
                "encryption_other",
            ),
            Self::Handshake => ("handshake_timeout", "handshake_closed", "handshake_other"),
            Self::Extensions => (
                "extensions_timeout",
                "extensions_closed",
                "extensions_other",
            ),
            Self::Pieces => ("pieces_timeout", "pieces_closed", "pieces_other"),
            Self::Info => ("bad_info", "bad_info", "bad_info"),
        }
    }
}

fn is_closed(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionAborted
    )
}

fn is_timeout(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::TimedOut
}

fn second_try_failure_name(
    step: AttemptStep,
    error: &DhtPeerWireMetaInfoRequesterError,
) -> &'static str {
    let (timeout, closed, other) = step.names();
    match error {
        DhtPeerWireMetaInfoRequesterError::Refused(_) => "address",
        DhtPeerWireMetaInfoRequesterError::NoRoomToBegin => RESULT_NO_ROOM_TO_BEGIN,
        DhtPeerWireMetaInfoRequesterError::Budget(BudgetError::NoRoom) => "no_room",
        DhtPeerWireMetaInfoRequesterError::Budget(BudgetError::NeverFits) => "too_large",
        DhtPeerWireMetaInfoRequesterError::Parse(ParseInfoError::WrongHash) => "wrong_info",
        DhtPeerWireMetaInfoRequesterError::Parse(err)
            if matches!(err.reason(), Reason::Unreadable(Unreadable::TooLarge)) =>
        {
            "too_large"
        }
        DhtPeerWireMetaInfoRequesterError::Parse(_) => "bad_info",
        DhtPeerWireMetaInfoRequesterError::ExtensionProtocolUnsupported => "no_extensions",
        DhtPeerWireMetaInfoRequesterError::InfoHashMismatch => "other_hash",
        DhtPeerWireMetaInfoRequesterError::MissingExtensionHandshakeField { .. }
        | DhtPeerWireMetaInfoRequesterError::InvalidMetadataSize(_)
        | DhtPeerWireMetaInfoRequesterError::InvalidRemoteUtMetadataId(_) => "no_metadata",
        DhtPeerWireMetaInfoRequesterError::MetadataRejected { .. } => "rejected",
        DhtPeerWireMetaInfoRequesterError::ConnectTimeout { .. } => "connect_timeout",
        DhtPeerWireMetaInfoRequesterError::RequestTimeout { .. } => timeout,
        DhtPeerWireMetaInfoRequesterError::Connect { source, .. } => {
            if is_timeout(source) {
                "connect_timeout"
            } else if is_closed(source) {
                "connect_refused"
            } else {
                "connect_other"
            }
        }
        DhtPeerWireMetaInfoRequesterError::Encryption(MseError::Io(source)) => {
            if is_timeout(source) {
                "encryption_timeout"
            } else if is_closed(source) {
                "encryption_closed"
            } else {
                "encryption_other"
            }
        }
        DhtPeerWireMetaInfoRequesterError::Encryption(_) => "encryption_other",
        DhtPeerWireMetaInfoRequesterError::Io { source, .. } => {
            if is_timeout(source) {
                timeout
            } else if is_closed(source) {
                closed
            } else {
                other
            }
        }
        DhtPeerWireMetaInfoRequesterError::InvalidHandshakeProtocol
        | DhtPeerWireMetaInfoRequesterError::FirstExtensionMessageNotHandshake { .. }
        | DhtPeerWireMetaInfoRequesterError::Bencode(_)
        | DhtPeerWireMetaInfoRequesterError::ProtocolBencode(_)
        | DhtPeerWireMetaInfoRequesterError::InvalidIntegerType { .. }
        | DhtPeerWireMetaInfoRequesterError::InvalidIntegerValue { .. }
        | DhtPeerWireMetaInfoRequesterError::MessageTooLong { .. }
        | DhtPeerWireMetaInfoRequesterError::ExtensionMessageTooLong { .. }
        | DhtPeerWireMetaInfoRequesterError::MissingMetadataMessageField { .. }
        | DhtPeerWireMetaInfoRequesterError::InvalidPieceIndex { .. }
        | DhtPeerWireMetaInfoRequesterError::DuplicatePiece { .. }
        | DhtPeerWireMetaInfoRequesterError::InvalidPieceLength { .. }
        | DhtPeerWireMetaInfoRequesterError::MetadataTotalSizeMismatch { .. } => other,
    }
}

/// Concrete IPv4 peer-wire implementation of [`DhtMetaInfoRequester`].
///
/// What a peer sends counts against the budget as it arrives.
/// The injected peer ID is stable for the lifetime of this value. Each call
/// configures `TCP_NODELAY` and zero linger, and verifies the exact raw info
/// dictionary against the requested 20-byte identity. When
/// `encrypted_second_try` is enabled, an unanswered plain connection is retried
/// once over MSE/PE within the same request timeout.
#[derive(Clone, Debug)]
pub(crate) struct DhtPeerWireMetaInfoRequester {
    peer_id: NodeId,
    budget: Budget,
    config: DhtPeerWireMetaInfoRequesterConfig,
    door: Door,
    pub(crate) checks: InfoChecks,
    pub(crate) second_tries: Option<SecondTries>,
}

impl DhtPeerWireMetaInfoRequester {
    #[must_use]
    pub(crate) fn with_config(
        peer_id: NodeId,
        budget: Budget,
        config: DhtPeerWireMetaInfoRequesterConfig,
    ) -> Self {
        let second_tries = config.encrypted_second_try.then(SecondTries::new);
        Self {
            peer_id,
            budget,
            config,
            door: Door::default(),
            checks: InfoChecks::default(),
            second_tries,
        }
    }

    pub(crate) const fn door(&self) -> &Door {
        &self.door
    }

    #[cfg(test)]
    async fn request_ipv4_with_connector<C, S>(
        &self,
        info_hash: InfoHash,
        peer: SocketAddrV4,
        connector: C,
    ) -> Result<DhtHeldInfo, DhtPeerWireMetaInfoRequesterError>
    where
        C: Future<Output = Result<S, DhtPeerWireMetaInfoRequesterError>>,
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut connector = Some(connector);
        self.request_ipv4_with_connector_factory(info_hash, peer, move || {
            let connector = connector.take();
            async move {
                match connector {
                    Some(fut) => fut.await,
                    None => Err(DhtPeerWireMetaInfoRequesterError::Connect {
                        peer,
                        source: io::Error::from(io::ErrorKind::ConnectionRefused),
                    }),
                }
            }
        })
        .await
    }

    async fn request_ipv4_with_connector_factory<F, C, S>(
        &self,
        info_hash: InfoHash,
        peer: SocketAddrV4,
        mut make_connector: F,
    ) -> Result<DhtHeldInfo, DhtPeerWireMetaInfoRequesterError>
    where
        F: FnMut() -> C,
        C: Future<Output = Result<S, DhtPeerWireMetaInfoRequesterError>>,
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let until = Instant::now() + self.config.request_timeout;

        let first = timeout_at(
            until,
            self.try_plain(info_hash, peer, make_connector(), until),
        )
        .await;
        let (first_err, unanswered) = match first {
            Ok(Ok(info)) => return Ok(info),
            Ok(Err((err, unanswered))) => (err, unanswered),
            Err(_) => {
                return Err(DhtPeerWireMetaInfoRequesterError::RequestTimeout {
                    peer,
                    timeout: self.config.request_timeout,
                });
            }
        };

        if let Some(second_tries) = &self.second_tries {
            if unanswered && Instant::now() < until {
                let mut guard = SecondTryGuard::new(second_tries);
                let mut step = AttemptStep::Connect;
                let second = timeout_at(
                    until,
                    self.try_encrypted(info_hash, peer, make_connector, until, &mut step),
                )
                .await;
                match second {
                    Ok(Ok(info)) => {
                        guard.record(RESULT_SUCCEEDED);
                        return Ok(info);
                    }
                    Ok(Err(err)) => {
                        guard.record(second_try_failure_name(step, &err));
                    }
                    Err(_) => {
                        guard.record(step.names().0);
                    }
                }
            }
        }

        Err(first_err)
    }

    async fn try_plain<C, S>(
        &self,
        info_hash: InfoHash,
        peer: SocketAddrV4,
        connector: C,
        until: Instant,
    ) -> Result<DhtHeldInfo, (DhtPeerWireMetaInfoRequesterError, bool)>
    where
        C: Future<Output = Result<S, DhtPeerWireMetaInfoRequesterError>>,
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut share = self.budget.share();
        let metadata = {
            let mut stream = timeout(self.config.connect_timeout, connector)
                .await
                .map_err(|_| {
                    (
                        DhtPeerWireMetaInfoRequesterError::ConnectTimeout {
                            peer,
                            timeout: self.config.connect_timeout,
                        },
                        false,
                    )
                })?
                .map_err(|err| (err, false))?;

            let asked = Asked::new(*info_hash.as_bytes());
            let (greeted, _) = say_hello_tracked(&mut stream, peer, asked, self.peer_id).await?;
            let (assembly, remote_ut_metadata_id) = hear_offer(&mut stream, peer, greeted)
                .await
                .map_err(|err| (err, false))?;
            ask_for_pieces(&mut stream, peer, assembly.count(), remote_ut_metadata_id)
                .await
                .map_err(|err| (err, false))?;
            read_pieces(&mut stream, peer, assembly, &mut share, 0, until)
                .await
                .map_err(|err| (err, false))?
                .join()
        };
        let info = check_and_admit(metadata, &self.checks, &mut share, until)
            .await
            .map_err(|err| (err, false))?;
        Ok(DhtHeldInfo::new(info, share))
    }

    async fn try_encrypted<F, C, S>(
        &self,
        info_hash: InfoHash,
        peer: SocketAddrV4,
        mut make_connector: F,
        until: Instant,
        step: &mut AttemptStep,
    ) -> Result<DhtHeldInfo, DhtPeerWireMetaInfoRequesterError>
    where
        F: FnMut() -> C,
        C: Future<Output = Result<S, DhtPeerWireMetaInfoRequesterError>>,
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut share = self.budget.share();
        if let Err(err) = share.try_resize(ENCRYPTION_TAKES) {
            return Err(match err {
                BudgetError::NoRoom => DhtPeerWireMetaInfoRequesterError::NoRoomToBegin,
                BudgetError::NeverFits => DhtPeerWireMetaInfoRequesterError::Budget(err),
            });
        }

        *step = AttemptStep::Connect;
        let metadata = {
            let stream = timeout(self.config.connect_timeout, make_connector())
                .await
                .map_err(|_| DhtPeerWireMetaInfoRequesterError::ConnectTimeout {
                    peer,
                    timeout: self.config.connect_timeout,
                })??;

            *step = AttemptStep::Encryption;
            let asked = Asked::new(*info_hash.as_bytes());
            let hello = asked.hello(self.peer_id.as_bytes());
            let mut mse_stream = mse::initiate(stream, *info_hash.as_bytes(), &hello)
                .await
                .map_err(DhtPeerWireMetaInfoRequesterError::Encryption)?;

            *step = AttemptStep::Handshake;
            let response = read_handshake_bytes(&mut mse_stream, peer)
                .await
                .map_err(|(err, _)| err)?;
            let greeted = asked.answered(&response)?;

            *step = AttemptStep::Extensions;
            let (assembly, remote_ut_metadata_id) =
                hear_offer(&mut mse_stream, peer, greeted).await?;

            *step = AttemptStep::Pieces;
            ask_for_pieces(
                &mut mse_stream,
                peer,
                assembly.count(),
                remote_ut_metadata_id,
            )
            .await?;
            read_pieces(
                &mut mse_stream,
                peer,
                assembly,
                &mut share,
                ENCRYPTION_TAKES,
                until,
            )
            .await?
            .join()
        };
        // The encrypted stream is closed and dropped; release the 32 KiB charge before parsing.
        let _ = share.try_resize(2 * metadata.bytes().len());

        *step = AttemptStep::Info;
        let info = check_and_admit(metadata, &self.checks, &mut share, until).await?;
        Ok(DhtHeldInfo::new(info, share))
    }
}

#[async_trait]
impl DhtMetaInfoRequester for DhtPeerWireMetaInfoRequester {
    #[cfg(test)]
    fn peer_wire_config_for_test(&self) -> Option<DhtPeerWireMetaInfoRequesterConfig> {
        Some(self.config)
    }

    async fn request(
        &self,
        info_hash: InfoHash,
        peer: SocketAddr,
    ) -> Result<DhtHeldInfo, DhtMetaInfoFailure> {
        let answer = async {
            let first = self.door.pass(peer)?;
            let peer_v4 = first.addr();
            let mut first = Some(first);
            let door = self.door.clone();
            self.request_ipv4_with_connector_factory(info_hash, peer_v4, move || {
                let first = first.take();
                let door = door.clone();
                async move {
                    let to = match first {
                        Some(passed) => passed,
                        None => door.pass(peer)?,
                    };
                    to.connect().await.map_err(|source| {
                        DhtPeerWireMetaInfoRequesterError::Connect {
                            peer: peer_v4,
                            source,
                        }
                    })
                }
            })
            .await
        };
        answer.await.map_err(DhtMetaInfoFailure::from)
    }
}

async fn check_and_admit(
    metadata: bitmagnet_metadata_exchange::Metadata,
    checks: &InfoChecks,
    share: &mut Share,
    until: Instant,
) -> Result<Admitted, DhtPeerWireMetaInfoRequesterError> {
    // CheckedInfo first verifies the bytes, then checks the dictionary and estimates its cost.
    let checked = CheckedInfo::new(metadata.hash(), metadata.bytes());
    if matches!(checked, Err(ParseInfoError::WrongHash)) {
        checks.mismatched.inc();
    } else {
        checks.matched.inc();
    }
    let checked = checked.map_err(DhtPeerWireMetaInfoRequesterError::Parse)?;
    share.resize(checked.cost(), until).await?;
    checked
        .admit()
        .map_err(DhtPeerWireMetaInfoRequesterError::Parse)
}

#[cfg(test)]
async fn request_over_stream<S>(
    stream: &mut S,
    peer: SocketAddrV4,
    info_hash: InfoHash,
    peer_id: NodeId,
    checks: &InfoChecks,
    share: &mut Share,
    until: Instant,
) -> Result<Admitted, DhtPeerWireMetaInfoRequesterError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let asked = Asked::new(*info_hash.as_bytes());
    let (greeted, _) = say_hello(stream, peer, asked, peer_id).await?;
    let (assembly, remote_ut_metadata_id) = hear_offer(stream, peer, greeted).await?;
    ask_for_pieces(stream, peer, assembly.count(), remote_ut_metadata_id).await?;
    let metadata = read_pieces(stream, peer, assembly, share, 0, until)
        .await?
        .join();
    check_and_admit(metadata, checks, share, until).await
}

impl From<Refused> for DhtPeerWireMetaInfoRequesterError {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::OtherProtocol => Self::InvalidHandshakeProtocol,
            Refused::NoExtensions => Self::ExtensionProtocolUnsupported,
            Refused::OtherHash => Self::InfoHashMismatch,
            Refused::NoSize => Self::MissingExtensionHandshakeField {
                field: "metadata_size",
            },
            Refused::Size(size) => Self::InvalidMetadataSize(size),
            Refused::NoId => Self::MissingExtensionHandshakeField {
                field: "m.ut_metadata",
            },
            Refused::Id(id) => Self::InvalidRemoteUtMetadataId(id),
            Refused::Rejected(piece) => Self::MetadataRejected { piece },
            Refused::OtherSize { said, before } => Self::MetadataTotalSizeMismatch {
                actual: said,
                expected: before,
            },
            Refused::NoSuchPiece { piece, count } => Self::InvalidPieceIndex {
                piece,
                piece_count: count,
            },
            Refused::Twice(piece) => Self::DuplicatePiece { piece },
            Refused::Length {
                piece,
                actual,
                expected,
            } => Self::InvalidPieceLength {
                piece,
                actual,
                expected,
            },
        }
    }
}

/// Says hello, and takes the hello of the peer, which has its ID.
///
/// The returned `bool` in the `Err` tuple is `true` iff the connection closed/reset
/// before a single byte of the peer's handshake was received (eligible for an
/// encrypted second try).
async fn say_hello_tracked<S>(
    stream: &mut S,
    peer: SocketAddrV4,
    asked: Asked,
    peer_id: NodeId,
) -> Result<(Greeted, [u8; 20]), (DhtPeerWireMetaInfoRequesterError, bool)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    stream
        .write_all(&asked.hello(peer_id.as_bytes()))
        .await
        .map_err(|source| {
            let unanswered = is_closed(&source);
            (
                DhtPeerWireMetaInfoRequesterError::Io {
                    peer,
                    stage: DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeWrite,
                    source,
                },
                unanswered,
            )
        })?;
    let response = read_handshake_bytes(stream, peer).await?;
    let greeted = asked
        .answered(&response)
        .map_err(|err| (err.into(), false))?;
    let id = response[48..]
        .try_into()
        .expect("handshake peer ID slice is always 20 bytes");
    Ok((greeted, id))
}

#[cfg(test)]
async fn say_hello<S>(
    stream: &mut S,
    peer: SocketAddrV4,
    asked: Asked,
    peer_id: NodeId,
) -> Result<(Greeted, [u8; 20]), DhtPeerWireMetaInfoRequesterError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    say_hello_tracked(stream, peer, asked, peer_id)
        .await
        .map_err(|(err, _)| err)
}

async fn read_handshake_bytes<S>(
    stream: &mut S,
    peer: SocketAddrV4,
) -> Result<[u8; HANDSHAKE_SIZE], (DhtPeerWireMetaInfoRequesterError, bool)>
where
    S: AsyncRead + Unpin,
{
    let mut response = [0_u8; HANDSHAKE_SIZE];
    let mut read = 0;
    while read < HANDSHAKE_SIZE {
        match stream.read(&mut response[read..]).await {
            Ok(0) => {
                let source = io::Error::from(io::ErrorKind::UnexpectedEof);
                let unanswered = read == 0;
                return Err((
                    DhtPeerWireMetaInfoRequesterError::Io {
                        peer,
                        stage: DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeRead,
                        source,
                    },
                    unanswered,
                ));
            }
            Ok(n) => read += n,
            Err(source) => {
                let unanswered = read == 0 && is_closed(&source);
                return Err((
                    DhtPeerWireMetaInfoRequesterError::Io {
                        peer,
                        stage: DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeRead,
                        source,
                    },
                    unanswered,
                ));
            }
        }
    }
    Ok(response)
}

/// Says that we want metadata, and hears how large it is and how to ask for it.
async fn hear_offer<S>(
    stream: &mut S,
    peer: SocketAddrV4,
    greeted: Greeted,
) -> Result<(Assembly, u8), DhtPeerWireMetaInfoRequesterError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    stream
        .write_all(EXTENSION_HANDSHAKE_REQUEST)
        .await
        .map_err(|source| DhtPeerWireMetaInfoRequesterError::Io {
            peer,
            stage: DhtPeerWireMetaInfoRequesterStage::ExtensionHandshakeWrite,
            source,
        })?;
    let (id, payload) = read_extension_message(stream, peer).await?;
    if id != EXTENSION_HANDSHAKE_ID {
        return Err(
            DhtPeerWireMetaInfoRequesterError::FirstExtensionMessageNotHandshake { actual: id },
        );
    }
    let (size, id) = decode_offer(&payload)?;
    Ok(greeted.offered(size, id)?)
}

/// The size of the metadata, and the peer's number for messages about it, as far as it names them.
fn decode_offer(
    payload: &[u8],
) -> Result<(Option<i64>, Option<i64>), DhtPeerWireMetaInfoRequesterError> {
    let mut decoder = Decoder::new(payload).with_max_depth(MAX_BENCODE_NESTING_DEPTH);
    let (metadata_size, remote_ut_metadata_id) = {
        let object = decoder
            .next_object()
            .map_err(bencode_error)?
            .ok_or_else(|| bencode_message("empty extension handshake"))?;
        let Object::Dict(mut root) = object else {
            return Err(bencode_message(
                "extension handshake root must be a dictionary",
            ));
        };
        let mut metadata_size = None;
        let mut remote_ut_metadata_id = None;
        while let Some((key, value)) = root.next_pair().map_err(bencode_error)? {
            match key {
                b"metadata_size" => {
                    metadata_size = Some(parse_integer(value, "metadata_size")?);
                }
                b"m" => {
                    let Object::Dict(mut extensions) = value else {
                        return Err(bencode_message(
                            "extension handshake m must be a dictionary",
                        ));
                    };
                    while let Some((extension, value)) =
                        extensions.next_pair().map_err(bencode_error)?
                    {
                        if extension == b"ut_metadata" {
                            remote_ut_metadata_id = Some(parse_integer(value, "m.ut_metadata")?);
                        }
                    }
                }
                _ => drop(value),
            }
        }
        (metadata_size, remote_ut_metadata_id)
    };
    if decoder.next_object().map_err(bencode_error)?.is_some() {
        return Err(bencode_message("trailing extension handshake object"));
    }
    Ok((metadata_size, remote_ut_metadata_id))
}

async fn ask_for_pieces<S>(
    stream: &mut S,
    peer: SocketAddrV4,
    piece_count: usize,
    remote_ut_metadata_id: u8,
) -> Result<(), DhtPeerWireMetaInfoRequesterError>
where
    S: AsyncWrite + Unpin,
{
    for piece in 0..piece_count {
        let header = format!("d8:msg_typei0e5:piecei{piece}ee");
        let body_length = 2_usize
            .checked_add(header.len())
            .expect("bounded request header length cannot overflow");
        let body_length: u32 = body_length
            .try_into()
            .expect("bounded request header length fits u32");
        let mut frame = Vec::with_capacity(4 + body_length as usize);
        frame.extend_from_slice(&body_length.to_be_bytes());
        frame.push(EXTENDED_MESSAGE_ID);
        frame.push(remote_ut_metadata_id);
        frame.extend_from_slice(header.as_bytes());
        stream
            .write_all(&frame)
            .await
            .map_err(|source| DhtPeerWireMetaInfoRequesterError::Io {
                peer,
                stage: DhtPeerWireMetaInfoRequesterStage::MetadataRequestWrite,
                source,
            })?;
    }
    Ok(())
}

/// The next extension message: its number, and what follows it. All other messages are passed over, and none of
/// them is kept.
pub(super) async fn read_extension_message<S>(
    stream: &mut S,
    peer: SocketAddrV4,
) -> Result<(u8, Vec<u8>), DhtPeerWireMetaInfoRequesterError>
where
    S: AsyncRead + Unpin,
{
    let failed = |stage| {
        move |source| DhtPeerWireMetaInfoRequesterError::Io {
            peer,
            stage,
            source,
        }
    };
    let body = DhtPeerWireMetaInfoRequesterStage::MessageBodyRead;
    loop {
        let length = stream
            .read_u32()
            .await
            .map_err(failed(DhtPeerWireMetaInfoRequesterStage::MessageLengthRead))?;
        let mut length = length as usize;
        if length > DHT_PEER_WIRE_MAX_METADATA_SIZE {
            return Err(DhtPeerWireMetaInfoRequesterError::MessageTooLong { length });
        }
        if length >= 2 {
            let [kind, id] = stream.read_u16().await.map_err(failed(body))?.to_be_bytes();
            length -= 2;
            if kind == EXTENDED_MESSAGE_ID {
                if length > MAX_EXTENSION_MESSAGE_SIZE {
                    return Err(DhtPeerWireMetaInfoRequesterError::ExtensionMessageTooLong {
                        length,
                    });
                }
                let mut payload = Vec::new();
                copy_all(stream, length, &mut payload)
                    .await
                    .map_err(failed(body))?;
                return Ok((id, payload));
            }
        }
        copy_all(stream, length, &mut tokio::io::sink())
            .await
            .map_err(failed(body))?;
    }
}

/// The length is only what the peer claims, so `to` gets no room for it in advance.
async fn copy_all<S>(
    stream: &mut S,
    length: usize,
    to: &mut (impl AsyncWrite + Unpin),
) -> io::Result<()>
where
    S: AsyncRead + Unpin,
{
    let length = length as u64;
    if tokio::io::copy(&mut stream.take(length), to).await? < length {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

/// Reads until all pieces are there. It takes room in the share for each piece before it reads the next one, and none
/// for the size that the peer claims.
async fn read_pieces<S>(
    stream: &mut S,
    peer: SocketAddrV4,
    mut assembly: Assembly,
    share: &mut Share,
    base_charge: usize,
    until: Instant,
) -> Result<Complete, DhtPeerWireMetaInfoRequesterError>
where
    S: AsyncRead + Unpin,
{
    let mut received = 0;
    loop {
        let (id, message) = read_extension_message(stream, peer).await?;
        if id != DHT_PEER_WIRE_LOCAL_UT_METADATA_ID {
            continue;
        }
        let (header, payload) = decode_metadata_message(&message)?;
        if header.kind == PIECE {
            received += payload.len();
            // Twice, because the pieces are put together in the end.
            share.resize(base_charge + 2 * received, until).await?;
        }
        assembly = match assembly.take(header, payload)? {
            Next::More(assembly) => assembly,
            Next::Complete(complete) => return Ok(complete),
        };
    }
}

fn decode_metadata_message(
    payload: &[u8],
) -> Result<(Header, &[u8]), DhtPeerWireMetaInfoRequesterError> {
    let mut decoder = Decoder::new(payload).with_max_depth(MAX_BENCODE_NESTING_DEPTH);
    let object = decoder
        .next_object()
        .map_err(bencode_error)?
        .ok_or_else(|| bencode_message("empty ut_metadata message"))?;
    let Object::Dict(mut root) = object else {
        return Err(bencode_message("ut_metadata header must be a dictionary"));
    };
    let mut message_type = None;
    let mut piece = None;
    let mut total_size = None;
    while let Some((key, value)) = root.next_pair().map_err(bencode_error)? {
        match key {
            b"msg_type" => message_type = Some(parse_integer(value, "msg_type")?),
            b"piece" => piece = Some(parse_integer(value, "piece")?),
            b"total_size" => total_size = Some(parse_integer(value, "total_size")?),
            _ => drop(value),
        }
    }
    let raw = root.into_raw().map_err(bencode_error)?;
    Ok((
        Header {
            kind: message_type.ok_or(
                DhtPeerWireMetaInfoRequesterError::MissingMetadataMessageField {
                    field: "msg_type",
                },
            )?,
            piece: piece.ok_or(
                DhtPeerWireMetaInfoRequesterError::MissingMetadataMessageField { field: "piece" },
            )?,
            size: total_size,
        },
        &payload[raw.len()..],
    ))
}

fn parse_integer(
    value: Object<'_, '_>,
    field: &'static str,
) -> Result<i64, DhtPeerWireMetaInfoRequesterError> {
    let Object::Integer(value) = value else {
        return Err(DhtPeerWireMetaInfoRequesterError::InvalidIntegerType { field });
    };
    value
        .parse()
        .map_err(|_| DhtPeerWireMetaInfoRequesterError::InvalidIntegerValue {
            field,
            value: ShortText::of(value),
        })
}

fn bencode_error(error: bendy::decoding::Error) -> DhtPeerWireMetaInfoRequesterError {
    DhtPeerWireMetaInfoRequesterError::Bencode(error)
}

const fn bencode_message(message: &'static str) -> DhtPeerWireMetaInfoRequesterError {
    DhtPeerWireMetaInfoRequesterError::ProtocolBencode(message)
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};

    use sha1::{Digest, Sha1};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadBuf};

    use super::*;
    use crate::budget::HELD_LIMIT;
    use crate::counted_memory::held;
    use crate::{DhtInfoHashBlocker, RequestMetaInfoCollaboratorError};

    /// Nothing gets as far as this.
    struct NoBlocker;

    #[async_trait]
    impl DhtInfoHashBlocker for NoBlocker {
        async fn block(&self, info_hash: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError> {
            panic!("{info_hash:?} must not be blocked");
        }
    }

    impl DhtPeerWireMetaInfoRequester {
        pub(crate) fn new(peer_id: NodeId) -> Self {
            let budget = Budget::new(HELD_LIMIT);
            Self::with_config(
                peer_id,
                budget,
                DhtPeerWireMetaInfoRequesterConfig::default(),
            )
        }

        pub(crate) const fn peer_id(&self) -> NodeId {
            self.peer_id
        }

        pub(crate) const fn config(&self) -> DhtPeerWireMetaInfoRequesterConfig {
            self.config
        }
    }

    fn id(start: u8) -> InfoHash {
        InfoHash::from_slice(&(start..start + 20).collect::<Vec<_>>()).expect("fixture ID")
    }

    fn peer_id(start: u8) -> NodeId {
        NodeId::from_slice(&(start..start + 20).collect::<Vec<_>>()).expect("fixture peer ID")
    }

    fn duplex_with_input(input: &[u8]) -> DuplexStream {
        let (client, mut server) = tokio::io::duplex(input.len().max(1) + 128);
        let input = input.to_vec();
        tokio::spawn(async move {
            server.write_all(&input).await.expect("script input");
        });
        client
    }

    fn test_peer() -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881)
    }

    fn frame(body: &[u8]) -> Vec<u8> {
        let mut output = Vec::with_capacity(4 + body.len());
        output.extend_from_slice(&(body.len() as u32).to_be_bytes());
        output.extend_from_slice(body);
        output
    }

    fn metadata_frame(extension_id: u8, piece: usize, payload: &[u8]) -> Vec<u8> {
        let mut body = vec![EXTENDED_MESSAGE_ID, extension_id];
        body.extend_from_slice(format!("d8:msg_typei1e5:piecei{piece}ee").as_bytes());
        body.extend_from_slice(payload);
        frame(&body)
    }

    #[test]
    fn defaults_and_public_traits_are_exact() {
        let requester = DhtPeerWireMetaInfoRequester::new(peer_id(0x20));
        assert_eq!(
            requester.config(),
            DhtPeerWireMetaInfoRequesterConfig::default()
        );
        assert_eq!(requester.config().connect_timeout, Duration::from_secs(3));
        assert_eq!(requester.config().request_timeout, Duration::from_secs(6));
        assert_eq!(requester.peer_id(), peer_id(0x20));
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<DhtPeerWireMetaInfoRequester>();
        assert_send_sync::<DhtPeerWireMetaInfoRequesterError>();
    }

    #[test]
    fn metainfo_peer_id_prefix_and_random_tail_are_exact() {
        let random_bytes = std::array::from_fn(|index| index as u8);
        let peer_id = metainfo_peer_id_from_random_bytes(random_bytes);
        assert_eq!(
            peer_id.as_bytes(),
            b"-BM0001-\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f\x10\x11\x12\x13"
        );

        let generated = random_metainfo_peer_id().expect("OS entropy is available");
        assert_eq!(
            &generated.as_bytes()[..METAINFO_PEER_ID_CLIENT_PREFIX.len()],
            METAINFO_PEER_ID_CLIENT_PREFIX
        );
        let generator: fn() -> Result<NodeId, getrandom::Error> = random_metainfo_peer_id;
        fn assert_send_sync<T: Send + Sync>(_: T) {}
        assert_send_sync(generator);
    }

    #[tokio::test]
    async fn ipv6_is_rejected_before_connect() {
        let requester = DhtPeerWireMetaInfoRequester::new(peer_id(0x20));
        let error = requester
            .request(id(0), SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 1))
            .await
            .expect_err("IPv6 must be rejected");
        assert!(error
            .cause::<DhtPeerWireMetaInfoRequesterError>()
            .is_some_and(|error| matches!(error, DhtPeerWireMetaInfoRequesterError::Refused(_))));
    }

    /// This machine stands for all addresses that nobody on the public network has.
    #[tokio::test]
    async fn no_connection_goes_to_an_address_that_is_not_public() {
        #[expect(clippy::disallowed_types, reason = "the address stays taken")]
        let here = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        here.set_nonblocking(true).unwrap();
        let requester = DhtPeerWireMetaInfoRequester::new(peer_id(0x20));

        let error = requester
            .request(id(0), here.local_addr().unwrap())
            .await
            .expect_err("this machine must be refused");
        assert_eq!(error.reason(), Reason::Peer);
        assert!(error
            .cause::<DhtPeerWireMetaInfoRequesterError>()
            .is_some_and(|error| matches!(error, DhtPeerWireMetaInfoRequesterError::Refused(_))));
        assert_eq!(here.accept().unwrap_err().kind(), io::ErrorKind::WouldBlock);
        assert_eq!(requester.door().refused(), 1);
    }

    /// Answers each request with the same bytes, and notes how much memory is held when it comes.
    struct SameBytes {
        requester: DhtPeerWireMetaInfoRequester,
        bytes: Arc<[u8]>,
        held: Arc<Mutex<Vec<isize>>>,
    }

    #[async_trait]
    impl DhtMetaInfoRequester for SameBytes {
        async fn request(
            &self,
            info_hash: InfoHash,
            _: SocketAddr,
        ) -> Result<DhtHeldInfo, DhtMetaInfoFailure> {
            self.held.lock().unwrap().push(held());
            let bytes = io::Cursor::new(Arc::clone(&self.bytes));
            let stream = tokio::io::join(bytes, tokio::io::sink());
            (self.requester)
                .request_ipv4_with_connector(info_hash, test_peer(), async { Ok(stream) })
                .await
                .map_err(DhtMetaInfoFailure::from)
        }
    }

    /// Its share of the budget goes back when a request fails, so nothing of what the peer has sent may stay in the
    /// error until the others were asked.
    #[tokio::test]
    async fn nothing_that_a_peer_has_sent_is_held_while_the_next_one_is_asked() {
        const PEERS: usize = 20;
        let long = 1_000_000;
        let digits = "9".repeat(60_000);
        let offer = |size: &str| {
            let body = format!("\x14\0d1:md11:ut_metadatai1ee13:metadata_sizei{size}ee");
            frame(body.as_bytes())
        };
        let with_info = |info: String| {
            let pieces = info.as_bytes().chunks(16 * 1024).enumerate();
            let pieces = pieces.flat_map(|(at, piece)| metadata_frame(1, at, piece));
            let hash = InfoHash::from_slice(&Sha1::digest(info.as_bytes())).unwrap();
            let offer = offer(&info.len().to_string());
            (hash, offer.into_iter().chain(pieces).collect())
        };
        // How many peers are asked: once it has the metadata, nobody else.
        let cases: [(InfoHash, Vec<u8>, &str, usize); 3] = {
            let (tree, tree_bytes) = with_info(format!(
                "d9:file treed{long}:{}d0:d6:length1:xeee12:meta versioni2ee",
                "x".repeat(long)
            ));
            let (number, number_bytes) = with_info(format!("d6:lengthi{}ee", "9".repeat(long)));
            [
                (tree, tree_bytes, "info.file tree.xxx", 1),
                (number, number_bytes, "number too large", 1),
                (
                    id(0),
                    offer(&digits),
                    "metadata_size has invalid integer",
                    PEERS,
                ),
            ]
        };

        for (info_hash, messages, expected, asked) in cases {
            let mut bytes = handshake_request(info_hash, peer_id(0x40)).to_vec();
            bytes.extend(messages);
            let seen = Arc::new(Mutex::new(Vec::with_capacity(PEERS + 1)));
            let requester = Arc::new(SameBytes {
                requester: DhtPeerWireMetaInfoRequester::new(peer_id(0x20)),
                bytes: bytes.into(),
                held: Arc::clone(&seen),
            });
            // The first request leaves things behind that are used again.
            for warm in [false, true] {
                let before = held();
                let request = requester.request(info_hash, test_peer().into());
                let error = request.await.unwrap_err();
                let of_the_error = held() - before;
                assert!(!warm || of_the_error < 1_000, "{of_the_error}: {error}");
                assert!(error.to_string().contains(expected), "{error}");
            }
            seen.lock().unwrap().clear();

            let (input, receiver) = crate::dht_request_meta_info_channel();
            let (persist, _persisted) = crate::dht_persist_torrent_channel();
            let (worker, stats) = crate::DhtRequestMetaInfoWorker::new(
                receiver,
                persist,
                requester,
                Arc::new(NoBlocker),
            );
            let request = crate::DhtMetaInfoRequest {
                info_hash,
                source_node_addr: test_peer().into(),
                peers: vec![test_peer().into(); PEERS],
            };
            input.send(request).await.unwrap();
            drop(input);
            worker.run(crate::stage::test_stage_stop(pending())).await;

            let stats = stats.snapshot();
            assert_eq!(stats.request_attempts_started, asked as u64, "{expected}");
            assert_eq!(stats.refused, u64::from(asked == 1), "{expected}");
            let seen = seen.lock().unwrap();
            assert_eq!(seen.len(), asked);
            let most = seen.iter().map(|held| held - seen[0]).max().unwrap();
            assert!(most < 1_000, "{expected}: {seen:?}");
        }
    }

    #[tokio::test]
    async fn handshake_request_and_validation_are_exact() {
        let info_hash = id(0);
        let local_peer_id = peer_id(0x20);
        let remote_peer_id = peer_id(0x40);
        let mut response = handshake_request(info_hash, remote_peer_id);
        let (mut client, mut server) = tokio::io::duplex(256);
        let server_task = tokio::spawn(async move {
            let mut request = [0; HANDSHAKE_SIZE];
            server.read_exact(&mut request).await.expect("request");
            server.write_all(&response).await.expect("response");
            request
        });
        let actual =
            perform_bit_torrent_handshake(&mut client, test_peer(), info_hash, local_peer_id)
                .await
                .expect("valid handshake");
        assert_eq!(actual, *remote_peer_id.as_bytes());
        assert_eq!(
            server_task.await.expect("server"),
            handshake_request(info_hash, local_peer_id)
        );

        response[25] &= !0x10;
        let (mut client, mut server) = tokio::io::duplex(256);
        tokio::spawn(async move {
            let mut request = [0; HANDSHAKE_SIZE];
            server.read_exact(&mut request).await.expect("request");
            server.write_all(&response).await.expect("response");
        });
        assert!(matches!(
            perform_bit_torrent_handshake(&mut client, test_peer(), info_hash, local_peer_id).await,
            Err(DhtPeerWireMetaInfoRequesterError::ExtensionProtocolUnsupported)
        ));
    }

    #[test]
    fn extension_handshake_boundaries_and_strict_bencode() {
        for (size, id) in [(1, 1), (DHT_PEER_WIRE_MAX_METADATA_SIZE - 1, 254)] {
            let encoded = format!("d1:md11:ut_metadatai{id}ee13:metadata_sizei{size}ee");
            assert_eq!(
                decode_extension_handshake(encoded.as_bytes()).expect("boundary"),
                ExtensionHandshake {
                    metadata_size: size,
                    remote_ut_metadata_id: id as u8,
                }
            );
        }
        for size in [0, DHT_PEER_WIRE_MAX_METADATA_SIZE] {
            let encoded = format!("d1:md11:ut_metadatai1ee13:metadata_sizei{size}ee");
            assert!(matches!(
                decode_extension_handshake(encoded.as_bytes()),
                Err(DhtPeerWireMetaInfoRequesterError::InvalidMetadataSize(_))
            ));
        }
        let error = decode_extension_handshake(
            b"d1:md11:ut_metadatai1e11:ut_metadatai2ee13:metadata_sizei1ee",
        )
        .expect_err("duplicate key");
        assert!(matches!(
            error,
            DhtPeerWireMetaInfoRequesterError::Bencode(_)
        ));
        assert!(std::error::Error::source(&error)
            .is_some_and(|source| source.downcast_ref::<bendy::decoding::Error>().is_some()));
        assert!(matches!(
            decode_extension_handshake(b"le"),
            Err(DhtPeerWireMetaInfoRequesterError::ProtocolBencode(_))
        ));
        let deeply_nested = format!(
            "d1:md11:ut_metadatai1ee13:metadata_sizei1e1:x{}{}e",
            "l".repeat(65),
            "e".repeat(65)
        );
        assert!(matches!(
            decode_extension_handshake(deeply_nested.as_bytes()),
            Err(DhtPeerWireMetaInfoRequesterError::Bencode(_))
        ));
    }

    #[tokio::test]
    async fn request_frames_use_remote_directional_id() {
        let (mut client, mut server) = tokio::io::duplex(256);
        request_all_pieces(&mut client, test_peer(), 16_385, 254)
            .await
            .expect("requests");
        client.shutdown().await.expect("shutdown");
        let mut actual = Vec::new();
        server
            .read_to_end(&mut actual)
            .await
            .expect("read requests");
        assert_eq!(
            actual,
            b"\x00\x00\x00\x1b\x14\xfed8:msg_typei0e5:piecei0ee\x00\x00\x00\x1b\x14\xfed8:msg_typei0e5:piecei1ee"
        );
    }

    #[tokio::test]
    async fn integrated_stream_uses_peer_id_for_requests_and_local_id_for_responses() {
        let mut raw_info =
            b"d6:lengthi1024e4:name8:a series12:piece lengthi16384e6:pieces20:".to_vec();
        raw_info.extend_from_slice(&[0x70; 20]);
        raw_info.push(b'e');
        let requested = InfoHash::from_slice(&Sha1::digest(&raw_info)).expect("SHA-1 width");
        let local_peer_id = peer_id(0x20);
        let remote_peer_id = peer_id(0x40);
        let (mut client, mut server) = tokio::io::duplex(2048);
        let server_raw = raw_info.clone();
        let raw_size = raw_info.len();
        let server_task = tokio::spawn(async move {
            let mut handshake = [0; HANDSHAKE_SIZE];
            server
                .read_exact(&mut handshake)
                .await
                .expect("handshake request");
            assert_eq!(handshake, handshake_request(requested, local_peer_id));
            server
                .write_all(&handshake_request(requested, remote_peer_id))
                .await
                .expect("handshake response");

            let mut extension_request = vec![0; EXTENSION_HANDSHAKE_REQUEST.len()];
            server
                .read_exact(&mut extension_request)
                .await
                .expect("extension request");
            assert_eq!(extension_request, EXTENSION_HANDSHAKE_REQUEST);
            let extension_body = format!(
                "d1:md11:ut_metadatai254ee13:metadata_sizei{}ee",
                server_raw.len()
            );
            let mut extension_message = vec![EXTENDED_MESSAGE_ID, EXTENSION_HANDSHAKE_ID];
            extension_message.extend_from_slice(extension_body.as_bytes());
            server
                .write_all(&frame(&extension_message))
                .await
                .expect("extension response");

            let mut length = [0; 4];
            server
                .read_exact(&mut length)
                .await
                .expect("request length");
            let mut request = vec![0; u32::from_be_bytes(length) as usize];
            server
                .read_exact(&mut request)
                .await
                .expect("piece request");
            assert_eq!(request[0], EXTENDED_MESSAGE_ID);
            assert_eq!(request[1], 254, "peer-advertised ID is outbound only");
            server
                .write_all(&metadata_frame(
                    DHT_PEER_WIRE_LOCAL_UT_METADATA_ID,
                    0,
                    &server_raw,
                ))
                .await
                .expect("piece response");
        });
        let budget = Budget::new(HELD_LIMIT);
        let mut share = budget.share();
        let checks = InfoChecks::default();
        let parsed = request_over_stream(
            &mut client,
            test_peer(),
            requested,
            local_peer_id,
            &checks,
            &mut share,
            later(),
        )
        .await
        .expect("integrated stream request");
        assert_eq!(checks.counters().map(|n| n.get()), [1, 0]);
        // An info of one file takes no more than its bytes while they are put together.
        assert_eq!(budget.stats().held, 2 * raw_size, "{budget:?}");
        assert_eq!(parsed.info_hash_v1(), Some(*requested.as_bytes()));
        assert_eq!(parsed.info().name(), b"a series");
        server_task.await.expect("server task");
    }

    fn later() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    /// With all the memory that one peer can have.
    async fn read_pieces(
        input: &mut DuplexStream,
        size: usize,
    ) -> Result<Vec<u8>, DhtPeerWireMetaInfoRequesterError> {
        let mut share = Budget::new(HELD_LIMIT).share();
        read_all_pieces(input, test_peer(), size, &mut share, later()).await
    }

    #[tokio::test]
    async fn piece_reader_requires_unique_exact_out_of_order_coverage() {
        let mut wire = frame(&[1]);
        wire.extend_from_slice(&metadata_frame(
            1,
            1,
            &[0xb2; DHT_PEER_WIRE_METADATA_PIECE_SIZE],
        ));
        wire.extend_from_slice(&metadata_frame(
            1,
            0,
            &[0xa1; DHT_PEER_WIRE_METADATA_PIECE_SIZE],
        ));
        wire.extend_from_slice(&metadata_frame(1, 2, &[0xc3]));
        let mut input = duplex_with_input(&wire);
        let output = read_pieces(&mut input, 2 * DHT_PEER_WIRE_METADATA_PIECE_SIZE + 1)
            .await
            .expect("out-of-order complete pieces");
        assert_eq!(
            &output[..DHT_PEER_WIRE_METADATA_PIECE_SIZE],
            &[0xa1; DHT_PEER_WIRE_METADATA_PIECE_SIZE]
        );
        assert_eq!(
            &output[DHT_PEER_WIRE_METADATA_PIECE_SIZE..2 * DHT_PEER_WIRE_METADATA_PIECE_SIZE],
            &[0xb2; DHT_PEER_WIRE_METADATA_PIECE_SIZE]
        );
        assert_eq!(output.last(), Some(&0xc3));

        let mut wire = metadata_frame(1, 0, &[0xa1; DHT_PEER_WIRE_METADATA_PIECE_SIZE]);
        wire.extend_from_slice(&metadata_frame(
            1,
            0,
            &[0xb2; DHT_PEER_WIRE_METADATA_PIECE_SIZE],
        ));
        let mut input = duplex_with_input(&wire);
        assert!(matches!(
            read_pieces(&mut input, 2 * DHT_PEER_WIRE_METADATA_PIECE_SIZE).await,
            Err(DhtPeerWireMetaInfoRequesterError::DuplicatePiece { piece: 0 })
        ));

        let mut input = duplex_with_input(&metadata_frame(1, 1, &[0xc3]));
        assert!(matches!(
            read_pieces(&mut input, 1).await,
            Err(DhtPeerWireMetaInfoRequesterError::InvalidPieceIndex {
                piece: 1,
                piece_count: 1
            })
        ));

        let reject = frame(b"\x14\x01d8:msg_typei2e5:piecei0ee");
        let mut input = duplex_with_input(&reject);
        assert!(matches!(
            read_pieces(&mut input, 1).await,
            Err(DhtPeerWireMetaInfoRequesterError::MetadataRejected { piece: 0 })
        ));
    }

    /// Sends what it has, and remembers how much room it was offered at most.
    struct Claims<'a> {
        left: &'a [u8],
        most_room: usize,
    }

    impl AsyncRead for Claims<'_> {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            self.most_room = self.most_room.max(buffer.remaining());
            let (now, later) = self.left.split_at(self.left.len().min(buffer.remaining()));
            buffer.put_slice(now);
            self.left = later;
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn a_claimed_length_reserves_no_room() {
        let claims = [
            // An extension message, and one that is passed over.
            [&[0, 1, 0, 0, 20, 1][..], &[0; 1_000]].concat(),
            [&[0, 0x9f, 0, 0, 5, 1][..], &[0; 1_000]].concat(),
        ];
        for claim in &claims {
            let mut peer = Claims {
                left: claim,
                most_room: 0,
            };
            assert!(matches!(
                read_extension_message(&mut peer, test_peer()).await,
                Err(DhtPeerWireMetaInfoRequesterError::Io {
                    stage: DhtPeerWireMetaInfoRequesterStage::MessageBodyRead,
                    source,
                    ..
                }) if source.kind() == io::ErrorKind::UnexpectedEof
            ));
            assert!(peer.most_room <= 8 * 1_024, "{}", peer.most_room);
        }
    }

    #[tokio::test]
    async fn only_extension_messages_are_kept_and_no_long_ones() {
        const MAX: usize = MAX_EXTENSION_MESSAGE_SIZE;
        let extension = |size: usize| frame(&[&[20, 7][..], &vec![1; size]].concat());
        let others = [
            frame(&[]),
            frame(&[20]),
            frame(&vec![5; DHT_PEER_WIRE_MAX_METADATA_SIZE]),
        ]
        .concat();

        let mut client = duplex_with_input(&[&others[..], &extension(MAX)].concat());
        let (id, payload) = read_extension_message(&mut client, test_peer())
            .await
            .expect("the longest one");
        assert_eq!((id, payload), (7, vec![1; MAX]));

        let mut client = duplex_with_input(&extension(MAX + 1));
        assert!(matches!(
            read_extension_message(&mut client, test_peer()).await,
            Err(DhtPeerWireMetaInfoRequesterError::ExtensionMessageTooLong { length })
                if length == MAX + 1
        ));

        let too_long = (DHT_PEER_WIRE_MAX_METADATA_SIZE + 1) as u32;
        let mut client = duplex_with_input(&too_long.to_be_bytes());
        assert!(matches!(
            read_extension_message(&mut client, test_peer()).await,
            Err(DhtPeerWireMetaInfoRequesterError::MessageTooLong { length })
                if length == DHT_PEER_WIRE_MAX_METADATA_SIZE + 1
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn room_is_taken_for_what_has_arrived_and_not_for_what_is_claimed() {
        const PIECE: usize = DHT_PEER_WIRE_METADATA_PIECE_SIZE;
        let budget = Budget::new(HELD_LIMIT);
        let mut share = budget.share();
        let mut pieces = Vec::new();
        for piece in 0..3 {
            pieces.extend(metadata_frame(1, piece, &[1; PIECE]));
            // Nothing is kept of a message that brings no piece.
            pieces.extend(metadata_frame(3, piece, &[2; PIECE]));
            let header = format!("d8:msg_typei3e5:piecei{piece}ee");
            pieces.extend(frame(
                &[&[20, 1][..], header.as_bytes(), &[2; PIECE]].concat(),
            ));
        }
        // The peer says that there is far more, and then it says nothing.
        let (mut client, mut peer) = tokio::io::duplex(pieces.len());
        peer.write_all(&pieces).await.expect("three pieces");
        let read = read_all_pieces(&mut client, test_peer(), 600 * PIECE, &mut share, later());
        assert!(timeout(Duration::from_secs(1), read).await.is_err());
        assert_eq!(budget.stats().held, 2 * 3 * PIECE);
        drop(share);
        assert_eq!(budget.stats().held, 0);
    }

    /// The connection to a peer that has answered already, with this metadata in one piece.
    async fn peer_with(info_hash: InfoHash, metadata: &[u8]) -> (DuplexStream, DuplexStream) {
        let size = metadata.len();
        let handshake = format!("d1:md11:ut_metadatai2ee13:metadata_sizei{size}ee");
        let answers = [
            &handshake_request(info_hash, peer_id(1))[..],
            &frame(&[&[20, 0], handshake.as_bytes()].concat()),
            &metadata_frame(1, 0, metadata),
        ]
        .concat();
        let (client, mut peer) = tokio::io::duplex(answers.len() + 1024);
        peer.write_all(&answers).await.expect("answers");
        (client, peer)
    }

    #[tokio::test]
    async fn info_checks_precede_decoding_and_local_policy() {
        let requester = DhtPeerWireMetaInfoRequester::new(peer_id(1));
        let raw: &[u8] = b"d6:lengthi131072e4:name8:a series12:piece lengthi16384e6:pieces0:e";
        let small: &[u8] = b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces0:e";
        let hash = |bytes: &[u8]| InfoHash::from_slice(&Sha1::digest(bytes)).unwrap();
        for (requested, bytes, succeeds, counts) in [
            (hash(raw), &b"x"[..], false, [0, 1]),
            (hash(b"x"), &b"x"[..], false, [1, 1]),
            (hash(small), small, false, [2, 1]),
            (hash(raw), raw, true, [3, 1]),
        ] {
            let (client, _peer) = peer_with(requested, bytes).await;
            let response = requester
                .request_ipv4_with_connector(requested, test_peer(), async { Ok(client) })
                .await;
            assert_eq!(response.is_ok(), succeeds);
            assert_eq!(requester.checks.counters().map(|n| n.get()), counts);
        }
    }

    #[tokio::test]
    async fn an_info_has_its_part_of_the_memory_until_it_is_dropped() {
        let files = "d6:lengthi9e4:pathl5:a.txtee".repeat(400);
        let raw = format!("d5:filesl{files}e4:name8:a series12:piece lengthi16384e6:pieces0:e");
        let raw = raw.as_bytes();
        let hash = InfoHash::from_slice(&Sha1::digest(raw)).expect("SHA-1 width");
        let cost = CheckedInfo::new(*hash.as_bytes(), raw).unwrap().cost();
        assert!(cost > 4 * raw.len(), "{cost}");

        let budget = Budget::new(HELD_LIMIT);
        let requester = DhtPeerWireMetaInfoRequester::with_config(
            peer_id(0x20),
            budget.clone(),
            DhtPeerWireMetaInfoRequesterConfig::default(),
        );
        let (client, _peer) = peer_with(hash, raw).await;
        let info = requester
            .request_ipv4_with_connector(hash, test_peer(), async { Ok(client) })
            .await
            .expect("the info");
        assert_eq!(info.info().files().count(), 400);
        assert_eq!(budget.stats().held, cost);
        drop(info);
        assert_eq!(budget.stats().held, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_without_room_ends_with_its_time() {
        // One share can have half of it, and that is enough for one piece.
        let budget = Budget::new(16 * DHT_PEER_WIRE_METADATA_PIECE_SIZE);
        let taken = [budget.share(), budget.share()];
        let mut others = Vec::new();
        for mut share in taken {
            share
                .resize(4 * DHT_PEER_WIRE_METADATA_PIECE_SIZE, later())
                .await
                .expect("room");
            others.push(share);
        }
        let requester = DhtPeerWireMetaInfoRequester::with_config(
            peer_id(0x20),
            budget.clone(),
            DhtPeerWireMetaInfoRequesterConfig::default(),
        );
        let (client, _peer) = peer_with(id(0), &[1; DHT_PEER_WIRE_METADATA_PIECE_SIZE]).await;

        let began = Instant::now();
        let refused = requester
            .request_ipv4_with_connector(id(0), test_peer(), async { Ok(client) })
            .await;
        assert!(matches!(
            refused,
            Err(DhtPeerWireMetaInfoRequesterError::Budget(
                BudgetError::NoRoom
            ))
        ));
        assert_eq!(requester.checks.counters().map(|n| n.get()), [0, 0]);
        assert_eq!(began.elapsed(), DHT_PEER_WIRE_REQUEST_TIMEOUT);
        assert_eq!(budget.stats().waits, 1);
        drop(others);
        assert_eq!(budget.stats().held, 0);
    }

    #[test]
    fn metadata_header_retains_payload_and_is_strict() {
        let encoded = b"d8:msg_typei1e5:piecei0e10:total_sizei1ee\xc3";
        let (header, payload) = decode_metadata_message(encoded).expect("header");
        assert_eq!((header.kind, header.piece, header.size), (1, 0, Some(1)));
        assert_eq!(payload, b"\xc3");
        assert!(matches!(
            decode_metadata_message(b"d8:msg_typei1e8:msg_typei1e5:piecei0ee"),
            Err(DhtPeerWireMetaInfoRequesterError::Bencode(_))
        ));
    }

    #[test]
    fn socket_types_are_available() {
        let _ = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 1);
    }

    struct FailingWriteStream;

    impl AsyncRead for FailingWriteStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for FailingWriteStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::other("extension write sentinel")))
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn extension_handshake_write_error_is_propagated() {
        assert!(matches!(
            perform_extension_handshake(&mut FailingWriteStream, test_peer()).await,
            Err(DhtPeerWireMetaInfoRequesterError::Io {
                stage: DhtPeerWireMetaInfoRequesterStage::ExtensionHandshakeWrite,
                ..
            })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn connect_and_whole_request_timeouts_are_distinct_and_deterministic() {
        let connector = DhtPeerWireMetaInfoRequester::with_config(
            peer_id(0x20),
            Budget::new(HELD_LIMIT),
            DhtPeerWireMetaInfoRequesterConfig {
                connect_timeout: Duration::from_secs(2),
                request_timeout: Duration::from_secs(5),
                ..DhtPeerWireMetaInfoRequesterConfig::default()
            },
        );
        let task = tokio::spawn(async move {
            connector
                .request_ipv4_with_connector(
                    id(0),
                    test_peer(),
                    pending::<Result<DuplexStream, DhtPeerWireMetaInfoRequesterError>>(),
                )
                .await
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(matches!(
            task.await.expect("connect timeout task"),
            Err(DhtPeerWireMetaInfoRequesterError::ConnectTimeout { timeout, .. })
                if timeout == Duration::from_secs(2)
        ));

        let requester = DhtPeerWireMetaInfoRequester::with_config(
            peer_id(0x20),
            Budget::new(HELD_LIMIT),
            DhtPeerWireMetaInfoRequesterConfig {
                connect_timeout: Duration::from_secs(5),
                request_timeout: Duration::from_secs(2),
                ..DhtPeerWireMetaInfoRequesterConfig::default()
            },
        );
        let task = tokio::spawn(async move {
            requester
                .request_ipv4_with_connector(
                    id(0),
                    test_peer(),
                    pending::<Result<DuplexStream, DhtPeerWireMetaInfoRequesterError>>(),
                )
                .await
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(matches!(
            task.await.expect("request timeout task"),
            Err(DhtPeerWireMetaInfoRequesterError::RequestTimeout { timeout, .. })
                if timeout == Duration::from_secs(2)
        ));
    }

    struct DropPending {
        dropped: Arc<AtomicBool>,
    }

    impl Future for DropPending {
        type Output = Result<DuplexStream, DhtPeerWireMetaInfoRequesterError>;

        fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
            Poll::Pending
        }
    }

    impl Drop for DropPending {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn dropping_request_future_cancels_connector_without_retry() {
        let dropped = Arc::new(AtomicBool::new(false));
        let requester = DhtPeerWireMetaInfoRequester::new(peer_id(0x20));
        let connector = DropPending {
            dropped: Arc::clone(&dropped),
        };
        let task = tokio::spawn(async move {
            requester
                .request_ipv4_with_connector(id(0), test_peer(), connector)
                .await
        });
        tokio::task::yield_now().await;
        task.abort();
        assert!(task.await.expect_err("aborted requester").is_cancelled());
        assert!(dropped.load(Ordering::SeqCst));

        let requester = DhtPeerWireMetaInfoRequester::new(peer_id(0x20));
        let future = requester.request(id(0), SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 1));
        fn assert_send<T: Send>(_: &T) {}
        assert_send(&future);
    }

    fn valid_single_piece_info() -> (InfoHash, Vec<u8>) {
        let mut raw =
            b"d6:lengthi131072e4:name9:some name12:piece lengthi16384e6:pieces20:".to_vec();
        raw.extend_from_slice(&[0x55; 20]);
        raw.push(b'e');
        let hash = InfoHash::from_slice(&Sha1::digest(&raw)).expect("SHA-1 width");
        (hash, raw)
    }

    /// Duplex peer that writes `payload`, shuts down its write half (EOF), and drains reads
    /// so the client's handshake write succeeds before hitting EOF on read.
    fn half_closed_peer(payload: Vec<u8>) -> DuplexStream {
        let (client, server) = tokio::io::duplex(payload.len().max(256) + 256);
        tokio::spawn(async move {
            let (mut sr, mut sw) = tokio::io::split(server);
            if !payload.is_empty() {
                let _ = sw.write_all(&payload).await;
            }
            let _ = sw.shutdown().await;
            let _ = tokio::io::copy(&mut sr, &mut tokio::io::sink()).await;
        });
        client
    }

    fn fill_budget_leaving(budget: &Budget, free: usize) -> Vec<Share> {
        let mut shares = Vec::new();
        let small = HELD_LIMIT / 128;
        while HELD_LIMIT - free > budget.stats().held {
            let left = HELD_LIMIT - free - budget.stats().held;
            let mut share = budget.share();
            share.try_resize(left.min(small)).expect("room to fill");
            shares.push(share);
        }
        assert_eq!(budget.stats().held, HELD_LIMIT - free);
        shares
    }

    fn requester_with_second_try(
        budget: Budget,
        request_timeout: Duration,
    ) -> DhtPeerWireMetaInfoRequester {
        DhtPeerWireMetaInfoRequester::with_config(
            peer_id(0x20),
            budget,
            DhtPeerWireMetaInfoRequesterConfig {
                connect_timeout: Duration::from_secs(5),
                request_timeout,
                encrypted_second_try: true,
            },
        )
    }

    #[tokio::test]
    async fn encrypted_second_try_succeeds_for_plaintext_and_rc4_and_releases_encryption_budget() {
        let (info_hash, raw_info) = valid_single_piece_info();

        for (method, pad_b, pad_d) in [
            (mse::CRYPTO_PLAINTEXT, 73, 129),
            (mse::CRYPTO_RC4, 211, 513),
        ] {
            let budget = Budget::new(HELD_LIMIT);
            let requester = requester_with_second_try(budget.clone(), Duration::from_secs(10));
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let raw = raw_info.clone();

            let first_closed = Arc::new(AtomicBool::new(false));
            let first_closed_server = Arc::clone(&first_closed);

            let server = tokio::spawn(async move {
                // Attempt 1: accept and close without sending a single byte.
                let (mut stream1, _) = listener.accept().await.unwrap();
                let mut buf = [0_u8; HANDSHAKE_SIZE];
                let _ = stream1.read_exact(&mut buf).await;
                drop(stream1);
                first_closed_server.store(true, Ordering::SeqCst);

                // Attempt 2: accept MSE/PE handshake and deliver metadata.
                let (stream2, _) = listener.accept().await.unwrap();
                assert!(
                    first_closed_server.load(Ordering::SeqCst),
                    "first connection must be closed before second is opened"
                );
                let (mut mse_stream, ia) =
                    mse::test_support::accept(stream2, *info_hash.as_bytes(), method, pad_b, pad_d)
                        .await
                        .expect("MSE accept");
                assert_eq!(ia, handshake_request(info_hash, peer_id(0x20)));

                mse_stream
                    .write_all(&handshake_request(info_hash, peer_id(0x40)))
                    .await
                    .unwrap();
                let mut ext_req = vec![0_u8; EXTENSION_HANDSHAKE_REQUEST.len()];
                mse_stream.read_exact(&mut ext_req).await.unwrap();
                assert_eq!(ext_req, EXTENSION_HANDSHAKE_REQUEST);

                let ext_body = format!("d1:md11:ut_metadatai7ee13:metadata_sizei{}ee", raw.len());
                let mut ext_msg = vec![EXTENDED_MESSAGE_ID, EXTENSION_HANDSHAKE_ID];
                ext_msg.extend_from_slice(ext_body.as_bytes());
                mse_stream.write_all(&frame(&ext_msg)).await.unwrap();

                let mut len = [0_u8; 4];
                mse_stream.read_exact(&mut len).await.unwrap();
                let mut req = vec![0_u8; u32::from_be_bytes(len) as usize];
                mse_stream.read_exact(&mut req).await.unwrap();
                assert_eq!(req[0], EXTENDED_MESSAGE_ID);
                assert_eq!(req[1], 7);

                mse_stream
                    .write_all(&metadata_frame(DHT_PEER_WIRE_LOCAL_UT_METADATA_ID, 0, &raw))
                    .await
                    .unwrap();
                mse_stream.flush().await.unwrap();
            });

            let held = requester
                .request_anybody(info_hash, addr)
                .await
                .expect("encrypted second try delivers metadata");
            assert_eq!(held.info_hash_v1(), Some(*info_hash.as_bytes()));
            assert_eq!(held.info().name(), b"some name");
            assert_eq!(
                requester.second_tries.as_ref().unwrap().counts(),
                std::collections::BTreeMap::from([("succeeded", 1)])
            );

            // Final held memory matches a plain request (the 32 KiB charge was dropped before parsing).
            let encrypted_held = budget.stats().held;
            drop(held);
            assert_eq!(budget.stats().held, 0);

            let (plain_client, _plain_peer) = peer_with(info_hash, &raw_info).await;
            let plain_held = requester
                .request_ipv4_with_connector(info_hash, test_peer(), async { Ok(plain_client) })
                .await
                .expect("plain request");
            assert_eq!(budget.stats().held, encrypted_held);
            drop(plain_held);
            assert_eq!(budget.stats().held, 0);

            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn encrypted_second_try_off_by_default_and_never_retries() {
        let requester = DhtPeerWireMetaInfoRequester::new(peer_id(0x20));
        assert!(!requester.config().encrypted_second_try);
        assert!(requester.second_tries.is_none());

        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts_cb = Arc::clone(&attempts);
        let err = requester
            .request_ipv4_with_connector_factory(id(0), test_peer(), move || {
                attempts_cb.fetch_add(1, Ordering::SeqCst);
                async { Ok(half_closed_peer(Vec::new())) }
            })
            .await
            .expect_err("unanswered close fails when second try is off");
        assert!(matches!(
            err,
            DhtPeerWireMetaInfoRequesterError::Io {
                stage: DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeRead,
                ..
            }
        ));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn encrypted_second_try_does_not_retry_after_partial_byte_or_later_eof() {
        let (info_hash, _) = valid_single_piece_info();

        // 1 byte, 40 bytes, or full handshake followed by EOF before extension handshake.
        let full_hello = handshake_request(info_hash, peer_id(0x40)).to_vec();
        let cases: [(&str, Vec<u8>); 3] = [
            ("one byte", vec![0x13]),
            ("partial handshake", full_hello[..40].to_vec()),
            ("after full handshake", full_hello),
        ];

        for (label, bytes) in cases {
            let budget = Budget::new(HELD_LIMIT);
            let requester = requester_with_second_try(budget.clone(), Duration::from_secs(5));
            let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let attempts_cb = Arc::clone(&attempts);

            let err = requester
                .request_ipv4_with_connector_factory(info_hash, test_peer(), move || {
                    attempts_cb.fetch_add(1, Ordering::SeqCst);
                    let payload = bytes.clone();
                    async move { Ok(half_closed_peer(payload)) }
                })
                .await
                .expect_err(label);
            assert!(
                matches!(err, DhtPeerWireMetaInfoRequesterError::Io { .. }),
                "{label}: {err}"
            );
            assert_eq!(attempts.load(Ordering::SeqCst), 1, "{label}");
            assert!(
                requester.second_tries.as_ref().unwrap().counts().is_empty(),
                "{label}"
            );
            assert_eq!(budget.stats().held, 0, "{label}");
        }
    }

    #[tokio::test]
    async fn encrypted_second_try_retries_on_write_broken_pipe_and_never_opens_a_third() {
        struct BrokenPipeWriter;

        impl AsyncRead for BrokenPipeWriter {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        impl AsyncWrite for BrokenPipeWriter {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let budget = Budget::new(HELD_LIMIT);
        let requester = requester_with_second_try(budget.clone(), Duration::from_secs(5));
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts_cb = Arc::clone(&attempts);

        let err = requester
            .request_ipv4_with_connector_factory(id(0), test_peer(), move || {
                attempts_cb.fetch_add(1, Ordering::SeqCst);
                async { Ok(BrokenPipeWriter) }
            })
            .await
            .expect_err("both attempts fail");

        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        // Attempt 1's error is returned.
        assert!(matches!(
            err,
            DhtPeerWireMetaInfoRequesterError::Io {
                stage: DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeWrite,
                ..
            }
        ));
        assert_eq!(
            requester.second_tries.as_ref().unwrap().counts(),
            std::collections::BTreeMap::from([("encryption_closed", 1)])
        );
        assert_eq!(budget.stats().held, 0);
    }

    #[tokio::test]
    async fn encrypted_second_try_failures_return_first_error_and_record_second_result() {
        let (info_hash, _) = valid_single_piece_info();

        enum PeerBehavior {
            Closes,
            Garbage,
            InvalidMethod(u32),
            MaxPadDThenClose,
        }

        for (label, behavior, want_label) in [
            (
                "closes immediately",
                PeerBehavior::Closes,
                "encryption_closed",
            ),
            (
                "garbage without VC",
                PeerBehavior::Garbage,
                "encryption_other",
            ),
            (
                "unsupported method 4",
                PeerBehavior::InvalidMethod(4),
                "encryption_other",
            ),
            (
                "two methods 3",
                PeerBehavior::InvalidMethod(3),
                "encryption_other",
            ),
            (
                "max PadD then closes",
                PeerBehavior::MaxPadDThenClose,
                "handshake_closed",
            ),
        ] {
            let budget = Budget::new(HELD_LIMIT);
            let requester = requester_with_second_try(budget.clone(), Duration::from_secs(10));
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                // Attempt 1: unanswered close.
                let (stream1, _) = listener.accept().await.unwrap();
                drop(stream1);

                // Attempt 2: execute test behavior.
                let (stream2, _) = listener.accept().await.unwrap();
                match behavior {
                    PeerBehavior::Closes => {}
                    PeerBehavior::Garbage => {
                        let (mut sr, mut sw) = stream2.into_split();
                        let mut ya = [0_u8; 96];
                        let _ = sr.read_exact(&mut ya).await;
                        let _ = sw.write_all(&vec![0_u8; 96 + 520]).await;
                        let _ = sw.shutdown().await;
                        let _ = tokio::io::copy(&mut sr, &mut tokio::io::sink()).await;
                    }
                    PeerBehavior::InvalidMethod(method) => {
                        let _ = mse::test_support::accept(
                            stream2,
                            *info_hash.as_bytes(),
                            method,
                            13,
                            0,
                        )
                        .await;
                    }
                    PeerBehavior::MaxPadDThenClose => {
                        let _ = mse::test_support::accept(
                            stream2,
                            *info_hash.as_bytes(),
                            mse::CRYPTO_RC4,
                            19,
                            u16::MAX as usize,
                        )
                        .await;
                    }
                }
            });

            let err = requester
                .request_anybody(info_hash, addr)
                .await
                .expect_err(label);
            // Attempt 1's handshake read/write closed error is preserved.
            assert!(
                err.cause::<DhtPeerWireMetaInfoRequesterError>()
                    .is_some_and(|e| matches!(
                        e,
                        DhtPeerWireMetaInfoRequesterError::Io {
                            stage: DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeRead
                                | DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeWrite,
                            ..
                        }
                    )),
                "{label}: {err}"
            );
            assert_eq!(
                requester.second_tries.as_ref().unwrap().counts(),
                std::collections::BTreeMap::from([(want_label, 1)]),
                "{label}"
            );
            assert_eq!(budget.stats().held, 0, "{label}");
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn encrypted_second_try_budget_exhaustion_fails_immediately_with_no_room_to_begin() {
        for (free, want_attempts, want_label) in [
            (ENCRYPTION_TAKES - 1, 1, "no_room_to_begin"),
            (ENCRYPTION_TAKES, 2, "encryption_closed"),
        ] {
            let budget = Budget::new(HELD_LIMIT);
            let others = fill_budget_leaving(&budget, free);
            let requester = requester_with_second_try(budget.clone(), Duration::from_secs(5));
            let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let attempts_cb = Arc::clone(&attempts);

            let err = requester
                .request_ipv4_with_connector_factory(id(0), test_peer(), move || {
                    attempts_cb.fetch_add(1, Ordering::SeqCst);
                    async { Ok(half_closed_peer(Vec::new())) }
                })
                .await
                .expect_err("must fail");

            // Attempt 1's error is always returned (never NoRoomToBegin).
            assert!(matches!(
                err,
                DhtPeerWireMetaInfoRequesterError::Io {
                    stage: DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeRead,
                    ..
                }
            ));
            assert_eq!(attempts.load(Ordering::SeqCst), want_attempts);
            assert_eq!(
                requester.second_tries.as_ref().unwrap().counts(),
                std::collections::BTreeMap::from([(want_label, 1)])
            );
            assert_eq!(budget.stats().held, HELD_LIMIT - free);
            assert_eq!(budget.stats().waits, 0);

            drop(others);
            assert_eq!(budget.stats().held, 0);
        }
    }

    #[tokio::test]
    async fn encrypted_second_try_charges_32kib_during_mse_and_pieces() {
        const PIECE: usize = DHT_PEER_WIRE_METADATA_PIECE_SIZE;
        let info_hash = id(0);
        let budget = Budget::new(HELD_LIMIT);
        let requester = requester_with_second_try(budget.clone(), Duration::from_secs(10));
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();

        let (mse_tx, mse_rx) = tokio::sync::oneshot::channel();
        let (piece_tx, piece_rx) = tokio::sync::oneshot::channel();
        let budget_server = budget.clone();

        let server = tokio::spawn(async move {
            let (stream1, _) = listener.accept().await.unwrap();
            drop(stream1);

            let (stream2, _) = listener.accept().await.unwrap();
            // While attempt 2 is open in MSE, 32 KiB is charged.
            let _ = mse_tx.send(budget_server.stats().held);

            let (mut mse_stream, _) =
                mse::test_support::accept(stream2, *info_hash.as_bytes(), mse::CRYPTO_RC4, 23, 41)
                    .await
                    .expect("MSE accept");
            mse_stream
                .write_all(&handshake_request(info_hash, peer_id(0x40)))
                .await
                .unwrap();
            let mut ext_req = vec![0_u8; EXTENSION_HANDSHAKE_REQUEST.len()];
            mse_stream.read_exact(&mut ext_req).await.unwrap();

            let ext_body = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{}ee", 2 * PIECE);
            let mut ext_msg = vec![EXTENDED_MESSAGE_ID, EXTENSION_HANDSHAKE_ID];
            ext_msg.extend_from_slice(ext_body.as_bytes());
            mse_stream.write_all(&frame(&ext_msg)).await.unwrap();
            mse_stream
                .write_all(&metadata_frame(
                    DHT_PEER_WIRE_LOCAL_UT_METADATA_ID,
                    0,
                    &[b'a'; PIECE],
                ))
                .await
                .unwrap();
            mse_stream.flush().await.unwrap();

            // Wait until requester charges ENCRYPTION_TAKES + 2 * PIECE for piece 0.
            while budget_server.stats().held == ENCRYPTION_TAKES {
                tokio::task::yield_now().await;
            }
            let _ = piece_tx.send(budget_server.stats().held);
            // Drop stream before piece 1 so requester aborts and releases everything.
        });

        let err = requester
            .request_anybody(info_hash, addr)
            .await
            .expect_err("incomplete pieces fails");
        assert!(err
            .cause::<DhtPeerWireMetaInfoRequesterError>()
            .is_some_and(|e| matches!(
                e,
                DhtPeerWireMetaInfoRequesterError::Io {
                    stage: DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeRead
                        | DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeWrite,
                    ..
                }
            )));
        assert_eq!(mse_rx.await.unwrap(), ENCRYPTION_TAKES);
        assert_eq!(piece_rx.await.unwrap(), ENCRYPTION_TAKES + 2 * PIECE);
        assert_eq!(
            requester.second_tries.as_ref().unwrap().counts(),
            std::collections::BTreeMap::from([("pieces_closed", 1)])
        );
        assert_eq!(budget.stats().held, 0);
        server.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn encrypted_second_try_shares_timeout_and_records_stopped_on_cancel() {
        // Part 1: shared timeout across attempt 1 and attempt 2.
        let budget = Budget::new(HELD_LIMIT);
        let limit = Duration::from_secs(4);
        let requester = requester_with_second_try(budget.clone(), limit);
        let attempt = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempt_cb = Arc::clone(&attempt);

        let began = Instant::now();
        let err = requester
            .request_ipv4_with_connector_factory(id(0), test_peer(), move || {
                let n = attempt_cb.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 {
                        // Consume 3/4 of the shared timeout, then close unanswered.
                        tokio::time::sleep(Duration::from_secs(3)).await;
                        Ok(half_closed_peer(Vec::new()))
                    } else {
                        // Accept and hang in MSE handshake.
                        let (client, server) = tokio::io::duplex(2048);
                        tokio::spawn(async move {
                            let _hold = server;
                            pending::<()>().await;
                        });
                        Ok(client)
                    }
                }
            })
            .await
            .expect_err("shared timeout ends second try");

        assert_eq!(began.elapsed(), limit);
        assert_eq!(attempt.load(Ordering::SeqCst), 2);
        // Attempt 1's unanswered error is returned.
        assert!(matches!(
            err,
            DhtPeerWireMetaInfoRequesterError::Io {
                stage: DhtPeerWireMetaInfoRequesterStage::BitTorrentHandshakeRead,
                ..
            }
        ));
        assert_eq!(
            requester.second_tries.as_ref().unwrap().counts(),
            std::collections::BTreeMap::from([("encryption_timeout", 1)])
        );
        assert_eq!(budget.stats().held, 0);

        // Part 2: cancelling (dropping) future during attempt 2 releases budget and records "stopped".
        let budget2 = Budget::new(HELD_LIMIT);
        let requester2 = requester_with_second_try(budget2.clone(), Duration::from_secs(10));
        let second_started = Arc::new(tokio::sync::Notify::new());
        let second_started_cb = Arc::clone(&second_started);
        let attempt2 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempt2_cb = Arc::clone(&attempt2);

        let requester2_for_task = requester2.clone();
        let task = tokio::spawn(async move {
            requester2_for_task
                .request_ipv4_with_connector_factory(id(0), test_peer(), move || {
                    let n = attempt2_cb.fetch_add(1, Ordering::SeqCst);
                    let notify = Arc::clone(&second_started_cb);
                    async move {
                        if n == 0 {
                            Ok(half_closed_peer(Vec::new()))
                        } else {
                            let (client, server) = tokio::io::duplex(2048);
                            notify.notify_one();
                            tokio::spawn(async move {
                                let _hold = server;
                                pending::<()>().await;
                            });
                            Ok(client)
                        }
                    }
                })
                .await
        });

        second_started.notified().await;
        tokio::task::yield_now().await;
        assert_eq!(budget2.stats().held, ENCRYPTION_TAKES);

        task.abort();
        assert!(task.await.expect_err("aborted").is_cancelled());
        assert_eq!(budget2.stats().held, 0);
        assert_eq!(
            requester2.second_tries.as_ref().unwrap().counts(),
            std::collections::BTreeMap::from([("stopped", 1)])
        );
    }
}
