//! Owned execution of the crawler's peer metainfo-request stage.

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_dht::queue;
use bitmagnet_dht::{DhtLookupEnd, InfoHash};
use bitmagnet_metadata_rules::{begin, then, Next, Reason, Then};
use prometheus::{HistogramOpts, HistogramVec};
use tokio::time::{timeout_at, Instant};

use crate::budget::DhtHeldInfo;
use crate::lookup_end::{EndsLookup, LookupStage, Lookups, Reported};
use crate::refusals::MetadataCounts;
use crate::search::Search;
use crate::stage::{
    self, as_usize, reasons, Books, Counter, DhtCrawlerStagePlaces, Ended, Handed, Handoff, Held,
    NextQueue, Rest, Singles, StageStop,
};
use crate::{
    DhtMetaInfoRefusals, DhtMetaInfoRequest, DhtPersistTorrentInput, DhtPersistTorrentRequest,
    DhtRequestMetaInfoReceiver,
};

#[cfg(test)]
mod drive;
#[cfg(test)]
mod histories;
#[cfg(test)]
mod torrents;

const DEFAULT_MAX_INFLIGHT: NonZeroUsize = NonZeroUsize::new(400).unwrap();

/// How long we ask peers for one torrent, with all the waits for our turn. A request takes a few
/// seconds, so that is enough for about a hundred of them.
pub(crate) const TIME_FOR_ONE_HASH: Duration = Duration::from_secs(5 * 60);

/// Error returned by an injected metainfo-request collaborator.
pub(crate) type RequestMetaInfoCollaboratorError = Box<dyn Error + Send + Sync + 'static>;

/// Why a request gave no torrent that may be saved. The reason decides what becomes of the hash.
#[derive(Debug)]
pub(crate) struct DhtMetaInfoFailure {
    reason: Reason,
    error: RequestMetaInfoCollaboratorError,
    asked: bool,
}

impl DhtMetaInfoFailure {
    pub(crate) fn new(reason: Reason, error: impl Into<RequestMetaInfoCollaboratorError>) -> Self {
        let error = error.into();
        Self {
            reason,
            error,
            asked: true,
        }
    }

    /// The requester declined this attempt before asking the peer.
    pub(crate) fn before_request(
        reason: Reason,
        error: impl Into<RequestMetaInfoCollaboratorError>,
    ) -> Self {
        Self {
            asked: false,
            ..Self::new(reason, error)
        }
    }

    /// It was about this peer or the way to it. Another one may have the torrent.
    pub(crate) fn of_peer(error: impl Into<RequestMetaInfoCollaboratorError>) -> Self {
        Self::new(Reason::Peer, error)
    }

    pub(crate) const fn reason(&self) -> Reason {
        self.reason
    }

    #[cfg(test)]
    pub(crate) fn cause<E: Error + 'static>(&self) -> Option<&E> {
        self.error.downcast_ref()
    }
}

impl fmt::Display for DhtMetaInfoFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, formatter)
    }
}

impl Error for DhtMetaInfoFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.error)
    }
}

/// What a peer answers, once it may be asked.
pub(crate) type DhtMetaInfoAnswer<'a> =
    Pin<Box<dyn Future<Output = Result<DhtHeldInfo, DhtMetaInfoFailure>> + Send + 'a>>;

/// Peer-wire metainfo requester used by the owned worker.
#[async_trait]
pub(crate) trait DhtMetaInfoRequester: Send + Sync {
    /// Waits until this peer may be asked, and gives the request that goes out then. Whoever
    /// has a limit waits for it here, so that the worker can tell this from the answer. If it
    /// would not be this peer's turn before `until`, the request fails at once.
    async fn its_turn<'a>(
        &'a self,
        info_hash: InfoHash,
        peer: SocketAddr,
        _until: Instant,
    ) -> DhtMetaInfoAnswer<'a> {
        self.request(info_hash, peer)
    }

    /// Request and verify the info dictionary supplied by one peer.
    async fn request(
        &self,
        info_hash: InfoHash,
        peer: SocketAddr,
    ) -> Result<DhtHeldInfo, DhtMetaInfoFailure>;

    #[cfg(test)]
    fn peer_wire_config_for_test(&self) -> Option<crate::DhtPeerWireMetaInfoRequesterConfig> {
        None
    }

    #[cfg(test)]
    fn is_rate_limited_for_test(&self) -> bool {
        false
    }
}

/// Blocks a hash whose torrent we have seen and don't want.
#[async_trait]
pub(crate) trait DhtInfoHashBlocker: Send + Sync {
    /// The hash is blocked for good when this succeeds.
    async fn block(&self, info_hash: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError>;
}

/// Concurrency bound for accepted metainfo-request work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DhtRequestMetaInfoWorkerConfig {
    pub max_inflight: NonZeroUsize,
}

impl Default for DhtRequestMetaInfoWorkerConfig {
    fn default() -> Self {
        Self {
            max_inflight: DEFAULT_MAX_INFLIGHT,
        }
    }
}

/// Terminal state of the owned metainfo-request worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DhtRequestMetaInfoWorkerExit {
    /// Every input producer is gone and every accepted task completed.
    InputClosed,
    /// Caller shutdown won before another completion or route receive.
    Shutdown {
        queued_dropped: usize,
        tasks_cancelled: usize,
        peer_occurrences_dropped: usize,
        request_attempts_cancelled: usize,
        block_calls_cancelled: usize,
        persist_requests_dropped: usize,
    },
}

reasons! {
    /// Why a hash leaves the crawler without its torrent.
    enum Why {
        /// The request named none.
        NoPeers,
        /// A peer had the metadata, and we can't read it.
        Unreadable,
        /// We can read it, and what it says can't be saved.
        Refused,
        /// There was no memory for what a peer would have sent.
        NoRoom,
        /// The time for the hash was up.
        OutOfTime,
        /// An address had been asked too often lately for one more question.
        Busy,
        /// Each peer failed, and none for one of the reasons above.
        AllFailed,
        /// We don't want the torrent.
        Banned,
    }
}

/// One distribution per worker. Only completed lookups make observations.
struct PeersAsked(HistogramVec);

impl Default for PeersAsked {
    fn default() -> Self {
        let options = HistogramOpts::new(
            "bitmagnet_dht_crawler_peers_asked",
            "How many peers were asked for the metadata of a torrent, by result.",
        )
        .buckets(vec![1., 2., 5., 10., 20., 30., 60., 100., 200.]);
        Self(HistogramVec::new(options, &["result"]).expect("fixed names and buckets"))
    }
}

/// Go's doRequestMetaInfo measures the peers asked, before the check for a ban.
/// This can have a different answer from what to do with the hash. A timeout
/// after a memory refusal counts as time, and the hash still gets another turn.
#[derive(Default)]
struct Questions {
    asked: usize,
    late: bool,
    no_room: bool,
    busy: bool,
}

impl Questions {
    fn record(&self, into: &PeersAsked, found: bool) {
        let result = if found {
            "found"
        } else if self.late {
            "time"
        } else if self.no_room {
            "no_room"
        } else if self.busy {
            "busy"
        } else {
            "none"
        };
        into.0
            .with_label_values(&[result])
            .observe(self.asked as f64);
    }
}

/// What became of the peers, and of the torrents that they gave.
#[derive(Default)]
struct PeerCounts {
    asked: PeersAsked,
    peers: Counter,
    attempts: Counter,
    failed: Counter,
    /// Those of them that failed because we had no memory for the answer.
    no_memory: Counter,
    /// The attempts that gave the metadata, also if we didn't take it.
    succeeded: Counter,
    metadata: MetadataCounts,
    /// The attempts that asked nobody, because too many waited for the address, and the peers that
    /// were not asked for that reason.
    busy_attempts: Counter,
    busy: Counter,
    /// The peers after the first that gave the metadata.
    skipped: Counter,
    /// The peers that were left when the time for their hash was up.
    too_late: Counter,
    /// The peers of what was given up, and the attempts that ran then.
    stopped: Counter,
    stopped_attempts: Counter,
    dropped: Counter,
    dropped_attempts: Counter,
    blocks: Counter,
    blocked: Counter,
    not_blocked: Counter,
}

/// Cloneable, sender-free view of metainfo-request worker counters.
#[derive(Clone, Default)]
pub struct DhtRequestMetaInfoWorkerStatsHandle {
    items: Books<Why>,
    peers: Arc<PeerCounts>,
}

/// One snapshot of the metainfo-request counters.
///
/// After normal EOF:
/// `dequeued = tasks_completed`,
/// `peer_occurrences = request_attempts_failed + request_attempts_succeeded +
/// peer_occurrences_skipped + peer_occurrences_busy + peer_occurrences_too_late`,
/// `request_attempts_started = request_attempts_failed + request_attempts_succeeded +
/// request_attempts_busy`,
/// `request_attempts_succeeded = allowed + refused + banned`,
/// `tasks_completed = empty_peers_dropped + all_peers_failed + out_of_time + allowed + refused + banned`,
/// `banned = block_calls_started = block_succeeded + block_failed_ignored`, and
/// `allowed = persist_queued + persist_closed_dropped`.
///
/// Once the crawler has stopped, `stopped` adds to `tasks_completed` in the
/// first equation, `stopped_peer_occurrences` to `peer_occurrences`, and
/// `stopped_request_attempts` to `request_attempts_started`.
///
/// After shutdown, `dequeued = tasks_completed + shutdown_tasks_cancelled`,
/// `tasks_completed` retains its normal classification equation,
/// `peer_occurrences = request_attempts_failed +
/// request_attempts_succeeded + peer_occurrences_skipped + peer_occurrences_busy +
/// peer_occurrences_too_late + shutdown_peer_occurrences_dropped`, and `request_attempts_started =
/// request_attempts_failed + request_attempts_succeeded + request_attempts_busy +
/// shutdown_request_attempts_cancelled`.
/// A successful request is conserved by `allowed + refused + banned +
/// shutdown_block_calls_cancelled + shutdown_persist_requests_dropped`;
/// `block_calls_started = banned + shutdown_block_calls_cancelled`, and
/// completed blocks and persistence retain their normal equations. Queued
/// drops were never dequeued and remain separate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtRequestMetaInfoWorkerStats {
    pub dequeued: u64,
    pub tasks_completed: u64,
    /// Ordered input peer occurrences, including duplicates. They count from when the
    /// work on their request begins. If a stop drops a request between that and
    /// `dequeued`, it is in `shutdown_tasks_cancelled`, and its peers are in no counter.
    pub peer_occurrences: u64,
    pub request_attempts_started: u64,
    pub request_attempts_failed: u64,
    /// Those of them for whose answer there was no memory at that time.
    pub request_attempts_no_memory: u64,
    /// The attempts that gave the metadata, also if it was refused or not wanted.
    pub request_attempts_succeeded: u64,
    /// Why it was refused or not wanted.
    pub refusals: DhtMetaInfoRefusals,
    /// Attempts that asked nobody, because too many waited for the address.
    pub request_attempts_busy: u64,
    /// Peers that were busy in both turns.
    pub peer_occurrences_busy: u64,
    /// Ordered suffix occurrences skipped after the first success.
    pub peer_occurrences_skipped: u64,
    /// The peers that were not asked, because the time for their hash was up.
    pub peer_occurrences_too_late: u64,
    pub empty_peers_dropped: u64,
    /// Whatever the reason was, except the time.
    pub all_peers_failed: u64,
    /// Requests whose time was up before a peer gave the torrent. If there was no memory for the
    /// metadata of one before, it is in `all_peers_failed`.
    pub out_of_time: u64,
    /// Requests that were given up because the crawler stopped.
    pub stopped: u64,
    /// The peers of those that had not failed yet.
    pub stopped_peer_occurrences: u64,
    /// The attempts that were running then.
    pub stopped_request_attempts: u64,
    pub allowed: u64,
    /// Requests for which a peer had metadata that we can't read or can't save.
    pub refused: u64,
    pub banned: u64,
    pub block_calls_started: u64,
    pub block_succeeded: u64,
    pub block_failed_ignored: u64,
    pub persist_queued: u64,
    pub persist_closed_dropped: u64,
    pub shutdown_queued_dropped: u64,
    pub shutdown_tasks_cancelled: u64,
    /// Current and not-started peer occurrences abandoned by accepted tasks.
    pub shutdown_peer_occurrences_dropped: u64,
    pub shutdown_request_attempts_cancelled: u64,
    pub shutdown_block_calls_cancelled: u64,
    pub shutdown_persist_requests_dropped: u64,
}

impl DhtRequestMetaInfoWorkerStatsHandle {
    pub(crate) fn metadata_policy(&self) -> [prometheus::IntCounter; 2] {
        self.peers.metadata.policy()
    }

    pub(crate) fn peers_asked(&self) -> impl prometheus::core::Collector + 'static {
        self.peers.asked.0.clone()
    }

    #[must_use]
    pub(crate) fn places(&self) -> DhtCrawlerStagePlaces {
        self.items.places()
    }

    /// The counts of requests and results are of one moment, so their sums are right
    /// then. The others are read one by one, and theirs are right once the worker has
    /// ended.
    #[must_use]
    pub fn snapshot(&self) -> DhtRequestMetaInfoWorkerStats {
        let Self { items, peers } = self;
        let items = items.counts();
        DhtRequestMetaInfoWorkerStats {
            dequeued: items.taken,
            tasks_completed: items.worked,
            peer_occurrences: peers.peers.get(),
            request_attempts_started: peers.attempts.get(),
            request_attempts_failed: peers.failed.get(),
            request_attempts_no_memory: peers.no_memory.get(),
            request_attempts_succeeded: peers.succeeded.get(),
            refusals: peers.metadata.get(),
            request_attempts_busy: peers.busy_attempts.get(),
            peer_occurrences_busy: peers.busy.get(),
            peer_occurrences_skipped: peers.skipped.get(),
            peer_occurrences_too_late: peers.too_late.get(),
            empty_peers_dropped: items.left(Why::NoPeers),
            all_peers_failed: [Why::NoRoom, Why::Busy, Why::AllFailed]
                .map(|why| items.left(why))
                .iter()
                .sum(),
            out_of_time: items.left(Why::OutOfTime),
            stopped: items.gave_up,
            stopped_peer_occurrences: peers.stopped.get(),
            stopped_request_attempts: peers.stopped_attempts.get(),
            allowed: items.handed_on + items.refused,
            refused: items.left(Why::Unreadable) + items.left(Why::Refused),
            banned: items.left(Why::Banned),
            block_calls_started: peers.blocks.get(),
            block_succeeded: peers.blocked.get(),
            block_failed_ignored: peers.not_blocked.get(),
            persist_queued: items.handed_on,
            persist_closed_dropped: items.refused,
            shutdown_queued_dropped: items.queue_dropped,
            shutdown_tasks_cancelled: items.dropped + items.unsure,
            shutdown_peer_occurrences_dropped: peers.dropped.get(),
            shutdown_request_attempts_cancelled: peers.dropped_attempts.get(),
            shutdown_block_calls_cancelled: items.acts_dropped,
            shutdown_persist_requests_dropped: items.results_dropped,
        }
    }
}

/// Owned, bounded consumer for peer metainfo requests.
///
/// Peer occurrences are tried sequentially in their original order, including
/// duplicates. `bitmagnet-metadata-rules` says after each failure whether another one
/// is asked: only if this one had no metadata with the right hash, and never once the time
/// for one hash is up. Empty inputs and all-failed tasks are dropped locally. If we don't
/// want the torrent, the requested hash is blocked; that side effect's error is counted and
/// ignored. Metainfo that may be saved is handed off with the original request identity.
/// Output closure affects only that task.
#[must_use = "the worker must be run to consume metainfo-request work"]
pub(crate) struct DhtRequestMetaInfoWorker {
    input: DhtRequestMetaInfoReceiver,
    persist_torrent: DhtPersistTorrentInput,
    requester: Arc<dyn DhtMetaInfoRequester>,
    blocker: Arc<dyn DhtInfoHashBlocker>,
    search: Search,
    stats: DhtRequestMetaInfoWorkerStatsHandle,
}

impl DhtRequestMetaInfoWorker {
    #[cfg(test)]
    pub(crate) fn config_for_test(&self) -> DhtRequestMetaInfoWorkerConfig {
        DhtRequestMetaInfoWorkerConfig {
            max_inflight: self.stats.items.at_once(),
        }
    }

    #[cfg(test)]
    pub(crate) fn peer_wire_config_for_test(
        &self,
    ) -> Option<crate::DhtPeerWireMetaInfoRequesterConfig> {
        self.requester.peer_wire_config_for_test()
    }

    #[cfg(test)]
    pub(crate) fn is_rate_limited_for_test(&self) -> bool {
        self.requester.is_rate_limited_for_test()
    }

    #[cfg(test)]
    pub(crate) fn new(
        input: DhtRequestMetaInfoReceiver,
        persist_torrent: DhtPersistTorrentInput,
        requester: Arc<dyn DhtMetaInfoRequester>,
        blocker: Arc<dyn DhtInfoHashBlocker>,
    ) -> (Self, DhtRequestMetaInfoWorkerStatsHandle) {
        Self::with_config(
            input,
            persist_torrent,
            requester,
            blocker,
            DhtRequestMetaInfoWorkerConfig::default(),
        )
    }

    pub(crate) fn with_config(
        input: DhtRequestMetaInfoReceiver,
        persist_torrent: DhtPersistTorrentInput,
        requester: Arc<dyn DhtMetaInfoRequester>,
        blocker: Arc<dyn DhtInfoHashBlocker>,
        config: DhtRequestMetaInfoWorkerConfig,
    ) -> (Self, DhtRequestMetaInfoWorkerStatsHandle) {
        let stats = DhtRequestMetaInfoWorkerStatsHandle::default();
        stats.items.begin(config.max_inflight, NonZeroUsize::MIN);
        (
            Self {
                input,
                persist_torrent,
                requester,
                blocker,
                search: Search::without_end(),
                stats: stats.clone(),
            },
            stats,
        )
    }

    /// Asks peers only as long as `search` lasts.
    pub(crate) fn searching(mut self, search: Search) -> Self {
        self.search = search;
        self
    }

    /// `lookups` hears how each lookup ends that ends here.
    ///
    /// In production a `DhtRequestMetaInfoWorker` must be paired with [`Lookups`] before it can run.
    pub(crate) fn telling(self, lookups: Lookups) -> DhtRequestMetaInfoWorkerWithLookups {
        DhtRequestMetaInfoWorkerWithLookups {
            worker: self,
            lookups,
        }
    }

    /// Run until route EOF or caller shutdown (unit tests without a shared [`Lookups`] table).
    #[cfg(test)]
    pub(crate) async fn run(self, shutdown: StageStop) -> DhtRequestMetaInfoWorkerExit {
        self.telling(Lookups::ignored()).run(shutdown).await
    }
}

/// A [`DhtRequestMetaInfoWorker`] bound to the crawler's shared [`Lookups`] table.
#[must_use = "the worker must be run to consume metainfo-request work"]
pub(crate) struct DhtRequestMetaInfoWorkerWithLookups {
    worker: DhtRequestMetaInfoWorker,
    lookups: Lookups,
}

impl DhtRequestMetaInfoWorkerWithLookups {
    /// Asks peers only as long as `search` lasts.
    #[cfg(test)]
    pub(crate) fn searching(mut self, search: Search) -> Self {
        self.worker = self.worker.searching(search);
        self
    }

    /// Run until route EOF or caller shutdown.
    ///
    /// The input is not polled at capacity. EOF joins all accepted tasks.
    /// Shutdown closes and drains input, aborts and joins every task, then
    /// resumes the first child panic if one was observed.
    pub(crate) async fn run(mut self, shutdown: StageStop) -> DhtRequestMetaInfoWorkerExit {
        let stage = Reported::new(
            MetaInfoStage {
                persist_torrent: NextQueue::new(self.worker.persist_torrent.clone()),
                requester: Arc::clone(&self.worker.requester),
                blocker: Arc::clone(&self.worker.blocker),
                search: self.worker.search.clone(),
                peers: Arc::clone(&self.worker.stats.peers),
            },
            self.lookups,
        );
        let books = &self.worker.stats.items;
        let ended = stage::run(stage, &mut self.worker.input, Singles, books, shutdown).await;
        let (items, peers) = (books.counts(), &self.worker.stats.peers);
        match ended {
            Ended::Done => DhtRequestMetaInfoWorkerExit::InputClosed,
            Ended::TimeIsUp => DhtRequestMetaInfoWorkerExit::Shutdown {
                queued_dropped: as_usize(items.queue_dropped),
                tasks_cancelled: as_usize(items.dropped + items.unsure),
                peer_occurrences_dropped: peers.dropped.as_usize(),
                request_attempts_cancelled: peers.dropped_attempts.as_usize(),
                block_calls_cancelled: as_usize(items.acts_dropped),
                persist_requests_dropped: as_usize(items.results_dropped),
            },
        }
    }
}

struct MetaInfoStage {
    persist_torrent:
        NextQueue<queue::PersistTorrent, DhtPersistTorrentRequest, queue::RequestMetaInfo>,
    requester: Arc<dyn DhtMetaInfoRequester>,
    blocker: Arc<dyn DhtInfoHashBlocker>,
    search: Search,
    peers: Arc<PeerCounts>,
}

impl EndsLookup for Why {
    const GOES_ON: Option<DhtLookupEnd> = Some(DhtLookupEnd::Found);

    fn lookup_end(self) -> Option<DhtLookupEnd> {
        Some(match self {
            Self::NoPeers | Self::AllFailed | Self::OutOfTime => DhtLookupEnd::Failed,
            Self::Unreadable | Self::Refused => DhtLookupEnd::Unreadable,
            Self::NoRoom => DhtLookupEnd::NoRoom,
            Self::Busy => DhtLookupEnd::Busy,
            // A peer had the torrent.
            Self::Banned => DhtLookupEnd::Found,
        })
    }
}

impl MetaInfoStage {
    async fn look_up_hash(
        &self,
        request: DhtMetaInfoRequest,
        held: &mut Held<Reported<Self>>,
    ) -> Rest<Why> {
        self.peers.peers.add(request.peers.len());
        if request.peers.is_empty() {
            Questions::default().record(&self.peers.asked, false);
            return Rest::Leave(Why::NoPeers);
        }
        let answer = {
            let mut attempts = Attempts {
                left: request.peers.len(),
                questions: Questions::default(),
                is_running: false,
                counts: &self.peers,
                held,
            };
            let question = request_first_meta_info(
                self.requester.as_ref(),
                request.info_hash,
                &request.peers,
                &mut attempts,
            );
            let Some(answer) = self.search.ask(question).await else {
                attempts.stopped();
                return Rest::GivenUp;
            };
            attempts.questions.record(
                &self.peers.asked,
                matches!(answer, Ok(_) | Err(Why::Banned)),
            );
            answer
        };
        match answer {
            Ok(meta_info) => Rest::GoOn(held.found(DhtPersistTorrentRequest {
                info_hash: request.info_hash,
                source_node_addr: request.source_node_addr,
                meta_info: Arc::new(meta_info),
            })),
            Err(why) => {
                if why == Why::Banned {
                    self.peers.blocks.one();
                    let blocked = held.act(self.blocker.block(request.info_hash)).await;
                    match blocked {
                        Ok(()) => self.peers.blocked.one(),
                        Err(_) => self.peers.not_blocked.one(),
                    }
                }
                Rest::Leave(why)
            }
        }
    }
}

impl LookupStage for MetaInfoStage {
    type At = queue::RequestMetaInfo;
    type Input = DhtMetaInfoRequest;
    type Found = DhtPersistTorrentRequest;
    type Reason = Why;

    fn hash_and_sender(request: &Self::Input) -> (InfoHash, IpAddr) {
        (request.info_hash, request.source_node_addr.ip())
    }

    async fn look_up(&self, request: Self::Input, held: &mut Held<Reported<Self>>) -> Rest<Why> {
        self.look_up_hash(request, held).await
    }

    async fn hand_on(&self, torrent: Self::Found, send: Handoff<'_, Self::At>) -> Handed<Self::At> {
        send.to(&self.persist_torrent, torrent).await
    }
}

/// The wait until a peer may be asked. It gives the request.
pub(super) type Turn<'a, 'r> = Pin<Box<dyn Future<Output = DhtMetaInfoAnswer<'r>> + Send + 'a>>;

pub(super) trait RequestMetaInfoAttemptObserver: Send {
    fn request_started(&mut self);

    fn waits_its_turn<'a, 'r: 'a>(&'a mut self, turn: Turn<'r, 'r>) -> Turn<'a, 'r> {
        turn
    }

    /// The peer had no metadata with the right hash. Whoever keeps the failure keeps it until all peers have been
    /// asked.
    fn request_failed(&mut self, failure: DhtMetaInfoFailure);

    /// The address of the peer was too busy. `is_over` if it doesn't get another turn.
    fn request_busy(&mut self, is_over: bool);

    /// The peer had the metadata, and no other peer is asked. If we don't take it, `refused` says why.
    fn metadata_came(&mut self, refused: Option<DhtMetaInfoFailure>);

    /// Nobody has the torrent so far, and no other peer is asked.
    fn time_is_up(&mut self) {}
}

/// The peers of a request that have not been asked yet, or not answered. They are
/// counted when this is dropped.
struct Attempts<'a> {
    left: usize,
    questions: Questions,
    is_running: bool,
    counts: &'a PeerCounts,
    held: &'a mut Held<Reported<MetaInfoStage>>,
}

impl RequestMetaInfoAttemptObserver for Attempts<'_> {
    fn request_started(&mut self) {
        self.is_running = true;
        self.counts.attempts.one();
    }

    fn waits_its_turn<'a, 'r: 'a>(&'a mut self, turn: Turn<'r, 'r>) -> Turn<'a, 'r> {
        Box::pin(self.held.wait_its_turn(turn))
    }

    fn request_failed(&mut self, failure: DhtMetaInfoFailure) {
        self.is_running = false;
        self.left -= 1;
        self.counts.failed.one();
        self.questions.asked += usize::from(failure.asked);
        if failure.reason() == Reason::NoRoom {
            self.questions.no_room = true;
            self.counts.no_memory.one();
        }
    }

    fn request_busy(&mut self, is_over: bool) {
        self.is_running = false;
        self.counts.busy_attempts.one();
        if is_over {
            self.questions.busy = true;
            self.left -= 1;
            self.counts.busy.one();
        }
    }

    fn metadata_came(&mut self, refused: Option<DhtMetaInfoFailure>) {
        self.is_running = false;
        self.counts.succeeded.one();
        self.questions.asked += 1;
        self.counts.skipped.add(self.left - 1);
        self.left = 0;
        if let Some(refused) = refused {
            self.counts.metadata.refuse(refused.reason());
        } else {
            self.counts.metadata.record_accepted();
        }
    }

    fn time_is_up(&mut self) {
        self.questions.late = true;
        self.counts.too_late.add(std::mem::take(&mut self.left));
    }
}

impl Attempts<'_> {
    fn stopped(mut self) {
        let running = std::mem::take(&mut self.is_running);
        self.counts.stopped_attempts.add(usize::from(running));
        self.counts.stopped.add(std::mem::take(&mut self.left));
    }
}

impl Drop for Attempts<'_> {
    fn drop(&mut self) {
        self.counts.dropped.add(self.left);
        self.counts
            .dropped_attempts
            .add(usize::from(self.is_running));
    }
}

/// Asks the peers whom the rules name, one after the other, until one had the metadata or the time for one hash is up.
/// The time begins here, so nobody can ask without that limit.
///
/// Without a torrent to save, the rules say why. A hash is blocked for [`Why::Banned`] and for nothing else.
pub(super) async fn request_first_meta_info(
    requester: &dyn DhtMetaInfoRequester,
    info_hash: InfoHash,
    peers: &[SocketAddr],
    observer: &mut dyn RequestMetaInfoAttemptObserver,
) -> Result<DhtHeldInfo, Why> {
    let until = Instant::now() + TIME_FOR_ONE_HASH;
    let is_too_late = || Instant::now() >= until;
    let mut next = begin(peers.len());
    let reason = loop {
        let asked = match next {
            Next::Ask(asked) => asked,
            Next::Over(reason) => break reason,
            Next::Block(_) => return Err(Why::Banned),
        };
        if is_too_late() {
            break asked.too_late();
        }
        observer.request_started();
        let its_turn = requester.its_turn(info_hash, peers[asked.peer()], until);
        let answer = async { observer.waits_its_turn(its_turn).await.await };
        let failure = match timeout_at(until, answer).await {
            Ok(Ok(meta_info)) => {
                observer.metadata_came(None);
                return Ok(meta_info);
            }
            Ok(Err(failure)) => failure,
            Err(elapsed) => DhtMetaInfoFailure::of_peer(elapsed),
        };
        let reason = failure.reason();
        match then(reason) {
            Then::AskAnother if reason == Reason::Busy => {
                observer.request_busy(asked.is_second_turn());
            }
            Then::AskAnother => observer.request_failed(failure),
            Then::Rest | Then::Block => observer.metadata_came(Some(failure)),
        }
        next = asked.failed(reason);
    };
    let is_late = is_too_late();
    if is_late {
        observer.time_is_up();
    }
    Err(match reason {
        Reason::NoRoom => Why::NoRoom,
        Reason::Busy | Reason::Peer if is_late => Why::OutOfTime,
        Reason::Busy => Why::Busy,
        Reason::Peer => Why::AllFailed,
        Reason::Unreadable(_) => Why::Unreadable,
        // What we don't want has ended above.
        Reason::Odd(_) | Reason::Unwanted(_) => Why::Refused,
    })
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::future::{pending, ready};
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::atomic::{
        AtomicBool, AtomicUsize as TestAtomicUsize, Ordering, Ordering as TestOrdering,
    };
    use std::sync::Mutex;
    use std::time::Duration;

    use bitmagnet_dht::{
        ByteString, CompactAddr, CryptoTransactionIdIssuer, DatagramSender, DeliveryOutcome,
        DhtClient, DhtTriedInfoHashes, KrpcMessage, MessageReturn, TransactionRegistry,
    };
    use bitmagnet_metadata_rules::{Unreadable, Unwanted};
    use bitmagnet_metainfo::{Admitted, CheckedInfo, ParseInfoError};
    use tokio::sync::{oneshot, Semaphore};

    use super::*;
    use crate::budget::BudgetError;
    use crate::{
        dht_persist_torrent_channel, dht_request_meta_info_channel,
        DhtPeerWireMetaInfoRequesterError,
    };

    const VALID_HASH: [u8; 20] = [
        0x34, 0x5b, 0x04, 0xb6, 0x0b, 0x9a, 0xfe, 0xb8, 0xd1, 0xe1, 0x20, 0x9c, 0x19, 0xb0, 0xf6,
        0x25, 0xb3, 0xe7, 0xa8, 0xf8,
    ];
    const BANNED_HASH: [u8; 20] = [
        0xcc, 0x32, 0x11, 0x46, 0x04, 0x89, 0x26, 0xf7, 0xc0, 0x14, 0x01, 0x0c, 0x44, 0xdc, 0xab,
        0xce, 0x39, 0x10, 0x19, 0xcd,
    ];

    type RequestFuture =
        Pin<Box<dyn Future<Output = Result<Admitted, DhtMetaInfoFailure>> + Send + 'static>>;
    type BlockFuture = Pin<
        Box<dyn Future<Output = Result<(), RequestMetaInfoCollaboratorError>> + Send + 'static>,
    >;

    #[derive(Clone)]
    struct TestRequester {
        request: Arc<dyn Fn(InfoHash, SocketAddr) -> RequestFuture + Send + Sync>,
    }

    #[async_trait]
    impl DhtMetaInfoRequester for TestRequester {
        async fn request(
            &self,
            info_hash: InfoHash,
            peer: SocketAddr,
        ) -> Result<DhtHeldInfo, DhtMetaInfoFailure> {
            Ok((self.request)(info_hash, peer).await?.into())
        }
    }

    struct TestBlocker {
        block: Arc<dyn Fn(InfoHash) -> BlockFuture + Send + Sync>,
    }

    #[async_trait]
    impl DhtInfoHashBlocker for TestBlocker {
        async fn block(&self, info_hash: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError> {
            (self.block)(info_hash).await
        }
    }

    #[derive(Debug)]
    struct TestError(&'static str);

    impl fmt::Display for TestError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(self.0)
        }
    }

    impl Error for TestError {}

    fn peer_failed(message: &'static str) -> DhtMetaInfoFailure {
        DhtMetaInfoFailure::of_peer(TestError(message))
    }

    /// What the requester says about metadata that has the right hash and is not taken.
    fn busy() -> DhtMetaInfoFailure {
        DhtMetaInfoFailure::new(Reason::Busy, "too many wait for this address")
    }

    fn refused(error: ParseInfoError) -> DhtMetaInfoFailure {
        DhtPeerWireMetaInfoRequesterError::Parse(error).into()
    }

    fn admit(hash: [u8; 20], raw: &[u8]) -> Result<Admitted, ParseInfoError> {
        CheckedInfo::new(hash, raw)?.admit()
    }

    fn id(value: u16) -> InfoHash {
        let mut bytes = [0_u8; 20];
        bytes[18..].copy_from_slice(&value.to_be_bytes());
        InfoHash::from_slice(&bytes).unwrap()
    }

    fn addr(value: u16) -> SocketAddr {
        SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(192, 0, (value >> 8) as u8, value as u8)),
            10_000 + value,
        )
    }

    fn valid_info() -> Admitted {
        let mut raw =
            b"d6:lengthi4096e4:name20:synthetic-single.bin12:piece lengthi32768e6:pieces20:"
                .to_vec();
        raw.extend_from_slice(&[0; 20]);
        raw.push(b'e');
        admit(VALID_HASH, &raw).unwrap()
    }

    /// Its name and its file are too small.
    fn not_wanted() -> DhtMetaInfoFailure {
        let mut raw = b"d6:lengthi1e4:name1:x12:piece lengthi32768e6:pieces20:".to_vec();
        raw.extend_from_slice(&[0; 20]);
        raw.push(b'e');
        refused(admit(BANNED_HASH, &raw).unwrap_err())
    }

    fn request(value: u16, peers: Vec<SocketAddr>) -> DhtMetaInfoRequest {
        DhtMetaInfoRequest {
            info_hash: id(value),
            source_node_addr: addr(value),
            peers,
        }
    }

    fn requester<F>(request: F) -> Arc<dyn DhtMetaInfoRequester>
    where
        F: Fn(InfoHash, SocketAddr) -> RequestFuture + Send + Sync + 'static,
    {
        Arc::new(TestRequester {
            request: Arc::new(request),
        })
    }

    fn blocker<F>(block: F) -> Arc<dyn DhtInfoHashBlocker>
    where
        F: Fn(InfoHash) -> BlockFuture + Send + Sync + 'static,
    {
        Arc::new(TestBlocker {
            block: Arc::new(block),
        })
    }

    fn successful_blocker() -> Arc<dyn DhtInfoHashBlocker> {
        blocker(|_| Box::pin(ready(Ok(()))))
    }

    fn worker(
        max_inflight: usize,
        requester: Arc<dyn DhtMetaInfoRequester>,
        blocker: Arc<dyn DhtInfoHashBlocker>,
    ) -> (
        crate::DhtRequestMetaInfoInput,
        DhtRequestMetaInfoWorker,
        DhtRequestMetaInfoWorkerStatsHandle,
        crate::DhtPersistTorrentReceiver,
        DhtPersistTorrentInput,
    ) {
        let (input, receiver) = dht_request_meta_info_channel();
        let (persist, persist_receiver) = dht_persist_torrent_channel();
        let (worker, stats) = DhtRequestMetaInfoWorker::with_config(
            receiver,
            persist.clone(),
            requester,
            blocker,
            DhtRequestMetaInfoWorkerConfig {
                max_inflight: NonZeroUsize::new(max_inflight).unwrap(),
            },
        );
        (input, worker, stats, persist_receiver, persist)
    }

    async fn yield_until(mut condition: impl FnMut() -> bool) {
        for _ in 0..1_000 {
            if condition() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition did not become true");
    }

    fn assert_normal_conservation(stats: DhtRequestMetaInfoWorkerStats) {
        assert_eq!(stats.dequeued, stats.tasks_completed);
        assert_eq!(
            stats.peer_occurrences,
            stats.request_attempts_failed
                + stats.request_attempts_succeeded
                + stats.peer_occurrences_skipped
                + stats.peer_occurrences_busy
                + stats.peer_occurrences_too_late
        );
        assert_eq!(
            stats.request_attempts_started,
            stats.request_attempts_failed
                + stats.request_attempts_succeeded
                + stats.request_attempts_busy
        );
        assert_eq!(
            stats.request_attempts_succeeded,
            stats.allowed + stats.refused + stats.banned
        );
        assert_eq!(
            stats.tasks_completed,
            stats.empty_peers_dropped
                + stats.all_peers_failed
                + stats.out_of_time
                + stats.allowed
                + stats.refused
                + stats.banned
        );
        assert_eq!(stats.block_calls_started, stats.banned);
        assert_eq!(
            stats.banned,
            stats.block_succeeded + stats.block_failed_ignored
        );
        assert_eq!(
            stats.allowed,
            stats.persist_queued + stats.persist_closed_dropped
        );
    }

    fn assert_shutdown_conservation(stats: DhtRequestMetaInfoWorkerStats) {
        assert_eq!(
            stats.dequeued,
            stats.tasks_completed + stats.shutdown_tasks_cancelled
        );
        assert_eq!(
            stats.peer_occurrences,
            stats.request_attempts_failed
                + stats.request_attempts_succeeded
                + stats.peer_occurrences_skipped
                + stats.peer_occurrences_busy
                + stats.peer_occurrences_too_late
                + stats.shutdown_peer_occurrences_dropped
        );
        assert_eq!(
            stats.request_attempts_started,
            stats.request_attempts_failed
                + stats.request_attempts_succeeded
                + stats.shutdown_request_attempts_cancelled
        );
        assert_eq!(
            stats.tasks_completed,
            stats.empty_peers_dropped
                + stats.all_peers_failed
                + stats.out_of_time
                + stats.allowed
                + stats.refused
                + stats.banned
        );
        assert_eq!(
            stats.block_calls_started,
            stats.block_succeeded
                + stats.block_failed_ignored
                + stats.shutdown_block_calls_cancelled
        );
        assert_eq!(
            stats.request_attempts_succeeded,
            stats.allowed
                + stats.refused
                + stats.banned
                + stats.shutdown_block_calls_cancelled
                + stats.shutdown_persist_requests_dropped
        );
        assert_eq!(
            stats.banned,
            stats.block_succeeded + stats.block_failed_ignored
        );
        assert_eq!(
            stats.allowed,
            stats.persist_queued + stats.persist_closed_dropped
        );
    }

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn the_worker_asks_400_at_once_and_its_parts_go_from_thread_to_thread() {
        assert_eq!(
            DhtRequestMetaInfoWorkerConfig::default().max_inflight.get(),
            400
        );
        assert_send_sync::<DhtRequestMetaInfoWorkerStatsHandle>();
        assert_send_sync::<Arc<dyn DhtMetaInfoRequester>>();
        assert_send_sync::<Arc<dyn DhtInfoHashBlocker>>();
    }

    #[tokio::test]
    async fn ordered_request_helper_preserves_calls_display_and_error_identity() {
        #[derive(Default)]
        struct Observer {
            started: usize,
            failures: Vec<DhtMetaInfoFailure>,
            came: usize,
        }
        impl RequestMetaInfoAttemptObserver for Observer {
            fn request_started(&mut self) {
                self.started += 1;
            }

            fn request_failed(&mut self, failure: DhtMetaInfoFailure) {
                self.failures.push(failure);
            }

            fn request_busy(&mut self, _is_over: bool) {
                unreachable!("nobody is busy");
            }

            fn metadata_came(&mut self, _: Option<DhtMetaInfoFailure>) {
                self.came += 1;
            }
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&calls);
        let requester = requester(move |hash, peer| {
            observed.lock().unwrap().push((hash, peer));
            Box::pin(ready(Err(peer_failed(match peer {
                peer if peer == addr(1) => "first",
                peer if peer == addr(2) => "second",
                _ => "third",
            }))))
        });
        let peers = vec![addr(1), addr(2), addr(3)];
        let mut observer = Observer::default();
        let found = request_first_meta_info(requester.as_ref(), id(7), &peers, &mut observer).await;
        assert_eq!(found, Err(Why::AllFailed));

        assert_eq!(
            *calls.lock().unwrap(),
            peers
                .iter()
                .copied()
                .map(|peer| (id(7), peer))
                .collect::<Vec<_>>()
        );
        assert_eq!((observer.started, observer.came), (3, 0));
        let errors = observer.failures.iter();
        assert_eq!(
            errors
                .map(|failure| failure.cause::<TestError>().unwrap().0)
                .collect::<Vec<_>>(),
            ["first", "second", "third"]
        );
    }

    /// Peer 1 is always busy, peer 2 only the first time, and peer 3 has nothing. Only peer 2 may have
    /// the torrent.
    async fn ask_busy_peers(
        peers: &[u16],
        is_found: bool,
    ) -> (Vec<SocketAddr>, DhtRequestMetaInfoWorkerStats) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&calls);
        let requester = requester(move |_, peer| {
            let mut calls = observed.lock().unwrap();
            let is_first = !calls.contains(&peer);
            calls.push(peer);
            let answer = if peer == addr(1) || peer == addr(2) && is_first {
                Err(busy())
            } else if peer == addr(2) && is_found {
                Ok(valid_info())
            } else {
                Err(peer_failed("no answer"))
            };
            Box::pin(ready(answer))
        });
        let (input, worker, stats, _output, _) = worker(1, requester, successful_blocker());
        let peers = peers.iter().copied().map(addr).collect();
        input.send(request(1, peers)).await.unwrap();
        drop(input);
        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtRequestMetaInfoWorkerExit::InputClosed
        );
        let snapshot = stats.snapshot();
        assert_normal_conservation(snapshot);
        let calls = calls.lock().unwrap().clone();
        (calls, snapshot)
    }

    #[tokio::test]
    async fn a_busy_peer_gets_one_more_turn_after_the_others() {
        let (calls, stats) = ask_busy_peers(&[1, 2, 3], true).await;
        assert_eq!(calls, [1, 2, 3, 1, 2].map(addr));
        assert_eq!(stats.request_attempts_busy, 3);
        assert_eq!(stats.peer_occurrences_busy, 1);
        assert_eq!(stats.request_attempts_succeeded, 1);

        let (calls, stats) = ask_busy_peers(&[2, 1, 3], true).await;
        assert_eq!(calls, [2, 1, 3, 2].map(addr));
        assert_eq!(stats.peer_occurrences_busy, 0);
        assert_eq!(stats.peer_occurrences_skipped, 1);

        let (calls, stats) = ask_busy_peers(&[2, 3], false).await;
        assert_eq!(calls, [2, 3, 2].map(addr));
        assert_eq!(stats.request_attempts_failed, 2);
        assert_eq!(stats.all_peers_failed, 1);

        // If all are busy, the torrent is given up.
        let (calls, stats) = ask_busy_peers(&[1, 1], false).await;
        assert_eq!(calls, [1; 4].map(addr));
        assert_eq!(stats.request_attempts_busy, 4);
        assert_eq!(stats.peer_occurrences_busy, 2);
        assert_eq!(stats.all_peers_failed, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_peer_gets_no_second_turn_when_the_time_is_up() {
        let requester = requester(|_, peer| {
            Box::pin(async move {
                if peer == addr(1) {
                    return Err(busy());
                }
                tokio::time::sleep(TIME_FOR_ONE_HASH).await;
                Err(peer_failed("this peer does not have it"))
            })
        });
        let (input, worker, stats, _output, _) = worker(1, requester, successful_blocker());
        let peers = vec![addr(1), addr(2), addr(3)];
        input.send(request(1, peers)).await.unwrap();
        drop(input);
        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtRequestMetaInfoWorkerExit::InputClosed
        );
        let stats = stats.snapshot();
        assert_normal_conservation(stats);
        assert_eq!(stats.request_attempts_busy, 1);
        assert_eq!(stats.request_attempts_failed, 1);
        assert_eq!(stats.peer_occurrences_too_late, 2);
        assert_eq!(stats.peer_occurrences_busy, 0);
        assert_eq!(stats.out_of_time, 1);
    }

    /// Every peer takes some seconds and has nothing. The time counts for the hash, and not for
    /// each peer.
    #[tokio::test(start_paused = true)]
    async fn no_hash_takes_longer_than_its_time() {
        for (seconds, peers, asked) in [
            (15, 200, 20),
            (15, 21, 20),
            (15, 20, 20),
            (15, 19, 19),
            (299, 3, 2),
            (300, 3, 1),
            (301, 3, 1),
        ] {
            let slow = requester(move |_, _| {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_secs(seconds)).await;
                    Err(peer_failed("this peer does not have it"))
                })
            });
            let (input, worker, stats, _output, _) = worker(1, slow, successful_blocker());
            let all = (0..peers).map(addr).collect();
            input.send(request(1, all)).await.unwrap();
            drop(input);

            let started = Instant::now();
            assert_eq!(
                worker.run(crate::stage::test_stage_stop(pending())).await,
                DhtRequestMetaInfoWorkerExit::InputClosed
            );
            let case = format!("{peers} peers of {seconds} seconds");
            let needs = seconds * u64::from(peers);
            assert_eq!(started.elapsed().as_secs(), needs.min(300), "{case}");
            let stats = stats.snapshot();
            assert_normal_conservation(stats);
            assert_eq!(stats.request_attempts_failed, asked, "{case}");
            assert_eq!(stats.out_of_time, u64::from(needs >= 300), "{case}");
        }
    }

    #[tokio::test]
    async fn empty_and_all_failed_tasks_drop_locally_and_conserve() {
        let calls = Arc::new(TestAtomicUsize::new(0));
        let observed = Arc::clone(&calls);
        let (input, worker, stats, mut output, _) = worker(
            2,
            requester(move |_, _| {
                observed.fetch_add(1, TestOrdering::Relaxed);
                Box::pin(ready(Err(peer_failed("peer failed"))))
            }),
            successful_blocker(),
        );
        input.send(request(1, vec![])).await.unwrap();
        input
            .send(request(2, vec![addr(20), addr(21), addr(20)]))
            .await
            .unwrap();
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtRequestMetaInfoWorkerExit::InputClosed
        );
        assert_eq!(calls.load(TestOrdering::Relaxed), 3);
        assert!(output.try_recv().is_err());
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.empty_peers_dropped, 1);
        assert_eq!(snapshot.all_peers_failed, 1);
        assert_eq!(snapshot.peer_occurrences, 3);
        assert_eq!(snapshot.request_attempts_failed, 3);
        assert_normal_conservation(snapshot);
    }

    /// What the peers at these ports send.
    fn answer(port: u16) -> Result<Admitted, DhtMetaInfoFailure> {
        Err(match port - 10_000 {
            20 => DhtPeerWireMetaInfoRequesterError::Budget(BudgetError::NoRoom).into(),
            21 => DhtPeerWireMetaInfoRequesterError::Budget(BudgetError::NeverFits).into(),
            22 => refused(ParseInfoError::TooLarge),
            23 => peer_failed("peer failed"),
            _ => return Ok(valid_info()),
        })
    }

    #[tokio::test]
    async fn an_info_hash_gets_another_turn_if_there_was_no_memory_for_its_info() {
        let (input, worker, stats, mut output, _) = worker(
            1,
            requester(|_, peer| Box::pin(ready(answer(peer.port())))),
            successful_blocker(),
        );
        let tried = DhtTriedInfoHashes::new(None);
        let worker = worker.telling(Lookups::heard_by(tried.clone()));
        let goes_on = |hash| tried.goes_on(hash, request(1, vec![]).source_node_addr.ip());
        for (hash, peers) in [
            (1, vec![addr(20), addr(23)]),
            // It never fits, whoever sends it. So nobody else is asked.
            (2, vec![addr(21), addr(20)]),
            (3, vec![addr(22), addr(20)]),
            // Another peer had it.
            (4, vec![addr(20), addr(24)]),
            (5, vec![addr(23), addr(23)]),
        ] {
            let request = request(hash, peers);
            assert!(goes_on(request.info_hash));
            input.send(request).await.unwrap();
        }
        drop(input);
        worker.run(crate::stage::test_stage_stop(pending())).await;

        assert!(output.try_recv().is_ok());
        let goes_on = |hash| goes_on(request(hash, vec![]).info_hash);
        assert_eq!(
            [1, 2, 3, 4, 5].map(goes_on),
            [true, false, false, false, false]
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.request_attempts_failed, 5);
        assert_eq!(snapshot.request_attempts_no_memory, 2);
        assert_eq!((snapshot.refused, snapshot.refusals.too_large()), (2, 2));
        assert_normal_conservation(snapshot);
    }

    /// Every other peer has the same bytes.
    #[tokio::test]
    async fn nobody_else_is_asked_once_the_metadata_has_come_and_only_what_we_do_not_want_is_blocked(
    ) {
        use bitmagnet_metadata_rules::Odd;

        let odd = Reason::Odd(Odd {
            hash: true,
            size: false,
            files: false,
        });
        for (error, is_blocked) in [
            (ParseInfoError::Empty, false),
            (
                ParseInfoError::Refused(Reason::Unreadable(Unreadable::Version)),
                false,
            ),
            (ParseInfoError::Refused(odd), false),
            (
                ParseInfoError::Refused(Reason::Unwanted(Unwanted {
                    name: false,
                    small: true,
                    text: false,
                })),
                true,
            ),
        ] {
            let blocks = Arc::new(Mutex::new(Vec::new()));
            let observed = Arc::clone(&blocks);
            let (input, worker, stats, mut output, _) = worker(
                1,
                requester(move |_, _| Box::pin(ready(Err(refused(error))))),
                blocker(move |hash| {
                    observed.lock().unwrap().push(hash);
                    Box::pin(ready(Ok(())))
                }),
            );
            let peers = vec![addr(1), addr(2), addr(3)];
            input.send(request(1, peers)).await.unwrap();
            drop(input);
            worker.run(crate::stage::test_stage_stop(pending())).await;

            assert!(output.try_recv().is_err(), "{error:?}");
            let blocked = if is_blocked { vec![id(1)] } else { vec![] };
            assert_eq!(*blocks.lock().unwrap(), blocked, "{error:?}");
            let snapshot = stats.snapshot();
            assert_eq!(snapshot.request_attempts_started, 1, "{error:?}");
            assert_eq!(snapshot.peer_occurrences_skipped, 2, "{error:?}");
            let ends = (snapshot.refused, snapshot.banned);
            assert_eq!(ends, (u64::from(!is_blocked), u64::from(is_blocked)));
            let counted = snapshot.refusals.by_reason().map(|(_, count)| count);
            assert_eq!(counted.sum::<u64>(), 1, "{error:?}");
            assert_normal_conservation(snapshot);
        }
    }

    /// Or else one peer could end the lookup for all others.
    #[tokio::test]
    async fn metadata_with_another_hash_ends_nothing() {
        let (input, worker, stats, mut output, _) = worker(
            1,
            requester(|_, peer| {
                Box::pin(ready(if peer == addr(1) {
                    Err(refused(admit(VALID_HASH, b"de").unwrap_err()))
                } else {
                    Ok(valid_info())
                }))
            }),
            successful_blocker(),
        );
        input
            .send(request(1, vec![addr(1), addr(2)]))
            .await
            .unwrap();
        drop(input);
        worker.run(crate::stage::test_stage_stop(pending())).await;

        assert!(output.try_recv().is_ok(), "the second peer has the torrent");
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.request_attempts_failed, 1);
        assert_eq!((snapshot.allowed, snapshot.refused), (1, 0));
        assert_normal_conservation(snapshot);
    }

    /// The text seen by a collector, as in internal/dhtcrawler/reply_limits_test.go TestPeersAsked.
    fn peers_asked(result: &str, asked: &[usize]) -> String {
        use std::fmt::Write as _;

        let name = "bitmagnet_dht_crawler_peers_asked";
        let mut text = format!(
            "# HELP {name} How many peers were asked for the metadata of a torrent, by result.\n\
             # TYPE {name} histogram\n"
        );
        let label = format!("result=\"{result}\"");
        for limit in [1, 2, 5, 10, 20, 30, 60, 100, 200] {
            let count = asked.iter().filter(|&&n| n <= limit).count();
            writeln!(text, "{name}_bucket{{{label},le=\"{limit}\"}} {count}").unwrap();
        }
        let count = asked.len();
        let sum: usize = asked.iter().sum();
        writeln!(text, "{name}_bucket{{{label},le=\"+Inf\"}} {count}").unwrap();
        writeln!(text, "{name}_sum{{{label}}} {sum}").unwrap();
        writeln!(text, "{name}_count{{{label}}} {count}").unwrap();
        text
    }

    #[tokio::test(start_paused = true)]
    async fn how_many_peers_were_asked_for_each_hash() {
        use DhtPeerWireMetaInfoRequesterError::{Budget, Refused};

        const FAIL: u16 = 1;
        const FOUND: u16 = 2;
        const WAIT: u16 = 3;
        const BUSY: u16 = 4;
        const FULL: u16 = 5;
        const SKIP: u16 = 6;
        const BANNED: u16 = 7;
        const UNREADABLE: u16 = 8;

        // Peer replies, result, peers asked and calls including the turns that asked nobody.
        for (answers, result, asked, calls) in [
            (
                vec![FAIL, FAIL, FOUND, FAIL, FAIL, FAIL, FAIL],
                "found",
                3,
                3,
            ),
            (vec![FAIL; 7], "none", 7, 7),
            (vec![FAIL, FAIL, FAIL, WAIT, FAIL, FAIL, FAIL], "time", 4, 4),
            (
                vec![FAIL, FAIL, FAIL, WAIT, FAIL, FAIL, FAIL],
                "stopped",
                0,
                4,
            ),
            (vec![BUSY], "busy", 0, 2),
            (vec![BUSY, FOUND], "found", 1, 2),
            (vec![BUSY, FULL], "no_room", 1, 3),
            (vec![FULL, WAIT], "time", 2, 2),
            (vec![SKIP, FOUND], "found", 1, 2),
            (vec![BANNED, FAIL], "found", 1, 1),
            (vec![UNREADABLE, FOUND], "none", 1, 1),
            (vec![], "none", 0, 0),
        ] {
            let count = Arc::new(TestAtomicUsize::new(0));
            let started = Arc::clone(&count);
            let (input, worker, stats, mut output, _) = worker(
                1,
                requester(move |_, peer| {
                    started.fetch_add(1, TestOrdering::Relaxed);
                    Box::pin(ready(match peer.port() - 10_000 {
                        FOUND => Ok(valid_info()),
                        WAIT => return Box::pin(pending()),
                        BUSY => Err(busy()),
                        FULL => Err(Budget(BudgetError::NoRoom).into()),
                        SKIP => Err(Refused(bitmagnet_dht::NotPublic(peer)).into()),
                        BANNED => Err(not_wanted()),
                        UNREADABLE => Err(refused(ParseInfoError::TooLarge)),
                        _ => Err(peer_failed("no answer")),
                    }))
                }),
                successful_blocker(),
            );
            let registry = prometheus::Registry::new();
            registry.register(Box::new(stats.peers_asked())).unwrap();
            let peers = answers.iter().copied().map(addr).collect();
            input.send(request(1, peers)).await.unwrap();
            if result == "stopped" {
                let stop_count = Arc::clone(&count);
                let stop = yield_until(move || stop_count.load(TestOrdering::Relaxed) == calls);
                assert!(matches!(
                    worker.run(crate::stage::test_stage_stop(stop)).await,
                    DhtRequestMetaInfoWorkerExit::Shutdown { .. }
                ));
                assert!(registry.gather().is_empty(), "an interrupted lookup");
                continue;
            }
            drop(input);
            assert_eq!(
                worker.run(crate::stage::test_stage_stop(pending())).await,
                DhtRequestMetaInfoWorkerExit::InputClosed
            );
            assert_eq!(count.load(TestOrdering::Relaxed), calls, "{answers:?}");
            assert_eq!(
                output.try_recv().is_ok(),
                answers.contains(&FOUND) && result == "found"
            );
            if answers == [FULL, WAIT] {
                assert_eq!(stats.snapshot().all_peers_failed, 1);
            }
            let text = prometheus::TextEncoder::new()
                .encode_to_string(&registry.gather())
                .unwrap();
            assert_eq!(text, peers_asked(result, &[asked]), "{answers:?}");
        }
    }

    #[tokio::test]
    async fn repeated_scrapes_keep_all_completed_lookups() {
        let (input, worker, stats, _output, _) = worker(
            2,
            requester(|_, _| Box::pin(ready(Err(peer_failed("no answer"))))),
            successful_blocker(),
        );
        for n in [2, 5, 200] {
            input
                .send(request(n, vec![addr(1); usize::from(n)]))
                .await
                .unwrap();
        }
        drop(input);
        worker.run(crate::stage::test_stage_stop(pending())).await;

        let registry = prometheus::Registry::new();
        registry.register(Box::new(stats.peers_asked())).unwrap();
        for _ in 0..2 {
            let text = prometheus::TextEncoder::new()
                .encode_to_string(&registry.gather())
                .unwrap();
            assert_eq!(text, peers_asked("none", &[2, 5, 200]));
        }
    }

    /// The end of a lookup belongs to its hash. Reporting another one
    /// can leave the same totals while changing the next decision.
    #[tokio::test(start_paused = true)]
    async fn a_retry_and_a_rest_belong_to_the_hash_that_failed() {
        use bitmagnet_dht::DhtWhichHashesRest;

        let tried = DhtTriedInfoHashes::new(Some(DhtWhichHashesRest::All));
        let sample = || tried.goes_on(id(1), addr(1).ip());
        let (input, worker, stats, _output, _) = worker(
            1,
            requester(|hash, peer| {
                assert_eq!(hash, id(1));
                let error = if peer == addr(2) {
                    DhtPeerWireMetaInfoRequesterError::Budget(BudgetError::NoRoom).into()
                } else {
                    assert_eq!(peer, addr(3));
                    peer_failed("failed")
                };
                Box::pin(ready(Err(error)))
            }),
            successful_blocker(),
        );
        let run = tokio::spawn(
            worker
                .telling(Lookups::heard_by(tried.clone()))
                .run(crate::stage::test_stage_stop(pending())),
        );
        for (turn, peer) in [(1, 2), (2, 3)] {
            assert!(sample(), "the hash needs a turn before peer {peer}");
            assert!(!sample(), "only one turn");
            input.send(request(1, vec![addr(peer)])).await.unwrap();
            yield_until(|| stats.snapshot().tasks_completed == turn).await;
        }
        drop(input);
        assert_eq!(
            run.await.unwrap(),
            DhtRequestMetaInfoWorkerExit::InputClosed
        );
        let counts = stats.snapshot();
        assert_normal_conservation(counts);
        assert_eq!(counts.request_attempts_no_memory, 1);
        assert_eq!(counts.all_peers_failed, 2);

        // These skips give the same answer for different reasons.
        for (seconds, ignored) in [(3599, 2), (1, 3)] {
            tokio::time::advance(Duration::from_secs(seconds)).await;
            assert!(!sample());
            let sampled = tried.counts().sampled.into_iter();
            assert_eq!(
                sampled.filter(|(_, n)| *n > 0).collect::<Vec<_>>(),
                [
                    (["by_hash", "goes_on"], 2),
                    (["by_hash", "rests"], 1),
                    (["by_hash", "ignored"], ignored),
                ]
            );
        }
    }

    /// The ports say how a peer answers. What a lookup ends with comes from all of its peers, until one had the
    /// metadata.
    #[tokio::test]
    async fn it_says_how_each_lookup_ends() {
        use bitmagnet_dht::DhtWhichHashesRest;
        use bitmagnet_metadata_rules::Odd;

        const FAILS: u16 = 1;
        const WRONG_HASH: u16 = 2;
        const UNREADABLE: u16 = 3;
        const NO_ROOM: u16 = 4;
        const NEVER_FITS: u16 = 5;
        const BUSY: u16 = 6;
        const HAS_IT: u16 = 7;
        const BANNED: u16 = 8;
        const ODD: u16 = 9;

        for (answers, expected) in [
            (vec![], "failed"),
            (vec![FAILS, WRONG_HASH], "failed"),
            (vec![FAILS, BUSY], "busy"),
            (vec![NO_ROOM, BUSY, FAILS], "no_room"),
            (vec![NO_ROOM, UNREADABLE, BUSY], "unreadable"),
            // Whoever sends it, it stays as it is.
            (vec![UNREADABLE, HAS_IT], "unreadable"),
            (vec![NO_ROOM, NEVER_FITS, HAS_IT], "unreadable"),
            (vec![NO_ROOM, ODD, HAS_IT], "unreadable"),
            (vec![BUSY, NO_ROOM, HAS_IT, UNREADABLE, FAILS], "found"),
            (vec![NO_ROOM, BANNED, FAILS], "found"),
        ] {
            let (input, worker, _, _output, _) = worker(
                1,
                requester(|_, peer| {
                    use DhtPeerWireMetaInfoRequesterError::{Budget, Parse};
                    Box::pin(ready(match peer.port() - 10_000 {
                        WRONG_HASH => Err(Parse(ParseInfoError::WrongHash).into()),
                        UNREADABLE => Err(Parse(ParseInfoError::TooLarge).into()),
                        NO_ROOM => Err(Budget(BudgetError::NoRoom).into()),
                        NEVER_FITS => Err(Budget(BudgetError::NeverFits).into()),
                        BUSY => Err(busy()),
                        HAS_IT => Ok(valid_info()),
                        BANNED => Err(not_wanted()),
                        ODD => Err(refused(ParseInfoError::Refused(Reason::Odd(Odd {
                            hash: true,
                            size: false,
                            files: false,
                        })))),
                        _ => Err(peer_failed("peer failed")),
                    }))
                }),
                successful_blocker(),
            );
            let tried = DhtTriedInfoHashes::new(Some(DhtWhichHashesRest::Count));
            let peers = answers.iter().copied().map(addr).collect();
            input.send(request(1, peers)).await.unwrap();
            drop(input);
            worker
                .telling(Lookups::heard_by(tried.clone()))
                .run(crate::stage::test_stage_stop(pending()))
                .await;

            let ends = tried.counts().lookups.into_iter();
            let ends: Vec<_> = ends.filter(|(_, count)| *count > 0).collect();
            assert_eq!(ends, [(["as_before", "0", expected], 1)], "{answers:?}");
        }
    }

    /// When two peers give different reasons, the higher one in REASONS decides how the
    /// hash rests. Check that the crawler saw each answer, including a refusal that ends
    /// the lookup before a busy peer gets another turn.
    #[tokio::test(start_paused = true)]
    async fn of_two_reasons_it_gives_the_first() {
        use bitmagnet_dht::DhtWhichHashesRest;
        use DhtPeerWireMetaInfoRequesterError::{Budget, Parse};

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Peer {
            /// It has the metadata of the hash, but nobody can read that.
            Unreadable,
            /// It can be read but cannot be saved.
            Refused,
            /// There is no memory for its metadata.
            NoRoom,
            /// It is busy once. In its second turn it says nothing until the time is up.
            Silent,
            /// It is busy in both turns.
            Busy,
            Fails,
        }
        use Peer::{Busy, Fails, NoRoom, Refused, Silent, Unreadable};
        /// With the end of the lookup.
        const REASONS: [(Peer, &str); 6] = [
            (Unreadable, "unreadable"),
            (Refused, "unreadable"),
            (NoRoom, "no_room"),
            // The hash had its turn, so it rests like one whose peers all fail.
            (Silent, "failed"),
            (Busy, "busy"),
            (Fails, "failed"),
        ];

        let mut cases = Vec::new();
        for (at, (first, end)) in REASONS.into_iter().enumerate() {
            cases.push((vec![first], first, end));
            for (second, _) in REASONS.into_iter().skip(at + 1) {
                cases.push((vec![first, second], first, end));
                cases.push((vec![second, first], first, end));
            }
        }
        // A peer with the metadata ends the lookup at once. A busy peer before it gets
        // no second turn. The silent peer only falls silent on its second turn, so only
        // count pairs in which it gets that turn and all earlier answers were noticed.
        cases.retain(|(peers, ..)| {
            peers.len() == 1 || !matches!(peers[0], Unreadable | Refused | Silent)
        });
        assert_eq!(cases.len(), 6 + 3 * 5);

        for (peers, reason, end) in cases {
            let answers = peers.clone();
            let was_silent = AtomicBool::new(false);
            let (input, worker, stats, _output, _) = worker(
                1,
                requester(move |_, peer| {
                    let peer = answers[usize::from(peer.port() - 10_000)];
                    let error: DhtMetaInfoFailure = match peer {
                        Unreadable => Parse(ParseInfoError::TooLarge).into(),
                        Refused => refused(ParseInfoError::Refused(Reason::Odd(
                            bitmagnet_metadata_rules::Odd {
                                hash: true,
                                size: false,
                                files: false,
                            },
                        ))),
                        NoRoom => Budget(BudgetError::NoRoom).into(),
                        Silent if was_silent.swap(true, TestOrdering::Relaxed) => {
                            return Box::pin(pending());
                        }
                        Silent | Busy => busy(),
                        Fails => peer_failed("peer failed"),
                    };
                    Box::pin(ready(Err(error)))
                }),
                successful_blocker(),
            );
            let tried = DhtTriedInfoHashes::new(Some(DhtWhichHashesRest::Count));
            let addrs = (0..).map(addr).take(peers.len()).collect();
            input.send(request(1, addrs)).await.unwrap();
            drop(input);
            let began = Instant::now();
            worker
                .telling(Lookups::heard_by(tried.clone()))
                .run(crate::stage::test_stage_stop(pending()))
                .await;

            let case = format!("{peers:?}");
            let stats = stats.snapshot();
            let refused = u64::from(matches!(reason, Unreadable | Refused));
            let how_many =
                |of: &[Peer]| peers.iter().filter(|peer| of.contains(peer)).count() as u64;
            assert_eq!(
                (
                    stats.request_attempts_failed,
                    stats.request_attempts_no_memory,
                    stats.peer_occurrences_busy,
                    stats.request_attempts_succeeded,
                    stats.peer_occurrences_skipped,
                    began.elapsed() >= TIME_FOR_ONE_HASH,
                ),
                (
                    how_many(&[NoRoom, Silent, Fails]),
                    how_many(&[NoRoom]),
                    how_many(&[Busy]) * (1 - refused),
                    refused,
                    how_many(&[Busy]) * refused,
                    peers.contains(&Silent),
                ),
                "not all of {case} was noticed"
            );
            let ends = tried.counts().lookups.into_iter();
            let ends: Vec<_> = ends.filter(|(_, count)| *count > 0).collect();
            assert_eq!(ends, [(["as_before", "0", end], 1)], "{case}");
            let is_time = u64::from(reason == Silent);
            assert_eq!(stats.out_of_time, is_time, "{case}");
            assert_eq!(stats.refused, refused, "{case}");
            assert_eq!(stats.all_peers_failed, 1 - is_time - refused, "{case}");
            assert_normal_conservation(stats);
        }
    }

    #[tokio::test]
    async fn ordered_duplicates_fall_through_first_success_and_preserve_request_identity() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&calls);
        let attempts = Arc::new(TestAtomicUsize::new(0));
        let attempt = Arc::clone(&attempts);
        let (input, worker, stats, mut output, _) = worker(
            1,
            requester(move |hash, peer| {
                observed.lock().unwrap().push((peer, hash));
                let index = attempt.fetch_add(1, TestOrdering::Relaxed);
                Box::pin(async move {
                    if index < 2 {
                        Err(peer_failed("fall through"))
                    } else {
                        Ok(valid_info())
                    }
                })
            }),
            successful_blocker(),
        );
        let peers = vec![addr(10), addr(10), addr(11), addr(12)];
        let expected = request(7, peers.clone());
        input.send(expected.clone()).await.unwrap();
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtRequestMetaInfoWorkerExit::InputClosed
        );
        assert_eq!(
            *calls.lock().unwrap(),
            peers[..3]
                .iter()
                .copied()
                .map(|peer| (peer, expected.info_hash))
                .collect::<Vec<_>>()
        );
        let persisted = output.recv().await.unwrap();
        assert_eq!(persisted.info_hash, expected.info_hash);
        assert_eq!(persisted.source_node_addr, expected.source_node_addr);
        assert_eq!(**persisted.meta_info, valid_info());
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.request_attempts_failed, 2);
        assert_eq!(snapshot.request_attempts_succeeded, 1);
        assert_eq!(snapshot.peer_occurrences_skipped, 1);
        assert_eq!(snapshot.allowed, 1);
        assert_eq!(snapshot.persist_queued, 1);
        assert_normal_conservation(snapshot);
    }

    #[tokio::test]
    async fn banned_tasks_block_exact_requested_hash_and_ignore_block_errors() {
        let blocks = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&blocks);
        let (input, worker, stats, mut output, _) = worker(
            2,
            requester(|_, _| Box::pin(ready(Err(not_wanted())))),
            blocker(move |hash| {
                observed.lock().unwrap().push(hash);
                Box::pin(ready(if hash == id(1) {
                    Ok(())
                } else {
                    Err(TestError("block failed").into())
                }))
            }),
        );
        input.send(request(1, vec![addr(1)])).await.unwrap();
        input.send(request(2, vec![addr(2)])).await.unwrap();
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtRequestMetaInfoWorkerExit::InputClosed
        );
        let mut actual = blocks.lock().unwrap().clone();
        actual.sort_by_key(|hash| *hash.as_bytes());
        assert_eq!(actual, [id(1), id(2)]);
        assert!(output.try_recv().is_err());
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.banned, 2);
        assert_eq!(stats.metadata_policy().map(|n| n.get()), [0, 2]);
        let counted = snapshot
            .refusals
            .by_reason()
            .filter(|(_, count)| *count > 0);
        assert_eq!(
            counted.collect::<Vec<_>>(),
            [("short_name", 2), ("small", 2)]
        );
        assert_eq!(snapshot.block_succeeded, 1);
        assert_eq!(snapshot.block_failed_ignored, 1);
        assert_normal_conservation(snapshot);
    }

    #[tokio::test]
    async fn closed_persist_route_is_local_and_later_tasks_continue() {
        let (input, worker, stats, output, _) = worker(
            1,
            requester(|_, _| Box::pin(ready(Ok(valid_info())))),
            successful_blocker(),
        );
        drop(output);
        input.send(request(1, vec![addr(1)])).await.unwrap();
        input.send(request(2, vec![addr(2)])).await.unwrap();
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtRequestMetaInfoWorkerExit::InputClosed
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.tasks_completed, 2);
        assert_eq!(snapshot.allowed, 2);
        assert_eq!(snapshot.persist_closed_dropped, 2);
        assert_normal_conservation(snapshot);
    }

    #[tokio::test]
    async fn capacity_does_not_dequeue_extra_and_eof_joins_every_task() {
        let permits = Arc::new(Semaphore::new(0));
        let calls = Arc::new(TestAtomicUsize::new(0));
        let run_permits = Arc::clone(&permits);
        let run_calls = Arc::clone(&calls);
        let (input, worker, stats, mut output, _) = worker(
            2,
            requester(move |_, _| {
                let permits = Arc::clone(&run_permits);
                let calls = Arc::clone(&run_calls);
                Box::pin(async move {
                    calls.fetch_add(1, TestOrdering::Relaxed);
                    permits.acquire_owned().await.unwrap().forget();
                    Ok(valid_info())
                })
            }),
            successful_blocker(),
        );
        for value in 1..=3 {
            input.send(request(value, vec![addr(value)])).await.unwrap();
        }
        drop(input);
        let run = tokio::spawn(worker.run(crate::stage::test_stage_stop(pending())));
        yield_until(|| calls.load(TestOrdering::Relaxed) == 2).await;
        assert_eq!(stats.snapshot().dequeued, 2);
        permits.add_permits(1);
        yield_until(|| calls.load(TestOrdering::Relaxed) == 3).await;
        assert_eq!(stats.snapshot().dequeued, 3);
        permits.add_permits(2);
        assert_eq!(
            run.await.unwrap(),
            DhtRequestMetaInfoWorkerExit::InputClosed
        );
        for _ in 0..3 {
            output.recv().await.unwrap();
        }
        assert_normal_conservation(stats.snapshot());
    }

    #[tokio::test]
    async fn pre_ready_shutdown_drains_queued_work_without_starting_tasks() {
        let calls = Arc::new(TestAtomicUsize::new(0));
        let observed = Arc::clone(&calls);
        let (input, worker, stats, _, _) = worker(
            1,
            requester(move |_, _| {
                observed.fetch_add(1, TestOrdering::Relaxed);
                Box::pin(ready(Ok(valid_info())))
            }),
            successful_blocker(),
        );
        input.send(request(1, vec![addr(1)])).await.unwrap();
        input.send(request(2, vec![addr(2)])).await.unwrap();

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(ready(()))).await,
            DhtRequestMetaInfoWorkerExit::Shutdown {
                queued_dropped: 2,
                tasks_cancelled: 0,
                peer_occurrences_dropped: 0,
                request_attempts_cancelled: 0,
                block_calls_cancelled: 0,
                persist_requests_dropped: 0,
            }
        );
        assert_eq!(calls.load(TestOrdering::Relaxed), 0);
        assert_eq!(
            stats.snapshot(),
            DhtRequestMetaInfoWorkerStats {
                shutdown_queued_dropped: 2,
                ..DhtRequestMetaInfoWorkerStats::default()
            }
        );
    }

    #[tokio::test]
    async fn shutdown_during_request_counts_current_and_untouched_peer_occurrences() {
        let (started_tx, started_rx) = oneshot::channel();
        let started = Arc::new(Mutex::new(Some(started_tx)));
        let observed = Arc::clone(&started);
        let (input, worker, stats, _, _) = worker(
            1,
            requester(move |_, _| {
                if let Some(sender) = observed.lock().unwrap().take() {
                    let _ = sender.send(());
                }
                Box::pin(pending())
            }),
            successful_blocker(),
        );
        input
            .send(request(1, vec![addr(1), addr(2)]))
            .await
            .unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let run = tokio::spawn(worker.run(crate::stage::test_stage_stop(async move {
            let _ = shutdown_rx.await;
        })));
        started_rx.await.unwrap();
        shutdown_tx.send(()).unwrap();

        assert_eq!(
            run.await.unwrap(),
            DhtRequestMetaInfoWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                peer_occurrences_dropped: 2,
                request_attempts_cancelled: 1,
                block_calls_cancelled: 0,
                persist_requests_dropped: 0,
            }
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.shutdown_peer_occurrences_dropped, 2);
        assert_eq!(snapshot.shutdown_request_attempts_cancelled, 1);
        assert_shutdown_conservation(snapshot);
    }

    #[tokio::test]
    async fn a_request_whose_question_the_stop_ends_is_given_up_and_not_done() {
        let (input, worker, stats, _, _) = worker(
            1,
            requester(|_, _| Box::pin(pending())),
            successful_blocker(),
        );
        let (search, search_end) = Search::new();
        let tried = DhtTriedInfoHashes::new(Some(bitmagnet_dht::DhtWhichHashesRest::Count));
        let worker = worker.telling(Lookups::heard_by(tried.clone()));
        let peers = vec![addr(1), addr(2)];
        input.send(request(1, peers)).await.unwrap();
        drop(input);
        let run = tokio::spawn(
            worker
                .searching(search)
                .run(crate::stage::test_stage_stop(pending())),
        );
        yield_until(|| stats.snapshot().request_attempts_started == 1).await;
        search_end.end();

        assert_eq!(
            run.await.unwrap(),
            DhtRequestMetaInfoWorkerExit::InputClosed
        );
        let counts = stats.snapshot();
        assert_eq!(
            (counts.dequeued, counts.stopped, counts.tasks_completed),
            (1, 1, 0),
            "the request is given up"
        );
        assert_eq!(counts.stopped_peer_occurrences, 2);
        assert_eq!(counts.stopped_request_attempts, 1);
        let ends = tried.counts().lookups;
        assert!(ends.iter().all(|(_, count)| *count == 0), "{ends:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cancels_a_real_limiter_wait_and_rolls_back_its_reservation() {
        use crate::rate_limited_meta_info_requester::DhtRateLimitedMetaInfoRequester;

        let calls = Arc::new(TestAtomicUsize::new(0));
        let observed = Arc::clone(&calls);
        let delegate = TestRequester {
            request: Arc::new(move |_, _| {
                observed.fetch_add(1, TestOrdering::Relaxed);
                Box::pin(ready(Err(peer_failed("peer failed"))))
            }),
        };
        let limited = DhtRateLimitedMetaInfoRequester::new(delegate);
        let retained = limited.clone();
        let requester: Arc<dyn DhtMetaInfoRequester> = Arc::new(limited);
        let (input, worker, stats, _, _) = worker(5, requester, successful_blocker());
        let same_ip = Ipv4Addr::new(192, 0, 2, 40);
        for value in 1..=5 {
            input
                .send(request(
                    value,
                    vec![SocketAddr::new(same_ip.into(), 10_000 + value)],
                ))
                .await
                .unwrap();
        }

        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let run = tokio::spawn(worker.run(crate::stage::test_stage_stop(async move {
            let _ = shutdown_rx.await;
        })));
        yield_until(|| {
            calls.load(TestOrdering::Relaxed) == 4 && stats.snapshot().request_attempts_started == 5
        })
        .await;
        let places = stats.places();
        assert_eq!(
            (places.free, places.held_back),
            (4, 1),
            "it waits for its turn"
        );
        shutdown_tx.send(()).unwrap();

        assert_eq!(
            run.await.unwrap(),
            DhtRequestMetaInfoWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                peer_occurrences_dropped: 1,
                request_attempts_cancelled: 1,
                block_calls_cancelled: 0,
                persist_requests_dropped: 0,
            }
        );
        assert_eq!(calls.load(TestOrdering::Relaxed), 4);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.tasks_completed, 4);
        assert_eq!(snapshot.all_peers_failed, 4);
        assert_eq!(snapshot.request_attempts_failed, 4);
        assert_shutdown_conservation(snapshot);
        assert_eq!(stats.places().free, 5);

        let replacement_peer = SocketAddr::new(same_ip.into(), 20_000);
        let replacement =
            tokio::spawn(async move { retained.request(id(6), replacement_peer).await });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(499)).await;
        tokio::task::yield_now().await;
        assert!(!replacement.is_finished());
        assert_eq!(calls.load(TestOrdering::Relaxed), 4);
        tokio::time::advance(Duration::from_millis(1)).await;
        replacement
            .await
            .expect("replacement task")
            .expect_err("delegate is reached after the restored wait");
        assert_eq!(calls.load(TestOrdering::Relaxed), 5);
    }

    #[tokio::test]
    async fn shutdown_during_block_accounts_block_only_after_success_skips_suffix() {
        let (started_tx, started_rx) = oneshot::channel();
        let started = Arc::new(Mutex::new(Some(started_tx)));
        let observed = Arc::clone(&started);
        let (input, worker, stats, _, _) = worker(
            1,
            requester(|_, _| Box::pin(ready(Err(not_wanted())))),
            blocker(move |_| {
                if let Some(sender) = observed.lock().unwrap().take() {
                    let _ = sender.send(());
                }
                Box::pin(pending())
            }),
        );
        input
            .send(request(1, vec![addr(1), addr(2)]))
            .await
            .unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let run = tokio::spawn(worker.run(crate::stage::test_stage_stop(async move {
            let _ = shutdown_rx.await;
        })));
        started_rx.await.unwrap();
        assert_eq!(stats.metadata_policy().map(|n| n.get()), [0, 1]);
        shutdown_tx.send(()).unwrap();

        assert_eq!(
            run.await.unwrap(),
            DhtRequestMetaInfoWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                peer_occurrences_dropped: 0,
                request_attempts_cancelled: 0,
                block_calls_cancelled: 1,
                persist_requests_dropped: 0,
            }
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.peer_occurrences_skipped, 1);
        assert_eq!(snapshot.shutdown_block_calls_cancelled, 1);
        assert_eq!(stats.metadata_policy().map(|n| n.get()), [0, 1]);
        assert_shutdown_conservation(snapshot);
    }

    #[tokio::test]
    async fn shutdown_during_backpressured_persist_accounts_exact_request() {
        let (input, worker, stats, mut output, persist) = worker(
            1,
            requester(|_, _| Box::pin(ready(Ok(valid_info())))),
            successful_blocker(),
        );
        for value in 0..crate::DHT_PERSIST_TORRENT_ROUTE_CAPACITY {
            persist
                .send(DhtPersistTorrentRequest {
                    info_hash: id(value as u16),
                    source_node_addr: addr(value as u16),
                    meta_info: Arc::new(valid_info().into()),
                })
                .await
                .unwrap();
        }
        input.send(request(1, vec![addr(1)])).await.unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let run = tokio::spawn(worker.run(crate::stage::test_stage_stop(async move {
            let _ = shutdown_rx.await;
        })));
        yield_until(|| stats.snapshot().request_attempts_succeeded == 1).await;
        tokio::task::yield_now().await;
        shutdown_tx.send(()).unwrap();

        let exit = run.await.unwrap();
        assert_eq!(
            exit,
            DhtRequestMetaInfoWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                peer_occurrences_dropped: 0,
                request_attempts_cancelled: 0,
                block_calls_cancelled: 0,
                persist_requests_dropped: 1,
            }
        );
        for value in 0..crate::DHT_PERSIST_TORRENT_ROUTE_CAPACITY {
            let persisted = output.recv().await.unwrap();
            assert_eq!(persisted.info_hash, id(value as u16));
            assert_eq!(persisted.source_node_addr, addr(value as u16));
        }
        assert_eq!(
            output.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );
        assert_eq!(stats.metadata_policy().map(|n| n.get()), [1, 0]);
        assert_shutdown_conservation(stats.snapshot());
    }

    #[tokio::test]
    async fn shutdown_can_abort_accepted_never_polled_task() {
        struct PendingThenReady(bool);
        impl Future for PendingThenReady {
            type Output = ();

            fn poll(
                mut self: Pin<&mut Self>,
                context: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Self::Output> {
                if self.0 {
                    std::task::Poll::Ready(())
                } else {
                    self.0 = true;
                    context.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            }
        }

        let calls = Arc::new(TestAtomicUsize::new(0));
        let observed = Arc::clone(&calls);
        let (input, worker, stats, _, _) = worker(
            1,
            requester(move |_, _| {
                observed.fetch_add(1, TestOrdering::Relaxed);
                Box::pin(pending())
            }),
            successful_blocker(),
        );
        input
            .send(request(1, vec![addr(1), addr(2), addr(3)]))
            .await
            .unwrap();

        assert_eq!(
            worker
                .run(crate::stage::test_stage_stop(PendingThenReady(false)))
                .await,
            DhtRequestMetaInfoWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 1,
                // Peers count from when the work on their request begins.
                peer_occurrences_dropped: 0,
                request_attempts_cancelled: 0,
                block_calls_cancelled: 0,
                persist_requests_dropped: 0,
            }
        );
        assert_eq!(calls.load(TestOrdering::Relaxed), 0);
        assert_shutdown_conservation(stats.snapshot());
    }

    #[tokio::test]
    async fn child_panic_aborts_and_joins_sibling_then_resumes_payload() {
        struct DropSignal(Arc<AtomicBool>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let sibling_dropped = Arc::new(AtomicBool::new(false));
        let run_barrier = Arc::clone(&barrier);
        let run_dropped = Arc::clone(&sibling_dropped);
        let (input, worker, _, _, _) = worker(
            2,
            requester(move |hash, _| {
                let barrier = Arc::clone(&run_barrier);
                let dropped = Arc::clone(&run_dropped);
                Box::pin(async move {
                    barrier.wait().await;
                    if hash == id(1) {
                        tokio::task::yield_now().await;
                        panic!("metainfo-child-panic");
                    }
                    let _signal = DropSignal(dropped);
                    pending::<Result<Admitted, DhtMetaInfoFailure>>().await
                })
            }),
            successful_blocker(),
        );
        input.send(request(1, vec![addr(1)])).await.unwrap();
        input.send(request(2, vec![addr(2)])).await.unwrap();
        drop(input);

        let error = tokio::spawn(worker.run(crate::stage::test_stage_stop(pending())))
            .await
            .unwrap_err();
        assert!(error.is_panic());
        assert_eq!(
            error.into_panic().downcast_ref::<&str>(),
            Some(&"metainfo-child-panic")
        );
        assert!(sibling_dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn dropping_active_worker_run_aborts_child_closes_input_and_counts() {
        struct DropSignal(Arc<AtomicBool>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let started = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let run_started = Arc::clone(&started);
        let run_dropped = Arc::clone(&dropped);
        let (input, worker, stats, _, _) = worker(
            1,
            requester(move |_, _| {
                run_started.store(true, Ordering::SeqCst);
                let signal = DropSignal(Arc::clone(&run_dropped));
                Box::pin(async move {
                    let _signal = signal;
                    pending::<Result<Admitted, DhtMetaInfoFailure>>().await
                })
            }),
            successful_blocker(),
        );
        input.send(request(1, vec![addr(1)])).await.unwrap();
        let run = tokio::spawn(worker.run(crate::stage::test_stage_stop(pending())));
        yield_until(|| started.load(Ordering::SeqCst)).await;
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled());
        yield_until(|| dropped.load(Ordering::SeqCst)).await;
        assert!(input.send(request(2, vec![addr(2)])).await.is_err());
        assert_eq!(
            stats.snapshot(),
            DhtRequestMetaInfoWorkerStats {
                dequeued: 1,
                peer_occurrences: 1,
                request_attempts_started: 1,
                shutdown_tasks_cancelled: 1,
                shutdown_peer_occurrences_dropped: 1,
                shutdown_request_attempts_cancelled: 1,
                ..DhtRequestMetaInfoWorkerStats::default()
            }
        );
    }

    /// A node that names the same peers in every answer.
    struct NodeWithPeers {
        registry: TransactionRegistry<CryptoTransactionIdIssuer>,
        peers: Vec<CompactAddr>,
    }

    impl DatagramSender for NodeWithPeers {
        type Error = std::convert::Infallible;

        fn send<'a>(
            &'a mut self,
            node: SocketAddr,
            query: &'a [u8],
        ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
            let query = KrpcMessage::decode_inbound(query).expect("a query");
            let answer = KrpcMessage {
                message_type: ByteString::new(b"r"),
                query: ByteString::default(),
                args: None,
                response: Some(MessageReturn {
                    id: bitmagnet_dht::NodeId::from(*id(1).as_bytes()),
                    nodes: None,
                    nodes6: None,
                    token: None,
                    values: Some(self.peers.clone()),
                    interval: None,
                    num: None,
                    samples: None,
                    seeders_bloom: None,
                    peers_bloom: None,
                }),
                ..query
            };
            let delivered = self.registry.deliver(node, answer);
            assert_eq!(delivered, DeliveryOutcome::Delivered);
            Box::pin(ready(Ok(())))
        }
    }

    #[tokio::test]
    async fn of_300_peers_that_a_node_names_200_are_asked() {
        let named: Vec<_> = (0..300).map(addr).collect();
        let peers = named.iter().map(|peer| CompactAddr {
            ip: peer.ip(),
            port: peer.port(),
        });
        let registry = TransactionRegistry::default();
        let client = DhtClient::new(
            bitmagnet_dht::NodeId::from(*id(2).as_bytes()),
            &registry,
            Duration::from_secs(4),
        );
        let mut node = NodeWithPeers {
            registry,
            peers: peers.collect(),
        };
        let answer = client.get_peers(&mut node, addr(1_000), id(7)).await;
        let answer = answer.expect("the node answers");

        let asked = Arc::new(Mutex::new(Vec::new()));
        let asks = Arc::clone(&asked);
        let requester = requester(move |_, peer| {
            asks.lock().unwrap().push(peer);
            Box::pin(ready(Err(peer_failed("no metadata"))))
        });
        let (input, worker, stats, ..) = worker(1, requester, successful_blocker());
        input.send(request(7, answer.values)).await.unwrap();
        drop(input);
        let exit = worker.run(crate::stage::test_stage_stop(pending())).await;
        assert_eq!(exit, DhtRequestMetaInfoWorkerExit::InputClosed);

        let mut asked = asked.lock().unwrap().clone();
        assert_eq!(asked.len(), 200);
        assert_eq!(stats.snapshot().request_attempts_failed, 200);
        assert!(asked.iter().all(|peer| named.contains(peer)));
        asked.sort_unstable();
        asked.dedup();
        assert_eq!(asked.len(), 200, "a peer was asked twice");
    }
}
