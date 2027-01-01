//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/crawler_stages.spock` with the real stages of the
//! crawler, under the real supervisor. `drive-crawler-stages.sh` starts it.
//!
//! What is real: the six stages, the queues between them, and the supervisor
//! with the order of its stop. What is not: whoever they ask. A node, a peer or
//! the database answers when a step says so, and the maintenance is an object
//! that gives up its two ends of the pipeline when it is stopped. The clock is
//! tokio's, paused, and only a step moves it. The PostgreSQL tests release
//! each actual write through the same gate. Its reply can still be lost.
//!
//! After each step the stages run until all of them wait. The reply then has
//! who is being asked about what, taken from those who are asked, and the
//! stages' own counters. What is in a queue is not visible from here: the model
//! knows it from what was sent and taken, and a hash that is lost there is
//! missed where it should have come out.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::poll_fn;
use std::io::{BufRead as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bitmagnet_db::SaveError;
use bitmagnet_dht::{
    dht_discovery_channel, dht_get_peers_channel_with_capacity, dht_info_hash_triage_channel,
    dht_scrape_channel_with_capacity, DhtInfoHashTriageRequest, DhtOutboundRateLimiter, Door,
    GetPeersResult, GetPeersScrapeResult, InfoHash, KTableCommand, NodeId, NotAsked, RoutingNode,
    ScrapeBloomFilter,
};
use bitmagnet_metadata_rules::{Reason, Unwanted};
use bitmagnet_metainfo::{Admitted, CheckedInfo};
use bitmagnet_model::FilesStatus;
use serde_json::{json, Value};
use sha1::{Digest as _, Sha1};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::*;
use crate::batch_write::DhtBatchWriter;
use crate::budget::{Budget, DhtHeldInfo, HELD_LIMIT};
use crate::get_peers::DhtGetPeersWorkerCore;
use crate::request_meta_info::{
    DhtMetaInfoFailure, DhtRequestMetaInfoWorkerConfig, TIME_FOR_ONE_HASH,
};
use crate::routes::{
    dht_persist_source_channel_with_capacity, dht_persist_torrent_channel_with_capacity,
};
use crate::scrape::DhtScrapeWorkerCore;
use crate::{
    dht_request_meta_info_channel_with_capacity, DhtGetPeersWorkerStatsHandle,
    DhtInfoHashBlockFilter, DhtInfoHashBlocker, DhtInfoHashTriageConfig, DhtInfoHashTriageWorker,
    DhtLookupError, DhtMetaInfoRequester, DhtOtherNameBlocker, DhtPersistSourceRequest,
    DhtPersistSourceWorker, DhtPersistSourceWorkerConfig, DhtPersistTorrentWorker,
    DhtPersistTorrentWorkerConfig, DhtRequestMetaInfoWorker, DhtScrapeWorkerStatsHandle,
    DhtSourceWrite, DhtTorrentTriageLookup, DhtTorrentTriageRow, DhtTorrentV2Lookup,
    DhtTorrentWrite, SystemDhtInfoHashTriageClock,
};

#[path = "crawler_stages_histories.rs"]
mod histories;

// Keep the database fixture out of the generated in-memory histories.
#[test]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
fn a_saved_sighting_outlives_the_stages() {
    Crawler::check_saved_sightings();
}

#[test]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
fn only_an_answered_commit_releases_the_scrape() {
    Crawler::check_replies();
}

type AnyError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// How long a batch waits for more. The way back gives up after one second.
///
/// So short that a driven run never adds up to [`TIME_FOR_ONE_HASH`] by itself.
const BATCH_INTERVAL: Duration = Duration::from_secs(2);
const STAGES: [&str; 6] = [
    "Triage",
    "GetPeers",
    "MetaInfo",
    "SaveTorrent",
    "Scrape",
    "SaveSource",
];

/// The model's constants, and what is wrong on purpose.
#[derive(Clone, Debug)]
struct Setup {
    pg: Option<Writes>,
    items: usize,
    rescrape: BTreeSet<usize>,
    known: BTreeSet<usize>,
    blocked: BTreeSet<usize>,
    queue: NonZeroUsize,
    /// For the stages that save. The model has one size for all queues.
    save_queue: Option<NonZeroUsize>,
    back: NonZeroUsize,
    inflight: NonZeroUsize,
    /// For the stage that asks peers. The model has one limit for all stages.
    meta_info_inflight: Option<NonZeroUsize>,
    batch: NonZeroUsize,
    /// A pair of repeat observations can make just one input for the other stages.
    triage_batch: Option<NonZeroUsize>,
    peers: usize,
    bug: Option<String>,
}

impl Setup {
    fn parse(words: &str) -> Self {
        let mut setup = Self {
            pg: None,
            items: 0,
            rescrape: BTreeSet::new(),
            known: BTreeSet::new(),
            blocked: BTreeSet::new(),
            queue: NonZeroUsize::MIN,
            save_queue: None,
            back: NonZeroUsize::MIN,
            inflight: NonZeroUsize::MIN,
            meta_info_inflight: None,
            batch: NonZeroUsize::MIN,
            triage_batch: None,
            peers: 0,
            bug: None,
        };
        for word in words.split_whitespace() {
            let (name, value) = word.split_once('=').expect("NAME=VALUE");
            let number = || value.parse().expect("a number");
            let several = || value.split(',').map(|n| n.parse().unwrap()).collect();
            match name {
                "items" => setup.items = number(),
                "rescrape" => setup.rescrape = several(),
                "known" => setup.known = several(),
                "blocked" => setup.blocked = several(),
                "queue" => setup.queue = NonZeroUsize::new(number()).unwrap(),
                "save_queue" => setup.save_queue = NonZeroUsize::new(number()),
                "back" => setup.back = NonZeroUsize::new(number()).unwrap(),
                "inflight" => setup.inflight = NonZeroUsize::new(number()).unwrap(),
                "meta_info_inflight" => setup.meta_info_inflight = NonZeroUsize::new(number()),
                "batch" => setup.batch = NonZeroUsize::new(number()).unwrap(),
                "peers" => setup.peers = number(),
                "bug" => setup.bug = Some(value.to_owned()),
                _ => panic!("{name} is no setting"),
            }
        }
        assert!(setup.items > 0 && setup.peers > 0, "{setup:?}");
        setup
    }

    /// How many hashes a stage that asks nodes works on at once, and one that asks peers.
    fn limits(&self) -> [NonZeroUsize; 2] {
        let inflight = if self.has_bug("one-too-many") {
            self.inflight.saturating_add(1)
        } else {
            self.inflight
        };
        [inflight, self.meta_info_inflight.unwrap_or(inflight)]
    }

    fn has_bug(&self, name: &str) -> bool {
        self.bug.as_deref() == Some(name)
    }
}

/// Where a stage's requests wait until a step answers them. One that is dropped
/// before that is gone from here too.
struct Desk<K, R> {
    waiting: Arc<Mutex<Vec<Request<K, R>>>>,
}

impl<A: Send + 'static> Desk<(usize, SocketAddr), Result<A, ()>> {
    fn items(&self) -> Vec<usize> {
        self.asked().into_iter().map(|(item, _)| item).collect()
    }

    /// Replace only admission and the node's reply. Let the stage itself
    /// choose its deadline and send the result through its own queue.
    fn questions(
        self,
        items: BTreeMap<InfoHash, usize>,
        panics: bool,
    ) -> crate::node_query::Question<A> {
        Box::new(move |node, hash| {
            let (desk, item) = (self.clone(), items[&hash]);
            let answer: BoxFuture<_> = Box::pin(async move {
                let answer = desk.ask((item, node)).await;
                assert!(!panics, "on purpose");
                answer.ok()
            });
            Box::pin(std::future::ready(Ok(answer)))
        })
    }
}

struct Request<K, R> {
    number: u64,
    about: K,
    reply: oneshot::Sender<R>,
}

impl<K, R> Clone for Desk<K, R> {
    fn clone(&self) -> Self {
        Self {
            waiting: Arc::clone(&self.waiting),
        }
    }
}

impl<K, R> Default for Desk<K, R> {
    fn default() -> Self {
        Self {
            waiting: Arc::default(),
        }
    }
}

struct Leaves<K, R> {
    desk: Desk<K, R>,
    number: u64,
}

impl<K, R> Drop for Leaves<K, R> {
    fn drop(&mut self) {
        let number = self.number;
        self.desk.lock().retain(|request| request.number != number);
    }
}

impl<K, R> Desk<K, R> {
    fn lock(&self) -> MutexGuard<'_, Vec<Request<K, R>>> {
        self.waiting.lock().unwrap()
    }

    async fn ask(&self, about: K) -> R {
        static NUMBERS: AtomicU64 = AtomicU64::new(0);
        let number = NUMBERS.fetch_add(1, Ordering::Relaxed);
        let (reply, answer) = oneshot::channel();
        self.lock().push(Request {
            number,
            about,
            reply,
        });
        let _leaves = Leaves {
            desk: self.clone(),
            number,
        };
        answer.await.expect("a desk answers")
    }

    fn asked(&self) -> Vec<K>
    where
        K: Clone,
    {
        let waiting = self.lock();
        waiting
            .iter()
            .map(|request| request.about.clone())
            .collect()
    }

    /// Answers the first request that fits, if there is one.
    fn answer(&self, fits: impl Fn(&K) -> bool, answer: impl FnOnce(&K) -> R) -> bool {
        let mut waiting = self.lock();
        let Some(index) = waiting.iter().position(|request| fits(&request.about)) else {
            return false;
        };
        let Request { about, reply, .. } = waiting.remove(index);
        reply.send(answer(&about)).is_ok()
    }
}

fn info(item: usize) -> Admitted {
    let name = format!("synthetic {item}");
    let mut raw = format!(
        "d6:lengthi4096e4:name{}:{name}12:piece lengthi32768e6:pieces20:",
        name.len()
    )
    .into_bytes();
    raw.extend_from_slice(&[0; 20]);
    raw.push(b'e');
    CheckedInfo::new(Sha1::digest(&raw).into(), &raw)
        .and_then(CheckedInfo::admit)
        .expect("a torrent that may be saved")
}

/// The peer had the torrent, and nobody wants it.
fn not_wanted() -> DhtMetaInfoFailure {
    let unwanted = Unwanted {
        name: true,
        small: false,
        text: false,
    };
    DhtMetaInfoFailure::new(Reason::Unwanted(unwanted), failed("not wanted"))
}

fn hash(item: usize) -> InfoHash {
    InfoHash::from_slice(&info(item).info_hash_v1().unwrap()).unwrap()
}

fn address(port: usize) -> SocketAddr {
    SocketAddr::V4(SocketAddrV4::new(
        Ipv4Addr::new(192, 0, 2, 1),
        u16::try_from(port).unwrap(),
    ))
}

fn failed(what: &str) -> AnyError {
    what.to_owned().into()
}

/// Only the source checks record this. A question starts even if search
/// has ended already and its future will never be polled.
#[derive(Clone, Debug)]
enum SourceEvent {
    First(DhtInfoHashTriageRequest),
    Lookup(InfoHash, LookupStep),
    Direct(InfoHash),
    Saved(InfoHash),
    Started(DhtInfoHashTriageRequest),
    Silent(InfoHash),
    Reply(DhtSourceWrite, NodeId, Box<[ScrapeBloomFilter; 2]>),
    Told(KTableCommand),
    Sending(Box<DhtPersistSourceRequest>),
    Attempt(DhtSourceWrite),
    Split(DhtSourceWrite),
    Settled(bool, (u64, u64, u64)),
}

/// Observations from both sides of the lookup. Keep only the admitted
/// value at the last boundary, so observing never holds a budget share.
#[derive(Clone, Debug)]
enum LookupStep {
    Fresh,
    Node(SocketAddr),
    NoAnswer,
    List(Vec<SocketAddr>),
    ToMetadata(SocketAddr, Vec<SocketAddr>),
    Peer(SocketAddr),
    Failed,
    Expired,
    Stopped,
    Unwanted,
    Blocked,
    Accepted(Box<Admitted>),
    ToPlan(SocketAddr, Box<Admitted>),
}

type Recorded<T> = Arc<Mutex<Option<Vec<T>>>>;
type SourceEvents = Recorded<SourceEvent>;

fn record(events: &SourceEvents, event: SourceEvent) {
    if let Some(events) = events.lock().unwrap().as_mut() {
        events.push(event);
    }
}

fn lookup(events: &SourceEvents, key: InfoHash, step: impl FnOnce() -> LookupStep) {
    if let Some(events) = events.lock().unwrap().as_mut() {
        events.push(SourceEvent::Lookup(key, step()));
    }
}

/// The database: what the stages ask it, and what it has.
#[derive(Clone)]
struct Database {
    pg: Option<Writes>,
    items: BTreeMap<InfoHash, usize>,
    blocked: BTreeSet<usize>,
    /// How many of these triage asked the filter about.
    turned_away: Arc<AtomicUsize>,
    lookups: Desk<Vec<usize>, Result<Vec<DhtTorrentTriageRow>, DhtLookupError>>,
    torrent_writes: Writer,
    source_writes: Writer,
    source_events: SourceEvents,
    torrent_attempts: Recorded<Vec<InfoHash>>,
    torrents: Arc<Mutex<BTreeSet<usize>>>,
    sources: Arc<Mutex<BTreeSet<usize>>>,
}

/// What the model says becomes of a batch, or of a part of one. How often the crawler tries the same part is
/// not its business (`crawler_save.spock`), so all those tries end in the same way. If several torrents get no
/// reply, the crawler halves them, and the model is asked about each half.
#[derive(Clone, Copy)]
enum Wrote {
    Saved,
    Refused,
    Unheard,
}

#[derive(Clone, Default)]
struct Writer {
    desk: Desk<Vec<usize>, Wrote>,
    /// Those that will be tried again, each by itself in the end, and refused again.
    refused: Arc<Mutex<BTreeSet<usize>>>,
    /// So many more tries get no reply either.
    unheard: Arc<AtomicU64>,
    /// A mistake: nor does any later try of a batch in doubt. So the crawler gives up all of it, as it once did.
    gives_up_in_doubt: bool,
}

impl Writer {
    async fn write(&self, items: Vec<usize>, tries: u64) -> Result<(), SaveError> {
        let source = || Box::new(std::io::Error::other("no database"));
        let is_again = |left: u64| left.checked_sub(1);
        if (self.unheard)
            .try_update(Ordering::Relaxed, Ordering::Relaxed, is_again)
            .is_ok()
        {
            return Err(SaveError::Unknown(source()));
        }
        let is_refused = {
            let refused = self.refused.lock().unwrap();
            !items.is_empty() && items.iter().all(|item| refused.contains(item))
        };
        let wrote = if is_refused {
            Wrote::Refused
        } else {
            self.desk.ask(items.clone()).await
        };
        match wrote {
            Wrote::Saved => Ok(()),
            Wrote::Refused => {
                let mut refused = self.refused.lock().unwrap();
                match items[..] {
                    [item] => drop(refused.remove(&item)),
                    _ => refused.extend(items),
                }
                Err(SaveError::Rejected(source()))
            }
            Wrote::Unheard => {
                // Halved down to one, `n` items make `2 * n - 1` parts, and each part gets `tries`.
                let parts = match items.len() as u64 {
                    several @ 2.. if self.gives_up_in_doubt => 2 * several - 1,
                    _ => 1,
                };
                self.unheard.store(tries * parts - 1, Ordering::Relaxed);
                Err(SaveError::Unknown(source()))
            }
        }
    }
}

#[async_trait::async_trait]
impl DhtInfoHashBlockFilter for Database {
    async fn filter(&self, info_hashes: &[InfoHash]) -> Result<Vec<InfoHash>, DhtLookupError> {
        let is_blocked = |hash: &InfoHash| self.blocked.contains(&self.items[hash]);
        let (blocked, others): (Vec<_>, Vec<_>) = info_hashes.iter().copied().partition(is_blocked);
        self.turned_away.fetch_add(blocked.len(), Ordering::Relaxed);
        Ok(others)
    }
}

#[async_trait::async_trait]
impl DhtTorrentTriageLookup for Database {
    async fn lookup(
        &self,
        info_hashes: &[InfoHash],
    ) -> Result<Vec<DhtTorrentTriageRow>, DhtLookupError> {
        let items = info_hashes.iter().map(|hash| self.items[hash]).collect();
        self.lookups.ask(items).await
    }

    async fn saved_under_other_hash(
        &self,
        _: &[InfoHash],
    ) -> Result<HashSet<InfoHash>, DhtLookupError> {
        Ok(HashSet::new())
    }
}

#[async_trait::async_trait]
impl DhtInfoHashBlocker for Database {
    async fn block(&self, key: InfoHash) -> Result<(), AnyError> {
        lookup(&self.source_events, key, || LookupStep::Blocked);
        Ok(())
    }
}

#[async_trait::async_trait]
impl crate::DhtOtherNameMarker for Database {
    async fn mark_if_absent(&self, _: InfoHash, _: InfoHash) -> Result<bool, AnyError> {
        unreachable!("no torrent here has a v2 hash")
    }
}

#[async_trait::async_trait]
impl DhtTorrentV2Lookup for Database {
    async fn lookup_existing_v2(
        &self,
        _: &[[u8; 32]],
    ) -> Result<Vec<crate::DhtExistingV2Row>, DhtLookupError> {
        unreachable!("no torrent here has a v2 hash")
    }
}

// This fixture runs on a paused runtime. PostgreSQL has its own clock.
// Only a positive reply releases the batch for the real save. A cut
// before that reply cancels the request before it reaches PostgreSQL.
type Writes = (tokio::runtime::Handle, bitmagnet_db::PgPool);

fn wait_for_pg<T: Send>(
    runtime: &tokio::runtime::Handle,
    operation: impl std::future::Future<Output = T> + Send,
) -> T {
    std::thread::scope(|s| {
        s.spawn(|| runtime.block_on(operation))
            .join()
            .expect("save on the database runtime")
    })
}

#[async_trait::async_trait]
impl DhtBatchWriter<DhtTorrentWrite> for Database {
    async fn write_batch(&self, torrents: &[DhtTorrentWrite]) -> Result<Vec<InfoHash>, SaveError> {
        // The desk answers once for a part, even if the worker tries it again.
        if let Some(attempts) = self.torrent_attempts.lock().unwrap().as_mut() {
            attempts.push(torrents.iter().map(|row| row.info_hash).collect());
        }
        let items = torrents.iter().map(|row| self.items[&row.info_hash]);
        self.torrent_writes.write(items.collect(), 3).await?;
        if let Some((runtime, pool)) = &self.pg {
            let writer = crate::PgDhtTorrentBatchWriter::new(pool.clone());
            return wait_for_pg(runtime, writer.write_batch(torrents));
        }
        Ok(vec![])
    }

    async fn can_save(&self) -> bool {
        true
    }
}

#[async_trait::async_trait]
impl DhtBatchWriter<DhtSourceWrite> for Database {
    async fn write_batch(&self, rows: &[DhtSourceWrite]) -> Result<Vec<InfoHash>, SaveError> {
        let items = rows.iter().map(|row| self.items[&row.info_hash]);
        if let Some(events) = self.source_events.lock().unwrap().as_mut() {
            events.extend(rows.iter().copied().map(SourceEvent::Attempt));
        }
        let result = self.source_writes.write(items.collect(), 1).await;
        // A definite refusal of the pair makes the writer try each alone.
        if rows.len() == 2 && matches!(result, Err(SaveError::Rejected(_))) {
            if let Some(events) = self.source_events.lock().unwrap().as_mut() {
                events.extend(rows.iter().copied().map(SourceEvent::Split));
            }
        }
        result?;
        if let Some((runtime, pool)) = &self.pg {
            let writer = crate::PgDhtSourceBatchWriter::new(pool.clone());
            return wait_for_pg(runtime, writer.write_batch(rows));
        }
        Ok(vec![])
    }

    async fn can_save(&self) -> bool {
        true
    }
}

/// The peers.
#[derive(Clone)]
struct Peers {
    events: SourceEvents,
    items: BTreeMap<InfoHash, usize>,
    /// The hash, and which of its peers is asked.
    requests: Desk<(usize, usize), Result<Admitted, DhtMetaInfoFailure>>,
}

#[async_trait::async_trait]
impl DhtMetaInfoRequester for Peers {
    async fn request(
        &self,
        info_hash: InfoHash,
        peer: SocketAddr,
    ) -> Result<DhtHeldInfo, DhtMetaInfoFailure> {
        lookup(&self.events, info_hash, || LookupStep::Peer(peer));
        let index = usize::from(peer.port()) - 1;
        let answer = self.requests.ask((self.items[&info_hash], index)).await;
        lookup(&self.events, info_hash, || match &answer {
            Ok(info) => LookupStep::Accepted(Box::new(info.clone())),
            Err(e) if matches!(e.reason(), Reason::Unwanted(_)) => LookupStep::Unwanted,
            Err(_) => LookupStep::Failed,
        });
        answer.map(DhtHeldInfo::from)
    }
}

/// The two ends of the pipeline that the maintenance has.
struct Maintenance {
    hashes: DhtInfoHashTriageInput,
    way_back: DhtDiscoveryReceiver,
}

struct Crawler {
    setup: Setup,
    /// Dropped last, so that nothing runs without it.
    database: Database,
    get_peers: Desk<(usize, SocketAddr), Result<GetPeersResult, ()>>,
    scrapes: Desk<(usize, SocketAddr), Result<GetPeersScrapeResult, ()>>,
    peers: Peers,
    maintenance: Arc<Mutex<Option<Maintenance>>>,
    offered: BTreeSet<usize>,
    taken_back: u64,
    way_back: DhtDiscoveryStatsHandle,
    first_queue: bitmagnet_dht::queue::QueueLength,
    stats: DhtCrawlerDownstreamStatsHandle,
    over: Arc<Mutex<BTreeSet<&'static str>>>,
    lifecycle: DhtCrawlerPipelineLifecycleHandle,
    /// What can make the crawler stop. The first that does is the trigger.
    triggers: BTreeMap<&'static str, oneshot::Sender<()>>,
    trigger: Option<DhtCrawlerPipelineTrigger>,
    supervisor: Option<JoinHandle<DhtCrawlerPipelineExit>>,
    /// The supervisor has started the clock of its stop.
    clock_runs: Arc<AtomicBool>,
    time_is_up: Option<oneshot::Sender<()>>,
    /// The time for the stop was up.
    is_cut_off: bool,
    /// How the supervisor ended.
    exit: Option<Result<DhtCrawlerPipelineExit, JoinError>>,
    runtime: Runtime,
}

/// Notes that a stage has ended by itself.
fn noting<T: Send + 'static>(
    over: &Arc<Mutex<BTreeSet<&'static str>>>,
    stage: &'static str,
    future: impl Future<Output = T> + Send + 'static,
) -> BoxFuture<T> {
    let over = Arc::clone(over);
    Box::pin(async move {
        let exit = future.await;
        over.lock().unwrap().insert(stage);
        exit
    })
}

impl Crawler {
    fn start(setup: Setup) -> Self {
        let crawler = Self::starting(setup, Box::pin(async { true }));
        assert_eq!(
            crawler.lifecycle.snapshot(),
            DhtCrawlerPipelineLifecycle::Ready
        );
        crawler
    }

    /// The maintenance decides when its children have all started.
    #[allow(clippy::too_many_lines)]
    fn starting(setup: Setup, started: BoxFuture<bool>) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let guard = runtime.enter();

        let items: BTreeMap<_, _> = (0..setup.items).map(|item| (hash(item), item)).collect();
        let database = Database {
            pg: setup.pg.clone(),
            items: items.clone(),
            blocked: setup.blocked.clone(),
            turned_away: Arc::default(),
            lookups: Desk::default(),
            torrent_writes: Writer {
                gives_up_in_doubt: setup.has_bug("gives-up-in-doubt"),
                ..Writer::default()
            },
            source_writes: Writer::default(),
            source_events: Arc::default(),
            torrent_attempts: Arc::default(),
            torrents: Arc::default(),
            sources: Arc::default(),
        };
        let peers = Peers {
            events: Arc::clone(&database.source_events),
            items: items.clone(),
            requests: Desk::default(),
        };
        let shared = Arc::new(database.clone());
        let asked = Arc::new(peers.clone());
        let get_peers_desk = Desk::default();
        let scrape_desk = Desk::default();

        let [inflight, meta_info_inflight] = setup.limits();
        let save_queue = setup.save_queue.unwrap_or(setup.queue);
        let (root, triage_receiver) = dht_info_hash_triage_channel(setup.queue);
        let first_queue = triage_receiver.length();
        let (get_peers_input, get_peers_receiver) =
            dht_get_peers_channel_with_capacity(setup.queue);
        let (meta_info_input, meta_info_receiver) =
            dht_request_meta_info_channel_with_capacity(setup.queue);
        let (torrent_input, torrent_receiver) =
            dht_persist_torrent_channel_with_capacity(save_queue);
        let (scrape_input, scrape_receiver) = dht_scrape_channel_with_capacity(setup.queue);
        let (source_input, source_receiver) = dht_persist_source_channel_with_capacity(save_queue);
        let (discovery, way_back) = dht_discovery_channel(setup.back);
        let way_back_stats = discovery.stats_handle();
        let (search, search_end) = Search::new();
        let search = if setup.has_bug("asks-on") {
            Search::without_end()
        } else {
            search
        };
        let table = KTable::new(NodeId::from(*hash(setup.items).as_bytes()));

        let (triage, triage_stats) = DhtInfoHashTriageWorker::with_config(
            triage_receiver,
            get_peers_input,
            scrape_input.clone(),
            shared.clone(),
            shared.clone(),
            Arc::new(SystemDhtInfoHashTriageClock),
            DhtInfoHashTriageConfig {
                batch_limit: setup.triage_batch.unwrap_or(setup.batch),
                batch_interval: BATCH_INTERVAL,
                ..DhtInfoHashTriageConfig::default()
            },
        );
        let get_peers_stats = DhtGetPeersWorkerStatsHandle::default();
        let mut get_peers = DhtGetPeersWorkerCore::new(
            get_peers_receiver,
            table.clone(),
            meta_info_input,
            discovery.clone(),
            inflight,
            get_peers_stats.clone(),
        )
        .searching(search.clone());
        let (request_meta_info, meta_info_stats) = DhtRequestMetaInfoWorker::with_config(
            meta_info_receiver,
            torrent_input,
            asked,
            shared.clone(),
            DhtRequestMetaInfoWorkerConfig {
                max_inflight: meta_info_inflight,
            },
        );
        let request_meta_info = request_meta_info.searching(search.clone());
        let (persist_torrent, torrent_stats) = DhtPersistTorrentWorker::with_config(
            torrent_receiver,
            scrape_input,
            DhtOtherNameBlocker::new(shared.clone(), shared.clone()),
            shared.clone(),
            shared.clone(),
            DhtPersistTorrentWorkerConfig {
                batch_limit: setup.batch,
                batch_interval: BATCH_INTERVAL,
                pause: Duration::ZERO,
                ..DhtPersistTorrentWorkerConfig::default()
            },
        );
        let received = Arc::clone(&database.source_events);
        let persist_torrent = persist_torrent.before_plan(Box::new(move |request| {
            lookup(&received, request.info_hash, || {
                LookupStep::ToPlan(
                    request.source_node_addr,
                    Box::new(Admitted::clone(&request.meta_info)),
                )
            });
        }));
        let scrape_stats = DhtScrapeWorkerStatsHandle::default();
        let mut scrape = DhtScrapeWorkerCore::new(
            scrape_receiver,
            table,
            source_input,
            discovery,
            inflight,
            scrape_stats.clone(),
        )
        .searching(search);
        let (persist_source, source_stats) = DhtPersistSourceWorker::with_config(
            source_receiver,
            shared,
            DhtPersistSourceWorkerConfig {
                batch_limit: setup.batch,
                batch_interval: BATCH_INTERVAL,
                pause: Duration::ZERO,
            },
        );

        let (time_is_up, is_up) = oneshot::channel::<()>();
        let clock_runs = Arc::new(AtomicBool::new(false));
        let mut triggers = BTreeMap::new();
        let mut comes = |trigger| {
            let (sender, comes) = oneshot::channel::<()>();
            triggers.insert(trigger, sender);
            async {
                let _ = comes.await;
            }
        };
        let (signal, network_ends) = (comes("Signal"), comes("Network"));
        let maintenance_ends = comes("Maintenance");
        let maintenance = Arc::new(Mutex::new(Some(Maintenance {
            hashes: root.clone(),
            way_back,
        })));
        let over = Arc::new(Mutex::new(BTreeSet::new()));
        let factories = PipelineFactories {
            runtime: Box::new(|stop| {
                Box::pin(async {
                    tokio::select! {
                        () = wait_for_stop(stop) => {}
                        () = network_ends => {}
                    }
                    Ok(DhtRuntimeExit::Shutdown)
                })
            }),
            maintenance: Box::new({
                let ends = Arc::clone(&maintenance);
                let waits = setup.has_bug("maintenance-waits");
                move |stop| MaintenanceRun {
                    future: Box::pin(async move {
                        tokio::select! {
                            () = wait_for_stop(stop) => {}
                            () = maintenance_ends => {}
                        }
                        let ends = ends.lock().unwrap().take();
                        if let (true, Some(mut ends)) = (waits, ends) {
                            // For all that could send it a node.
                            while ends.way_back.recv().await.is_some() {}
                        }
                        DhtCrawlerMaintenanceSupervisorExit::ShutdownBeforeStart
                    }),
                    started,
                    stopping: Box::pin(std::future::pending()),
                }
            }),
            root_drop: Box::new(move || drop(root)),
            search_end,
            stop_clock: Box::new({
                let clock_runs = Arc::clone(&clock_runs);
                let by_itself = !setup.has_bug("only-a-signal-starts-the-clock");
                move || {
                    clock_runs.fetch_or(by_itself, Ordering::Relaxed);
                    Box::pin(async {
                        let _ = is_up.await;
                    })
                }
            }),
            triage: Box::new({
                let over = Arc::clone(&over);
                move |stop| noting(&over, STAGES[0], triage.run(stop))
            }),
            get_peers: Box::new({
                let over = Arc::clone(&over);
                let question = get_peers_desk
                    .clone()
                    .questions(items.clone(), setup.has_bug("get-peers-panics"));
                let asks = Arc::clone(&database.source_events);
                let sends = Arc::clone(&asks);
                move |stop| {
                    noting(&over, STAGES[1], async move {
                        get_peers
                            .run_asking(
                                stop,
                                Box::new(move |node, key| {
                                    lookup(&asks, key, || LookupStep::Node(node));
                                    question(node, key)
                                }),
                                Box::new(move |request| {
                                    lookup(&sends, request.info_hash, || {
                                        LookupStep::ToMetadata(
                                            request.source_node_addr,
                                            request.peers,
                                        )
                                    });
                                    Box::pin(std::future::ready(()))
                                }),
                            )
                            .await
                    })
                }
            }),
            request_meta_info: Box::new({
                let over = Arc::clone(&over);
                move |stop| noting(&over, STAGES[2], request_meta_info.run(stop))
            }),
            persist_torrent: Box::new({
                let over = Arc::clone(&over);
                move |stop| noting(&over, STAGES[3], persist_torrent.run(stop))
            }),
            scrape: Box::new({
                let over = Arc::clone(&over);
                let question = scrape_desk
                    .clone()
                    .questions(items, setup.has_bug("scrape-panics"));
                let starts = Arc::clone(&database.source_events);
                let told = Arc::clone(&starts);
                let sends = Arc::clone(&starts);
                let probes = crate::node_query::Probes {
                    told_table: Some(Box::new(move |command| {
                        record(&told, SourceEvent::Told(command.clone()));
                    })),
                    ..Default::default()
                };
                move |stop| {
                    noting(&over, STAGES[4], async move {
                        scrape
                            .run_asking(
                                stop,
                                Box::new(move |source_node_addr, info_hash| {
                                    record(
                                        &starts,
                                        SourceEvent::Started(DhtInfoHashTriageRequest {
                                            info_hash,
                                            source_node_addr,
                                        }),
                                    );
                                    question(source_node_addr, info_hash)
                                }),
                                probes,
                                Box::new(move |request| {
                                    record(&sends, SourceEvent::Sending(Box::new(request)));
                                    Box::pin(std::future::ready(()))
                                }),
                            )
                            .await
                    })
                }
            }),
            persist_source: Box::new({
                let over = Arc::clone(&over);
                move |stop| noting(&over, STAGES[5], persist_source.run(stop))
            }),
        };

        let (publisher, lifecycle) = DhtCrawlerPipelineLifecycleHandle::channel();
        let supervisor = runtime.spawn(run_with_factories_and_lifecycle(
            signal, factories, publisher,
        ));
        drop(guard);

        let mut crawler = Self {
            setup,
            database,
            get_peers: get_peers_desk,
            scrapes: scrape_desk,
            peers,
            maintenance,
            offered: BTreeSet::new(),
            taken_back: 0,
            way_back: way_back_stats,
            first_queue,
            stats: DhtCrawlerDownstreamStatsHandle {
                triage: triage_stats,
                get_peers: get_peers_stats,
                request_meta_info: meta_info_stats,
                scrape: scrape_stats,
                persist_torrent: torrent_stats,
                persist_source: source_stats,
                budget: Budget::new(HELD_LIMIT),
                block_filter: Default::default(),
                info_checks: Default::default(),
                second_tries: None,
                peers_not_asked: NotAsked::new(&DhtOutboundRateLimiter::new(), &Door::default()),
            },
            over,
            lifecycle,
            triggers,
            trigger: None,
            clock_runs,
            time_is_up: Some(time_is_up),
            is_cut_off: false,
            supervisor: Some(supervisor),
            exit: None,
            runtime,
        };
        crawler.settle();
        crawler
    }

    /// Lets the stages run until all of them wait for something from outside.
    fn settle(&mut self) {
        let mut before = self.state();
        let mut same = 0;
        for _ in 0..10_000 {
            self.runtime.block_on(tokio::task::yield_now());
            if self
                .supervisor
                .as_ref()
                .is_some_and(JoinHandle::is_finished)
            {
                let supervisor = self.supervisor.take().unwrap();
                let exit = self.runtime.block_on(supervisor);
                assert!(
                    match &exit {
                        Ok(exit) => self.has_ended_well(exit),
                        Err(error) => error.is_cancelled(),
                    },
                    "{exit:?}"
                );
                self.exit = Some(exit);
            }
            let now = self.state();
            same = if now == before { same + 1 } else { 0 };
            if same == 20 {
                if let Some(events) = self.database.source_events.lock().unwrap().as_mut() {
                    events.push(SourceEvent::Settled(
                        self.is_stopped(),
                        self.stats.scrape.endings(),
                    ));
                }
                return;
            }
            before = now;
        }
        panic!("the stages never wait: {before}");
    }

    fn has_ended_well(&self, exit: &DhtCrawlerPipelineExit) -> bool {
        let DhtCrawlerPipelineExit::Completed(completed) = exit else {
            return false;
        };
        let is_from_outside = self.trigger == Some(DhtCrawlerPipelineTrigger::ExternalShutdown);
        self.trigger == Some(completed.first_trigger)
            && (self.is_cut_off || !is_from_outside || exit.is_clean_external_shutdown())
    }

    fn is_stopped(&self) -> bool {
        self.lifecycle.snapshot() != DhtCrawlerPipelineLifecycle::Ready
    }

    /// Takes the step if there is one to take, and lets the stages run.
    fn attempt(&mut self, action: &str, args: &[Value]) -> bool {
        let before = self.state();
        let took = self.step(action, args);
        self.settle();
        // Where no timer runs, more time changes nothing.
        took && (action != "time_passes" || self.state() != before)
    }

    /// Whether the crawler could take the step.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        let item = |n: usize| usize::try_from(args[n].as_u64().unwrap()).unwrap();
        let yes = |n: usize| args[n].as_bool().unwrap();
        let word = |n: usize| args[n].as_str().unwrap();
        match action {
            "offer" => self.offer(item(0)),
            "looked_up" => self.looked_up(yes(0)),
            "answered" => self.answered(word(0), item(1), yes(2), yes(3)),
            "no_answer" => match word(0) {
                "GetPeers" => self.get_peers.answer(
                    |(i, _)| *i == item(1),
                    |(i, _)| {
                        lookup(&self.database.source_events, hash(*i), || {
                            LookupStep::NoAnswer
                        });
                        Err(())
                    },
                ),
                "Scrape" => self.scrapes.answer(
                    |(i, _)| *i == item(1),
                    |(i, _)| {
                        record(&self.database.source_events, SourceEvent::Silent(hash(*i)));
                        Err(())
                    },
                ),
                _ => false,
            },
            "got_torrent" => self.peers.requests.answer(
                |(i, _)| *i == item(0),
                |(i, _)| {
                    if yes(1) {
                        Err(not_wanted())
                    } else {
                        Ok(info(*i))
                    }
                },
            ),
            "peer_failed" => self.peers.requests.answer(
                |(i, _)| *i == item(0),
                |_| Err(DhtMetaInfoFailure::of_peer(failed("no such torrent"))),
            ),
            // Several torrents without a reply are a step of their own.
            "wrote" => {
                let halves = word(0) == "SaveTorrent" && word(1) == "Unheard";
                !(halves && self.torrents_asked_about() > 1) && self.wrote(word(0), word(1))
            }
            "halves" => self.torrents_asked_about() > 1 && self.wrote("SaveTorrent", "Unheard"),
            "time_passes" => {
                if self.is_cut_off {
                    return false;
                }
                self.runtime.block_on(tokio::time::advance(BATCH_INTERVAL));
                true
            }
            "five_minutes_pass" => {
                if self.peers.requests.asked().is_empty() {
                    return false;
                }
                self.interrupt_peers(LookupStep::Expired);
                let minutes = tokio::time::advance(TIME_FOR_ONE_HASH);
                self.runtime.block_on(minutes);
                true
            }
            "took_a_node" => {
                let took = self
                    .maintenance
                    .lock()
                    .unwrap()
                    .as_mut()
                    .is_some_and(|ends| ends.way_back.try_recv().is_ok());
                self.taken_back += u64::from(took);
                took
            }
            "stop" => self.stop(word(0)),
            "cut" => match &self.supervisor {
                Some(supervisor) if self.clock_runs.load(Ordering::Relaxed) && !self.is_cut_off => {
                    self.is_cut_off = true;
                    if self.setup.has_bug("drops-the-crawler") {
                        supervisor.abort();
                    } else {
                        let time_is_up = self.time_is_up.take().unwrap();
                        time_is_up.send(()).unwrap();
                    }
                    true
                }
                _ => false,
            },
            _ => panic!("{action} is no step"),
        }
    }

    /// The paused runtime cannot start another request between reading
    /// the peer desk and ending the search or advancing its deadline.
    fn interrupt_peers(&self, reason: LookupStep) {
        for (i, _) in self.peers.requests.asked() {
            lookup(&self.database.source_events, hash(i), || reason.clone());
        }
    }

    fn stop(&mut self, trigger: &str) -> bool {
        if self.trigger.is_some() {
            return false;
        }
        self.interrupt_peers(LookupStep::Stopped);
        self.trigger = Some(match trigger {
            "Signal" => DhtCrawlerPipelineTrigger::ExternalShutdown,
            "Network" => DhtCrawlerPipelineTrigger::Runtime,
            "Maintenance" => DhtCrawlerPipelineTrigger::Maintenance,
            _ => panic!("{trigger} is no trigger"),
        });
        if trigger == "Signal" && self.setup.has_bug("only-a-signal-starts-the-clock") {
            self.clock_runs.store(true, Ordering::Relaxed);
        }
        self.triggers.remove(trigger).unwrap().send(()).is_ok()
    }

    fn offer(&mut self, item: usize) -> bool {
        !self.offered.contains(&item) && self.admit(item, address(1_000 + item))
    }

    fn admit(&mut self, item: usize, source_node_addr: SocketAddr) -> bool {
        if self.setup.has_bug("refuses-everything") {
            return false;
        }
        let ends = self.maintenance.lock().unwrap();
        let Some(ends) = ends.as_ref() else {
            return false;
        };
        let request = DhtInfoHashTriageRequest {
            info_hash: hash(item),
            source_node_addr,
        };
        let took = self.runtime.block_on(async {
            let mut send = std::pin::pin!(ends.hashes.send(request));
            poll_fn(|context| {
                Poll::Ready(matches!(send.as_mut().poll(context), Poll::Ready(Ok(_))))
            })
            .await
        });
        if took && self.offered.insert(item) {
            record(&self.database.source_events, SourceEvent::First(request));
        }
        took
    }

    fn looked_up(&self, well: bool) -> bool {
        let row = |item: &usize| {
            let rescrape = self.setup.rescrape.contains(item);
            let known = self.setup.known.contains(item) || self.setup.has_bug("knows-everything");
            if !known {
                let key = hash(*item);
                let events = &self.database.source_events;
                if rescrape {
                    record(events, SourceEvent::Direct(key));
                } else {
                    lookup(events, key, || LookupStep::Fresh);
                }
            }
            (rescrape || known).then(|| DhtTorrentTriageRow {
                info_hash: hash(*item),
                files_status: FilesStatus::Single,
                files_count: None,
                dht_seeders: known.then_some(1),
                dht_leechers: known.then_some(1),
                dht_updated_at_unix_micros: known.then_some(i64::MAX),
            })
        };
        self.database.lookups.answer(
            |_| true,
            |items| {
                if well {
                    Ok(items.iter().filter_map(row).collect())
                } else {
                    // Without an answer it would ask again, which is no step of the model.
                    Err(DhtLookupError::unusable(failed("no rows")))
                }
            },
        )
    }

    fn counts(&self, item: usize, id: NodeId) -> [ScrapeBloomFilter; 2] {
        let mut events = self.database.source_events.lock().unwrap();
        let Some(events) = events.as_mut() else {
            return [ScrapeBloomFilter::EMPTY; 2];
        };
        // A real zero reply on the direct route. Up to 16, two bits per
        // unit give a BEP-33 estimate rounding to exactly the chosen value.
        let i = u32::try_from(item).unwrap();
        let [seeders, leechers] = if self.setup.rescrape.contains(&item) {
            [0, 0]
        } else {
            [i + 1, i + 9]
        };
        let counts = DhtSourceWrite {
            info_hash: hash(item),
            seeders,
            leechers,
        };
        let raw = [seeders, leechers].map(|count| {
            assert!(count <= 16);
            let mut bits = [0; 256];
            bits[..count as usize].fill(3);
            ScrapeBloomFilter::from(bits)
        });
        events.push(SourceEvent::Reply(counts, id, Box::new(raw)));
        raw
    }

    fn answered(&self, stage: &str, item: usize, peers: bool, nodes: bool) -> bool {
        let node = |port| RoutingNode {
            id: NodeId::from(*hash(self.setup.items + 1).as_bytes()),
            addr: address(port),
        };
        let nodes = Vec::from_iter(nodes.then(|| node(2_000 + item)));
        let id = NodeId::from(*hash(self.setup.items + 2).as_bytes());
        match stage {
            "GetPeers" => self.get_peers.answer(
                |(i, _)| *i == item,
                |_| {
                    let mut values: Vec<_> = (0..self.setup.peers)
                        .filter(|_| peers)
                        .map(|peer| address(peer + 1))
                        .collect();
                    // Spock sees the peer index in the port. Distinct
                    // addresses also expose a list taken from another hash.
                    if let Some(events) = self.database.source_events.lock().unwrap().as_mut() {
                        for (i, peer) in values.iter_mut().enumerate() {
                            let host = u8::try_from(1 + item * self.setup.peers + i).unwrap();
                            peer.set_ip(Ipv4Addr::new(198, 51, 100, host).into());
                        }
                        events.push(SourceEvent::Lookup(
                            hash(item),
                            LookupStep::List(values.clone()),
                        ));
                    }
                    Ok(GetPeersResult { id, values, nodes })
                },
            ),
            "Scrape" if peers => self.scrapes.answer(
                |(i, _)| *i == item,
                |_| {
                    let [seeders_bloom, peers_bloom] = self.counts(item, id);
                    Ok(GetPeersScrapeResult {
                        id,
                        values: Vec::new(),
                        nodes,
                        peers_bloom,
                        seeders_bloom,
                    })
                },
            ),
            _ => false,
        }
    }

    fn torrents_asked_about(&self) -> usize {
        self.database.torrent_writes.desk.asked().concat().len()
    }

    fn wrote(&self, stage: &str, answer: &str) -> bool {
        let wrote = match answer {
            "Saved" => Wrote::Saved,
            "Refused" => Wrote::Refused,
            "Unheard" => Wrote::Unheard,
            _ => panic!("{answer} is no answer"),
        };
        let (writer, table) = match stage {
            "SaveTorrent" => (&self.database.torrent_writes, &self.database.torrents),
            "SaveSource" => (&self.database.source_writes, &self.database.sources),
            _ => return false,
        };
        writer.desk.answer(
            |_| true,
            |items| {
                // An unheard commit also updates the test database, but
                // only a positive acknowledgement licenses a new scrape.
                if stage == "SaveTorrent" && matches!(wrote, Wrote::Saved) {
                    if let Some(events) = self.database.source_events.lock().unwrap().as_mut() {
                        events.extend(items.iter().map(|&i| SourceEvent::Saved(hash(i))));
                    }
                }
                if !matches!(wrote, Wrote::Refused) {
                    table.lock().unwrap().extend(items);
                }
                wrote
            },
        )
    }

    /// What the places of each stage do. Each of them does one thing, at every moment.
    fn places(&self) -> [DhtCrawlerStagePlaces; 6] {
        let [asks_nodes, asks_peers] = self.setup.limits().map(NonZeroUsize::get);
        let limits = [1, asks_nodes, asks_peers, 1, asks_nodes, 1];
        let places = self.stats.places().by_stage();
        for ((stage, places), limit) in places.iter().zip(limits) {
            // The questions here have no limit.
            assert_eq!(places.held_back, 0, "{stage}");
            assert_eq!(places.all(), limit as u64, "{stage}: {places:?}");
        }
        places.map(|(_, places)| places)
    }

    /// The model's fields that can be seen from outside the stages.
    fn state(&self) -> Value {
        let triage = self.stats.triage.snapshot();
        let get_peers = self.stats.get_peers.snapshot();
        let meta_info = self.stats.request_meta_info.snapshot();
        let torrent = self.stats.persist_torrent.snapshot();
        let scrape = self.stats.scrape.snapshot();
        let source = self.stats.persist_source.snapshot();
        let by_stage = |values: [Value; 6]| -> Value {
            STAGES
                .iter()
                .zip(values)
                .map(|(stage, value)| json!([stage, value]))
                .collect()
        };
        let sorted = |mut items: Vec<usize>| {
            items.sort_unstable();
            json!(items)
        };
        let requests = self.peers.requests.asked();
        let way_back = self.way_back.snapshot();
        let is_stopped = self.is_stopped();
        let places = self.places();
        json!({
            "asks": by_stage([
                sorted(self.database.lookups.asked().concat()),
                sorted(self.get_peers.items()),
                sorted(requests.iter().map(|(item, _)| *item).collect()),
                sorted(self.database.torrent_writes.desk.asked().concat()),
                sorted(self.scrapes.items()),
                sorted(self.database.source_writes.desk.asked().concat()),
            ]),
            "failed_peers": requests
                .iter()
                .collect::<BTreeSet<_>>()
                .iter()
                .map(|(item, peer)| json!([item, peer]))
                .collect::<Value>(),
            // The maintenance's end of the way back is gone after a stop, with what was in it.
            "back": if is_stopped { 0 } else { way_back.queued - self.taken_back },
            "returned": get_peers.recursive_nodes_queued + scrape.recursive_nodes_queued,
            "not_returned": get_peers.recursive_nodes_closed_dropped
                + get_peers.recursive_nodes_timed_out_dropped
                + get_peers.recursive_nodes_full_dropped
                + scrape.recursive_nodes_closed_dropped
                + scrape.recursive_nodes_timed_out_dropped
                + scrape.recursive_nodes_full_dropped,
            "offered": self.offered,
            "sent": by_stage([
                json!(self.offered.len()),
                json!(triage.new),
                json!(get_peers.meta_info_queued),
                json!(meta_info.persist_queued),
                json!(triage.scraped + torrent.scrape_sent),
                json!(scrape.persist_source_queued),
            ]),
            "taken": by_stage([
                json!(triage.dequeued + triage.shutdown_queued_dropped),
                json!(get_peers.dequeued + get_peers.shutdown_queued_dropped),
                json!(meta_info.dequeued + meta_info.shutdown_queued_dropped),
                json!(torrent.dequeued + torrent.shutdown_queued_dropped),
                json!(scrape.dequeued + scrape.shutdown_queued_dropped),
                json!(source.dequeued + source.shutdown_queued_dropped),
            ]),
            // When the time is up, all stages end at once. Then it is chance whether one
            // that waits for room finds the next queue closed, or is dropped before.
            "dropped": by_stage([
                json!(triage.shutdown_queued_dropped
                    + triage.shutdown_batch_dropped
                    + triage.route_closed_dropped),
                json!(get_peers.queries_stopped
                    + get_peers.shutdown_queued_dropped
                    + get_peers.shutdown_tasks_cancelled
                    + get_peers.meta_info_closed_dropped),
                json!(meta_info.stopped
                    + meta_info.shutdown_queued_dropped
                    + meta_info.shutdown_tasks_cancelled
                    + meta_info.persist_closed_dropped),
                json!(torrent.shutdown_queued_dropped
                    + torrent.shutdown_preplan_dropped
                    + torrent.shutdown_scrape_abandoned
                    + torrent.scrape_send_failures),
                json!(scrape.queries_stopped
                    + scrape.shutdown_queued_dropped
                    + scrape.shutdown_tasks_cancelled
                    + scrape.persist_source_closed_dropped),
                json!(source.shutdown_queued_dropped + source.shutdown_batch_dropped),
            ]),
            "unsure": by_stage([
                json!(0),
                json!(0),
                json!(0),
                json!(torrent.shutdown_write_abandoned),
                json!(0),
                json!(source.shutdown_write_abandoned),
            ]),
            "ended": [
                ["IsKnown", triage.known],
                ["IsBlocked", triage.blocked],
                ["NotLookedUp", triage.lookup_failure_dropped],
                ["NoNode", get_peers.queries_failed + get_peers.queries_not_sent],
                ["NoPeers", get_peers.responses_without_peers],
                ["NoInfo", meta_info.all_peers_failed + meta_info.refused],
                ["OutOfTime", meta_info.out_of_time],
                ["IsBanned", meta_info.banned],
                ["TorrentRefused", torrent.writer_rejected_projected],
                ["TorrentUnheard", torrent.writer_outcome_unknown_projected],
                ["NotScraped", scrape.queries_failed + scrape.queries_not_sent],
                ["SourceSaved", source.sources_persisted],
                ["SourceRefused", source.writer_rejected_sources],
                ["SourceUnheard", source.writer_outcome_unknown_sources],
            ],
            "routed": [
                ["New", triage.new],
                ["Scraped", triage.scraped],
                ["Known", triage.known],
                ["Blocked", triage.blocked],
            ],
            "working": by_stage(places.map(|places| json!(places.working))),
            "handing_on": by_stage(places.map(|places| json!(places.handing_on))),
            "saved": torrent.projected_persisted,
            "torrents": *self.database.torrents.lock().unwrap(),
            "sources": *self.database.sources.lock().unwrap(),
            "stopped": is_stopped,
            "over": *self.over.lock().unwrap(),
            "clock_runs": self.clock_runs.load(Ordering::Relaxed),
            "cut_off": self.is_cut_off,
        })
    }
}

/// The steps by hand, for a history that a random run seldom takes.
impl Crawler {
    fn takes(&mut self, action: &str, args: Value) {
        assert!(
            self.step(action, args.as_array().unwrap()),
            "{action} {args}: {}",
            self.state()
        );
        self.settle();
    }

    fn asks(&self, stage: &str) -> Value {
        by_name(&self.state()["asks"], stage)
    }

    fn snapshot(&self) -> DhtCrawlerPipelineDownstreamObservabilitySnapshot {
        DhtCrawlerPipelineDownstreamObservabilitySnapshot {
            triage: self.stats.triage.snapshot(),
            get_peers: self.stats.get_peers.snapshot(),
            request_meta_info: self.stats.request_meta_info.snapshot(),
            persist_torrent: self.stats.persist_torrent.snapshot(),
            scrape: self.stats.scrape.snapshot(),
            persist_source: self.stats.persist_source.snapshot(),
            budget: self.stats.budget.stats(),
            block_filter: self.stats.block_filter.snapshot(),
            peers_not_asked: self.stats.peers_not_asked.snapshot(),
            places: self.stats.places(),
        }
    }
}

/// The value of `stage` in one of the reply's lists of pairs.
fn by_name(pairs: &Value, stage: &str) -> Value {
    let pairs = pairs.as_array().unwrap();
    pairs.iter().find(|pair| pair[0] == stage).unwrap()[1].clone()
}

fn crawler_asking_about_two_hashes() -> Crawler {
    let mut crawler = Crawler::start(Setup::parse(
        "items=2 queue=2 back=2 inflight=2 batch=2 peers=1",
    ));
    crawler.takes("offer", json!([0]));
    crawler.takes("offer", json!([1]));
    crawler.takes("looked_up", json!([true]));
    for item in [0, 1] {
        crawler.takes("answered", json!(["GetPeers", item, true, false]));
    }
    assert_eq!(crawler.asks("MetaInfo"), json!([0, 1]));
    crawler
}

#[test]
fn a_lookup_that_runs_out_of_time_has_its_own_count() {
    let mut crawler = crawler_asking_about_two_hashes();
    crawler.takes("peer_failed", json!([0]));
    assert_eq!(crawler.asks("MetaInfo"), json!([1]));
    let state = crawler.state();
    assert_eq!(by_name(&state["ended"], "NoInfo"), 1);
    assert_eq!(by_name(&state["ended"], "OutOfTime"), 0);

    crawler.takes("five_minutes_pass", json!([]));
    assert_eq!(crawler.asks("MetaInfo"), json!([]));
    let state = crawler.state();
    assert_eq!(
        by_name(&state["ended"], "OutOfTime"),
        1,
        "the second hash ran out of time"
    );
    assert_eq!(by_name(&state["ended"], "NoInfo"), 1);
}

/// Two hashes, with room for two. A peer has given the torrent of the first.
fn crawler_with_one_torrent_in_a_batch_of_two() -> Crawler {
    let mut crawler = crawler_asking_about_two_hashes();
    crawler.takes("got_torrent", json!([0, false]));
    assert_eq!(by_name(&crawler.state()["taken"], "SaveTorrent"), 1);
    assert_eq!(
        crawler.asks("SaveTorrent"),
        json!([]),
        "the batch is not full"
    );
    crawler
}

#[test]
fn a_batch_that_is_not_full_is_saved_when_its_timer_ends() {
    let mut crawler = crawler_with_one_torrent_in_a_batch_of_two();
    crawler.takes("time_passes", json!([]));
    assert_eq!(crawler.asks("SaveTorrent"), json!([0]));
    crawler.takes("wrote", json!(["SaveTorrent", "Saved"]));
    assert_eq!(crawler.state()["torrents"], json!([0]));
}

#[test]
fn a_stop_saves_a_torrent_that_a_peer_gave() {
    let mut crawler = crawler_with_one_torrent_in_a_batch_of_two();
    crawler.takes("stop", json!(["Signal"]));
    assert_eq!(crawler.asks("MetaInfo"), json!([]), "no peer is asked");
    assert_eq!(crawler.asks("SaveTorrent"), json!([0]), "not a timer later");
    crawler.takes("wrote", json!(["SaveTorrent", "Saved"]));
    let state = crawler.state();
    assert_eq!(state["torrents"], json!([0]));
    assert!(crawler.exit.is_some(), "the crawler has ended");
    // The peer of the second hash, and the scrape of the first.
    for (stage, dropped) in STAGES.into_iter().zip([0, 0, 1, 0, 1, 0]) {
        assert_eq!(by_name(&state["dropped"], stage), dropped, "{stage}");
    }
}

/// A terminal unknown stays in the worker's counts. Only a save interrupted by
/// the stop belongs in the drain report.
/// In particular the source pair has one outcome, even though it has two items.
#[test]
fn only_unfinished_parts_count_against_the_drain() {
    for ended in [2, 1, 0] {
        for source_ended in [true, false] {
            let mut crawler = Crawler::start(Setup::parse("items=4 inflight=2 batch=2 peers=2"));
            for pair in [[0, 1], [2, 3]] {
                for item in pair {
                    crawler.takes("offer", json!([item]));
                }
                crawler.takes("looked_up", json!([true]));
                for item in pair {
                    crawler.takes("answered", json!(["GetPeers", item, true, false]));
                    crawler.takes("got_torrent", json!([item, false]));
                }
                assert_eq!(crawler.asks("SaveTorrent"), json!(pair));
                if pair == [0, 1] {
                    crawler.takes("wrote", json!(["SaveTorrent", "Saved"]));
                    for item in pair {
                        crawler.takes("answered", json!(["Scrape", item, true, false]));
                    }
                }
            }

            // The first pair's sources and the second pair of torrents are at the writers.
            assert_eq!(crawler.asks("SaveSource"), json!([0, 1]));
            crawler.takes("halves", json!([]));
            crawler.takes("stop", json!(["Signal"]));
            for item in 2..2 + ended {
                assert_eq!(crawler.asks("SaveTorrent"), json!([item]));
                crawler.takes("wrote", json!(["SaveTorrent", "Unheard"]));
            }
            if source_ended {
                crawler.takes("wrote", json!(["SaveSource", "Unheard"]));
            }

            let rest = if ended < 2 { vec![2 + ended] } else { vec![] };
            let pair = if source_ended { vec![] } else { vec![0, 1] };
            assert_eq!(crawler.asks("SaveTorrent"), json!(rest), "pending torrent");
            assert_eq!(crawler.asks("SaveSource"), json!(pair), "pending sources");
            let left = DhtCrawlerUnsaved {
                torrents_unsure: 2 - ended,
                scrapes_unsure: if source_ended { 0 } else { 2 },
                ..DhtCrawlerUnsaved::default()
            };
            let drained = ended == 2 && source_ended;
            if !drained {
                assert!(crawler.exit.is_none(), "it still owes a save");
                crawler.takes("cut", json!([]));
            }
            let exit = crawler.exit.as_ref().unwrap().as_ref().unwrap();
            assert_eq!(exit.is_clean_external_shutdown(), drained);
            let last = crawler.snapshot();
            let t = &last.persist_torrent;
            let s = &last.persist_source;
            assert_eq!(
                (t.writer_calls, t.writer_halvings, t.writer_successes),
                (2, 1, 1)
            );
            assert_eq!(t.projected_persisted, 2);
            assert_eq!(t.writer_outcomes_unknown, ended);
            assert_eq!(t.writer_outcome_unknown_projected, ended);
            assert_eq!(t.shutdown_writer_calls_abandoned, u64::from(ended < 2));
            assert_eq!(t.shutdown_write_abandoned, left.torrents_unsure);
            assert_eq!((t.writer_rejections, t.writer_too_slow), (0, 0));
            assert_eq!(
                (s.writer_calls, s.writer_halvings, s.writer_successes),
                (1, 0, 0)
            );
            assert_eq!(s.sources_persisted, 0);
            assert_eq!(s.writer_outcomes_unknown, u64::from(source_ended));
            assert_eq!(
                s.writer_outcome_unknown_sources,
                if source_ended { 2 } else { 0 }
            );
            assert_eq!(s.shutdown_writer_calls_abandoned, u64::from(!source_ended));
            assert_eq!(s.shutdown_write_abandoned, left.scrapes_unsure);
            assert_eq!((s.writer_rejections, s.writer_too_slow), (0, 0));

            let expected = if drained { Ok(()) } else { Err(left) };
            assert_eq!(
                last.check_exit(Some(exit)),
                expected,
                "{ended} halves, source ended {source_ended}"
            );
        }
    }
}

/// Two torrents are saved, and then the time is up. One of them is in the queue of
/// the scrapes. The other waits for room there, as nothing gets through to the
/// database any more. Both stay counted as saved, and only their scrapes are dropped.
#[test]
fn a_cut_does_not_count_a_saved_torrent_as_dropped() {
    let mut crawler = Crawler::start(Setup::parse(
        "items=6 rescrape=0,1,2,3 queue=1 back=1 inflight=1 batch=2 peers=1",
    ));
    for pair in [[0, 1], [2, 3], [4, 5]] {
        for item in pair {
            crawler.takes("offer", json!([item]));
        }
        crawler.takes("looked_up", json!([true]));
        let stage = if pair[0] < 4 { "Scrape" } else { "GetPeers" };
        for item in pair {
            crawler.takes("answered", json!([stage, item, true, false]));
        }
    }
    for item in [4, 5] {
        crawler.takes("got_torrent", json!([item, false]));
    }
    assert_eq!(crawler.asks("SaveSource"), json!([0, 1]));
    crawler.takes("wrote", json!(["SaveTorrent", "Saved"]));
    assert_eq!(by_name(&crawler.state()["sent"], "Scrape"), 4 + 1);
    crawler.takes("stop", json!(["Signal"]));
    assert!(crawler.exit.is_none(), "it waits for the database");
    crawler.takes("cut", json!([]));

    let state = crawler.state();
    assert_eq!(state["saved"], 2);
    // The scrape of one is in the queue, and that of the other found no room there. The
    // results of two others wait for SaveSource, which is writing the first two.
    for (field, counts) in [
        ("dropped", [0, 0, 0, 1, 2, 1]),
        ("unsure", [0, 0, 0, 0, 0, 2]),
    ] {
        for (stage, count) in STAGES.into_iter().zip(counts) {
            assert_eq!(by_name(&state[field], stage), count, "{field} {stage}");
        }
    }
    let unsaved = crawler.snapshot().unsaved();
    assert_eq!((unsaved.torrents, unsaved.torrents_unsure), (0, 0));
}

/// GetPeers fills the way back. Scrape hands its result on to SaveSource at
/// once while its bounded handover waits to return the node. Stopping the
/// maintenance closes the way back and drops that waiting node without losing
/// the source write.
fn stop_with_a_source_waiting(keep_sender: bool) -> (Crawler, Option<DhtInfoHashTriageInput>) {
    let mut crawler = Crawler::start(Setup::parse(
        "items=6 rescrape=5 queue=1 back=1 inflight=1 batch=1 peers=1",
    ));
    for (stage, item, peers) in [("GetPeers", 0, false), ("Scrape", 5, true)] {
        crawler.takes("offer", json!([item]));
        crawler.takes("looked_up", json!([true]));
        crawler.takes("answered", json!([stage, item, peers, true]));
    }
    let state = crawler.state();
    assert_eq!(state["back"], 1);
    assert_eq!(by_name(&state["handing_on"], "Scrape"), 0);
    assert_eq!(crawler.asks("SaveSource"), json!([5]));

    let spare = {
        let ends = crawler.maintenance.lock().unwrap();
        keep_sender.then(|| ends.as_ref().unwrap().hashes.clone())
    };
    crawler.takes("stop", json!(["Signal"]));
    assert!(!crawler.offer(1));
    assert_eq!(crawler.first_queue.waiting(), keep_sender.then_some(0));
    let scrape = crawler.stats.scrape.snapshot();
    assert_eq!(scrape.recursive_nodes_closed_dropped, 1);
    assert_eq!(scrape.recursive_nodes_timed_out_dropped, 0);
    assert_eq!(crawler.asks("SaveSource"), json!([5]));
    assert!(crawler.exit.is_none());
    (crawler, spare)
}

#[test]
fn closing_the_way_back_gives_up_the_node_but_still_writes_the_source() {
    let (mut crawler, _) = stop_with_a_source_waiting(false);
    crawler.takes("wrote", json!(["SaveSource", "Saved"]));
    let exit = crawler.exit.as_ref().unwrap().as_ref().unwrap();
    assert_eq!(crawler.snapshot().check_exit(Some(exit)), Ok(()));
    assert_eq!(crawler.state()["sources"], json!([5]));

    let (mut silent, _) = stop_with_a_source_waiting(false);
    silent.takes("cut", json!([]));
    let exit = silent.exit.as_ref().unwrap().as_ref().unwrap();
    let left = silent.snapshot().check_exit(Some(exit)).unwrap_err();
    assert_eq!(
        left,
        DhtCrawlerUnsaved {
            scrapes_unsure: 1,
            ..DhtCrawlerUnsaved::default()
        }
    );
    assert_eq!(silent.state()["sources"], json!([]));
}

/// An extra producer is outside the supervisor's contract. It can hold
/// the whole pipeline open even when there is nothing left to save.
#[test]
fn a_spare_sender_can_outlast_the_last_write() {
    for cut in [false, true] {
        let (mut crawler, spare) = stop_with_a_source_waiting(true);
        crawler.takes("wrote", json!(["SaveSource", "Saved"]));
        assert!(crawler.exit.is_none());
        if cut {
            crawler.takes("cut", json!([]));
        } else {
            drop(spare);
            crawler.settle();
        }
        let exit = crawler.exit.as_ref().unwrap().as_ref().unwrap();
        let result = crawler.snapshot().check_exit(Some(exit));
        assert_eq!(
            result,
            if cut {
                Err(DhtCrawlerUnsaved::default())
            } else {
                Ok(())
            }
        );
        assert_eq!(crawler.state()["sources"], json!([5]));
    }
}

/// The maintenance gives the stages hashes, and they give it nodes. So this loop
/// must be cut there at a stop. Everything after it is no loop, and closes one
/// queue after the other.
#[test]
fn a_stop_ends_unless_the_maintenance_waits_for_the_stages() {
    let setup = "items=1 queue=1 back=1 inflight=1 batch=1 peers=1";
    let mut crawler = Crawler::start(Setup::parse(setup));
    crawler.takes("stop", json!(["Signal"]));
    assert!(crawler.exit.is_some());

    let mut crawler = Crawler::start(Setup::parse(&format!("{setup} bug=maintenance-waits")));
    crawler.takes("stop", json!(["Signal"]));
    crawler.pass_time(Duration::from_secs(24 * 60 * 60));
    assert!(crawler.exit.is_none());
    crawler.takes("cut", json!([]));
    assert!(crawler.exit.is_some());
}

impl Crawler {
    fn pass_time(&mut self, time: Duration) {
        self.runtime.block_on(tokio::time::advance(time));
        self.settle();
    }

    /// Everybody but the database answers, until all that waits, waits for it.
    fn fill(&mut self) {
        let mut next = self.offered.len();
        loop {
            let before = self.state();
            while next < self.setup.items && self.offer(next) {
                next += 1;
            }
            // The last batch waits for the database too.
            if next < self.setup.items {
                self.looked_up(true);
            }
            for item in self.get_peers.items() {
                self.answered("GetPeers", item, true, false);
            }
            for (item, _) in self.peers.requests.asked() {
                assert!(self.step("got_torrent", &[json!(item), json!(false)]));
            }
            for item in self.scrapes.items() {
                self.answered("Scrape", item, true, false);
            }
            self.settle();
            if self.state() == before {
                return;
            }
        }
    }
}

/// The sizes of the real crawler, and as many hashes as it can hold. Every queue
/// is full, and every stage has its limit of results that wait for the next.
fn full_crawler() -> Crawler {
    const NEW: usize = 200 + 100 + 400 + 100 + 1_000 + 1_000;
    const RESCRAPE: usize = 200 + 100 + 1_000 + 1_000;
    const IN_TRIAGE: usize = 1_000 + 100;
    let mut setup = Setup::parse(
        "items=100 queue=100 save_queue=1000 back=1000 inflight=200 meta_info_inflight=400 \
         batch=1000 peers=1",
    );
    setup.items = NEW + RESCRAPE + IN_TRIAGE;
    setup.rescrape = (NEW..NEW + RESCRAPE).collect();
    let mut crawler = Crawler::start(setup);
    // The first hundred go on with the timer, so that the rest is whole batches.
    for item in 0..100 {
        assert!(crawler.offer(item));
    }
    crawler.settle(); // The timer starts when the stage takes the first one.
    crawler.pass_time(BATCH_INTERVAL);
    assert!(crawler.looked_up(true));
    crawler.settle();
    crawler.fill();

    let state = crawler.state();
    let count = |field: &str, stage| by_name(&state[field], stage).as_u64().unwrap();
    for (stage, room) in STAGES.into_iter().zip([100, 100, 100, 1_000, 100, 1_000]) {
        assert_eq!(
            count("sent", stage) - count("taken", stage),
            room,
            "{stage}"
        );
    }
    for (stage, asked) in STAGES.into_iter().zip([1_000, 0, 0, 1_000, 0, 1_000]) {
        assert_eq!(
            crawler.asks(stage).as_array().unwrap().len(),
            asked,
            "{stage}"
        );
    }
    crawler
}

/// The process gives a stop 15 of its 20 seconds. Here the database takes one
/// second for each answer, and every queue is full. The longest chain of answers:
/// for the torrents that it writes already, for those in the queue, for those that
/// waited for room there, and then for the last scrapes.
#[test]
fn a_stop_with_full_queues_and_a_slow_database_ends_in_time() {
    let mut crawler = full_crawler();
    let started = std::time::Instant::now();
    assert!(crawler.step("stop", &[json!("Signal")]));
    let mut seconds = 0;
    loop {
        // The clock moves on when no stage has anything left to do.
        let a_second = async { tokio::time::sleep(Duration::from_secs(1)).await };
        crawler.runtime.block_on(a_second);
        if crawler.supervisor.as_ref().unwrap().is_finished() {
            break;
        }
        assert!(seconds < 15, "{}", crawler.state()["over"]);
        crawler.looked_up(true);
        crawler.wrote("SaveTorrent", "Saved");
        crawler.wrote("SaveSource", "Saved");
        seconds += 1;
    }
    let computed = started.elapsed();
    crawler.settle();
    println!("the stop took {seconds} s, and {computed:?} of computing");
    assert_eq!(seconds, 4);
    let exit = crawler
        .exit
        .as_ref()
        .and_then(|result| result.as_ref().ok());
    assert_eq!(crawler.snapshot().check_exit(exit), Ok(()));
    // Whatever peers and nodes have given is saved.
    assert_eq!(
        crawler.database.torrents.lock().unwrap().len(),
        1_000 + 1_000 + 400
    );
    assert_eq!(
        crawler.database.sources.lock().unwrap().len(),
        1_000 + 1_000 + 200
    );
}

/// The database never says another word. Then only the time ends the stop, and
/// each hash is counted: as dropped, or as one that may be saved or not.
#[test]
fn a_stop_ends_when_the_time_is_up_and_counts_what_it_drops() {
    let mut crawler = full_crawler();
    crawler.takes("stop", json!(["Signal"]));
    crawler.pass_time(Duration::from_secs(24 * 60 * 60));
    assert!(crawler.exit.is_none(), "it waits for the database");
    crawler.takes("cut", json!([]));
    assert!(matches!(crawler.exit, Some(Ok(_))), "{:?}", crawler.exit);

    // What the queue holds and what waits for room there. The rest is being written.
    let unsaved = DhtCrawlerUnsaved {
        torrents: 1_000 + 400,
        torrents_unsure: 1_000,
        scrapes: 1_000 + 200,
        scrapes_unsure: 1_000,
    };
    let exit = crawler
        .exit
        .as_ref()
        .and_then(|result| result.as_ref().ok());
    assert_eq!(
        crawler.snapshot().check_exit(exit),
        Err(unsaved),
        "what the process logs"
    );

    let state = crawler.state();
    let sum = |field: &str| -> u64 {
        let pairs = state[field].as_array().unwrap();
        pairs.iter().map(|pair| pair[1].as_u64().unwrap()).sum()
    };
    assert_eq!(sum("unsure"), 1_000 + 1_000);
    assert_eq!(
        crawler.offered.len() as u64,
        sum("dropped") + sum("unsure") + sum("ended")
    );
}

#[path = "crawler_question_end.rs"]
mod question_end;

/// The public drop totals exclude the hash that caused the panic. The stage's
/// own ledger records that one separately as failed.
#[test]
fn a_stage_that_panics_ends_the_crawler() {
    let mut crawler = Crawler::start(Setup::parse(
        "items=3 queue=1 back=1 inflight=2 batch=1 peers=1 bug=get-peers-panics",
    ));
    for item in 0..3 {
        crawler.takes("offer", json!([item]));
        crawler.takes("looked_up", json!([true]));
    }
    assert_eq!(crawler.asks("GetPeers"), json!([0, 1]));
    let stage = DhtCrawlerPipelineDownstreamChild::GetPeers;
    crawler.trigger = Some(DhtCrawlerPipelineTrigger::Downstream(stage));
    crawler.takes("no_answer", json!(["GetPeers", 0]));
    let Some(Ok(DhtCrawlerPipelineExit::Completed(exit))) = &crawler.exit else {
        panic!("{:?}", crawler.exit);
    };
    assert!(matches!(&exit.downstream.get_peers, Err(error) if error.is_panic()));
    assert_eq!(by_name(&crawler.state()["dropped"], "GetPeers"), 2);
}

/// Triage goes on if a route refuses its hashes. A route closes early only if its stage
/// has ended by itself, and then the crawler ends at once: nobody lets time pass here.
#[test]
fn triage_ends_with_either_stage_behind_it() {
    use DhtCrawlerPipelineDownstreamChild::{GetPeers, Scrape};
    for (stage, child, setup) in [
        ("GetPeers", GetPeers, "bug=get-peers-panics"),
        ("Scrape", Scrape, "rescrape=0,1,2,3 bug=scrape-panics"),
    ] {
        let mut crawler = Crawler::start(Setup::parse(&format!(
            "items=4 queue=1 back=1 inflight=1 batch=1 peers=1 {setup}"
        )));
        for item in 0..3 {
            crawler.takes("offer", json!([item]));
            crawler.takes("looked_up", json!([true]));
        }
        crawler.takes("offer", json!([3]));
        // One is asked about, one is in the queue behind triage, one waits for room there,
        // and one is in triage's own queue.
        assert_eq!(crawler.asks(stage), json!([0]));
        assert_eq!(by_name(&crawler.state()["sent"], stage), 2);

        crawler.trigger = Some(DhtCrawlerPipelineTrigger::Downstream(child));
        crawler.takes("no_answer", json!([stage, 0]));
        assert!(
            matches!(crawler.exit, Some(Ok(DhtCrawlerPipelineExit::Completed(_)))),
            "{:?}",
            crawler.exit
        );
        let state = crawler.state();
        assert_eq!(by_name(&state["dropped"], stage), 1);
        assert_eq!(by_name(&state["dropped"], "Triage"), 2);
    }
}

#[test]
fn each_stage_works_on_no_more_than_its_limit() {
    for limit in [1, 2] {
        let mut crawler = Crawler::start(Setup::parse(&format!(
            "items=6 queue=1 back=1 inflight={limit} batch=1 peers=1"
        )));
        for item in 0..=limit {
            crawler.takes("offer", json!([item]));
            crawler.takes("looked_up", json!([true]));
        }
        assert_eq!(crawler.asks("GetPeers").as_array().unwrap().len(), limit);
        assert_eq!(by_name(&crawler.state()["sent"], "GetPeers"), limit + 1);
        assert_eq!(by_name(&crawler.state()["taken"], "GetPeers"), limit);
    }
}

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_CRAWLER_STAGES";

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
    let setup = Setup::parse(&std::env::var(SETUP).expect("the model's constants"));
    let mut crawler = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                crawler = None;
                let crawler = crawler.insert(Crawler::start(setup.clone()));
                json!({ "state": crawler.state() })
            }
            "step" => {
                let crawler = crawler.as_mut().expect("a reset");
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = crawler.attempt(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": crawler.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}
