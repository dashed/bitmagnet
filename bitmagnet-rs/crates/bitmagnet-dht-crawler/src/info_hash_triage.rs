use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bitmagnet_dht::queue::{self, QueueInput};
use bitmagnet_dht::{
    DhtGetPeersInput, DhtInfoHashTriageReceiver, DhtInfoHashTriageRequest, DhtScrapeInput, Id20,
};
use bitmagnet_model::FilesStatus;
use bitmagnet_stage_ledger::HandedOn;

use crate::batch_write::PAUSE;
use crate::persist_torrent::keeps_file_list;
use crate::questions::Questions;
use crate::stage::{
    self, as_usize, reasons, Batch, Batches, Books, Counter, DhtCrawlerStagePlaces, Ended, Handed,
    Held, Rest, Stage,
};
use crate::DhtLookupError;

/// Go production's maximum number of requests in one triage batch.
pub(crate) const DHT_INFO_HASH_TRIAGE_BATCH_LIMIT: usize = 1_000;
/// Rust's owned first-item-relative flush interval, equal in length to Go's
/// production batching ticker.
pub(crate) const DHT_INFO_HASH_TRIAGE_BATCH_INTERVAL: Duration = Duration::from_secs(20);
/// The largest number of files with which a torrent keeps its list, as in Go.
pub(crate) const DHT_INFO_HASH_TRIAGE_SAVE_FILES_THRESHOLD: u64 = 100;
/// Go production's default age at which DHT swarm counts need rescraping.
pub(crate) const DHT_INFO_HASH_TRIAGE_RESCRAPE_THRESHOLD: Duration =
    Duration::from_secs(30 * 24 * 60 * 60);

/// Blocking-policy projection needed by info-hash triage.
#[async_trait]
pub trait DhtInfoHashBlockFilter: Send + Sync {
    /// Return the input hashes that remain eligible, preserving any order or
    /// duplicate behavior supplied by the concrete policy implementation.
    /// Every returned hash must occur in `info_hashes`; any foreign hash is a
    /// contract violation that fails the whole batch closed.
    async fn filter(&self, info_hashes: &[Id20]) -> Result<Vec<Id20>, DhtLookupError>;
}

/// One database row used by the triage decision matrix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtTorrentTriageRow {
    pub info_hash: Id20,
    pub files_status: FilesStatus,
    pub files_count: Option<u64>,
    pub dht_seeders: Option<u64>,
    pub dht_leechers: Option<u64>,
    pub dht_updated_at_unix_micros: Option<i64>,
}

/// Database projection needed by info-hash triage.
#[async_trait]
pub trait DhtTorrentTriageLookup: Send + Sync {
    /// Look up torrent and DHT-source fields for the supplied hashes.
    /// Duplicate result hashes are permitted; the final row wins.
    async fn lookup(
        &self,
        info_hashes: &[Id20],
    ) -> Result<Vec<DhtTorrentTriageRow>, DhtLookupError>;

    /// Which of these hashes belong to a torrent that the database has under its other hash. A torrent
    /// of versions 1 and 2 at once has two, and is saved under one of them. It may also return a hash
    /// that a torrent is saved under.
    async fn saved_under_other_hash(
        &self,
        info_hashes: &[Id20],
    ) -> Result<HashSet<Id20>, DhtLookupError>;
}

/// Wall-clock seam for strict staleness decisions.
pub trait DhtInfoHashTriageClock: Send + Sync {
    fn now_unix_micros(&self) -> i64;
}

/// Production wall clock.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SystemDhtInfoHashTriageClock;

impl DhtInfoHashTriageClock for SystemDhtInfoHashTriageClock {
    fn now_unix_micros(&self) -> i64 {
        system_time_unix_micros(SystemTime::now())
    }
}

/// Owned batching and routing policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtInfoHashTriageConfig {
    pub batch_limit: NonZeroUsize,
    pub batch_interval: Duration,
    pub save_files_threshold: u64,
    pub rescrape_threshold: Duration,
    /// The pause before the database is asked again that has not answered. It is twice as long after each
    /// further time, up to 30 times.
    pub pause: Duration,
}

impl Default for DhtInfoHashTriageConfig {
    fn default() -> Self {
        Self {
            batch_limit: NonZeroUsize::new(DHT_INFO_HASH_TRIAGE_BATCH_LIMIT).unwrap(),
            batch_interval: DHT_INFO_HASH_TRIAGE_BATCH_INTERVAL,
            save_files_threshold: DHT_INFO_HASH_TRIAGE_SAVE_FILES_THRESHOLD,
            rescrape_threshold: DHT_INFO_HASH_TRIAGE_RESCRAPE_THRESHOLD,
            pause: PAUSE,
        }
    }
}

/// Where a hash goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// To get-peers, for its torrent.
    New,
    /// To scrape, for new counts.
    Scraped,
}

/// What the database is missing of a hash, and so why the hash goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lacks {
    Torrent,
    /// It has the torrent, but nothing about its files.
    Files,
    NumberOfFiles,
    /// It has only their number, as there were too many to save. Now more may be saved.
    SavedFiles,
    /// It has no number of seeders or of leechers.
    Counts,
    /// It has old ones.
    NewCounts,
}

impl Lacks {
    const fn route(self) -> Route {
        match self {
            Self::Torrent | Self::Files | Self::NumberOfFiles | Self::SavedFiles => Route::New,
            Self::Counts | Self::NewCounts => Route::Scraped,
        }
    }
}

reasons! {
    /// Why a hash does not go on.
    enum Why {
        /// The batch had it already.
        Double,
        FilterFailed,
        /// The filter gave a hash that was not in the batch.
        FilterLied,
        LookupFailed,
        /// Nobody may save it. The database is not asked about it.
        Blocked,
        /// The database has all of it.
        Known,
        /// The database has the torrent, but under its other hash. What comes for this one would not
        /// be saved.
        KnownOtherName,
    }
}

/// What the books of the stage do not have.
#[derive(Default)]
struct TriageCounts {
    batches: Counter,
    filter_calls: Counter,
    filter_failures: Counter,
    filter_hashes_returned: Counter,
    lookup_calls: Counter,
    lookup_failures: Counter,
    unknown_filtered_hashes_dropped: Counter,
    new: Counter,
    scraped: Counter,
    other_hash_lookup_failures: Counter,
}

impl TriageCounts {
    const fn of(&self, route: Route) -> &Counter {
        match route {
            Route::New => &self.new,
            Route::Scraped => &self.scraped,
        }
    }
}

/// Cloneable sender-free counter view.
#[derive(Clone, Default)]
pub struct DhtInfoHashTriageStatsHandle {
    items: Books<Why>,
    counts: Arc<TriageCounts>,
    questions: Arc<Questions>,
}

/// The counters of triage.
///
/// Once the worker has ended, `dequeued` is the sum of the five routes, the doubles, what
/// the filter's and the lookup's failures dropped, and what was left at the stop. What was
/// dropped in the queue is counted beside it. A failure is an answer that can't be used. If there is
/// none, the batch waits, and the same is asked again.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtInfoHashTriageStats {
    pub dequeued: u64,
    pub batches: u64,
    pub input_duplicates_dropped: u64,
    pub filter_calls: u64,
    pub filter_failures: u64,
    pub filter_hashes_returned: u64,
    pub filter_failure_dropped: u64,
    pub filter_contract_dropped: u64,
    pub lookup_calls: u64,
    pub lookup_failures: u64,
    pub lookup_failure_dropped: u64,
    /// Then nothing is dropped. What the database has already is left out when it is saved.
    pub other_hash_lookup_failures: u64,
    pub unknown_filtered_hashes_dropped: u64,
    /// Sent to get-peers, for its torrent.
    pub new: u64,
    /// Sent to scrape, for new counts.
    pub scraped: u64,
    /// The database had all of it.
    pub known: u64,
    /// The database had the torrent under its other hash.
    pub known_other_name: u64,
    /// Nobody may save it.
    pub blocked: u64,
    /// The next stage had ended.
    pub route_closed_dropped: u64,
    pub shutdown_queued_dropped: u64,
    pub shutdown_batch_dropped: u64,
    /// How often the filter or the database gave no answer.
    pub asked_again: u64,
    /// How long a batch has been waiting for an answer, since the first time that none came.
    pub no_answer_for: Option<Duration>,
}

impl DhtInfoHashTriageStatsHandle {
    #[must_use]
    pub(crate) fn places(&self) -> DhtCrawlerStagePlaces {
        self.items.places()
    }

    #[must_use]
    pub fn snapshot(&self) -> DhtInfoHashTriageStats {
        let (items, counts) = (self.items.counts(), &self.counts);
        let questions = self.questions.counts();
        DhtInfoHashTriageStats {
            dequeued: items.taken,
            batches: counts.batches.get(),
            input_duplicates_dropped: items.left(Why::Double),
            filter_calls: counts.filter_calls.get(),
            filter_failures: counts.filter_failures.get(),
            filter_hashes_returned: counts.filter_hashes_returned.get(),
            filter_failure_dropped: items.left(Why::FilterFailed),
            filter_contract_dropped: items.left(Why::FilterLied),
            lookup_calls: counts.lookup_calls.get(),
            lookup_failures: counts.lookup_failures.get(),
            lookup_failure_dropped: items.left(Why::LookupFailed),
            other_hash_lookup_failures: counts.other_hash_lookup_failures.get(),
            unknown_filtered_hashes_dropped: counts.unknown_filtered_hashes_dropped.get(),
            new: counts.new.get(),
            scraped: counts.scraped.get(),
            known: items.left(Why::Known),
            known_other_name: items.left(Why::KnownOtherName),
            blocked: items.left(Why::Blocked),
            route_closed_dropped: items.refused,
            shutdown_queued_dropped: items.queue_dropped,
            // A hash is either not decided yet, or on its way.
            shutdown_batch_dropped: items.dropped + items.results_dropped,
            asked_again: questions.asked_again,
            no_answer_for: questions.no_answer_since.map(|since| since.elapsed()),
        }
    }
}

/// Terminal state of the owned triage worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DhtInfoHashTriageWorkerExit {
    /// Every input clone is gone and the final partial batch was processed.
    InputClosed,
    /// The time was up.
    Shutdown {
        queued_dropped: usize,
        batch_dropped: usize,
    },
}

/// Owned sequential info-hash triage worker.
///
/// Input duplicates use the first request. While the filter or the database gives no
/// answer, the batch waits and the same is asked again (`questions.rs`). Go drops the batch
/// then. An answer that can't be used drops only the current batch. Lookup duplicates use the
/// final row. Rust
/// routes the first occurrence of each filtered hash deterministically; Go's
/// map iteration order is deliberately not reproduced.
///
/// It is a stage of the crawler like the others (`stage.rs`), and works on one batch
/// at a time. A batch is sent on in order: a hash that waits for room in one route holds up
/// those behind it, also the ones for the other. That is meant so, and Go's triage waits in
/// the same way, in the random order of a map.
///
/// Other than in Go, a batch waits from its first hash, none is kept ready beside the one at
/// work, and the order is that of the filter.
#[must_use = "the worker must be run to consume info-hash triage requests"]
pub struct DhtInfoHashTriageWorker {
    input: DhtInfoHashTriageReceiver,
    triage: Triage,
    items: Books<Why>,
}

/// What it does with a batch.
struct Triage {
    get_peers: QueueInput<queue::GetPeers, DhtInfoHashTriageRequest, queue::Triage>,
    scrape: QueueInput<queue::Scrape, DhtInfoHashTriageRequest, queue::Triage>,
    filter: Arc<dyn DhtInfoHashBlockFilter>,
    lookup: Arc<dyn DhtTorrentTriageLookup>,
    clock: Arc<dyn DhtInfoHashTriageClock>,
    config: DhtInfoHashTriageConfig,
    counts: Arc<TriageCounts>,
    questions: Arc<Questions>,
    before_hand_on: Option<BeforeHandOn>,
}

/// Where the tests see a hash before it is handed on.
type BeforeHandOn = Box<dyn Fn(Route, &DhtInfoHashTriageRequest) + Send + Sync>;

impl DhtInfoHashTriageWorker {
    #[cfg(test)]
    pub(crate) const fn config_for_test(&self) -> DhtInfoHashTriageConfig {
        self.triage.config
    }

    /// Construct the production-policy worker with an injected filter and
    /// lookup and the system wall clock.
    pub fn new(
        input: DhtInfoHashTriageReceiver,
        get_peers: DhtGetPeersInput,
        scrape: DhtScrapeInput,
        filter: Arc<dyn DhtInfoHashBlockFilter>,
        lookup: Arc<dyn DhtTorrentTriageLookup>,
    ) -> (Self, DhtInfoHashTriageStatsHandle) {
        Self::with_config(
            input,
            get_peers,
            scrape,
            filter,
            lookup,
            Arc::new(SystemDhtInfoHashTriageClock),
            DhtInfoHashTriageConfig::default(),
        )
    }

    /// Construct with explicit policy and clock seams.
    #[allow(clippy::too_many_arguments)]
    pub fn with_config(
        input: DhtInfoHashTriageReceiver,
        get_peers: DhtGetPeersInput,
        scrape: DhtScrapeInput,
        filter: Arc<dyn DhtInfoHashBlockFilter>,
        lookup: Arc<dyn DhtTorrentTriageLookup>,
        clock: Arc<dyn DhtInfoHashTriageClock>,
        config: DhtInfoHashTriageConfig,
    ) -> (Self, DhtInfoHashTriageStatsHandle) {
        let stats = DhtInfoHashTriageStatsHandle::default();
        stats.items.begin(NonZeroUsize::MIN, config.batch_limit);
        (
            Self {
                input,
                triage: Triage {
                    get_peers: get_peers.sent_by(),
                    scrape: scrape.sent_by(),
                    filter,
                    lookup,
                    clock,
                    config,
                    counts: Arc::clone(&stats.counts),
                    questions: Arc::clone(&stats.questions),
                    before_hand_on: None,
                },
                items: stats.items.clone(),
            },
            stats,
        )
    }

    /// Runs until nobody can send it a hash any more, or until `shutdown` resolves: then the
    /// time is up, and it drops what it has.
    pub async fn run<F>(self, shutdown: F) -> DhtInfoHashTriageWorkerExit
    where
        F: Future<Output = ()>,
    {
        let Self {
            mut input,
            triage,
            items,
        } = self;
        let batches = Batches {
            within: triage.config.batch_interval,
            early: None,
        };
        let ended = stage::run(triage, &mut input, batches, &items, shutdown).await;
        let counts = items.counts();
        match ended {
            Ended::Done => DhtInfoHashTriageWorkerExit::InputClosed,
            Ended::TimeIsUp => DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: as_usize(counts.queue_dropped),
                batch_dropped: as_usize(counts.dropped + counts.results_dropped),
            },
        }
    }

    /// `before_send` sees each hash that has a route, with its number.
    #[cfg(test)]
    async fn run_with<F, O>(mut self, shutdown: F, before_send: O) -> DhtInfoHashTriageWorkerExit
    where
        F: Future<Output = ()>,
        O: Fn(usize, Route, &DhtInfoHashTriageRequest) + Send + Sync + 'static,
    {
        let sent = Counter::default();
        self.triage.before_hand_on = Some(Box::new(move |route, request| {
            sent.one();
            before_send(sent.as_usize(), route, request);
        }));
        self.run(shutdown).await
    }
}

impl Stage for Triage {
    type At = queue::Triage;
    type Input = Batch<DhtInfoHashTriageRequest>;
    type Found = (Route, DhtInfoHashTriageRequest);
    type Reason = Why;

    async fn work(&self, batch: Self::Input, held: &mut Held<Self>) -> Rest<Why> {
        let counts = &*self.counts;
        counts.batches.one();
        let mut requests = HashMap::with_capacity(batch.len());
        let mut hashes = Vec::with_capacity(batch.len());
        for request in batch.iter() {
            if let Entry::Vacant(entry) = requests.entry(request.info_hash) {
                entry.insert(*request);
                hashes.push(request.info_hash);
            }
        }
        held.leave(batch.len() - hashes.len(), Why::Double);

        counts.filter_calls.one();
        let pause = self.config.pause;
        let filtered = self.questions.ask(pause, || self.filter.filter(&hashes));
        let filtered = match filtered.await {
            Ok(filtered) => filtered,
            Err(error) => {
                counts.filter_failures.one();
                tracing::warn!(%error, "the filter of blocked torrents gave no usable answer; dropping batch");
                return Rest::Leave(Why::FilterFailed);
            }
        };
        counts.filter_hashes_returned.add(filtered.len());
        let foreign_hashes = (filtered.iter())
            .filter(|info_hash| !requests.contains_key(info_hash))
            .count();
        if foreign_hashes > 0 {
            counts.unknown_filtered_hashes_dropped.add(foreign_hashes);
            tracing::warn!(
                foreign_hashes,
                "DHT info-hash filter returned hashes outside the input batch; dropping batch"
            );
            return Rest::Leave(Why::FilterLied);
        }
        let mut seen = HashSet::with_capacity(filtered.len());
        let mut allowed = filtered.clone();
        allowed.retain(|info_hash| seen.insert(*info_hash));
        // A stop during the lookup does not change what these are.
        held.leave(hashes.len() - allowed.len(), Why::Blocked);
        if allowed.is_empty() {
            return Rest::Leave(Why::Blocked);
        }

        counts.lookup_calls.one();
        let rows = self.questions.ask(pause, || self.lookup.lookup(&filtered));
        let rows = match rows.await {
            Ok(rows) => rows,
            Err(error) => {
                counts.lookup_failures.one();
                tracing::warn!(%error, "the lookup of torrents gave no usable answer; dropping batch");
                return Rest::Leave(Why::LookupFailed);
            }
        };
        // Of several rows for one hash, the last one counts.
        let rows: HashMap<_, _> = rows.into_iter().map(|row| (row.info_hash, row)).collect();
        let under_other_hash = self.saved_under_other_hash(&allowed, &rows).await;
        for info_hash in allowed {
            if under_other_hash.contains(&info_hash) {
                held.leave(1, Why::KnownOtherName);
            } else if let Some(lacks) = self
                .config
                .lacks(rows.get(&info_hash), || self.clock.now_unix_micros())
            {
                held.goes_on((lacks.route(), requests[&info_hash]));
            }
        }
        // The others wait for nobody. So a stop while these are handed on does not drop them.
        held.all_leave(Why::Known)
    }

    /// The one place where a hash takes its route, and is counted.
    async fn hand_on(&self, (route, request): Self::Found) -> Handed<Self::At> {
        if let Some(before) = &self.before_hand_on {
            before(route, &request);
        }
        let handed = match route {
            Route::New => Handed::to(&self.get_peers, request).await,
            Route::Scraped => Handed::to(&self.scrape, request).await,
        };
        if handed.how() == HandedOn::Taken {
            self.counts.of(route).one();
        }
        handed
    }
}

impl Triage {
    /// Which of the hashes without a row are the other one of a torrent that the database has.
    async fn saved_under_other_hash(
        &self,
        info_hashes: &[Id20],
        rows: &HashMap<Id20, DhtTorrentTriageRow>,
    ) -> HashSet<Id20> {
        let without_row = info_hashes
            .iter()
            .filter(|info_hash| !rows.contains_key(info_hash));
        let unknown: Vec<_> = without_row.copied().collect();
        if unknown.is_empty() {
            return HashSet::new();
        }
        let question = || self.lookup.saved_under_other_hash(&unknown);
        match self.questions.ask(self.config.pause, question).await {
            Ok(saved) => saved,
            Err(error) => {
                self.counts.other_hash_lookup_failures.one();
                tracing::warn!(%error, "the lookup of torrents under their other hash failed");
                HashSet::new()
            }
        }
    }
}

impl DhtInfoHashTriageConfig {
    /// What the database is missing of a hash that nobody has blocked. `None`: nothing.
    /// Consult the clock only when both the files and the counts are present.
    fn lacks(&self, row: Option<&DhtTorrentTriageRow>, now: impl FnOnce() -> i64) -> Option<Lacks> {
        let Some(row) = row else {
            return Some(Lacks::Torrent);
        };
        match (row.files_status, row.files_count) {
            (FilesStatus::NoInfo, _) => return Some(Lacks::Files),
            (FilesStatus::Multi | FilesStatus::OverThreshold, None) => {
                return Some(Lacks::NumberOfFiles)
            }
            (FilesStatus::OverThreshold, Some(count))
                if keeps_file_list(count, self.save_files_threshold) =>
            {
                return Some(Lacks::SavedFiles)
            }
            (FilesStatus::Single | FilesStatus::Multi | FilesStatus::OverThreshold, _) => {}
        }
        if row.dht_seeders.is_none() || row.dht_leechers.is_none() {
            return Some(Lacks::Counts);
        }
        let oldest = i128::from(now()) - duration_micros_i128(self.rescrape_threshold);
        let is_old = (row.dht_updated_at_unix_micros)
            .is_none_or(|updated_at| i128::from(updated_at) < oldest);
        is_old.then_some(Lacks::NewCounts)
    }
}

fn duration_micros_i64(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

fn duration_micros_i128(duration: Duration) -> i128 {
    i128::try_from(duration.as_micros()).expect("Duration microseconds fit i128")
}

fn system_time_unix_micros(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration_micros_i64(duration),
        Err(error) => duration_micros_i64(error.duration()).saturating_neg(),
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
#[path = "info_hash_triage_parity.rs"]
mod parity_tests;

#[cfg(test)]
mod tests;
