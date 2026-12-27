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
            } else if let Some(lacks) = self.lacks(rows.get(&info_hash)) {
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

    /// What the database is missing of a hash that nobody has blocked. `None`: nothing.
    fn lacks(&self, row: Option<&DhtTorrentTriageRow>) -> Option<Lacks> {
        let Some(row) = row else {
            return Some(Lacks::Torrent);
        };
        match (row.files_status, row.files_count) {
            (FilesStatus::NoInfo, _) => return Some(Lacks::Files),
            (FilesStatus::Multi | FilesStatus::OverThreshold, None) => {
                return Some(Lacks::NumberOfFiles)
            }
            (FilesStatus::OverThreshold, Some(count))
                if keeps_file_list(count, self.config.save_files_threshold) =>
            {
                return Some(Lacks::SavedFiles)
            }
            (FilesStatus::Single | FilesStatus::Multi | FilesStatus::OverThreshold, _) => {}
        }
        if row.dht_seeders.is_none() || row.dht_leechers.is_none() {
            return Some(Lacks::Counts);
        }
        let oldest = i128::from(self.clock.now_unix_micros())
            - duration_micros_i128(self.config.rescrape_threshold);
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

#[cfg(test)]
#[path = "info_hash_triage_parity.rs"]
mod parity_tests;

#[cfg(test)]
mod tests {
    mod rescrape_histories;

    use std::collections::VecDeque;
    use std::future::pending;
    use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use std::sync::Mutex;

    use bitmagnet_dht::{
        dht_get_peers_channel, dht_info_hash_triage_channel, dht_scrape_channel,
        DHT_GET_PEERS_ROUTE_CAPACITY, DHT_SCRAPE_ROUTE_CAPACITY,
    };
    use tokio::sync::Notify;
    use tokio::task::JoinHandle;

    use super::*;

    enum Step<T> {
        Ok(T),
        /// It can't be used.
        Err(&'static str),
        /// There is none.
        Silent,
    }

    struct ScriptFilter {
        steps: Mutex<VecDeque<Step<Vec<Id20>>>>,
        calls: Mutex<Vec<Vec<Id20>>>,
    }

    impl ScriptFilter {
        fn new(steps: impl IntoIterator<Item = Step<Vec<Id20>>>) -> Arc<Self> {
            Arc::new(Self {
                steps: Mutex::new(steps.into_iter().collect()),
                calls: Mutex::new(Vec::new()),
            })
        }

        fn calls(&self) -> Vec<Vec<Id20>> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl DhtInfoHashBlockFilter for ScriptFilter {
        async fn filter(&self, info_hashes: &[Id20]) -> Result<Vec<Id20>, DhtLookupError> {
            self.calls.lock().unwrap().push(info_hashes.to_vec());
            let step = self
                .steps
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted filter step");
            match step {
                Step::Ok(value) => Ok(value),
                Step::Err(message) => Err(DhtLookupError::unusable(message)),
                Step::Silent => Err(DhtLookupError::no_answer("no answer")),
            }
        }
    }

    struct ScriptLookup {
        steps: Mutex<VecDeque<Step<Vec<DhtTorrentTriageRow>>>>,
        calls: Mutex<Vec<Vec<Id20>>>,
        /// Without a step no torrent is there under its other hash.
        other_hash_steps: Mutex<VecDeque<Step<Vec<Id20>>>>,
        other_hash_calls: Mutex<Vec<Vec<Id20>>>,
    }

    impl ScriptLookup {
        fn new(steps: impl IntoIterator<Item = Step<Vec<DhtTorrentTriageRow>>>) -> Arc<Self> {
            Self::with_other_hashes(steps, [])
        }

        fn with_other_hashes(
            steps: impl IntoIterator<Item = Step<Vec<DhtTorrentTriageRow>>>,
            other_hash_steps: impl IntoIterator<Item = Step<Vec<Id20>>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                steps: Mutex::new(steps.into_iter().collect()),
                calls: Mutex::default(),
                other_hash_steps: Mutex::new(other_hash_steps.into_iter().collect()),
                other_hash_calls: Mutex::default(),
            })
        }

        fn calls(&self) -> Vec<Vec<Id20>> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl DhtTorrentTriageLookup for ScriptLookup {
        async fn lookup(
            &self,
            info_hashes: &[Id20],
        ) -> Result<Vec<DhtTorrentTriageRow>, DhtLookupError> {
            self.calls.lock().unwrap().push(info_hashes.to_vec());
            let step = self
                .steps
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted lookup step");
            match step {
                Step::Ok(value) => Ok(value),
                Step::Err(message) => Err(DhtLookupError::unusable(message)),
                Step::Silent => Err(DhtLookupError::no_answer("no answer")),
            }
        }

        async fn saved_under_other_hash(
            &self,
            info_hashes: &[Id20],
        ) -> Result<HashSet<Id20>, DhtLookupError> {
            let mut calls = self.other_hash_calls.lock().unwrap();
            calls.push(info_hashes.to_vec());
            match self.other_hash_steps.lock().unwrap().pop_front() {
                None => Ok(HashSet::new()),
                Some(Step::Ok(value)) => Ok(value.into_iter().collect()),
                Some(Step::Err(message)) => Err(DhtLookupError::unusable(message)),
                Some(Step::Silent) => Err(DhtLookupError::no_answer("no answer")),
            }
        }
    }

    struct FixedClock {
        now: AtomicI64,
        calls: AtomicUsize,
    }

    struct SignalingClock {
        now: i64,
        signal: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    }

    struct BlockingFilter {
        entered: Notify,
    }

    #[async_trait]
    impl DhtInfoHashBlockFilter for BlockingFilter {
        async fn filter(&self, _info_hashes: &[Id20]) -> Result<Vec<Id20>, DhtLookupError> {
            self.entered.notify_one();
            pending().await
        }
    }

    struct BlockingLookup {
        entered: Notify,
    }

    #[async_trait]
    impl DhtTorrentTriageLookup for BlockingLookup {
        async fn lookup(
            &self,
            _info_hashes: &[Id20],
        ) -> Result<Vec<DhtTorrentTriageRow>, DhtLookupError> {
            self.entered.notify_one();
            pending().await
        }

        async fn saved_under_other_hash(
            &self,
            _: &[Id20],
        ) -> Result<HashSet<Id20>, DhtLookupError> {
            unreachable!("the lookup before it never ends")
        }
    }

    impl FixedClock {
        fn new(now: i64) -> Arc<Self> {
            Arc::new(Self {
                now: AtomicI64::new(now),
                calls: AtomicUsize::new(0),
            })
        }
    }

    impl DhtInfoHashTriageClock for FixedClock {
        fn now_unix_micros(&self) -> i64 {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.now.load(Ordering::Relaxed)
        }
    }

    impl DhtInfoHashTriageClock for SignalingClock {
        fn now_unix_micros(&self) -> i64 {
            if let Some(signal) = self.signal.lock().unwrap().take() {
                let _ = signal.send(());
            }
            self.now
        }
    }

    fn id(value: u8) -> Id20 {
        let mut bytes = [0_u8; 20];
        bytes[19] = value;
        Id20::from_slice(&bytes).unwrap()
    }

    fn request(hash: u8, node: u8) -> DhtInfoHashTriageRequest {
        DhtInfoHashTriageRequest {
            info_hash: id(hash),
            source_node_addr: SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::new(192, 0, 2, node),
                7_000 + u16::from(node),
            )),
        }
    }

    fn row(
        hash: u8,
        files_status: FilesStatus,
        files_count: Option<u64>,
        dht_seeders: Option<u64>,
        dht_leechers: Option<u64>,
        updated_at_unix_micros: i64,
    ) -> DhtTorrentTriageRow {
        DhtTorrentTriageRow {
            info_hash: id(hash),
            files_status,
            files_count,
            dht_seeders,
            dht_leechers,
            dht_updated_at_unix_micros: Some(updated_at_unix_micros),
        }
    }

    fn config(batch_limit: usize) -> DhtInfoHashTriageConfig {
        DhtInfoHashTriageConfig {
            batch_limit: NonZeroUsize::new(batch_limit).unwrap(),
            batch_interval: Duration::from_secs(60 * 60),
            save_files_threshold: 100,
            rescrape_threshold: Duration::from_micros(100),
            pause: Duration::ZERO,
        }
    }

    fn drain_get_peers(
        receiver: &mut bitmagnet_dht::DhtGetPeersReceiver,
    ) -> Vec<DhtInfoHashTriageRequest> {
        let mut output = Vec::new();
        while let Ok(request) = receiver.try_recv() {
            output.push(request);
        }
        output
    }

    fn drain_scrape(
        receiver: &mut bitmagnet_dht::DhtScrapeReceiver,
    ) -> Vec<DhtInfoHashTriageRequest> {
        let mut output = Vec::new();
        while let Ok(request) = receiver.try_recv() {
            output.push(request);
        }
        output
    }

    fn assert_dequeued_is_conserved(stats: DhtInfoHashTriageStats) {
        assert_eq!(
            stats.dequeued,
            stats.input_duplicates_dropped
                + stats.blocked
                + stats.filter_failure_dropped
                + stats.filter_contract_dropped
                + stats.lookup_failure_dropped
                + stats.new
                + stats.scraped
                + stats.known
                + stats.known_other_name
                + stats.shutdown_batch_dropped
                + stats.route_closed_dropped,
            "every dequeued input occurrence must have exactly one terminal classification: {stats:?}"
        );
    }

    async fn yield_until(mut predicate: impl FnMut() -> bool) {
        for _ in 0..100 {
            if predicate() {
                return;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            predicate(),
            "condition did not become ready after 100 yields"
        );
    }

    #[test]
    fn defaults_constants_and_system_clock_are_sound() {
        let defaults = DhtInfoHashTriageConfig::default();
        assert_eq!(defaults.batch_limit.get(), 1_000);
        assert_eq!(defaults.batch_interval, Duration::from_secs(20));
        assert_eq!(defaults.save_files_threshold, 100);
        assert_eq!(defaults.rescrape_threshold, Duration::from_secs(2_592_000));
        assert!(SystemDhtInfoHashTriageClock.now_unix_micros() > 0);
        // The system clock drops the fractional part of the distance from the epoch.
        for (nanos, micros) in [(0, 0), (999, 0), (1_000, 1), (1_001, 1), (7_000, 7)] {
            let offset = Duration::from_nanos(nanos);
            assert_eq!(system_time_unix_micros(UNIX_EPOCH + offset), micros);
            assert_eq!(system_time_unix_micros(UNIX_EPOCH - offset), -micros);
        }
    }

    #[test]
    fn a_hash_goes_on_for_what_the_database_lacks_of_it() {
        // It is 1,000 now, and counts are good for 100. Up to 100 files are saved.
        let (worker, _stats) = DhtInfoHashTriageWorker::with_config(
            dht_info_hash_triage_channel(NonZeroUsize::MIN).1,
            dht_get_peers_channel().0,
            dht_scrape_channel().0,
            ScriptFilter::new([]),
            ScriptLookup::new([]),
            FixedClock::new(1_000),
            config(1),
        );
        let lacks = |row: DhtTorrentTriageRow| worker.triage.lacks(Some(&row));
        let with_files = |status, count| row(1, status, count, Some(4), Some(5), 1_000);
        let with_counts = |seeders, leechers, updated_at| {
            row(
                1,
                FilesStatus::Multi,
                Some(3),
                seeders,
                leechers,
                updated_at,
            )
        };

        assert_eq!(worker.triage.lacks(None), Some(Lacks::Torrent));
        assert_eq!(
            lacks(with_files(FilesStatus::NoInfo, Some(3))),
            Some(Lacks::Files)
        );
        for status in [FilesStatus::Multi, FilesStatus::OverThreshold] {
            assert_eq!(lacks(with_files(status, None)), Some(Lacks::NumberOfFiles));
        }
        let too_many = |count| with_files(FilesStatus::OverThreshold, Some(count));
        assert_eq!(lacks(too_many(100)), Some(Lacks::SavedFiles));
        assert_eq!(lacks(too_many(101)), None);
        assert_eq!(lacks(with_files(FilesStatus::Single, None)), None);

        assert_eq!(
            lacks(with_counts(None, Some(5), 1_000)),
            Some(Lacks::Counts)
        );
        assert_eq!(
            lacks(with_counts(Some(4), None, 1_000)),
            Some(Lacks::Counts)
        );
        assert_eq!(lacks(with_counts(Some(4), Some(5), 900)), None);
        assert_eq!(
            lacks(with_counts(Some(4), Some(5), 899)),
            Some(Lacks::NewCounts)
        );
        let nobody_knows_when = DhtTorrentTriageRow {
            dht_updated_at_unix_micros: None,
            ..with_counts(Some(4), Some(5), 0)
        };
        assert_eq!(lacks(nobody_knows_when), Some(Lacks::NewCounts));

        let lacks_both = row(1, FilesStatus::NoInfo, None, None, None, 0);
        assert_eq!(lacks(lacks_both), Some(Lacks::Files), "peers know both");
    }

    #[tokio::test]
    async fn batch_limit_flushes_one_thousand_and_carries_the_next_item() {
        let filter = ScriptFilter::new([Step::Ok(Vec::new()), Step::Ok(Vec::new())]);
        let lookup = ScriptLookup::new([]);
        let clock = FixedClock::new(1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(1_001).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter.clone(),
            lookup,
            clock,
            DhtInfoHashTriageConfig::default(),
        );
        for value in 0..1_001_usize {
            input
                .send(request((value % 250) as u8, (value % 200 + 1) as u8))
                .await
                .unwrap();
        }
        drop(input);

        assert_eq!(
            worker.run(pending()).await,
            DhtInfoHashTriageWorkerExit::InputClosed
        );
        let calls = filter.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].len(), 250);
        assert_eq!(calls[1], vec![id(0)]);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.dequeued, 1_001);
        assert_eq!(snapshot.batches, 2);
        assert_eq!(snapshot.input_duplicates_dropped, 750);
        assert_eq!(snapshot.blocked, 251);
        assert_dequeued_is_conserved(snapshot);
    }

    #[tokio::test(start_paused = true)]
    async fn batch_deadline_is_first_item_relative_and_restarts_for_the_next_batch() {
        let filter = ScriptFilter::new([Step::Ok(Vec::new()), Step::Ok(Vec::new())]);
        let lookup = ScriptLookup::new([]);
        let clock = FixedClock::new(1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(4).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let mut timer_config = config(4);
        timer_config.batch_interval = Duration::from_secs(20);
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter,
            lookup,
            clock,
            timer_config,
        );
        let task = tokio::spawn(worker.run(pending()));

        input.send(request(1, 1)).await.unwrap();
        yield_until(|| stats.snapshot().dequeued == 1).await;
        tokio::time::advance(Duration::from_secs(19)).await;
        tokio::task::yield_now().await;
        assert_eq!(stats.snapshot().batches, 0);
        tokio::time::advance(Duration::from_secs(1)).await;
        yield_until(|| stats.snapshot().batches == 1).await;

        input.send(request(2, 2)).await.unwrap();
        yield_until(|| stats.snapshot().dequeued == 2).await;
        tokio::time::advance(Duration::from_secs(19)).await;
        tokio::task::yield_now().await;
        assert_eq!(stats.snapshot().batches, 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        yield_until(|| stats.snapshot().batches == 2).await;
        drop(input);

        assert_eq!(
            task.await.unwrap(),
            DhtInfoHashTriageWorkerExit::InputClosed
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.blocked, 2);
        assert_dequeued_is_conserved(snapshot);
    }

    #[tokio::test(start_paused = true)]
    async fn eof_is_immediate_for_empty_input_and_flushes_a_partial_batch() {
        let (empty_input, empty_receiver) =
            dht_info_hash_triage_channel(NonZeroUsize::new(1).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (empty_worker, empty_stats) = DhtInfoHashTriageWorker::with_config(
            empty_receiver,
            get_peers,
            scrape,
            ScriptFilter::new([]),
            ScriptLookup::new([]),
            FixedClock::new(1_000),
            config(3),
        );
        drop(empty_input);
        assert_eq!(
            empty_worker.run(pending()).await,
            DhtInfoHashTriageWorkerExit::InputClosed
        );
        assert_eq!(empty_stats.snapshot(), DhtInfoHashTriageStats::default());

        let filter = ScriptFilter::new([Step::Ok(Vec::new())]);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(2).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter.clone(),
            ScriptLookup::new([]),
            FixedClock::new(1_000),
            config(3),
        );
        input.send(request(3, 3)).await.unwrap();
        input.send(request(4, 4)).await.unwrap();
        drop(input);
        assert_eq!(
            worker.run(pending()).await,
            DhtInfoHashTriageWorkerExit::InputClosed
        );
        assert_eq!(filter.calls(), vec![vec![id(3), id(4)]]);
        assert_eq!(stats.snapshot().blocked, 2);
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn shutdown_while_collecting_accounts_local_batch_and_queued_suffix() {
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(4).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            ScriptFilter::new([]),
            ScriptLookup::new([]),
            FixedClock::new(1_000),
            config(5),
        );
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(worker.run(async move {
            let _ = shutdown_receiver.await;
        }));
        input.send(request(5, 5)).await.unwrap();
        yield_until(|| stats.snapshot().dequeued == 1).await;
        input.send(request(6, 6)).await.unwrap();
        input.send(request(7, 7)).await.unwrap();
        input.send(request(8, 8)).await.unwrap();
        shutdown_sender.send(()).unwrap();

        assert_eq!(
            task.await.unwrap(),
            DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: 3,
                batch_dropped: 1,
            }
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.shutdown_queued_dropped, 3);
        assert_eq!(snapshot.shutdown_batch_dropped, 1);
        assert_dequeued_is_conserved(snapshot);
        assert!(input.send(request(9, 9)).await.is_err());
    }

    #[tokio::test]
    async fn first_duplicate_filter_lookup_and_lazy_decision_matrix_are_exact() {
        let requests = [
            request(1, 1),
            request(1, 99),
            request(2, 2),
            request(3, 3),
            request(4, 4),
            request(5, 5),
            request(6, 6),
        ];
        let filtered = vec![id(1), id(2), id(3), id(4), id(5), id(6)];
        let filter = ScriptFilter::new([Step::Ok(filtered.clone())]);
        let lookup = ScriptLookup::new([Step::Ok(vec![
            row(2, FilesStatus::NoInfo, None, None, None, 1_000),
            row(3, FilesStatus::Single, None, None, None, 1_000),
            row(4, FilesStatus::Multi, Some(1), Some(4), Some(5), 0),
            row(5, FilesStatus::Single, None, Some(6), Some(7), 1_000_000),
            row(
                6,
                FilesStatus::OverThreshold,
                Some(100),
                Some(8),
                Some(9),
                1_000_000,
            ),
        ])]);
        let clock = FixedClock::new(1_000_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(16).unwrap());
        let (get_peers, mut get_peers_receiver) = dht_get_peers_channel();
        let (scrape, mut scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter.clone(),
            lookup.clone(),
            clock.clone(),
            config(requests.len()),
        );
        for request in requests {
            input.send(request).await.unwrap();
        }
        drop(input);

        assert_eq!(
            worker.run(pending()).await,
            DhtInfoHashTriageWorkerExit::InputClosed
        );
        assert_eq!(
            filter.calls(),
            vec![vec![id(1), id(2), id(3), id(4), id(5), id(6)]]
        );
        assert_eq!(lookup.calls(), vec![filtered]);
        assert_eq!(
            drain_get_peers(&mut get_peers_receiver),
            vec![request(1, 1), request(2, 2), request(6, 6)]
        );
        assert_eq!(
            drain_scrape(&mut scrape_receiver),
            vec![request(3, 3), request(4, 4)]
        );
        assert_eq!(clock.calls.load(Ordering::Relaxed), 2);
        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot,
            DhtInfoHashTriageStats {
                dequeued: 7,
                batches: 1,
                input_duplicates_dropped: 1,
                filter_calls: 1,
                filter_hashes_returned: 6,
                lookup_calls: 1,
                new: 3,
                scraped: 2,
                known: 1,
                ..DhtInfoHashTriageStats::default()
            }
        );
        assert_dequeued_is_conserved(snapshot);
    }

    #[tokio::test]
    async fn an_answer_that_cannot_be_used_drops_only_its_batch() {
        let filter = ScriptFilter::new([
            Step::Err("filter"),
            Step::Ok(vec![id(11)]),
            Step::Ok(Vec::new()),
        ]);
        let lookup = ScriptLookup::new([Step::Err("lookup")]);
        let clock = FixedClock::new(1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(3).unwrap());
        let (get_peers, mut get_peers_receiver) = dht_get_peers_channel();
        let (scrape, mut scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter.clone(),
            lookup.clone(),
            clock,
            config(1),
        );
        for value in 10..=12 {
            input.send(request(value, value)).await.unwrap();
        }
        drop(input);

        assert_eq!(
            worker.run(pending()).await,
            DhtInfoHashTriageWorkerExit::InputClosed
        );
        assert_eq!(
            filter.calls(),
            vec![vec![id(10)], vec![id(11)], vec![id(12)]]
        );
        assert_eq!(lookup.calls(), vec![vec![id(11)]]);
        assert!(drain_get_peers(&mut get_peers_receiver).is_empty());
        assert!(drain_scrape(&mut scrape_receiver).is_empty());
        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot,
            DhtInfoHashTriageStats {
                dequeued: 3,
                batches: 3,
                filter_calls: 3,
                filter_failures: 1,
                filter_hashes_returned: 1,
                blocked: 1,
                filter_failure_dropped: 1,
                lookup_calls: 1,
                lookup_failures: 1,
                lookup_failure_dropped: 1,
                ..DhtInfoHashTriageStats::default()
            }
        );
        assert_dequeued_is_conserved(snapshot);
    }

    /// One hash is blocked, one is new, and one is there under its other hash.
    #[tokio::test]
    async fn without_an_answer_the_same_is_asked_again_and_nothing_is_dropped() {
        let filter = ScriptFilter::new([
            Step::Silent,
            Step::Silent,
            Step::Ok(vec![id(11), id(12)]),
            Step::Ok(vec![id(13)]),
        ]);
        let lookup = ScriptLookup::with_other_hashes(
            [Step::Silent, Step::Ok(Vec::new()), Step::Ok(Vec::new())],
            [Step::Silent, Step::Ok(vec![id(12)])],
        );
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(4).unwrap());
        let (get_peers, mut get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter.clone(),
            lookup.clone(),
            FixedClock::new(1_000),
            config(3),
        );
        for value in 10..=13 {
            input.send(request(value, value)).await.unwrap();
        }
        drop(input);

        let exit = worker.run(pending()).await;
        assert_eq!(exit, DhtInfoHashTriageWorkerExit::InputClosed);
        let first = [id(10), id(11), id(12)].to_vec();
        let calls = [first.clone(), first.clone(), first, vec![id(13)]];
        assert_eq!(filter.calls(), calls);
        let allowed = [id(11), id(12)].to_vec();
        assert_eq!(lookup.calls(), [allowed.clone(), allowed, vec![id(13)]]);
        assert_eq!(
            drain_get_peers(&mut get_peers_receiver),
            [request(11, 11), request(13, 13)]
        );
        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot,
            DhtInfoHashTriageStats {
                dequeued: 4,
                batches: 2,
                filter_calls: 2,
                filter_hashes_returned: 3,
                blocked: 1,
                lookup_calls: 2,
                new: 2,
                known_other_name: 1,
                asked_again: 4,
                ..DhtInfoHashTriageStats::default()
            }
        );
        assert_dequeued_is_conserved(snapshot);
    }

    /// The batch stays, and nothing of it is counted as lost before the time is up.
    #[tokio::test(start_paused = true)]
    async fn as_long_as_no_answer_comes_the_batch_waits_and_the_counters_say_so() {
        const HOUR: Duration = Duration::from_secs(3_600);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(3).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            ScriptFilter::new(std::iter::repeat_with(|| Step::Silent).take(1_000)),
            ScriptLookup::new([]),
            FixedClock::new(1_000),
            DhtInfoHashTriageConfig {
                pause: PAUSE,
                ..config(2)
            },
        );
        for value in 1..=3 {
            input.send(request(value, value)).await.unwrap();
        }
        let during = stats.clone();
        let exit = worker.run(async move {
            tokio::time::sleep(HOUR).await;
            let stats = during.snapshot();
            assert_eq!((stats.dequeued, stats.shutdown_batch_dropped), (2, 0));
            // The pauses are 1, 2, 4, 8 and 16 seconds, and then half a minute each.
            assert!((120..=125).contains(&stats.asked_again), "{stats:?}");
            let waits = stats.no_answer_for.expect("a batch waits");
            assert!((HOUR - Duration::from_secs(1)..=HOUR).contains(&waits));
        });
        assert_eq!(
            exit.await,
            DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: 1,
                batch_dropped: 2,
            }
        );
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn a_torrent_saved_under_its_other_hash_is_not_asked_for() {
        const FRESH: i64 = 1_000;
        for (other_hash, asked_for) in [
            (Step::Ok(vec![id(2)]), &[1, 3][..]),
            // If the answer can't be used, it asks for more than it has to, and not for less.
            (Step::Err("no hash"), &[1, 2, 3]),
        ] {
            let failures = u64::from(matches!(other_hash, Step::Err(_)));
            let all = [1, 2, 3, 4, 5].map(id).to_vec();
            let lookup = ScriptLookup::with_other_hashes(
                [Step::Ok(vec![
                    // This one has no files yet, so they are asked for under the hash that it has here.
                    row(3, FilesStatus::NoInfo, None, None, None, FRESH),
                    row(4, FilesStatus::Single, None, Some(1), Some(1), FRESH),
                    row(5, FilesStatus::Single, None, None, None, FRESH),
                ])],
                [other_hash],
            );
            let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(5).unwrap());
            let (get_peers, mut get_peers_receiver) = dht_get_peers_channel();
            let (scrape, mut scrape_receiver) = dht_scrape_channel();
            let (worker, stats) = DhtInfoHashTriageWorker::with_config(
                receiver,
                get_peers,
                scrape,
                ScriptFilter::new([Step::Ok(all)]),
                lookup.clone(),
                FixedClock::new(FRESH),
                config(5),
            );
            for hash in 1..=5 {
                input.send(request(hash, 1)).await.unwrap();
            }
            drop(input);

            let exit = worker.run(pending()).await;
            assert_eq!(exit, DhtInfoHashTriageWorkerExit::InputClosed);
            assert_eq!(*lookup.other_hash_calls.lock().unwrap(), [[id(1), id(2)]]);
            let asked: Vec<_> = asked_for.iter().map(|hash| request(*hash, 1)).collect();
            assert_eq!(drain_get_peers(&mut get_peers_receiver), asked);
            assert_eq!(drain_scrape(&mut scrape_receiver), [request(5, 1)]);
            let snapshot = stats.snapshot();
            assert_eq!(snapshot.known_other_name, 1 - failures);
            assert_eq!(snapshot.other_hash_lookup_failures, failures);
            assert_eq!(snapshot.known, 1);
            assert_dequeued_is_conserved(snapshot);
        }
    }

    #[tokio::test]
    async fn duplicate_filter_and_lookup_rows_route_once_last_row_wins_and_stale_is_strict() {
        only_counts_before_900_need_a_scrape(1_000, Duration::from_micros(100)).await;
    }

    #[tokio::test]
    async fn zero_age_still_requires_older_counts() {
        only_counts_before_900_need_a_scrape(900, Duration::ZERO).await;
    }

    async fn only_counts_before_900_need_a_scrape(now: i64, age: Duration) {
        let filter = ScriptFilter::new([Step::Ok(vec![id(30), id(30), id(31)])]);
        let lookup = ScriptLookup::new([Step::Ok(vec![
            row(30, FilesStatus::NoInfo, None, None, None, 0),
            row(30, FilesStatus::Single, None, Some(1), Some(2), 900),
            row(31, FilesStatus::Single, None, Some(3), Some(4), 899),
        ])]);
        let clock = FixedClock::new(now);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(2).unwrap());
        let (get_peers, mut get_peers_receiver) = dht_get_peers_channel();
        let (scrape, mut scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter,
            lookup.clone(),
            clock.clone(),
            DhtInfoHashTriageConfig {
                rescrape_threshold: age,
                ..config(2)
            },
        );
        input.send(request(30, 30)).await.unwrap();
        input.send(request(31, 31)).await.unwrap();
        drop(input);

        assert_eq!(
            worker.run(pending()).await,
            DhtInfoHashTriageWorkerExit::InputClosed
        );
        assert_eq!(lookup.calls(), vec![vec![id(30), id(30), id(31)]]);
        assert!(drain_get_peers(&mut get_peers_receiver).is_empty());
        assert_eq!(drain_scrape(&mut scrape_receiver), vec![request(31, 31)]);
        assert_eq!(clock.calls.load(Ordering::Relaxed), 2);
        assert_eq!(stats.snapshot().known, 1);
        assert_eq!(stats.snapshot().filter_hashes_returned, 3);
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn foreign_filter_output_fails_batch_closed_before_lookup_or_route() {
        let filter = ScriptFilter::new([Step::Ok(vec![id(40), id(41)])]);
        let lookup = ScriptLookup::new([]);
        let clock = FixedClock::new(1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(1).unwrap());
        let (get_peers, mut get_peers_receiver) = dht_get_peers_channel();
        let (scrape, mut scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter,
            lookup.clone(),
            clock,
            config(1),
        );
        input.send(request(40, 40)).await.unwrap();
        drop(input);

        assert_eq!(
            worker.run(pending()).await,
            DhtInfoHashTriageWorkerExit::InputClosed
        );
        assert!(lookup.calls().is_empty());
        assert!(drain_get_peers(&mut get_peers_receiver).is_empty());
        assert!(drain_scrape(&mut scrape_receiver).is_empty());
        assert_eq!(stats.snapshot().unknown_filtered_hashes_dropped, 1);
        assert_eq!(stats.snapshot().filter_contract_dropped, 1);
        assert_eq!(stats.snapshot().lookup_calls, 0);
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn shutdown_cancels_a_blocked_filter_dependency_and_accounts_batch() {
        let filter = Arc::new(BlockingFilter {
            entered: Notify::new(),
        });
        let lookup = ScriptLookup::new([]);
        let clock = FixedClock::new(1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(3).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter.clone(),
            lookup.clone(),
            clock,
            config(3),
        );
        input.send(request(50, 50)).await.unwrap();
        input.send(request(50, 150)).await.unwrap();
        input.send(request(51, 51)).await.unwrap();
        drop(input);
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(worker.run(async move {
            let _ = shutdown_receiver.await;
        }));
        filter.entered.notified().await;
        shutdown_sender.send(()).unwrap();

        assert_eq!(
            task.await.unwrap(),
            DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: 0,
                batch_dropped: 2,
            }
        );
        assert!(lookup.calls().is_empty());
        assert_eq!(stats.snapshot().filter_calls, 1);
        assert_eq!(stats.snapshot().input_duplicates_dropped, 1);
        assert_eq!(stats.snapshot().shutdown_batch_dropped, 2);
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn shutdown_cancels_a_blocked_lookup_dependency_and_accounts_batch() {
        let filter = ScriptFilter::new([Step::Ok(vec![id(51)])]);
        let lookup = Arc::new(BlockingLookup {
            entered: Notify::new(),
        });
        let clock = FixedClock::new(1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(3).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter,
            lookup.clone(),
            clock,
            config(3),
        );
        input.send(request(51, 51)).await.unwrap();
        input.send(request(51, 151)).await.unwrap();
        input.send(request(52, 52)).await.unwrap();
        drop(input);
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(worker.run(async move {
            let _ = shutdown_receiver.await;
        }));
        lookup.entered.notified().await;
        shutdown_sender.send(()).unwrap();

        assert_eq!(
            task.await.unwrap(),
            DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: 0,
                batch_dropped: 1,
            }
        );
        assert_eq!(stats.snapshot().lookup_calls, 1);
        assert_eq!(stats.snapshot().input_duplicates_dropped, 1);
        assert_eq!(stats.snapshot().blocked, 1);
        assert_eq!(stats.snapshot().shutdown_batch_dropped, 1);
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn a_route_that_has_closed_refuses_each_hash_and_triage_goes_on() {
        for scrape_case in [false, true] {
            let filter = ScriptFilter::new([Step::Ok(vec![id(20), id(21), id(22)])]);
            let rows = if scrape_case {
                vec![
                    row(20, FilesStatus::Single, None, None, None, 1_000),
                    row(21, FilesStatus::Single, None, None, None, 1_000),
                    row(22, FilesStatus::Single, None, None, None, 1_000),
                ]
            } else {
                Vec::new()
            };
            let lookup = ScriptLookup::new([Step::Ok(rows)]);
            let clock = FixedClock::new(1_000);
            let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(3).unwrap());
            let (get_peers, get_peers_receiver) = dht_get_peers_channel();
            let (scrape, scrape_receiver) = dht_scrape_channel();
            if scrape_case {
                drop(scrape_receiver);
            } else {
                drop(get_peers_receiver);
            }
            let (worker, stats) = DhtInfoHashTriageWorker::with_config(
                receiver,
                get_peers,
                scrape,
                filter,
                lookup,
                clock,
                config(3),
            );
            input.send(request(20, 20)).await.unwrap();
            input.send(request(21, 21)).await.unwrap();
            input.send(request(22, 22)).await.unwrap();
            drop(input);

            // Whoever closed the route has ended, and the supervisor stops them all then.
            assert_eq!(
                worker.run(pending()).await,
                DhtInfoHashTriageWorkerExit::InputClosed
            );
            assert_eq!(stats.snapshot().route_closed_dropped, 3);
            assert_dequeued_is_conserved(stats.snapshot());
        }
    }

    #[tokio::test]
    async fn a_hash_behind_a_full_route_waits_and_then_takes_its_own() {
        let (get_peers, mut get_peers_receiver) = dht_get_peers_channel();
        for value in 0..DHT_GET_PEERS_ROUTE_CAPACITY {
            get_peers.send(request(value as u8, 1)).await.unwrap();
        }
        let filter = ScriptFilter::new([Step::Ok(vec![id(201), id(202)])]);
        let has_no_counts = row(202, FilesStatus::Single, None, None, None, 1_000);
        let lookup = ScriptLookup::new([Step::Ok(vec![has_no_counts])]);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(2).unwrap());
        let (scrape, mut scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter,
            lookup,
            FixedClock::new(1_000),
            config(2),
        );
        input.send(request(201, 201)).await.unwrap();
        input.send(request(202, 202)).await.unwrap();
        drop(input);
        let run = tokio::spawn(worker.run(pending()));
        yield_until(|| stats.snapshot().lookup_calls == 1).await;
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert!(!run.is_finished(), "the first hash waits for room");
        assert_eq!(stats.snapshot().scraped, 0, "the second waits behind it");

        assert!(get_peers_receiver.recv().await.is_some());
        assert_eq!(run.await.unwrap(), DhtInfoHashTriageWorkerExit::InputClosed);
        assert_eq!(
            drain_get_peers(&mut get_peers_receiver).last(),
            Some(&request(201, 201))
        );
        assert_eq!(
            drain_scrape(&mut scrape_receiver),
            [request(202, 202)],
            "there was always room for the second"
        );
        assert_dequeued_is_conserved(stats.snapshot());
    }

    /// Six hashes in one batch: 201, 203 and 206 are known, 202 and 205 are new, and 204 only lacks
    /// its seeders. There is no room for new ones, but for the other one.
    async fn known_hashes_among_waiting_ones() -> (
        JoinHandle<DhtInfoHashTriageWorkerExit>,
        tokio::sync::oneshot::Sender<()>,
        DhtInfoHashTriageStatsHandle,
        bitmagnet_dht::DhtGetPeersReceiver,
        bitmagnet_dht::DhtScrapeReceiver,
    ) {
        let (get_peers, get_peers_receiver) = dht_get_peers_channel();
        for value in 0..DHT_GET_PEERS_ROUTE_CAPACITY {
            get_peers.send(request(value as u8, 1)).await.unwrap();
        }
        let known = |hash| row(hash, FilesStatus::Single, None, Some(1), Some(2), 1_000);
        let has_no_counts = row(204, FilesStatus::Single, None, None, None, 1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(6).unwrap());
        let (scrape, scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            ScriptFilter::new([Step::Ok((201..=206).map(id).collect())]),
            ScriptLookup::new([Step::Ok(vec![
                known(201),
                known(203),
                has_no_counts,
                known(206),
            ])]),
            FixedClock::new(1_000),
            config(6),
        );
        for hash in 201..=206 {
            input.send(request(hash, hash)).await.unwrap();
        }
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let run = tokio::spawn(worker.run(async move {
            let _ = stopped.await;
        }));
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        (run, stop, stats, get_peers_receiver, scrape_receiver)
    }

    #[tokio::test]
    async fn a_known_hash_leaves_at_once_and_the_others_keep_their_order() {
        let (run, _stop, stats, mut get_peers, mut scrape) =
            known_hashes_among_waiting_ones().await;
        let counts = stats.snapshot();
        assert_eq!(counts.known, 3, "nobody has to make room for these");
        assert_eq!((counts.new, counts.scraped), (0, 0), "202 is the first");
        assert!(drain_scrape(&mut scrape).is_empty(), "204 waits behind 202");

        assert!(get_peers.recv().await.is_some());
        yield_until(|| stats.snapshot().scraped == 1).await;
        assert_eq!(stats.snapshot().new, 1, "205 waits for room of its own");
        assert_eq!(drain_scrape(&mut scrape), [request(204, 204)]);

        let new = drain_get_peers(&mut get_peers);
        assert_eq!(new.last(), Some(&request(202, 202)));
        yield_until(|| stats.snapshot().new == 2).await;
        assert_eq!(drain_get_peers(&mut get_peers), [request(205, 205)]);
        assert_eq!(run.await.unwrap(), DhtInfoHashTriageWorkerExit::InputClosed);
        assert_eq!(stats.snapshot().known, 3);
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn a_stop_drops_the_waiting_hashes_and_no_known_one() {
        let (run, stop, stats, _get_peers, _scrape) = known_hashes_among_waiting_ones().await;
        stop.send(()).unwrap();
        assert_eq!(
            run.await.unwrap(),
            DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: 0,
                batch_dropped: 3,
            }
        );
        assert_eq!(stats.snapshot().known, 3);
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn shutdown_at_observed_blocked_get_peers_send_commits_nothing() {
        let (get_peers, mut get_peers_receiver) = dht_get_peers_channel();
        for value in 0..DHT_GET_PEERS_ROUTE_CAPACITY {
            get_peers
                .send(request(value as u8, (value % 200 + 1) as u8))
                .await
                .unwrap();
        }
        let target = request(25, 225);
        let filter = ScriptFilter::new([Step::Ok(vec![target.info_hash])]);
        let lookup = ScriptLookup::new([Step::Ok(Vec::new())]);
        let clock = FixedClock::new(1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(1).unwrap());
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter,
            lookup,
            clock,
            config(1),
        );
        input.send(target).await.unwrap();
        drop(input);
        let observed = Arc::new(Notify::new());
        let hook_observed = observed.clone();
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(worker.run_with(
            async move {
                let _ = shutdown_receiver.await;
            },
            move |call, route, request| {
                assert_eq!(call, 1);
                assert_eq!(route, Route::New);
                assert_eq!(*request, target);
                hook_observed.notify_one();
            },
        ));
        observed.notified().await;
        tokio::task::yield_now().await;
        assert!(
            !task.is_finished(),
            "full get-peers route must block the send"
        );
        shutdown_sender.send(()).unwrap();

        assert_eq!(
            task.await.unwrap(),
            DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: 0,
                batch_dropped: 1,
            }
        );
        assert_eq!(drain_get_peers(&mut get_peers_receiver).len(), 100);
        assert_eq!(stats.snapshot().new, 0);
        assert_eq!(stats.snapshot().shutdown_batch_dropped, 1);
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn committed_prefix_blocked_get_peers_and_untouched_suffix_are_exact() {
        let (get_peers, mut get_peers_receiver) = dht_get_peers_channel();
        for value in 0..(DHT_GET_PEERS_ROUTE_CAPACITY - 1) {
            get_peers
                .send(request(value as u8, (value % 200 + 1) as u8))
                .await
                .unwrap();
        }
        let blocked = request(126, 126);
        let filter = ScriptFilter::new([Step::Ok(vec![id(125), id(126), id(127)])]);
        let lookup = ScriptLookup::new([Step::Ok(vec![row(
            127,
            FilesStatus::Single,
            None,
            Some(1),
            Some(2),
            0,
        )])]);
        let clock = FixedClock::new(1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(3).unwrap());
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter,
            lookup,
            clock.clone(),
            config(3),
        );
        input.send(request(125, 125)).await.unwrap();
        input.send(blocked).await.unwrap();
        input.send(request(127, 127)).await.unwrap();
        drop(input);
        let observed = Arc::new(Notify::new());
        let hook_observed = observed.clone();
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(worker.run_with(
            async move {
                let _ = shutdown_receiver.await;
            },
            move |call, route, request| {
                if call == 2 {
                    assert_eq!(route, Route::New);
                    assert_eq!(*request, blocked);
                    hook_observed.notify_one();
                }
            },
        ));
        observed.notified().await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished(), "the second get-peers send must block");
        shutdown_sender.send(()).unwrap();

        assert_eq!(
            task.await.unwrap(),
            DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: 0,
                batch_dropped: 2,
            }
        );
        assert_eq!(drain_get_peers(&mut get_peers_receiver).len(), 100);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.new, 1);
        assert_eq!(snapshot.shutdown_batch_dropped, 2);
        // It decides about the whole batch before it sends the first.
        assert_eq!(clock.calls.load(Ordering::Relaxed), 1);
        assert_dequeued_is_conserved(snapshot);
    }

    #[tokio::test]
    async fn shutdown_at_observed_blocked_scrape_send_commits_nothing() {
        let (scrape, mut scrape_receiver) = dht_scrape_channel();
        for value in 0..DHT_SCRAPE_ROUTE_CAPACITY {
            scrape
                .send(request(value as u8, (value % 200 + 1) as u8))
                .await
                .unwrap();
        }
        let target = request(225, 225);
        let filter = ScriptFilter::new([Step::Ok(vec![target.info_hash])]);
        let lookup = ScriptLookup::new([Step::Ok(vec![row(
            225,
            FilesStatus::Single,
            None,
            None,
            None,
            1_000,
        )])]);
        let clock = FixedClock::new(1_000);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(1).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter,
            lookup,
            clock,
            config(1),
        );
        input.send(target).await.unwrap();
        drop(input);
        let observed = Arc::new(Notify::new());
        let hook_observed = observed.clone();
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(worker.run_with(
            async move {
                let _ = shutdown_receiver.await;
            },
            move |call, route, request| {
                assert_eq!(call, 1);
                assert_eq!(route, Route::Scraped);
                assert_eq!(*request, target);
                hook_observed.notify_one();
            },
        ));
        observed.notified().await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished(), "full scrape route must block the send");
        shutdown_sender.send(()).unwrap();

        assert_eq!(
            task.await.unwrap(),
            DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: 0,
                batch_dropped: 1,
            }
        );
        assert_eq!(drain_scrape(&mut scrape_receiver).len(), 100);
        assert_eq!(stats.snapshot().scraped, 0);
        assert_eq!(stats.snapshot().shutdown_batch_dropped, 1);
        assert_dequeued_is_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn ready_shutdown_wins_over_final_eof_after_a_clock_driven_discard() {
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let clock = Arc::new(SignalingClock {
            now: 1_000,
            signal: Mutex::new(Some(shutdown_sender)),
        });
        let filter = ScriptFilter::new([Step::Ok(vec![id(240)])]);
        let lookup = ScriptLookup::new([Step::Ok(vec![row(
            240,
            FilesStatus::Single,
            None,
            Some(1),
            Some(2),
            900,
        )])]);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(1).unwrap());
        let (get_peers, _get_peers_receiver) = dht_get_peers_channel();
        let (scrape, _scrape_receiver) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            get_peers,
            scrape,
            filter,
            lookup,
            clock,
            config(1),
        );
        input.send(request(240, 240)).await.unwrap();
        drop(input);

        assert_eq!(
            worker
                .run(async move {
                    let _ = shutdown_receiver.await;
                })
                .await,
            DhtInfoHashTriageWorkerExit::Shutdown {
                queued_dropped: 0,
                batch_dropped: 0,
            }
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.known, 1);
        assert_dequeued_is_conserved(snapshot);
    }
}
