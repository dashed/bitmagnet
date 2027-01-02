//! The stage that saves the torrents that peers gave.
//!
//! It asks which of a batch's v2 hashes the database has already, plans what to write, has that
//! saved, and sends the torrents on to be scraped. Those that the writer has left out are blocked
//! under their other hash too. The queue, the batches and the stop are the business of
//! [`crate::stage`], and what the writer answers that of [`crate::batch_write`].

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_dht::queue;
use bitmagnet_dht::{DhtInfoHashTriageRequest, DhtScrapeInput, InfoHash};
use bitmagnet_model::BlobFile;
use bitmagnet_save_plan::Lookup;

use crate::batch_write::{self, Answer, DhtBatchWriter, Problem, Writes};
use crate::budget::Budget;
use crate::chunks::chunks;
use crate::other_names::DhtOtherNameBlocker;
use crate::persist_torrent::{
    DhtResolvedExistingV2, DhtTorrentPersistPlan, DhtTorrentPlanConfig, DhtTorrentPlanDiagnostic,
    DhtTorrentPlanner, DhtTorrentProjectionFailureReason, DhtTorrentWrite, FileListWriteMode,
};
use crate::questions::{DhtLookupError, Questions};
use crate::routes::{DhtPersistTorrentReceiver, DhtPersistTorrentRequest};
use crate::stage::{
    self, as_usize, reasons, Batch, Batches, Books, Counter, DhtCrawlerStagePlaces, Ended, Handed,
    Handoff, Held, NextQueue, Rest, Stage, StageStop,
};

/// Maximum raw requests in one production torrent-persistence batch.
pub(crate) const DHT_PERSIST_TORRENT_BATCH_LIMIT: usize = 1_000;
/// First-item-relative production flush interval.
pub(crate) const DHT_PERSIST_TORRENT_BATCH_INTERVAL: Duration = Duration::from_secs(60);
/// Maximum sorted unique full-v2 keys in one lookup call.
pub(crate) const DHT_PERSIST_TORRENT_LOOKUP_CHUNK_LIMIT: usize = 1_000;

/// One full-v2 identity already represented by a stored primary hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtExistingV2Row {
    /// Full BEP-52 identity returned for a requested lookup key.
    pub info_hash_v2: [u8; 32],
    /// Existing stored primary identity associated with that full-v2 hash.
    pub primary_info_hash: InfoHash,
}

/// Says which torrents with a v2 hash the database has already.
///
/// Each call gets sorted hashes, none twice and at least one, and at most as many as
/// [`DhtPersistTorrentWorkerConfig::lookup_chunk_limit`]. The rows may come in any order,
/// and several may have the same v2 hash. A row that nobody asked for makes the whole answer
/// worthless.
#[async_trait]
pub trait DhtTorrentV2Lookup: Send + Sync {
    async fn lookup_existing_v2(
        &self,
        info_hashes_v2: &[[u8; 32]],
    ) -> Result<Vec<DhtExistingV2Row>, DhtLookupError>;
}

/// Saves a plan: the torrents, their files, summaries, sources and pieces, and the jobs that
/// classify them. The jobs belong in the same transaction.
pub type DhtTorrentBatchWriter = dyn DhtBatchWriter<DhtTorrentWrite>;

/// Owned batching, lookup, and planning policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtPersistTorrentWorkerConfig {
    /// Maximum FIFO raw requests collected into one batch.
    pub batch_limit: NonZeroUsize,
    /// Flush deadline measured from the first request in each batch.
    pub batch_interval: Duration,
    /// Maximum sorted unique full-v2 keys supplied to one lookup call.
    pub lookup_chunk_limit: NonZeroUsize,
    /// Immutable deterministic planner policy used for every batch.
    pub plan_config: DhtTorrentPlanConfig,
    /// The pause before a batch is saved again. It doubles each time, up to 30 times as much.
    pub pause: Duration,
}

impl Default for DhtPersistTorrentWorkerConfig {
    fn default() -> Self {
        Self {
            batch_limit: NonZeroUsize::new(DHT_PERSIST_TORRENT_BATCH_LIMIT).unwrap(),
            batch_interval: DHT_PERSIST_TORRENT_BATCH_INTERVAL,
            lookup_chunk_limit: NonZeroUsize::new(DHT_PERSIST_TORRENT_LOOKUP_CHUNK_LIMIT).unwrap(),
            plan_config: DhtTorrentPlanConfig::default(),
            pause: batch_write::PAUSE,
        }
    }
}

reasons! {
    /// Why a torrent leaves this stage. Its scrape is a request of its own.
    enum Why {
        /// Somebody has blocked it, under this hash or its other one.
        Blocked,
        /// The database or the batch has it already, under its other hash.
        V2Double,
        /// The batch had it already.
        Double,
        CantBeSaved,
        Saved,
        Rejected,
        TooSlow,
        /// Saved or not.
        Unknown,
    }
}

#[cfg(kani)]
mod proofs {
    use super::Why;

    #[kani::proof]
    #[kani::unwind(10)]
    fn each_torrent_has_one_reason_even_at_a_stop() {
        crate::batch_write::proofs::two_ends([
            Why::Saved,
            Why::Blocked,
            Why::Rejected,
            Why::TooSlow,
            Why::Unknown,
        ]);
    }
}

impl From<Answer> for Why {
    fn from(answer: Answer) -> Self {
        match answer {
            Answer::Saved => Self::Saved,
            Answer::LeftOut => Self::Blocked,
            Answer::Unconfirmed(Problem::Rejected) => Self::Rejected,
            Answer::Unconfirmed(Problem::TooSlow) => Self::TooSlow,
            Answer::Unconfirmed(Problem::Unknown) => Self::Unknown,
        }
    }
}

/// What neither the books of the stage nor its writes have.
#[derive(Default)]
struct PlanCounts {
    blob_diagnostics: Counter,
    lookup_failures: Counter,
}

/// The stage's counters, to read them while it runs.
#[derive(Clone)]
pub struct DhtPersistTorrentWorkerStatsHandle {
    items: Books<Why>,
    writes: Arc<Writes>,
    questions: Arc<Questions>,
    plans: Arc<PlanCounts>,
}

/// One snapshot of the stage's counters.
///
/// Once the stage has ended, every request that was dequeued is in one of
/// `blocked_dropped`, `planner_v2_dropped`, `planner_primary_dropped`, `planner_projection_failed`,
/// `projected_persisted`, `writer_rejected_projected`, `writer_too_slow_projected`,
/// `writer_outcome_unknown_projected`, `shutdown_preplan_dropped` and `shutdown_write_abandoned`. A torrent counts as persisted
/// if the writer confirms it was saved and did not leave it out. Its rows may have been there already.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtPersistTorrentWorkerStats {
    pub dequeued: u64,
    /// Somebody has blocked the torrent, under this hash or its other one. An earlier try can have saved it
    /// without a reply. The final try left it out, so this says nothing about an earlier commit.
    pub blocked_dropped: u64,
    /// Another torrent has the same v2 hash, in the database or earlier in the batch.
    pub planner_v2_dropped: u64,
    /// The same hash was in the batch already.
    pub planner_primary_dropped: u64,
    /// It can't be saved. It is scraped all the same, as in Go.
    pub planner_projection_failed: u64,
    /// Files that were saved as rows only. Go says nothing about that either.
    pub planner_blob_diagnostics: u64,
    /// Lookups whose answer can't be used. The torrents that they were about count as new.
    pub lookup_failures: u64,
    /// How often a lookup before or after a save had no answer. Filter failures in the writer count as busy.
    pub asked_again: u64,
    /// Batches submitted to the writer. Splits and retries stay in the same batch.
    pub writer_calls: u64,
    /// Batches that were halved, and halves. Each time adds one part. Every part ends as one of the next
    /// four, unless the time is up.
    pub writer_halvings: u64,
    pub writer_successes: u64,
    /// The database refuses the torrent, or each try has failed.
    pub writer_rejections: u64,
    /// One torrent took too long by itself.
    pub writer_too_slow: u64,
    pub writer_outcomes_unknown: u64,
    /// Tries that have failed because the database could save nothing.
    pub writer_busy: u64,
    /// How long a batch has been waiting for a database that can save nothing, or gives no answer.
    pub not_saving_for: Option<Duration>,
    /// Batches stopped during a write or while an earlier attempt may have saved
    /// a remaining torrent. Each counts once, even between attempts.
    pub shutdown_writer_calls_abandoned: u64,
    pub projected_persisted: u64,
    pub writer_rejected_projected: u64,
    pub writer_too_slow_projected: u64,
    pub writer_outcome_unknown_projected: u64,
    /// All remaining torrents in the batches counted by `shutdown_writer_calls_abandoned`,
    /// including parts waiting after a split.
    pub shutdown_write_abandoned: u64,
    pub scrape_sent: u64,
    /// The stage that scrapes had ended.
    pub scrape_send_failures: u64,
    /// Scrapes of saved torrents that were still waiting for room when the time was up.
    pub shutdown_scrape_abandoned: u64,
    /// Never dequeued.
    pub shutdown_queued_dropped: u64,
    /// Dequeued requests dropped before submission or between attempts when
    /// no earlier write could have saved any remaining torrent in the batch.
    pub shutdown_preplan_dropped: u64,
}

impl DhtPersistTorrentWorkerStatsHandle {
    #[must_use]
    pub(crate) fn places(&self) -> DhtCrawlerStagePlaces {
        self.items.places()
    }

    /// The counts of requests and scrapes are of one moment, so their sums are right then.
    /// So are those of the writes among each other. All together they are right once the
    /// stage has ended.
    #[must_use]
    pub fn snapshot(&self) -> DhtPersistTorrentWorkerStats {
        let plans = &self.plans;
        let writes = self.writes.counts();
        let questions = self.questions.counts();
        // Its questions come before or after a batch is saved, so only one of them can be waiting.
        let waits_since = (questions.no_answer_since).or(writes.not_saving_since);
        let items = self.items.counts();
        DhtPersistTorrentWorkerStats {
            dequeued: items.taken,
            blocked_dropped: items.left(Why::Blocked),
            planner_v2_dropped: items.left(Why::V2Double),
            planner_primary_dropped: items.left(Why::Double),
            planner_projection_failed: items.left(Why::CantBeSaved),
            planner_blob_diagnostics: plans.blob_diagnostics.get(),
            lookup_failures: plans.lookup_failures.get(),
            asked_again: questions.asked_again,
            writer_calls: writes.sent,
            writer_halvings: writes.halved,
            writer_successes: writes.saved,
            writer_rejections: writes.rejected,
            writer_too_slow: writes.too_slow,
            writer_outcomes_unknown: writes.unknown,
            writer_busy: writes.busy,
            not_saving_for: waits_since.map(|since| since.elapsed()),
            shutdown_writer_calls_abandoned: items.acts_dropped,
            projected_persisted: items.left(Why::Saved),
            writer_rejected_projected: items.left(Why::Rejected),
            writer_too_slow_projected: items.left(Why::TooSlow),
            writer_outcome_unknown_projected: items.left(Why::Unknown),
            shutdown_write_abandoned: items.unsure,
            scrape_sent: items.handed_on,
            scrape_send_failures: items.refused,
            shutdown_scrape_abandoned: items.results_dropped,
            shutdown_queued_dropped: items.queue_dropped,
            shutdown_preplan_dropped: items.dropped,
        }
    }
}

/// How the stage ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DhtPersistTorrentWorkerExit {
    /// Nobody can send to it any more, and every batch has been sent to the writer. That says
    /// nothing about the answers.
    InputClosed,
    /// The time was up. The numbers are those of [`DhtPersistTorrentWorkerStats`].
    Shutdown {
        queued_dropped: usize,
        preplan_dropped: usize,
        write_abandoned: usize,
        scrape_abandoned: usize,
    },
}

/// The stage that saves torrents, one batch after the other, with its queue.
#[must_use = "the worker must be run to consume torrent-persistence requests"]
pub struct DhtPersistTorrentWorker {
    input: DhtPersistTorrentReceiver,
    stage: SaveTorrentStage,
    config: DhtPersistTorrentWorkerConfig,
    early: Option<Budget>,
    stats: DhtPersistTorrentWorkerStatsHandle,
}

impl DhtPersistTorrentWorker {
    #[cfg(test)]
    pub(crate) const fn config_for_test(&self) -> DhtPersistTorrentWorkerConfig {
        self.config
    }

    /// Construct a worker with an explicit immutable policy.
    ///
    /// Construction starts no task and performs no collaborator call.
    pub fn with_config(
        input: DhtPersistTorrentReceiver,
        scrape: DhtScrapeInput,
        other_names: DhtOtherNameBlocker,
        lookup: Arc<dyn DhtTorrentV2Lookup>,
        writer: Arc<DhtTorrentBatchWriter>,
        config: DhtPersistTorrentWorkerConfig,
    ) -> (Self, DhtPersistTorrentWorkerStatsHandle) {
        let stats = DhtPersistTorrentWorkerStatsHandle {
            items: Books::default(),
            writes: Arc::new(Writes::new(config.pause)),
            questions: Arc::default(),
            plans: Arc::default(),
        };
        stats.items.begin(NonZeroUsize::MIN, config.batch_limit);
        let stage = SaveTorrentStage {
            #[cfg(test)]
            before_plan: None,
            blob_encoder: None,
            scrape: NextQueue::new(scrape),
            other_names,
            lookup,
            lookup_chunk_limit: config.lookup_chunk_limit,
            planner: DhtTorrentPlanner::new(config.plan_config),
            writer,
            writes: Arc::clone(&stats.writes),
            questions: Arc::clone(&stats.questions),
            pause: config.pause,
            plans: Arc::clone(&stats.plans),
        };
        (
            Self {
                input,
                stage,
                config,
                early: None,
                stats: stats.clone(),
            },
            stats,
        )
    }

    /// See the actual requests the batch took from its queue.
    #[cfg(test)]
    pub(super) fn before_plan(mut self, see: BeforePlan) -> Self {
        self.stage.before_plan = Some(see);
        self
    }

    /// Override the blob encoder used during torrent planning (for deterministic durability tests).
    pub fn with_blob_encoder(mut self, encoder: BlobEncoderHook) -> Self {
        self.stage.blob_encoder = Some(encoder);
        self
    }

    /// Torrents hold parts of `budget` until they are saved. While it fills up, they don't wait for a full
    /// batch.
    pub(crate) fn saving_early(mut self, budget: Budget) -> Self {
        self.early = Some(budget);
        self
    }

    /// Saves torrents until nobody can send any more, or until `time_is_up`.
    pub async fn run(mut self, time_is_up: StageStop) -> DhtPersistTorrentWorkerExit {
        let batches = Batches {
            within: self.config.batch_interval,
            early: self.early,
        };
        let books = &self.stats.items;
        let ended = stage::run(self.stage, &mut self.input, batches, books, time_is_up).await;
        let items = books.counts();
        match ended {
            Ended::Done => DhtPersistTorrentWorkerExit::InputClosed,
            Ended::TimeIsUp => DhtPersistTorrentWorkerExit::Shutdown {
                queued_dropped: as_usize(items.queue_dropped),
                preplan_dropped: as_usize(items.dropped),
                write_abandoned: as_usize(items.unsure),
                scrape_abandoned: as_usize(items.results_dropped),
            },
        }
    }
}

#[cfg(test)]
type BeforePlan = Box<dyn Fn(&DhtPersistTorrentRequest) + Send + Sync>;

/// Custom blob encoder hook for deterministic failure-injection tests.
pub type BlobEncoderHook = Arc<dyn Fn(&[BlobFile]) -> Result<Vec<u8>, String> + Send + Sync>;

struct SaveTorrentStage {
    #[cfg(test)]
    before_plan: Option<BeforePlan>,
    blob_encoder: Option<BlobEncoderHook>,
    scrape: NextQueue<queue::Scrape, DhtInfoHashTriageRequest, queue::PersistTorrent>,
    other_names: DhtOtherNameBlocker,
    lookup: Arc<dyn DhtTorrentV2Lookup>,
    lookup_chunk_limit: NonZeroUsize,
    planner: DhtTorrentPlanner,
    writer: Arc<DhtTorrentBatchWriter>,
    writes: Arc<Writes>,
    questions: Arc<Questions>,
    /// Before the same question is asked again.
    pause: Duration,
    plans: Arc<PlanCounts>,
}

impl Stage for SaveTorrentStage {
    type At = queue::PersistTorrent;
    type Input = Batch<DhtPersistTorrentRequest>;
    type Found = DhtInfoHashTriageRequest;
    type Reason = Why;

    async fn work(&self, batch: Self::Input, held: &mut Held<Self>) -> Rest<Why> {
        let batch: Vec<_> = batch.into_iter().collect();
        #[cfg(test)]
        if let Some(see) = &self.before_plan {
            batch.iter().for_each(see);
        }
        let existing = self.existing_v2(&batch).await;
        let plan = match &self.blob_encoder {
            Some(encoder) => self
                .planner
                .plan_with_encoder(&batch, &existing, &mut |files| encoder(files)),
            None => self.planner.plan(&batch, &existing),
        };
        self.note(&plan);
        held.leave(as_usize(plan.counts.v2_dropped), Why::V2Double);
        held.leave(as_usize(plan.counts.primary_dropped), Why::Double);
        held.leave(as_usize(plan.counts.projection_failed), Why::CantBeSaved);
        if self.planner_refused_all_for_blob(&plan) {
            return Rest::Leave(Why::CantBeSaved);
        }
        let mut scrapes = plan.scrapes;
        let mut left_out = Vec::new();
        let rest = self
            .writes
            .run(held, plan.torrents, &*self.writer, |held, saved| {
                for scrape in scrapes.of(saved) {
                    held.found(scrape);
                }
                left_out.extend_from_slice(saved.left_out());
            })
            .await;
        self.other_names
            .block(&left_out, &batch, &self.questions, self.pause)
            .await;
        rest
    }

    async fn hand_on(&self, found: Self::Found, send: Handoff<'_, Self::At>) -> Handed<Self::At> {
        send.to(&self.scrape, found).await
    }
}

impl SaveTorrentStage {
    /// The torrents that the database has with a v2 hash of the batch. If several have the
    /// same one, the smallest info hash counts. After an answer that can't be used the other lookups
    /// are left out, and what is not known counts as new.
    async fn existing_v2(&self, batch: &[DhtPersistTorrentRequest]) -> DhtResolvedExistingV2 {
        let mut existing = DhtResolvedExistingV2::new();
        let asked = self.planner.v2_lookup_keys(batch);
        for (_, asked) in chunks(&asked, self.lookup_chunk_limit.get()) {
            let question = || self.lookup.lookup_existing_v2(asked);
            let rows = match self.questions.ask(self.pause, question).await {
                Ok(rows) if rows.is_empty() => continue,
                Ok(rows) => rows,
                Err(error) => {
                    self.plans.lookup_failures.one();
                    tracing::warn!(%error, "the lookup of v2 hashes failed");
                    break;
                }
            };
            let answer = rows
                .into_iter()
                .try_fold(Lookup::new(asked), |answer, row| {
                    let at = asked.binary_search(&row.info_hash_v2).ok();
                    answer.with_row(at, &row.info_hash_v2, row.primary_info_hash.as_bytes())
                });
            let Some(answer) = answer else {
                self.plans.lookup_failures.one();
                tracing::warn!("the lookup of v2 hashes gave one that nobody asked for");
                break;
            };
            for (full, name) in answer.names() {
                if let Some(name) = name {
                    existing.insert(full, InfoHash::from(name));
                }
            }
        }
        existing
    }

    fn planner_refused_all_for_blob(&self, plan: &DhtTorrentPersistPlan) -> bool {
        plan.torrents.is_empty()
            && !plan.projection_failures.is_empty()
            && plan.projection_failures.iter().all(|failure| {
                failure.reason == DhtTorrentProjectionFailureReason::BlobEncodingFailed
            })
    }

    fn note(&self, plan: &DhtTorrentPersistPlan) {
        for failure in &plan.projection_failures {
            match failure.reason {
                DhtTorrentProjectionFailureReason::WrongMetadata => {
                    tracing::warn!(
                        input_index = failure.input_index,
                        info_hash = %failure.info_hash,
                        "the metadata is of another torrent; the scrape is still made"
                    );
                }
                DhtTorrentProjectionFailureReason::BlobEncodingFailed => {
                    tracing::warn!(
                        input_index = failure.input_index,
                        info_hash = %failure.info_hash,
                        mode = ?FileListWriteMode::BlobOnly,
                        "refusing multi-file torrent atomically because blob encoding failed in blob-only mode"
                    );
                }
            }
        }
        for diagnostic in &plan.diagnostics {
            let DhtTorrentPlanDiagnostic::BlobEncodingFailed {
                input_index,
                info_hash,
                error,
            } = diagnostic;
            self.plans.blob_diagnostics.one();
            tracing::warn!(input_index, %info_hash, %error, "blob encoding failed while planning torrent");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, VecDeque};
    use std::future::pending;
    use std::net::{Ipv4Addr, SocketAddr};
    use std::sync::Mutex;

    use bitmagnet_db::SaveError;
    use bitmagnet_dht::dht_scrape_channel_with_capacity;
    use bitmagnet_metainfo::{Admitted, CheckedInfo};
    use sha1::Sha1;
    use sha2::{Digest, Sha256};
    use tokio::sync::oneshot;
    use tokio::time::Instant;

    use crate::budget::DhtHeldInfo;
    use crate::other_names::tests::blocker;
    use crate::routes::dht_persist_torrent_channel;

    use super::*;

    fn append_bytes(output: &mut Vec<u8>, value: &[u8]) {
        output.extend_from_slice(value.len().to_string().as_bytes());
        output.push(b':');
        output.extend_from_slice(value);
    }

    fn request(marker: u8, hash: [u8; 20], raw: &[u8]) -> DhtPersistTorrentRequest {
        DhtPersistTorrentRequest {
            info_hash: InfoHash::from_slice(&hash).unwrap(),
            source_node_addr: SocketAddr::from((Ipv4Addr::new(192, 0, 2, marker), 10_000)),
            meta_info: Arc::new(CheckedInfo::new(hash, raw).unwrap().admit().unwrap().into()),
        }
    }

    fn v1_request(marker: u8) -> DhtPersistTorrentRequest {
        let mut raw = b"d6:lengthi4096e4:name".to_vec();
        append_bytes(&mut raw, format!("worker-v1-{marker}.bin").as_bytes());
        raw.extend_from_slice(b"12:piece lengthi16384e6:pieces20:");
        raw.extend_from_slice(&[marker; 20]);
        raw.push(b'e');
        request(marker, Sha1::digest(&raw).into(), &raw)
    }

    fn v2_request(marker: u8) -> DhtPersistTorrentRequest {
        let name = format!("v2-{marker:06}");
        let mut raw = b"d9:file treed".to_vec();
        append_bytes(&mut raw, name.as_bytes());
        raw.extend_from_slice(b"d0:d6:lengthi1024e11:pieces root32:");
        raw.extend_from_slice(&[marker; 32]);
        raw.extend_from_slice(b"eee12:meta versioni2e4:name");
        append_bytes(&mut raw, name.as_bytes());
        raw.extend_from_slice(b"12:piece lengthi16384ee");
        let full: [u8; 32] = Sha256::digest(&raw).into();
        request(marker, full[..20].try_into().unwrap(), &raw)
    }

    /// What the database answers. It answers `T` for good once there are no more.
    struct Answers<T>(Mutex<VecDeque<Answer<T>>>);

    enum Answer<T> {
        Gives(T),
        /// The lookup, or the database refuses the batch.
        Fails(&'static str),
        Busy,
        TooMuch,
        Breaks,
        /// No reply came to the `COMMIT`.
        Unheard,
        Never,
    }
    use Answer::{Breaks, Busy, Fails, Gives, Never, TooMuch, Unheard};

    impl<T: Default> Answers<T> {
        async fn next(&self) -> Answer<T> {
            let answer = self.0.lock().unwrap().pop_front();
            match answer {
                Some(Never) => pending().await,
                Some(answer) => answer,
                None => Gives(T::default()),
            }
        }
    }

    struct Database {
        blocked: Vec<InfoHash>,
        lookups: Answers<Vec<DhtExistingV2Row>>,
        writes: Answers<()>,
        /// Whether it can save something else. `None` never answers. An empty script answers yes.
        can_save: Mutex<VecDeque<Option<bool>>>,
        looked_up: Mutex<Vec<Vec<[u8; 32]>>>,
        written: Mutex<Vec<Vec<InfoHash>>>,
    }

    impl Database {
        fn new(
            lookups: impl IntoIterator<Item = Answer<Vec<DhtExistingV2Row>>>,
            writes: impl IntoIterator<Item = Answer<()>>,
        ) -> Arc<Self> {
            Self::with_blocked(Vec::new(), lookups, writes)
        }

        fn with_blocked(
            blocked: Vec<InfoHash>,
            lookups: impl IntoIterator<Item = Answer<Vec<DhtExistingV2Row>>>,
            writes: impl IntoIterator<Item = Answer<()>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                blocked,
                lookups: Answers(Mutex::new(lookups.into_iter().collect())),
                writes: Answers(Mutex::new(writes.into_iter().collect())),
                can_save: Mutex::default(),
                looked_up: Mutex::default(),
                written: Mutex::default(),
            })
        }

        fn that_can_save(self: Arc<Self>, can: impl IntoIterator<Item = bool>) -> Arc<Self> {
            self.can_save
                .lock()
                .unwrap()
                .extend(can.into_iter().map(Some));
            self
        }

        fn looked_up(&self) -> Vec<Vec<[u8; 32]>> {
            self.looked_up.lock().unwrap().clone()
        }

        /// The torrents of each call.
        fn written(&self) -> Vec<Vec<InfoHash>> {
            self.written.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl DhtTorrentV2Lookup for Database {
        async fn lookup_existing_v2(
            &self,
            info_hashes_v2: &[[u8; 32]],
        ) -> Result<Vec<DhtExistingV2Row>, DhtLookupError> {
            self.looked_up.lock().unwrap().push(info_hashes_v2.to_vec());
            match self.lookups.next().await {
                Gives(rows) => Ok(rows),
                Fails(why) => Err(DhtLookupError::unusable(why)),
                Unheard => Err(DhtLookupError::no_answer("no answer")),
                _ => unreachable!(),
            }
        }
    }

    #[async_trait]
    impl DhtBatchWriter<DhtTorrentWrite> for Database {
        async fn write_batch(
            &self,
            torrents: &[DhtTorrentWrite],
        ) -> Result<Vec<InfoHash>, SaveError> {
            let torrents: Vec<_> = torrents.iter().map(|torrent| torrent.info_hash).collect();
            self.written.lock().unwrap().push(torrents.clone());
            let source = "no".into();
            let is_blocked = |torrent: &InfoHash| self.blocked.contains(torrent);
            Err(match self.writes.next().await {
                Gives(()) => return Ok(torrents.into_iter().filter(is_blocked).collect()),
                Fails(why) => SaveError::Rejected(why.into()),
                Busy => SaveError::Busy(source),
                TooMuch => SaveError::TooMuch(source),
                Breaks => SaveError::Failed(source),
                Unheard => SaveError::Unknown(source),
                Never => unreachable!(),
            })
        }

        async fn can_save(&self) -> bool {
            let can = self.can_save.lock().unwrap().pop_front();
            match can.unwrap_or(Some(true)) {
                Some(answer) => answer,
                None => pending().await,
            }
        }
    }

    const HOUR: Duration = Duration::from_secs(3_600);

    /// How a stage has ended, and what the next one got.
    struct End {
        exit: DhtPersistTorrentWorkerExit,
        stats: DhtPersistTorrentWorkerStats,
        /// For how long nothing could be saved, just before the time was up.
        not_saving_for: Option<Duration>,
        scrapes: Vec<InfoHash>,
        suppliers: Vec<SocketAddr>,
    }

    /// Has a stage work on the requests, in batches of this size and with lookups of up to two
    /// hashes. If it still waits for something after an hour, the time is up.
    async fn run(
        database: &Arc<Database>,
        requests: Vec<DhtPersistTorrentRequest>,
        batch_limit: usize,
        room_for_scrapes: Option<usize>,
    ) -> End {
        // It panics unless the clock is paused, and then the hour below would be a real one.
        tokio::time::advance(Duration::ZERO).await;
        let (input, receiver) = dht_persist_torrent_channel();
        for request in requests {
            input.send(request).await.unwrap();
        }
        drop(input);
        let room = NonZeroUsize::new(room_for_scrapes.unwrap_or(1)).unwrap();
        let (scrape, mut scrapes) = dht_scrape_channel_with_capacity(room);
        if room_for_scrapes.is_none() {
            scrapes.close();
        }
        let config = DhtPersistTorrentWorkerConfig {
            batch_limit: NonZeroUsize::new(batch_limit).unwrap(),
            lookup_chunk_limit: NonZeroUsize::new(2).unwrap(),
            ..DhtPersistTorrentWorkerConfig::default()
        };
        let (worker, stats) = DhtPersistTorrentWorker::with_config(
            receiver,
            scrape,
            blocker(),
            database.clone(),
            database.clone(),
            config,
        );
        let (time, is_up) = oneshot::channel::<()>();
        let worker = tokio::spawn(worker.run(crate::stage::test_stage_stop(async move {
            let _ = is_up.await;
        })));
        // This only waits until nothing else has anything to do.
        tokio::time::sleep(HOUR).await;
        let not_saving_for = stats.snapshot().not_saving_for;
        let _ = time.send(());
        let exit = worker.await.unwrap();
        let mut end = End {
            exit,
            stats: stats.snapshot(),
            not_saving_for,
            scrapes: Vec::new(),
            suppliers: Vec::new(),
        };
        while let Ok(scrape) = scrapes.try_recv() {
            end.scrapes.push(scrape.info_hash);
            end.suppliers.push(scrape.source_node_addr);
        }
        end
    }

    /// Notes how much memory the torrents have while it saves.
    struct Weighs {
        budget: Budget,
        held: Mutex<Vec<usize>>,
    }

    #[async_trait]
    impl DhtTorrentV2Lookup for Weighs {
        async fn lookup_existing_v2(
            &self,
            _: &[[u8; 32]],
        ) -> Result<Vec<DhtExistingV2Row>, DhtLookupError> {
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl DhtBatchWriter<DhtTorrentWrite> for Weighs {
        async fn write_batch(&self, _: &[DhtTorrentWrite]) -> Result<Vec<InfoHash>, SaveError> {
            self.held.lock().unwrap().push(self.budget.stats().held);
            Err(SaveError::Rejected("no".into()))
        }

        async fn can_save(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn torrents_have_their_memory_until_the_database_has_answered() {
        let budget = Budget::new(102_400);
        let database = Arc::new(Weighs {
            budget: budget.clone(),
            held: Mutex::default(),
        });
        let (input, receiver) = dht_persist_torrent_channel();
        for marker in 1..=3 {
            let mut share = budget.share();
            share.resize(100, Instant::now()).await.unwrap();
            let mut request = v1_request(marker);
            let info = Admitted::clone(&request.meta_info);
            request.meta_info = Arc::new(DhtHeldInfo::new(info, share));
            input.send(request).await.unwrap();
        }
        drop(input);
        let (scrape, _scrapes) = dht_scrape_channel_with_capacity(NonZeroUsize::MIN);
        let (worker, stats) = DhtPersistTorrentWorker::with_config(
            receiver,
            scrape,
            blocker(),
            database.clone(),
            database.clone(),
            DhtPersistTorrentWorkerConfig {
                batch_limit: NonZeroUsize::new(2).unwrap(),
                ..DhtPersistTorrentWorkerConfig::default()
            },
        );
        worker.run(crate::stage::test_stage_stop(pending())).await;
        assert_eq!(stats.snapshot().writer_rejections, 3);
        // The first batch has two torrents. It is refused, and then each of its halves. All of it stays until
        // the last answer.
        assert_eq!(*database.held.lock().unwrap(), [300, 300, 300, 100]);
        assert_eq!(budget.stats().held, 0);
    }

    /// Each request ends in one way.
    fn assert_each_is_counted_once(stats: DhtPersistTorrentWorkerStats) {
        assert_eq!(
            stats.dequeued,
            stats.blocked_dropped
                + stats.planner_v2_dropped
                + stats.planner_primary_dropped
                + stats.planner_projection_failed
                + stats.projected_persisted
                + stats.writer_rejected_projected
                + stats.writer_too_slow_projected
                + stats.writer_outcome_unknown_projected
                + stats.shutdown_preplan_dropped
                + stats.shutdown_write_abandoned,
            "{stats:?}"
        );
        if stats.shutdown_preplan_dropped + stats.shutdown_write_abandoned == 0 {
            assert_eq!(
                stats.writer_calls + stats.writer_halvings,
                stats.writer_successes
                    + stats.writer_rejections
                    + stats.writer_too_slow
                    + stats.writer_outcomes_unknown,
                "{stats:?}"
            );
        }
    }

    /// Three torrents to save, among them one with a v2 hash. One of them comes twice, one is
    /// stored under another hash, and one is not what it was asked for.
    fn mixed_batch() -> (Vec<DhtPersistTorrentRequest>, DhtExistingV2Row) {
        let (stored, mut unusable) = (v2_request(2), v1_request(3));
        unusable.info_hash = InfoHash::ZERO;
        let row = DhtExistingV2Row {
            info_hash_v2: stored.meta_info.info_hash_v2().unwrap(),
            primary_info_hash: InfoHash::from_slice(&[0xff; 20]).unwrap(),
        };
        let requests = vec![
            v1_request(1),
            v1_request(1),
            v2_request(1),
            stored,
            unusable,
            v1_request(4),
        ];
        (requests, row)
    }

    /// Both parts succeed, even when a part leaves out all its rows.
    /// Each omitted row counts once and only the others go on to Scrape.
    #[tokio::test(start_paused = true)]
    async fn a_saved_half_can_still_leave_out_a_torrent() {
        // Original positions omitted and retained, respectively.
        const CASES: [(&[usize], &[usize]); 8] = [
            (&[], &[0, 1, 2]),
            (&[0], &[1, 2]),
            (&[1], &[0, 2]),
            (&[2], &[0, 1]),
            (&[0, 1], &[2]),
            (&[0, 2], &[1]),
            (&[1, 2], &[0]),
            (&[0, 1, 2], &[]),
        ];
        for order in [[3, 1, 2], [3, 2, 1]] {
            let requests = order.map(v1_request);
            let keys = requests.each_ref().map(|request| request.info_hash);
            let ids = |positions: &[usize]| positions.iter().map(|&i| keys[i]).collect::<Vec<_>>();
            for (omitted, kept) in CASES {
                let database = Database::with_blocked(
                    ids(omitted),
                    [],
                    [Fails("split"), Gives(()), Gives(())],
                );
                let end = run(&database, requests.to_vec(), 3, Some(3)).await;
                assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
                assert_eq!(database.written(), [&keys[..], &keys[..1], &keys[1..]]);
                assert_eq!(
                    end.stats,
                    DhtPersistTorrentWorkerStats {
                        dequeued: 3,
                        writer_calls: 1,
                        writer_halvings: 1,
                        writer_successes: 2,
                        projected_persisted: kept.len() as u64,
                        blocked_dropped: omitted.len() as u64,
                        scrape_sent: kept.len() as u64,
                        ..DhtPersistTorrentWorkerStats::default()
                    },
                    "counts for {order:?} omitting {omitted:?}"
                );
                assert_eq!(
                    end.scrapes,
                    ids(kept),
                    "scrapes for {order:?} omitting {omitted:?}"
                );
                let suppliers: Vec<_> =
                    kept.iter().map(|&i| requests[i].source_node_addr).collect();
                assert_eq!(
                    end.suppliers, suppliers,
                    "suppliers for {order:?} omitting {omitted:?}"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocked_torrent_is_not_saved_and_not_scraped() {
        let (one, other) = (v1_request(1), v2_request(2));
        for batch_limit in [1, 2] {
            let database = Database::with_blocked(vec![other.info_hash], [], []);
            let requests = vec![one.clone(), other.clone()];
            let end = run(&database, requests, batch_limit, Some(2)).await;
            assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
            assert_eq!(
                database.written().concat(),
                [one.info_hash, other.info_hash]
            );
            assert_eq!(end.scrapes, [one.info_hash]);
            assert_eq!(end.stats.blocked_dropped, 1);
            assert_eq!(end.stats.projected_persisted, 1);
            assert_each_is_counted_once(end.stats);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn whatever_becomes_of_a_batch_each_request_is_counted_once() {
        let (requests, row) = mixed_batch();
        let saved = [v1_request(1), v2_request(1), v1_request(4)].map(|request| request.info_hash);
        let scraped = [saved[0], saved[1], InfoHash::ZERO, saved[2]];
        let planned = DhtPersistTorrentWorkerStats {
            dequeued: 6,
            planner_v2_dropped: 1,
            planner_primary_dropped: 1,
            planner_projection_failed: 1,
            writer_calls: 1,
            ..DhtPersistTorrentWorkerStats::default()
        };
        let looked_up = || Gives(vec![row]);
        let cases = [
            (
                "saved",
                Database::new([looked_up()], [Gives(())]),
                DhtPersistTorrentWorkerExit::InputClosed,
                DhtPersistTorrentWorkerStats {
                    writer_successes: 1,
                    projected_persisted: 3,
                    scrape_sent: 4,
                    ..planned
                },
            ),
            (
                "refused",
                Database::new([looked_up()], [(); 5].map(|()| Fails("no"))),
                DhtPersistTorrentWorkerExit::InputClosed,
                DhtPersistTorrentWorkerStats {
                    writer_halvings: 2,
                    writer_rejections: 3,
                    writer_rejected_projected: 3,
                    ..planned
                },
            ),
            (
                "saved or not",
                Database::new(
                    [looked_up()],
                    [
                        Unheard,
                        Fails("no"),
                        TooMuch,
                        Fails("no"),
                        TooMuch,
                        Fails("no"),
                    ],
                ),
                DhtPersistTorrentWorkerExit::InputClosed,
                DhtPersistTorrentWorkerStats {
                    writer_halvings: 2,
                    writer_outcomes_unknown: 3,
                    writer_outcome_unknown_projected: 3,
                    ..planned
                },
            ),
            (
                "the time is up during the lookup",
                Database::new([Never], []),
                DhtPersistTorrentWorkerExit::Shutdown {
                    queued_dropped: 0,
                    preplan_dropped: 6,
                    write_abandoned: 0,
                    scrape_abandoned: 0,
                },
                DhtPersistTorrentWorkerStats {
                    dequeued: 6,
                    shutdown_preplan_dropped: 6,
                    ..DhtPersistTorrentWorkerStats::default()
                },
            ),
            (
                "the time is up during the write",
                Database::new([looked_up()], [Never]),
                DhtPersistTorrentWorkerExit::Shutdown {
                    queued_dropped: 0,
                    preplan_dropped: 0,
                    write_abandoned: 3,
                    scrape_abandoned: 0,
                },
                DhtPersistTorrentWorkerStats {
                    shutdown_writer_calls_abandoned: 1,
                    shutdown_write_abandoned: 3,
                    ..planned
                },
            ),
        ];
        for (name, database, exit, stats) in cases {
            let end = run(&database, requests.clone(), 6, Some(10)).await;
            assert_eq!((end.exit, end.stats), (exit, stats), "{name}");
            assert_each_is_counted_once(end.stats);
            let is_planned = stats.writer_calls == 1;
            assert_eq!(
                database.written().first(),
                is_planned.then(|| saved.to_vec()).as_ref()
            );
            let is_saved = stats.writer_successes == 1;
            assert_eq!(
                end.scrapes,
                if is_saved { &scraped[..] } else { &[] },
                "{name}"
            );
        }
    }

    fn hashes(requests: &[DhtPersistTorrentRequest]) -> Vec<InfoHash> {
        requests.iter().map(|request| request.info_hash).collect()
    }

    /// Retries and halvings submit parts of the original plan. A second lookup
    /// would now prefer the other name of the hybrid.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_splits_the_plan_without_choosing_names_again() {
        let (a, first, other) = crate::other_names::tests::hybrid("a hybrid torrent");
        let full = a.meta_info.info_hash_v2().unwrap();
        let b = DhtPersistTorrentRequest {
            info_hash: other,
            ..a.clone()
        };
        let (second, last) = (v1_request(1), v1_request(2));
        let all = [first, second.info_hash, last.info_hash];
        let batch = vec![a.clone(), b.clone(), a, b, second, last];
        let no = || Fails("last torrent");
        let database = Database::new(
            [Gives(vec![]), Gives(vec![stored(full, other)])],
            [no(), Busy, Gives(()), no(), Gives(()), no()],
        );
        let end = run(&database, batch, 6, Some(6)).await;
        assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
        assert_eq!(database.looked_up(), [[full]]);
        let parts = [
            &all[..],
            &all[..1],
            &all[..1],
            &all[1..],
            &all[1..2],
            &all[2..],
        ];
        assert_eq!(database.written(), parts);
        assert_eq!(end.stats.planner_v2_dropped, 2);
        assert_eq!(end.stats.planner_primary_dropped, 1);
        assert_eq!(end.stats.writer_busy, 1);
        assert_eq!(end.stats.writer_halvings, 2);
        assert_eq!(end.stats.writer_rejected_projected, 1);
        assert_eq!(end.stats.projected_persisted, 2);
        assert_eq!(end.scrapes, all[..2]);
        assert_each_is_counted_once(end.stats);
    }

    /// The database refuses the third of five torrents.
    #[tokio::test(start_paused = true)]
    async fn a_refused_torrent_costs_no_other() {
        let requests: Vec<_> = (1..=5).map(v1_request).collect();
        let all = hashes(&requests);
        let no = || Fails("no");
        let writes = [no(), Gives(()), no(), no(), Gives(())];
        let database = Database::new([], writes);
        let end = run(&database, requests, 5, Some(10)).await;
        let parts = [&all[..], &all[..2], &all[2..], &all[2..3], &all[3..]];
        assert_eq!(database.written(), parts);
        assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
        assert_eq!(end.scrapes, [all[0], all[1], all[3], all[4]]);
        assert_eq!(
            end.stats,
            DhtPersistTorrentWorkerStats {
                dequeued: 5,
                writer_calls: 1,
                writer_halvings: 2,
                writer_successes: 2,
                writer_rejections: 1,
                projected_persisted: 4,
                writer_rejected_projected: 1,
                scrape_sent: 4,
                ..DhtPersistTorrentWorkerStats::default()
            }
        );
        assert_each_is_counted_once(end.stats);
    }

    /// A batch of three, and what it takes until each torrent of it has ended.
    #[tokio::test(start_paused = true)]
    async fn what_follows_from_an_error_depends_on_what_it_says_about_the_batch() {
        struct Case {
            name: &'static str,
            writes: Vec<Answer<()>>,
            can_save: Vec<bool>,
            /// How many torrents each try was about.
            tries: Vec<usize>,
            stats: DhtPersistTorrentWorkerStats,
        }
        let batch = DhtPersistTorrentWorkerStats {
            dequeued: 3,
            writer_calls: 1,
            ..DhtPersistTorrentWorkerStats::default()
        };
        let all_saved = DhtPersistTorrentWorkerStats {
            writer_successes: 1,
            projected_persisted: 3,
            scrape_sent: 3,
            ..batch
        };
        let cases = [
            Case {
                name: "a busy database gets the same batch again",
                writes: vec![Busy, Busy, Busy, Busy, Busy, Gives(())],
                can_save: vec![],
                tries: vec![3; 6],
                stats: DhtPersistTorrentWorkerStats {
                    writer_busy: 5,
                    ..all_saved
                },
            },
            Case {
                name: "so does one that can save nothing else either",
                writes: vec![Breaks, Breaks, Breaks, Breaks, Gives(())],
                can_save: vec![false, true, false, true],
                tries: vec![3; 5],
                stats: DhtPersistTorrentWorkerStats {
                    writer_busy: 2,
                    ..all_saved
                },
            },
            Case {
                name: "three failures without another reason are the fault of the batch",
                writes: vec![Breaks, Breaks, Breaks, Breaks, Breaks, Breaks, Gives(())],
                can_save: vec![],
                tries: vec![3, 3, 3, 1, 1, 1, 2],
                stats: DhtPersistTorrentWorkerStats {
                    writer_halvings: 1,
                    writer_successes: 1,
                    writer_rejections: 1,
                    projected_persisted: 2,
                    writer_rejected_projected: 1,
                    scrape_sent: 2,
                    ..batch
                },
            },
            Case {
                name: "one torrent that takes too long is given up if the database works",
                writes: vec![TooMuch, TooMuch, TooMuch, Gives(())],
                can_save: vec![false, true],
                tries: vec![3, 1, 1, 2],
                stats: DhtPersistTorrentWorkerStats {
                    writer_halvings: 1,
                    writer_successes: 1,
                    writer_too_slow: 1,
                    writer_busy: 1,
                    projected_persisted: 2,
                    writer_too_slow_projected: 1,
                    scrape_sent: 2,
                    ..batch
                },
            },
            Case {
                name: "each part of a batch that may be saved may be saved too",
                writes: vec![
                    Unheard,
                    TooMuch,
                    Busy,
                    Fails("no"),
                    Fails("no"),
                    Gives(()),
                    TooMuch,
                ],
                can_save: vec![],
                tries: vec![3, 3, 1, 1, 2, 1, 1],
                stats: DhtPersistTorrentWorkerStats {
                    writer_halvings: 2,
                    writer_successes: 1,
                    writer_outcomes_unknown: 2,
                    writer_busy: 1,
                    projected_persisted: 1,
                    writer_outcome_unknown_projected: 2,
                    scrape_sent: 1,
                    ..batch
                },
            },
            Case {
                name: "it may be saved by another try",
                writes: vec![Unheard, Breaks, Gives(())],
                can_save: vec![],
                tries: vec![3; 3],
                stats: all_saved,
            },
        ];
        for case in cases {
            let requests: Vec<_> = (1..=3).map(v1_request).collect();
            let database = Database::new([], case.writes).that_can_save(case.can_save);
            let end = run(&database, requests, 3, Some(10)).await;
            let tries: Vec<_> = database.written().iter().map(Vec::len).collect();
            assert_eq!(tries, case.tries, "{}", case.name);
            assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
            assert_eq!(end.stats, case.stats, "{}", case.name);
            assert_each_is_counted_once(end.stats);
        }
    }

    /// Without an answer nobody knows whether the torrent is there already.
    #[tokio::test(start_paused = true)]
    async fn without_an_answer_the_same_is_asked_again_and_nothing_is_saved_meanwhile() {
        let (requests, row) = mixed_batch();
        let answered = || Gives(vec![row]);
        let database = Database::new([answered()], []);
        let expected = run(&database, requests.clone(), 6, Some(10)).await;
        let asked = database.looked_up();

        let silent = Database::new([Unheard, Unheard, answered()], []);
        let end = run(&silent, requests.clone(), 6, Some(10)).await;
        assert_eq!(
            silent.looked_up(),
            [&asked[..1], &asked[..1], &asked].concat()
        );
        assert_eq!(silent.written(), database.written());
        assert_eq!(end.scrapes, expected.scrapes);
        assert_eq!(
            end.stats,
            DhtPersistTorrentWorkerStats {
                asked_again: 2,
                ..expected.stats
            }
        );

        let never = std::iter::repeat_with(|| Unheard).take(1_000);
        let database = Database::new(never, []);
        let end = run(&database, requests, 6, Some(10)).await;
        assert!(database.written().is_empty());
        let waits = end.stats.not_saving_for.expect("a batch waits");
        assert!((HOUR - Duration::from_secs(1)..=HOUR).contains(&waits));
        assert_each_is_counted_once(end.stats);
    }

    /// The batch stays, and nothing of it is counted as lost before the time is up.
    #[tokio::test(start_paused = true)]
    async fn while_the_database_can_save_nothing_the_batch_waits_and_the_counters_say_so() {
        let requests: Vec<_> = (1..=3).map(v1_request).collect();
        let busy = std::iter::repeat_with(|| Busy).take(1_000);
        for (before, dropped, unsure, saved) in [
            (vec![], 3, 0, 0),
            // It may be saved.
            (vec![Unheard], 0, 3, 0),
            // The first torrent may be saved, and has ended. The others wait, and are not saved.
            (vec![Fails("no"), Unheard, Unheard, Unheard], 2, 0, 0),
            // The first one is saved. The others wait, and may be saved too.
            (vec![Unheard, TooMuch, Gives(())], 0, 2, 1),
        ] {
            let writes = before.into_iter().chain(busy.clone());
            let database = Database::new([], writes);
            let end = run(&database, requests.clone(), 3, Some(10)).await;
            assert_eq!(
                end.exit,
                DhtPersistTorrentWorkerExit::Shutdown {
                    queued_dropped: 0,
                    preplan_dropped: dropped,
                    write_abandoned: unsure,
                    // A batch hands on what it has saved once all of it has ended.
                    scrape_abandoned: saved,
                }
            );
            assert_each_is_counted_once(end.stats);
            // The pauses are 1, 2, 4, 8 and 16 seconds, and then half a minute each.
            assert!(
                (120..=125).contains(&end.stats.writer_busy),
                "{:?}",
                end.stats
            );
            assert_eq!(end.stats.not_saving_for, None, "nothing waits any more");
            let waits = end.not_saving_for.expect("a batch waits");
            assert!((HOUR - Duration::from_secs(3)..=HOUR).contains(&waits));
        }
    }

    /// Waiting for an availability check is different from waiting for a write.
    /// Only the latter can still save the part. An earlier lost reply matters at either stop.
    #[tokio::test(start_paused = true)]
    async fn a_stop_while_asking_if_the_database_can_save_keeps_only_prior_doubt() {
        let requests = [4, 1, 3, 5, 2].map(v1_request);
        let all = hashes(&requests);
        let first = &all[..2];
        let last = &all[2..];
        let planned = DhtPersistTorrentWorkerStats {
            dequeued: 5,
            writer_calls: 1,
            writer_halvings: 1,
            ..DhtPersistTorrentWorkerStats::default()
        };
        for (whole, answer, checking, unsure) in [
            (false, Breaks, true, 0),
            (true, Breaks, true, 3),
            (false, Unheard, true, 3),
            (false, Never, false, 3),
        ] {
            let writes = whole
                .then_some(Unheard)
                .into_iter()
                .chain([TooMuch, Gives(()), answer]);
            let database = Database::new([], writes).that_can_save(whole.then_some(true));
            if checking {
                database.can_save.lock().unwrap().push_back(None);
            }
            let end = run(&database, requests.to_vec(), 5, Some(5)).await;
            let mut tried = vec![all.clone(), first.to_vec(), last.to_vec()];
            if whole {
                tried.insert(0, all.clone());
            }
            assert_eq!(database.written(), tried);
            assert!(database.can_save.lock().unwrap().is_empty());
            assert_eq!(end.not_saving_for, None);
            assert!(end.scrapes.is_empty());
            assert_eq!(
                end.exit,
                DhtPersistTorrentWorkerExit::Shutdown {
                    queued_dropped: 0,
                    preplan_dropped: 3 - unsure,
                    write_abandoned: unsure,
                    scrape_abandoned: 2,
                }
            );
            assert_eq!(
                end.stats,
                DhtPersistTorrentWorkerStats {
                    writer_successes: 1,
                    projected_persisted: 2,
                    shutdown_preplan_dropped: (3 - unsure) as u64,
                    shutdown_write_abandoned: unsure as u64,
                    shutdown_writer_calls_abandoned: u64::from(unsure > 0),
                    shutdown_scrape_abandoned: 2,
                    ..planned
                }
            );
        }

        let database =
            Database::new([], [TooMuch, Gives(()), Breaks, Gives(())]).that_can_save([true]);
        let end = run(&database, requests.to_vec(), 5, Some(5)).await;
        assert_eq!(database.written(), [all.as_slice(), first, last, last]);
        assert!(database.can_save.lock().unwrap().is_empty());
        assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
        assert_eq!(end.scrapes, all);
        assert_eq!(
            end.stats,
            DhtPersistTorrentWorkerStats {
                writer_successes: 2,
                projected_persisted: 5,
                scrape_sent: 5,
                ..planned
            }
        );
    }

    /// Losing a reply for the first half must not erase a lost reply for the whole.
    #[tokio::test(start_paused = true)]
    async fn a_narrower_lost_reply_keeps_the_rest_in_doubt() {
        let requests: Vec<_> = (1..=4).map(v1_request).collect();
        let all = hashes(&requests);
        for whole in [false, true] {
            let writes = whole
                .then_some(Unheard)
                .into_iter()
                .chain([TooMuch, Unheard, Gives(())])
                .chain(std::iter::repeat_with(|| Busy).take(1_000));
            let database = Database::new([], writes);
            let end = run(&database, requests.clone(), 4, Some(4)).await;
            let calls = database.written();
            let start = 1 + usize::from(whole);
            assert!(calls[..start].iter().all(|batch| batch == &all));
            assert_eq!(calls[start], all[..2]);
            assert_eq!(calls[start + 1], all[..2]);
            assert!(end.stats.writer_busy > 0);
            let waiting = &calls[start + 2..];
            assert_eq!(waiting.len() as u64, end.stats.writer_busy);
            assert!(waiting.iter().all(|batch| batch == &all[2..]));
            assert_eq!(
                end.exit,
                DhtPersistTorrentWorkerExit::Shutdown {
                    queued_dropped: 0,
                    preplan_dropped: if whole { 0 } else { 2 },
                    write_abandoned: if whole { 2 } else { 0 },
                    scrape_abandoned: 2,
                },
                "only a lost reply for the whole covers the second half"
            );
            assert_eq!(end.stats.shutdown_writer_calls_abandoned, u64::from(whole));
            assert_eq!(end.stats.projected_persisted, 2);
            assert_eq!(end.stats.writer_successes, 1);
            assert_eq!(end.stats.writer_outcomes_unknown, 0);
            assert!(end.scrapes.is_empty());
            assert_each_is_counted_once(end.stats);
        }
    }

    /// Losing a reply while the database cannot save still leaves the whole batch
    /// in doubt. Only the two later answers can release their own unblocked rows.
    #[tokio::test(start_paused = true)]
    async fn a_retry_after_an_unavailable_probe_releases_only_confirmed_torrents() {
        let requests = [4, 1, 3, 5, 2].map(v1_request);
        let keys = requests.each_ref().map(|request| request.info_hash);
        let database = Database::with_blocked(
            vec![keys[1], keys[3]],
            [],
            [
                Unheard,
                TooMuch,
                Gives(()),
                Fails("split the last three"),
                Fails("refuse the third"),
                Unheard,
                Gives(()),
            ],
        )
        .that_can_save([false, true]);
        let end = run(&database, requests.to_vec(), 5, Some(5)).await;
        assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
        assert_eq!(
            database.written(),
            [
                &keys[..],
                &keys[..],
                &keys[..2],
                &keys[2..],
                &keys[2..3],
                &keys[3..],
                &keys[3..],
            ]
        );
        assert_eq!(end.scrapes, [keys[0], keys[4]]);
        assert_eq!(end.suppliers, [0, 4].map(|i| requests[i].source_node_addr));
        assert_eq!(
            end.stats,
            DhtPersistTorrentWorkerStats {
                dequeued: 5,
                writer_calls: 1,
                writer_busy: 1,
                writer_halvings: 2,
                writer_successes: 2,
                writer_outcomes_unknown: 1,
                writer_outcome_unknown_projected: 1,
                blocked_dropped: 2,
                projected_persisted: 2,
                scrape_sent: 2,
                ..DhtPersistTorrentWorkerStats::default()
            }
        );
        assert_each_is_counted_once(end.stats);
    }

    #[tokio::test(start_paused = true)]
    async fn a_later_answer_confirms_only_its_own_torrents() {
        let requests = [1, 2, 3, 4].map(v1_request);
        let [a, b, _, d] = requests.each_ref().map(|request| request.info_hash);
        let database = Database::new(
            [],
            [
                Unheard,
                TooMuch,
                Unheard,
                Gives(()),
                Fails("split the second half"),
                Fails("refuse the third"),
                Gives(()),
            ],
        );
        let end = run(&database, requests.into(), 4, Some(4)).await;
        assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
        assert_eq!(end.scrapes, [a, b, d]);
        assert_eq!(
            end.stats,
            DhtPersistTorrentWorkerStats {
                dequeued: 4,
                writer_calls: 1,
                writer_halvings: 2,
                writer_successes: 2,
                writer_outcomes_unknown: 1,
                projected_persisted: 3,
                writer_outcome_unknown_projected: 1,
                scrape_sent: 3,
                ..DhtPersistTorrentWorkerStats::default()
            }
        );
        assert_each_is_counted_once(end.stats);
    }

    /// Nothing can drop a task that never waits. Its stage would go on for as long as the database is busy.
    #[tokio::test]
    async fn also_without_a_pause_between_the_tries_the_stage_ends_when_its_time_is_up() {
        let tries = 1_000;
        let busy = std::iter::repeat_with(|| Busy).take(tries);
        let database = Database::new([], busy);
        let (input, receiver) = dht_persist_torrent_channel();
        input.send(v1_request(1)).await.unwrap();
        drop(input);
        let (scrape, _scrapes) = dht_scrape_channel_with_capacity(NonZeroUsize::MIN);
        let (worker, stats) = DhtPersistTorrentWorker::with_config(
            receiver,
            scrape,
            blocker(),
            database.clone(),
            database.clone(),
            DhtPersistTorrentWorkerConfig {
                pause: Duration::ZERO,
                ..DhtPersistTorrentWorkerConfig::default()
            },
        );
        let exit = worker.run(crate::stage::test_stage_stop(async move {
            while stats.snapshot().writer_busy == 0 {
                tokio::task::yield_now().await;
            }
        }));
        assert_eq!(
            exit.await,
            DhtPersistTorrentWorkerExit::Shutdown {
                queued_dropped: 0,
                preplan_dropped: 1,
                write_abandoned: 0,
                scrape_abandoned: 0,
            }
        );
        assert!(database.written().len() < tries);
    }

    /// Two saved torrents await their scrape while a lost reply about the
    /// other half is still being resolved. The receiver waits for the worker to exit.
    #[tokio::test(start_paused = true)]
    async fn the_scrapes_of_a_saved_half_wait_for_the_whole_batch() {
        let requests = [4, 1, 3, 2].map(v1_request);
        let [a, b, c, d] = requests.each_ref().map(|request| request.info_hash);
        let calls = [
            vec![a, b, c, d],
            vec![a, b],
            vec![c, d],
            vec![c, d],
            vec![c],
            vec![d],
        ];
        // Refusing a single torrent after the lost reply cannot undo a commit.
        for (last, room, sent, refused, waiting, active) in [
            (Never, Some(2), 0, 0, 2, 1),
            (Fails("fourth"), Some(1), 1, 0, 1, 0),
            (Fails("fourth"), None, 0, 2, 0, 0),
            (Fails("fourth"), Some(2), 2, 0, 0, 0),
        ] {
            let database = Database::new(
                [],
                [TooMuch, Gives(()), Unheard, TooMuch, Fails("third"), last],
            );
            let end = run(&database, requests.to_vec(), 4, room).await;
            assert_eq!(database.written(), calls);
            let accepted = &requests[..as_usize(sent)];
            assert_eq!(end.scrapes, hashes(accepted), "only the accepted prefix");
            assert_eq!(
                end.suppliers,
                accepted
                    .iter()
                    .map(|r| r.source_node_addr)
                    .collect::<Vec<_>>(),
                "each scrape keeps its supplier"
            );
            let exit = if waiting == 0 {
                DhtPersistTorrentWorkerExit::InputClosed
            } else {
                DhtPersistTorrentWorkerExit::Shutdown {
                    queued_dropped: 0,
                    preplan_dropped: 0,
                    write_abandoned: as_usize(active),
                    scrape_abandoned: as_usize(waiting),
                }
            };
            assert_eq!(end.exit, exit);
            assert_eq!(
                end.stats,
                DhtPersistTorrentWorkerStats {
                    dequeued: 4,
                    writer_calls: 1,
                    writer_halvings: 2,
                    writer_successes: 1,
                    projected_persisted: 2,
                    writer_outcomes_unknown: 2 - active,
                    writer_outcome_unknown_projected: 2 - active,
                    shutdown_writer_calls_abandoned: active,
                    shutdown_write_abandoned: active,
                    scrape_sent: sent,
                    scrape_send_failures: refused,
                    shutdown_scrape_abandoned: waiting,
                    ..DhtPersistTorrentWorkerStats::default()
                }
            );
            assert_each_is_counted_once(end.stats);
        }
    }

    /// Three successful pairs are interleaved with a rejection, a timeout and
    /// a refusal after a lost reply. Each pair can omit either or both names.
    #[tokio::test(start_paused = true)]
    async fn only_members_of_their_own_confirmed_parts_reach_the_scrape_queue() {
        let requests = [9, 2, 7, 1, 6, 3, 8, 4, 5].map(v1_request);
        let attempts = || {
            [
                (0..9, Fails("batch")),
                (0..4, Fails("left")),
                (0..2, Gives(())),
                (2..4, Fails("left remainder")),
                (2..3, Fails("third")),
                (3..4, TooMuch),
                (4..9, Unheard),
                (4..9, Fails("retry")),
                (4..6, Gives(())),
                (6..9, Fails("right remainder")),
                (6..7, Fails("seventh")),
                (7..9, Gives(())),
            ]
        };
        let calls = attempts().map(|(part, _)| hashes(&requests[part]));
        let confirmed = [0, 1, 4, 5, 7, 8];
        // A pending write stops handoff. Only the earlier successful
        // replies can have left names out by the time the stage stops.
        for cut in 0..=calls.len() {
            let called = if cut == 0 { calls.len() } else { cut };
            let done = called - usize::from(cut > 0);
            let pairs = [3, 9, 12].into_iter().filter(|&n| n <= done).count();
            let rejected = usize::from(done >= 5);
            let slow = usize::from(done >= 6);
            let unknown = usize::from(done >= 11);
            let active = 9 - 2 * pairs - rejected - slow - unknown;
            let answered = &confirmed[..2 * pairs];
            for mask in 0..(1 << answered.len()) {
                let omitted: Vec<_> = answered
                    .iter()
                    .enumerate()
                    .filter(|(bit, _)| mask & (1 << bit) != 0)
                    .map(|(_, &i)| requests[i].info_hash)
                    .collect();
                let mut replies = attempts().map(|(_, reply)| reply);
                if cut > 0 {
                    replies[cut - 1] = Never;
                }
                let writes = replies.into_iter().take(called);
                let database = Database::with_blocked(omitted.clone(), [], writes);
                let end = run(&database, requests.to_vec(), 9, Some(9)).await;
                assert_eq!(
                    database.written(),
                    calls[..called],
                    "part order at {mask}/{cut}"
                );

                let saved: Vec<_> = answered
                    .iter()
                    .map(|&i| &requests[i])
                    .filter(|r| !omitted.contains(&r.info_hash))
                    .collect();
                let sent = if cut == 0 { saved.len() } else { 0 };
                let waiting = saved.len() - sent;
                let exit = if cut == 0 {
                    DhtPersistTorrentWorkerExit::InputClosed
                } else {
                    DhtPersistTorrentWorkerExit::Shutdown {
                        queued_dropped: 0,
                        preplan_dropped: 0,
                        write_abandoned: active,
                        scrape_abandoned: waiting,
                    }
                };
                assert_eq!(end.exit, exit);
                assert_eq!(
                    end.scrapes,
                    saved[..sent]
                        .iter()
                        .map(|r| r.info_hash)
                        .collect::<Vec<_>>(),
                    "confirmed members at {mask}/{cut}"
                );
                assert_eq!(
                    end.suppliers,
                    saved[..sent]
                        .iter()
                        .map(|r| r.source_node_addr)
                        .collect::<Vec<_>>()
                );
                assert_eq!(
                    end.stats,
                    DhtPersistTorrentWorkerStats {
                        dequeued: 9,
                        blocked_dropped: (2 * pairs - saved.len()) as u64,
                        writer_calls: 1,
                        writer_halvings: [1, 2, 4, 8, 10].into_iter().filter(|&n| n <= done).count()
                            as u64,
                        writer_successes: pairs as u64,
                        writer_rejections: rejected as u64,
                        writer_too_slow: slow as u64,
                        writer_outcomes_unknown: unknown as u64,
                        projected_persisted: saved.len() as u64,
                        writer_rejected_projected: rejected as u64,
                        writer_too_slow_projected: slow as u64,
                        writer_outcome_unknown_projected: unknown as u64,
                        shutdown_writer_calls_abandoned: u64::from(cut > 0),
                        shutdown_write_abandoned: active as u64,
                        scrape_sent: sent as u64,
                        shutdown_scrape_abandoned: waiting as u64,
                        ..DhtPersistTorrentWorkerStats::default()
                    },
                    "split accounting at {mask}/{cut}"
                );
                assert_each_is_counted_once(end.stats);
            }
        }
    }

    /// The stage that scrapes has room for one, and takes none.
    #[tokio::test(start_paused = true)]
    async fn a_saved_torrent_that_waits_for_its_scrape_is_not_counted_as_dropped() {
        let (requests, row) = mixed_batch();
        let database = Database::new([Gives(vec![row])], [Gives(())]);
        let end = run(&database, requests, 6, Some(1)).await;
        assert_eq!(
            end.exit,
            DhtPersistTorrentWorkerExit::Shutdown {
                queued_dropped: 0,
                preplan_dropped: 0,
                write_abandoned: 0,
                scrape_abandoned: 3,
            }
        );
        assert_eq!(end.scrapes, [v1_request(1).info_hash]);
        assert_eq!(
            (end.stats.scrape_sent, end.stats.shutdown_scrape_abandoned),
            (1, 3)
        );
        assert_eq!(end.stats.projected_persisted, 3);
        assert_each_is_counted_once(end.stats);
    }

    #[tokio::test(start_paused = true)]
    async fn one_batch_makes_no_difference_to_the_next() {
        let requests: Vec<_> = (1..=5).map(v1_request).collect();
        let hashes: Vec<_> = requests.iter().map(|request| request.info_hash).collect();
        let writes = || [Fails("no"), Gives(()), Unheard, Unheard, Unheard, Gives(())];

        let database = Database::new([], writes());
        let end = run(&database, requests.clone(), 1, Some(10)).await;
        assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
        let tries = [0, 1, 2, 2, 2, 3, 4].map(|n| vec![hashes[n]]);
        assert_eq!(database.written(), tries);
        assert!(database.looked_up().is_empty(), "they have no v2 hash");
        assert_eq!(end.scrapes, [hashes[1], hashes[3], hashes[4]]);
        let expected = DhtPersistTorrentWorkerStats {
            dequeued: 5,
            writer_calls: 5,
            writer_successes: 3,
            writer_rejections: 1,
            writer_outcomes_unknown: 1,
            projected_persisted: 3,
            writer_rejected_projected: 1,
            writer_outcome_unknown_projected: 1,
            scrape_sent: 3,
            ..DhtPersistTorrentWorkerStats::default()
        };
        assert_eq!(end.stats, expected);

        // The next stage has ended. That is no reason to save less.
        let end = run(&Database::new([], writes()), requests, 1, None).await;
        assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
        assert_eq!(
            end.stats,
            DhtPersistTorrentWorkerStats {
                scrape_sent: 0,
                scrape_send_failures: 3,
                ..expected
            }
        );
    }

    /// Both orders have the same totals. Only the successful batch owes
    /// a scrape for its request without a row.
    #[tokio::test(start_paused = true)]
    async fn each_batch_releases_only_its_own_scrapes() {
        let mut requests = [1, 2, 3, 4].map(v1_request);
        requests[0].info_hash = InfoHash::ZERO;
        requests[3].info_hash = InfoHash::from([3; 20]);
        for (answers, pair) in [
            ([Gives(()), Fails("no")], [0, 1]),
            ([Fails("no"), Gives(())], [2, 3]),
        ] {
            let database = Database::new([], answers);
            let end = run(&database, requests.to_vec(), 2, Some(4)).await;
            assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
            assert_eq!(
                database.written(),
                [vec![requests[1].info_hash], vec![requests[2].info_hash]]
            );
            assert_eq!(end.scrapes, pair.map(|i| requests[i].info_hash));
            assert_eq!(end.suppliers, pair.map(|i| requests[i].source_node_addr));
            assert_eq!(
                end.stats,
                DhtPersistTorrentWorkerStats {
                    dequeued: 4,
                    planner_projection_failed: 2,
                    projected_persisted: 1,
                    writer_rejected_projected: 1,
                    writer_calls: 2,
                    writer_successes: 1,
                    writer_rejections: 1,
                    scrape_sent: 2,
                    ..DhtPersistTorrentWorkerStats::default()
                }
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_scrape_without_a_row_goes_with_the_first_confirmed_part() {
        let mut requests = [1, 2, 3].map(v1_request);
        requests[2].info_hash = InfoHash::ZERO;
        let [first, second, _] = requests.each_ref().map(|r| r.info_hash);

        // The last request goes before the second even if the first
        // confirmation left out its only row.
        for omitted in [true, false] {
            let database = Database::with_blocked(
                if omitted { vec![first] } else { vec![] },
                [],
                [Fails("split"), Gives(()), Gives(())],
            );
            let end = run(&database, requests.to_vec(), 3, Some(3)).await;
            assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
            assert_eq!(
                database.written(),
                [vec![first, second], vec![first], vec![second]]
            );
            let order: &[usize] = if omitted { &[2, 1] } else { &[0, 2, 1] };
            let expected: Vec<_> = order.iter().map(|&i| requests[i].info_hash).collect();
            let suppliers: Vec<_> = order
                .iter()
                .map(|&i| requests[i].source_node_addr)
                .collect();
            assert_eq!(
                end.scrapes, expected,
                "scrape order with first omitted = {omitted}"
            );
            assert_eq!(end.suppliers, suppliers);
            assert_eq!(end.stats.writer_successes, 2);
            assert_eq!(end.stats.planner_projection_failed, 1);
            assert_eq!(end.stats.blocked_dropped, u64::from(omitted));
            assert_each_is_counted_once(end.stats);
        }

        // An empty write, like any other, still needs a confirmation.
        let database = Database::new([], [Fails("no")]);
        let end = run(&database, vec![requests[2].clone()], 1, Some(1)).await;
        assert_eq!(database.written(), [[]]);
        assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
        assert_eq!(end.stats.writer_rejections, 1);
        assert!(end.scrapes.is_empty());
        assert_each_is_counted_once(end.stats);
    }

    /// As in Go: such a torrent may be in the database, and then its scrape is of use.
    #[tokio::test(start_paused = true)]
    async fn a_batch_without_a_usable_torrent_is_written_and_scraped() {
        let mut unusable = v1_request(1);
        unusable.info_hash = InfoHash::ZERO;
        let database = Database::new([], []);
        let end = run(&database, vec![unusable], 1, Some(1)).await;
        assert_eq!(database.written(), [[]]);
        assert_eq!(end.scrapes, [InfoHash::ZERO]);
        assert_each_is_counted_once(end.stats);
    }

    fn sorted_v2_hashes(requests: &[DhtPersistTorrentRequest]) -> Vec<[u8; 32]> {
        let hashes = requests
            .iter()
            .map(|it| it.meta_info.info_hash_v2().unwrap());
        hashes.collect::<BTreeSet<_>>().into_iter().collect()
    }

    fn stored(info_hash_v2: [u8; 32], primary_info_hash: InfoHash) -> DhtExistingV2Row {
        DhtExistingV2Row {
            info_hash_v2,
            primary_info_hash,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn lookup_keys_are_sorted_unique_and_chunked() {
        let requests = [3, 1, 2, 1].map(v2_request).to_vec();
        let hashes = sorted_v2_hashes(&requests);
        let database = Database::new([], []);
        let end = run(&database, requests, 4, Some(10)).await;
        assert_eq!(database.looked_up(), [&hashes[..2], &hashes[2..]]);
        assert_eq!(end.stats.projected_persisted, 3);
        assert_eq!(end.stats.lookup_failures, 0);
    }

    /// Each time, the first hash is stored under another primary hash.
    #[tokio::test(start_paused = true)]
    async fn after_a_failed_lookup_the_rest_counts_as_new() {
        let requests = [1, 2, 3, 4, 5].map(v2_request).to_vec();
        let hashes = sorted_v2_hashes(&requests);
        let nobody_asked = stored([0xff; 32], InfoHash::ZERO);
        for (second, name) in [
            (Fails("no database"), "an error"),
            (
                Gives(vec![stored(hashes[2], InfoHash::ZERO), nobody_asked]),
                "a hash that nobody asked for",
            ),
        ] {
            let first = Gives(vec![stored(hashes[0], InfoHash::ZERO)]);
            let database = Database::new([first, second], []);
            let end = run(&database, requests.clone(), 5, Some(10)).await;
            assert_eq!(
                database.looked_up(),
                [&hashes[..2], &hashes[2..4]],
                "{name}"
            );
            assert_eq!(end.stats.lookup_failures, 1, "{name}");
            assert_eq!(end.stats.planner_v2_dropped, 1, "{name}");
            assert_eq!(end.stats.projected_persisted, 4, "{name}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn of_several_torrents_with_a_v2_hash_the_smallest_counts() {
        let request = v2_request(1);
        let hash = request.meta_info.info_hash_v2().unwrap();
        let larger = InfoHash::from_slice(&[0xff; 20]).unwrap();
        for (others, is_saved) in [([larger, larger], true), ([larger, InfoHash::ZERO], false)] {
            let rows = [others[0], request.info_hash, others[1]];
            let rows = rows.map(|primary| stored(hash, primary)).to_vec();
            let database = Database::new([Gives(rows)], []);
            let end = run(&database, vec![request.clone()], 1, Some(1)).await;
            assert_eq!(end.stats.projected_persisted, u64::from(is_saved));
            assert_eq!(end.stats.planner_v2_dropped, u64::from(!is_saved));
        }
    }

    /// Several rows for each of the first two names, then the second lookup has to be retried.
    /// A bad answer must leave exactly the first lookup in force.
    #[tokio::test(start_paused = true)]
    async fn only_complete_answers_choose_the_stored_names() {
        let mut requests = [1, 2, 3, 4, 5].map(v2_request);
        requests.sort_unstable_by_key(|r| r.meta_info.info_hash_v2().unwrap());
        let keys = requests
            .each_ref()
            .map(|r| r.meta_info.info_hash_v2().unwrap());
        let [a, b, c, d, e] = requests.each_ref().map(|r| r.info_hash);
        let mut input: Vec<_> = requests.into_iter().rev().collect();
        input.push(input[3].clone()); // b again
        let larger = InfoHash::from_slice(&[0xff; 20]).unwrap();
        assert!(InfoHash::ZERO < a && b < larger);
        let mut first = vec![
            stored(keys[0], a),
            stored(keys[0], InfoHash::ZERO),
            stored(keys[1], larger),
            stored(keys[1], b),
            stored(keys[1], b),
        ];
        let before = stored(keys[1], InfoHash::ZERO);
        let here = stored(keys[2], InfoHash::ZERO);
        let after = stored(keys[4], InfoHash::ZERO);
        for _ in 0..2 {
            for (second, failed, saved) in [
                (Gives(vec![here]), false, vec![d, b]),
                (Gives(vec![]), false, vec![d, c, b]),
                (Fails("unusable"), true, vec![e, d, c, b]),
                (Gives(vec![here, before]), true, vec![e, d, c, b]),
                (Gives(vec![after, here]), true, vec![e, d, c, b]),
            ] {
                let lookups = [
                    Gives(first.clone()),
                    Unheard,
                    Unheard,
                    second,
                    Gives(vec![after]),
                ];
                let database = Database::new(lookups, []);
                let end = run(&database, input.clone(), 6, Some(10)).await;
                let middle = &keys[2..4];
                let mut asked = vec![&keys[..2], middle, middle, middle];
                if !failed {
                    asked.push(&keys[4..]);
                }
                assert_eq!(
                    database.looked_up(),
                    asked,
                    "repeat only unanswered lookups"
                );
                assert_eq!(
                    database.written(),
                    std::slice::from_ref(&saved),
                    "save under the selected names"
                );
                assert_eq!(end.scrapes, saved, "scrape the saved names");
                assert_eq!(end.exit, DhtPersistTorrentWorkerExit::InputClosed);
                assert_eq!(end.stats.asked_again, 2);
                assert_eq!(end.stats.lookup_failures, u64::from(failed));
                assert_eq!(end.stats.planner_primary_dropped, 1);
                assert_eq!(end.stats.projected_persisted, saved.len() as u64);
                assert_eq!(end.stats.planner_v2_dropped, 5 - saved.len() as u64);
                assert_each_is_counted_once(end.stats);
            }
            first.reverse();
        }

        let never = std::iter::repeat_with(|| Unheard).take(1_000);
        let database = Database::new(std::iter::once(Gives(first)).chain(never), []);
        let end = run(&database, input, 6, Some(10)).await;
        let asked = database.looked_up();
        assert!(asked.len() > 2);
        assert_eq!(asked[0], keys[..2]);
        assert!(asked[1..].iter().all(|page| page == &keys[2..4]));
        assert!(database.written().is_empty());
        assert!(end.scrapes.is_empty());
        assert_eq!(end.stats.shutdown_preplan_dropped, 6);
        assert_each_is_counted_once(end.stats);
    }

    #[test]
    fn the_defaults_are_those_of_go() {
        let config = DhtPersistTorrentWorkerConfig::default();
        assert_eq!(config.batch_limit.get(), 1_000);
        assert_eq!(config.batch_interval, Duration::from_secs(60));
        assert_eq!(config.lookup_chunk_limit.get(), 1_000);
        assert_eq!(config.plan_config, DhtTorrentPlanConfig::default());
    }

    mod histories {
        //! Read the scrape receiver after the real worker has processed a batch.
        //! Each scripted success reports the saved part with blocked rows removed.
        //! A request without a projected row travels with the first confirmed part.
        //! All others wait for confirmation of their own key. The first supplier wins.
        use super::{
            assert_each_is_counted_once, run, v1_request, Answer, Breaks, Busy, Database,
            DhtPersistTorrentWorkerExit, Fails, Gives, InfoHash, TooMuch, Unheard,
        };

        use std::ops::ControlFlow;

        use crate::lean_program::{assert_agreed, config};
        use bitmagnet_campaign::prelude::*;
        use bitmagnet_campaign::{Refusal, Seen};

        #[derive(Clone, Debug)]
        struct Scenario {
            offered: Vec<u8>,
            projected: u8,
            barred: u8,
            replies: Vec<u8>,
        }

        fn history(g: &mut Source) -> Scenario {
            Scenario {
                offered: g.draw(&gens::vec(gens::int(0..=5u8)).len(1..=8)),
                projected: g.draw(&gens::int(0..=63u8)),
                barred: g.draw(&gens::int(0..=63u8)),
                replies: g.draw(&gens::vec(gens::int(0..=5u8)).len(0..=9)),
            }
        }

        fn shrink(
            h: &Scenario,
            visit: &mut dyn FnMut(Scenario) -> ControlFlow<()>,
        ) -> ControlFlow<()> {
            for i in 0..h.replies.len() {
                let mut v = h.clone();
                v.replies.remove(i);
                visit(v)?;
            }
            if h.offered.len() > 1 {
                for i in 0..h.offered.len() {
                    let mut v = h.clone();
                    v.offered.remove(i);
                    visit(v)?;
                }
            }
            for i in 0..6 {
                let bit = 1 << i;
                if h.barred & bit != 0 {
                    visit(Scenario {
                        barred: h.barred - bit,
                        ..h.clone()
                    })?;
                }
                if h.projected & bit != 0 {
                    visit(Scenario {
                        projected: h.projected - bit,
                        ..h.clone()
                    })?;
                }
            }
            ControlFlow::Continue(())
        }

        fn answer(i: u8) -> Answer<()> {
            match i {
                0 => Gives(()),
                1 => Unheard,
                2 => Fails("rejected"),
                3 => TooMuch,
                4 => Busy,
                5 => Breaks,
                _ => unreachable!(),
            }
        }

        fn compare(h: Scenario) -> Result<Seen, Refusal> {
            let mut keys = std::collections::BTreeSet::new();
            let mut first = Vec::new();
            let mut blocked = Vec::new();
            let mut batch = Vec::with_capacity(h.offered.len());
            let mut expected_first_write = Vec::new();
            for (slot, &key) in h.offered.iter().enumerate() {
                let mut input = v1_request(key + 1);
                let planned = h.projected & (1 << key) != 0;
                if !planned {
                    // Different metadata for this name gives it no row.
                    input.info_hash = InfoHash::from([key; 20]);
                }
                let port = 10_000 + u16::try_from(slot).unwrap();
                input.source_node_addr.set_port(port);
                if keys.insert(input.info_hash) {
                    first.push((input.info_hash, input.source_node_addr, planned));
                    if planned {
                        expected_first_write.push(input.info_hash);
                        if h.barred & (1 << key) != 0 {
                            blocked.push(input.info_hash);
                        }
                    }
                }
                batch.push(input);
            }

            // The desk answers any extra attempt with success.
            let database =
                Database::with_blocked(blocked.clone(), [], h.replies.iter().copied().map(answer));
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            let end = runtime.block_on(run(&database, batch, 10, Some(12)));
            if end.exit != DhtPersistTorrentWorkerExit::InputClosed {
                return Err(Refusal::new(
                    "an answer did not finish the batch",
                    format!("{:?}", end.exit),
                ));
            }
            let written = database.written();
            if written.first() != Some(&expected_first_write) {
                return Err(Refusal::new(
                    "the first write differs from the accepted names",
                    format!("{h:?}"),
                ));
            }
            let replies: Vec<_> = written
                .iter()
                .enumerate()
                .map(|(i, part)| {
                    let kind = h.replies.get(i).copied().unwrap_or(0);
                    (kind == 0).then(|| {
                        part.iter()
                            .copied()
                            .filter(|k| !blocked.contains(k))
                            .collect::<Vec<InfoHash>>()
                    })
                })
                .collect();
            // Independently assign each original request its first qualifying reply,
            // keeping the order of the input when several have the same reply.
            let mut elected = Vec::new();
            for (i, &(name, addr, planned)) in first.iter().enumerate() {
                if let Some(at) = replies.iter().position(|answer| {
                    answer
                        .as_ref()
                        .is_some_and(|saved| !planned || saved.contains(&name))
                }) {
                    elected.push((at, i, name, addr));
                }
            }
            elected.sort_by_key(|r| (r.0, r.1));
            if end.scrapes.len() != end.suppliers.len() {
                return Err(Refusal::new("a scrape has no supplier", format!("{h:?}")));
            }
            let actual: Vec<_> = end
                .scrapes
                .iter()
                .copied()
                .zip(end.suppliers.iter().copied())
                .collect();
            let expected: Vec<_> = elected
                .iter()
                .map(|&(_, _, key, addr)| (key, addr))
                .collect();
            if actual != expected {
                return Err(Refusal::new(
                    "the queue differs from the first confirmed replies",
                    format!("{actual:?}, expected {expected:?}"),
                ));
            }
            assert_each_is_counted_once(end.stats);
            assert_eq!(end.stats.scrape_sent, actual.len() as u64);
            assert_eq!(
                end.stats.writer_successes,
                replies.iter().filter(|p| p.is_some()).count() as u64
            );

            let mut seen = Seen::nothing();
            seen.mark(end.stats.planner_primary_dropped > 0, "a repeated primary");
            seen.mark(end.stats.blocked_dropped > 0, "a blocked write");
            seen.mark(end.stats.writer_halvings > 0, "a split part");
            seen.mark(end.stats.writer_outcomes_unknown > 0, "an uncertain write");
            seen.mark(end.stats.writer_rejections > 0, "a refused write");
            seen.mark(
                elected.iter().any(|e| !first[e.1].2),
                "a request without a row",
            );
            seen.mark(
                elected.iter().any(|e| e.0 > 0 && first[e.1].2),
                "a later confirmation",
            );
            seen.mark(
                elected.windows(2).any(|s| s[0].0 == s[1].0),
                "a shared answer",
            );

            seen.mark(
                elected.windows(2).any(|s| s[0].0 != s[1].0),
                "two parts release scrapes",
            );
            Ok(seen)
        }

        #[test]
        fn assigned_to_the_first_eligible_part() {
            let generated = bitmagnet_campaign::run(
                &config("crawler_scrapes", 384),
                history.with_shrink(shrink),
                compare,
            );
            assert_agreed(
                &generated,
                &[
                    "a repeated primary",
                    "a blocked write",
                    "a split part",
                    "an uncertain write",
                    "a refused write",
                    "a request without a row",
                    "a later confirmation",
                    "a shared answer",
                    "two parts release scrapes",
                ],
            );
            assert_eq!((generated.tests, generated.iterations), (384, 384));
            assert!(!generated.stopped_by_budget && generated.discarded == 0);
        }
    }
}
