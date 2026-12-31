//! Owned batching and persistence policy for BEP-33 scrape source observations.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_dht::{queue, InfoHash};
use bitmagnet_save_plan::Names;

use crate::batch_write::{self, Answer, DhtBatchWriter, OfTorrent, Problem, Writes};
use crate::routes::{DhtPersistSourceReceiver, DhtPersistSourceRequest};
use crate::stage::{
    self, as_usize, reasons, Batch, Batches, Books, DhtCrawlerStagePlaces, Ended, Handed, Handoff,
    Held, Rest, Stage, StageStop,
};

/// Go production's maximum number of raw scrape observations in one batch.
pub(crate) const DHT_PERSIST_SOURCE_BATCH_LIMIT: usize = 1_000;
/// Rust's owned first-item-relative flush interval, equal to Go's configured
/// persist-source batching interval.
pub(crate) const DHT_PERSIST_SOURCE_BATCH_INTERVAL: Duration = Duration::from_secs(60);

/// One DHT source observation projected for persistence.
///
/// The source-node address and raw bloom filters have completed their policy
/// purpose before this boundary. The concrete writer owns the invariant
/// `source = "dht"`, initial `seen_count = 1`, timestamps, parent-existence
/// predicate, and conflict update.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtSourceWrite {
    /// The observed torrent's 20-byte info hash.
    pub info_hash: InfoHash,
    /// Rounded BEP-33 seeder-filter cardinality.
    pub seeders: u32,
    /// Rounded BEP-33 peer-filter cardinality, persisted as leechers.
    pub leechers: u32,
}

impl OfTorrent for DhtSourceWrite {
    /// Each time counts as one more time that the torrent was seen.
    const TWICE_IS_THE_SAME: bool = false;

    fn torrent(&self) -> InfoHash {
        self.info_hash
    }
}

/// Saves what the scrapes have found, each torrent once per batch. Where Go saves each 100 rows for
/// themselves, a batch is saved whole or not at all.
pub type DhtSourceBatchWriter = dyn DhtBatchWriter<DhtSourceWrite>;

/// Owned batching policy for source persistence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtPersistSourceWorkerConfig {
    /// Maximum raw input occurrences collected before an immediate flush.
    pub batch_limit: NonZeroUsize,
    /// Maximum delay measured from the first item in each nonempty batch.
    pub batch_interval: Duration,
    /// The pause before a batch is saved again. It doubles each time, up to 30 times as much.
    pub pause: Duration,
}

impl Default for DhtPersistSourceWorkerConfig {
    fn default() -> Self {
        Self {
            batch_limit: NonZeroUsize::new(DHT_PERSIST_SOURCE_BATCH_LIMIT).unwrap(),
            batch_interval: DHT_PERSIST_SOURCE_BATCH_INTERVAL,
            pause: batch_write::PAUSE,
        }
    }
}

reasons! {
    /// Why a source leaves the crawler. It is the last stage, so each one does.
    enum Why {
        /// The batch had this hash already.
        Double,
        Saved,
        /// The database doesn't have the torrent, or not any more.
        WithoutTorrent,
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
    fn each_source_has_one_reason_even_at_a_stop() {
        crate::batch_write::proofs::two_ends([
            Why::Saved,
            Why::WithoutTorrent,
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
            Answer::LeftOut => Self::WithoutTorrent,
            Answer::Unconfirmed(Problem::Rejected) => Self::Rejected,
            Answer::Unconfirmed(Problem::TooSlow) => Self::TooSlow,
            Answer::Unconfirmed(Problem::Unknown) => Self::Unknown,
        }
    }
}

/// Cloneable sender-free view of source-persistence counters.
#[derive(Clone)]
pub struct DhtPersistSourceWorkerStatsHandle {
    items: Books<Why>,
    writes: Arc<Writes>,
}

/// One snapshot of the worker's counters.
///
/// At a terminal snapshot, every dequeued occurrence is classified by exactly
/// one of `input_duplicates_dropped`, `sources_persisted`, `sources_without_torrent`,
/// `writer_rejected_sources`, `writer_too_slow_sources`, `writer_outcome_unknown_sources`,
/// `shutdown_batch_dropped`, or `shutdown_write_abandoned`. Queued shutdown
/// drops were never dequeued and are tracked separately. Go counts sources without a
/// torrent as persisted too.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtPersistSourceWorkerStats {
    /// Raw input occurrences removed from the route.
    pub dequeued: u64,
    /// Nonempty raw batches advanced to deduplication and a writer call.
    pub batches: u64,
    /// Later occurrences of a hash discarded within the same raw batch.
    pub input_duplicates_dropped: u64,
    /// Batches submitted to the writer. Splits and retries stay in the same batch.
    pub writer_calls: u64,
    /// Batches that were halved, and halves. Each time adds one part. Every part ends as one of the next
    /// four, unless the time is up.
    pub writer_halvings: u64,
    pub writer_successes: u64,
    /// The database refuses the source, or each try has failed.
    pub writer_rejections: u64,
    /// One source took too long by itself.
    pub writer_too_slow: u64,
    /// No reply came to a `COMMIT`. Such a part is not tried again, as it may be saved.
    pub writer_outcomes_unknown: u64,
    /// Tries that have failed because the database could save nothing.
    pub writer_busy: u64,
    /// How long a batch has been waiting for a database that can save nothing.
    pub not_saving_for: Option<Duration>,
    /// Unique projected records in all batches.
    pub writer_sources_submitted: u64,
    /// Each has its row in PostgreSQL.
    pub sources_persisted: u64,
    /// The writer has left them out, as the database doesn't have the torrent, or not any more.
    pub sources_without_torrent: u64,
    pub writer_rejected_sources: u64,
    pub writer_too_slow_sources: u64,
    pub writer_outcome_unknown_sources: u64,
    /// Still-queued raw occurrences drained after shutdown won.
    pub shutdown_queued_dropped: u64,
    /// Dequeued occurrences dropped before submission or between attempts.
    pub shutdown_batch_dropped: u64,
    /// All sources left in a batch stopped during a write, including those
    /// in other parts waiting after a split.
    pub shutdown_write_abandoned: u64,
    /// Batches stopped during a write. Cancelling one writer future adds one
    /// here, however many parts remain.
    pub shutdown_writer_calls_abandoned: u64,
}

impl DhtPersistSourceWorkerStatsHandle {
    #[must_use]
    pub(crate) fn places(&self) -> DhtCrawlerStagePlaces {
        self.items.places()
    }

    /// The counts of requests and results are of one moment, so their sums are right
    /// then. The others are read one by one, and theirs are right once the worker has
    /// ended.
    #[must_use]
    pub fn snapshot(&self) -> DhtPersistSourceWorkerStats {
        let items = self.items.counts();
        let writes = self.writes.counts();
        DhtPersistSourceWorkerStats {
            dequeued: items.taken,
            batches: writes.sent,
            input_duplicates_dropped: items.left(Why::Double),
            writer_calls: writes.sent,
            writer_halvings: writes.halved,
            writer_successes: writes.saved,
            writer_rejections: writes.rejected,
            writer_too_slow: writes.too_slow,
            writer_outcomes_unknown: writes.unknown,
            writer_busy: writes.busy,
            not_saving_for: writes.not_saving_since.map(|since| since.elapsed()),
            writer_sources_submitted: writes.items_sent,
            sources_persisted: items.left(Why::Saved),
            sources_without_torrent: items.left(Why::WithoutTorrent),
            writer_rejected_sources: items.left(Why::Rejected),
            writer_too_slow_sources: items.left(Why::TooSlow),
            writer_outcome_unknown_sources: items.left(Why::Unknown),
            shutdown_queued_dropped: items.queue_dropped,
            shutdown_batch_dropped: items.dropped,
            shutdown_write_abandoned: items.unsure,
            shutdown_writer_calls_abandoned: items.acts_dropped,
        }
    }
}

/// Terminal state of the owned source-persistence worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DhtPersistSourceWorkerExit {
    /// Every input clone is gone and the final partial batch reached a writer
    /// outcome.
    ///
    /// That says nothing about the outcomes. The counters do.
    InputClosed,
    /// Shutdown stopped intake, collection or work on a batch.
    Shutdown {
        /// Raw occurrences drained from the route without being dequeued.
        queued_dropped: usize,
        /// Dequeued occurrences dropped before submission or between attempts.
        batch_dropped: usize,
        /// All remaining sources in a batch stopped during a write.
        write_abandoned: usize,
    },
}

/// Owned sequential source-persistence worker.
///
/// Raw input batches use the first occurrence of each info hash and retain that
/// order. What follows from an error is the business of [`crate::batch_write`],
/// and makes no difference to the next batch. EOF flushes a final partial batch.
/// Shutdown takes priority over intake, the batch deadline and writer
/// completion. It closes and drains the input and stops work on the batch.
/// If it cancels a write, the worker cannot tell whether that write committed.
/// A lost commit reply ends its part as unknown before the next part starts.
///
/// Unlike Go's generic batching channel, this worker starts no detached task,
/// has no separate output buffer, and measures the interval from each batch's
/// first item. This lowers total retention and makes EOF explicit.
#[must_use = "the worker must be run to consume source-persistence requests"]
pub struct DhtPersistSourceWorker {
    input: DhtPersistSourceReceiver,
    writer: Arc<DhtSourceBatchWriter>,
    config: DhtPersistSourceWorkerConfig,
    stats: DhtPersistSourceWorkerStatsHandle,
}

impl DhtPersistSourceWorker {
    /// Construct a worker with production batching policy.
    pub fn new(
        input: DhtPersistSourceReceiver,
        writer: Arc<DhtSourceBatchWriter>,
    ) -> (Self, DhtPersistSourceWorkerStatsHandle) {
        Self::with_config(input, writer, DhtPersistSourceWorkerConfig::default())
    }

    /// Construct a worker with explicit batching policy.
    pub fn with_config(
        input: DhtPersistSourceReceiver,
        writer: Arc<DhtSourceBatchWriter>,
        config: DhtPersistSourceWorkerConfig,
    ) -> (Self, DhtPersistSourceWorkerStatsHandle) {
        let stats = DhtPersistSourceWorkerStatsHandle {
            items: Books::default(),
            writes: Arc::new(Writes::new(config.pause)),
        };
        stats.items.begin(NonZeroUsize::MIN, config.batch_limit);
        (
            Self {
                input,
                writer,
                config,
                stats: stats.clone(),
            },
            stats,
        )
    }

    /// Run until input EOF or caller shutdown.
    pub async fn run(mut self, shutdown: StageStop) -> DhtPersistSourceWorkerExit {
        let stage = SaveSourceStage {
            writer: Arc::clone(&self.writer),
            writes: Arc::clone(&self.stats.writes),
        };
        let batches = Batches {
            within: self.config.batch_interval,
            early: None,
        };
        let books = &self.stats.items;
        let ended = stage::run(stage, &mut self.input, batches, books, shutdown).await;
        let items = books.counts();
        match ended {
            Ended::Done => DhtPersistSourceWorkerExit::InputClosed,
            Ended::TimeIsUp => DhtPersistSourceWorkerExit::Shutdown {
                queued_dropped: as_usize(items.queue_dropped),
                batch_dropped: as_usize(items.dropped),
                write_abandoned: as_usize(items.unsure),
            },
        }
    }
}

struct SaveSourceStage {
    writer: Arc<DhtSourceBatchWriter>,
    writes: Arc<Writes>,
}

impl Stage for SaveSourceStage {
    type At = queue::PersistSource;
    type Input = Batch<DhtPersistSourceRequest>;
    /// It is the last stage.
    type Found = std::convert::Infallible;
    type Reason = Why;

    async fn work(&self, batch: Self::Input, held: &mut Held<Self>) -> Rest<Why> {
        let mut names = Names::none();
        let mut sources = Vec::with_capacity(batch.len());
        for request in batch {
            if !names.is_new(request.info_hash.as_bytes()) {
                held.leave(1, Why::Double);
                continue;
            }
            sources.push(DhtSourceWrite {
                info_hash: request.info_hash,
                seeders: request.seeders_bloom.approximated_size(),
                leechers: request.peers_bloom.approximated_size(),
            });
        }

        self.writes
            .run(held, sources, &*self.writer, |_, _| {})
            .await
    }

    async fn hand_on(&self, found: Self::Found, _: Handoff<'_, Self::At>) -> Handed<Self::At> {
        match found {}
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::error::Error;
    use std::future::{pending, ready, Future};
    use std::io;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::task::{Context, Poll};

    use async_trait::async_trait;
    use bitmagnet_db::SaveError;
    use bitmagnet_dht::ScrapeBloomFilter;
    use tokio::sync::Notify;

    use crate::{dht_persist_source_channel, DhtPersistSourceInput};

    use super::*;

    enum Step {
        Ok,
        LeftOut(InfoHash),
        Rejected(&'static str),
        OutcomeUnknown(&'static str),
        Busy,
        Wait(Arc<Notify>),
    }

    struct ScriptWriter {
        steps: Mutex<VecDeque<Step>>,
        calls: Mutex<Vec<Vec<DhtSourceWrite>>>,
    }

    impl ScriptWriter {
        fn new(steps: impl IntoIterator<Item = Step>) -> Arc<Self> {
            Arc::new(Self {
                steps: Mutex::new(steps.into_iter().collect()),
                calls: Mutex::new(Vec::new()),
            })
        }

        fn calls(&self) -> Vec<Vec<DhtSourceWrite>> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl DhtBatchWriter<DhtSourceWrite> for ScriptWriter {
        async fn write_batch(
            &self,
            sources: &[DhtSourceWrite],
        ) -> Result<Vec<InfoHash>, SaveError> {
            self.calls.lock().unwrap().push(sources.to_vec());
            let step = self
                .steps
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted writer step");
            match step {
                Step::Ok => Ok(vec![]),
                Step::LeftOut(torrent) => Ok(vec![torrent]),
                Step::Rejected(message) => {
                    Err(SaveError::Rejected(io::Error::other(message).into()))
                }
                Step::OutcomeUnknown(message) => Err(SaveError::Unknown(message.into())),
                Step::Busy => Err(SaveError::Busy("busy".into())),
                Step::Wait(started) => {
                    started.notify_one();
                    pending().await
                }
            }
        }

        async fn can_save(&self) -> bool {
            true
        }
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    struct BlockingWriter {
        entered: Notify,
        dropped: Arc<AtomicBool>,
        calls: Mutex<Vec<Vec<DhtSourceWrite>>>,
    }

    #[async_trait]
    impl DhtBatchWriter<DhtSourceWrite> for BlockingWriter {
        async fn write_batch(
            &self,
            sources: &[DhtSourceWrite],
        ) -> Result<Vec<InfoHash>, SaveError> {
            self.calls.lock().unwrap().push(sources.to_vec());
            let _drop_flag = DropFlag(Arc::clone(&self.dropped));
            self.entered.notify_one();
            pending().await
        }

        async fn can_save(&self) -> bool {
            true
        }
    }

    struct SignalingWriter {
        signal: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl DhtBatchWriter<DhtSourceWrite> for SignalingWriter {
        async fn write_batch(
            &self,
            _sources: &[DhtSourceWrite],
        ) -> Result<Vec<InfoHash>, SaveError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if let Some(signal) = self.signal.lock().unwrap().take() {
                let _ = signal.send(());
            }
            Ok(vec![])
        }

        async fn can_save(&self) -> bool {
            true
        }
    }

    struct PendingThenReady {
        polls: Arc<AtomicUsize>,
    }

    impl Future for PendingThenReady {
        type Output = ();

        fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
            if self.polls.fetch_add(1, Ordering::Relaxed) == 0 {
                context.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }
    }

    fn id(value: usize) -> InfoHash {
        let mut bytes = [0_u8; 20];
        bytes[12..].copy_from_slice(&(value as u64).to_be_bytes());
        InfoHash::from_slice(&bytes).unwrap()
    }

    fn ipv4(value: u8) -> SocketAddr {
        SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::new(192, 0, 2, value),
            7_000 + u16::from(value),
        ))
    }

    fn scoped_ipv6(value: u16, scope_id: u32) -> SocketAddr {
        SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, value),
            8_000 + value,
            0,
            scope_id,
        ))
    }

    fn bloom(value: u8) -> ScrapeBloomFilter {
        ScrapeBloomFilter::from([value; 256])
    }

    fn request(value: usize) -> DhtPersistSourceRequest {
        DhtPersistSourceRequest {
            info_hash: id(value),
            source_node_addr: ipv4((value % 250 + 1) as u8),
            seeders_bloom: bloom((value as u8).wrapping_mul(3)),
            peers_bloom: bloom((value as u8).wrapping_mul(5)),
        }
    }

    fn config(batch_limit: usize) -> DhtPersistSourceWorkerConfig {
        DhtPersistSourceWorkerConfig {
            batch_limit: NonZeroUsize::new(batch_limit).unwrap(),
            batch_interval: Duration::from_secs(60 * 60),
            ..DhtPersistSourceWorkerConfig::default()
        }
    }

    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}

    fn assert_future_send<F: Future + Send>(future: F) {
        drop(future);
    }

    fn assert_conserved(stats: DhtPersistSourceWorkerStats) {
        assert_eq!(
            stats.dequeued,
            stats.input_duplicates_dropped
                + stats.sources_persisted
                + stats.sources_without_torrent
                + stats.writer_rejected_sources
                + stats.writer_too_slow_sources
                + stats.writer_outcome_unknown_sources
                + stats.shutdown_batch_dropped
                + stats.shutdown_write_abandoned,
            "every dequeued source occurrence must have one terminal classification: {stats:?}"
        );
        assert_eq!(
            stats.writer_sources_submitted,
            stats.sources_persisted
                + stats.sources_without_torrent
                + stats.writer_rejected_sources
                + stats.writer_too_slow_sources
                + stats.writer_outcome_unknown_sources
                + stats.shutdown_write_abandoned,
            "every submitted source must have one observed writer outcome: {stats:?}"
        );
        assert_eq!(
            stats.writer_calls + stats.writer_halvings,
            stats.writer_successes
                + stats.writer_rejections
                + stats.writer_too_slow
                + stats.writer_outcomes_unknown
                + stats.shutdown_writer_calls_abandoned,
            "every part of a batch must end once: {stats:?}"
        );
        assert_eq!(stats.batches, stats.writer_calls);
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

    async fn send_all(
        input: &DhtPersistSourceInput,
        requests: impl IntoIterator<Item = DhtPersistSourceRequest>,
    ) {
        for request in requests {
            input.send(request).await.unwrap();
        }
    }

    #[test]
    fn defaults_public_traits_and_saturating_counters_are_exact() {
        let defaults = DhtPersistSourceWorkerConfig::default();
        assert_eq!(DHT_PERSIST_SOURCE_BATCH_LIMIT, 1_000);
        assert_eq!(DHT_PERSIST_SOURCE_BATCH_INTERVAL, Duration::from_secs(60));
        assert_eq!(defaults.batch_limit.get(), 1_000);
        assert_eq!(defaults.batch_interval, Duration::from_secs(60));
        assert_send_sync::<DhtSourceWrite>();
        assert_send_sync::<SaveError>();
        assert_send_sync::<DhtPersistSourceWorkerStatsHandle>();
        assert_send_sync::<DhtPersistSourceWorkerStats>();
        assert_send::<DhtPersistSourceWorker>();

        let rejected = SaveError::Rejected("rejected".into());
        assert!(matches!(&rejected, SaveError::Rejected(_)));
        assert_eq!(rejected.to_string(), "refused: rejected");
        assert_eq!(rejected.source().unwrap().to_string(), "rejected");
        let unknown = SaveError::Unknown("acknowledgement lost".into());
        assert!(matches!(&unknown, SaveError::Unknown(_)));
        assert_eq!(
            unknown.to_string(),
            "unknown whether it is saved: acknowledgement lost"
        );
        assert_eq!(
            unknown.source().unwrap().to_string(),
            "acknowledgement lost"
        );

        let (input, receiver) = dht_persist_source_channel();
        let writer = ScriptWriter::new([]);
        let (worker, stats) = DhtPersistSourceWorker::new(receiver, writer);
        assert_future_send(worker.run(crate::stage::test_stage_stop(pending())));
        assert_eq!(stats.snapshot(), DhtPersistSourceWorkerStats::default());
        drop(input);
    }

    #[tokio::test]
    async fn empty_and_directional_projection_discard_source_addresses_and_raw_filters() {
        let seeders = bloom(0x01);
        let peers = bloom(0x07);
        assert_ne!(seeders.approximated_size(), peers.approximated_size());
        let requests = [
            DhtPersistSourceRequest {
                info_hash: id(1),
                source_node_addr: ipv4(1),
                seeders_bloom: ScrapeBloomFilter::EMPTY,
                peers_bloom: ScrapeBloomFilter::EMPTY,
            },
            DhtPersistSourceRequest {
                info_hash: id(2),
                source_node_addr: scoped_ipv6(2, 42),
                seeders_bloom: seeders,
                peers_bloom: peers,
            },
        ];
        let writer = ScriptWriter::new([Step::Ok]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(2));
        send_all(&input, requests).await;
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        assert_eq!(
            writer.calls(),
            vec![vec![
                DhtSourceWrite {
                    info_hash: id(1),
                    seeders: 0,
                    leechers: 0,
                },
                DhtSourceWrite {
                    info_hash: id(2),
                    seeders: seeders.approximated_size(),
                    leechers: peers.approximated_size(),
                },
            ]]
        );
        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot,
            DhtPersistSourceWorkerStats {
                dequeued: 2,
                batches: 1,
                writer_calls: 1,
                writer_successes: 1,
                writer_sources_submitted: 2,
                sources_persisted: 2,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
        assert_conserved(snapshot);
    }

    #[tokio::test]
    async fn first_occurrence_wins_within_a_batch() {
        let first = DhtPersistSourceRequest {
            info_hash: id(7),
            source_node_addr: ipv4(7),
            seeders_bloom: bloom(0x01),
            peers_bloom: bloom(0x02),
        };
        let duplicate = DhtPersistSourceRequest {
            info_hash: id(7),
            source_node_addr: scoped_ipv6(7, 77),
            seeders_bloom: bloom(0x7f),
            peers_bloom: bloom(0xff),
        };
        let writer = ScriptWriter::new([Step::Ok]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(3));
        send_all(&input, [first.clone(), duplicate, request(8)]).await;
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        assert_eq!(
            writer.calls()[0][0],
            DhtSourceWrite {
                info_hash: first.info_hash,
                seeders: first.seeders_bloom.approximated_size(),
                leechers: first.peers_bloom.approximated_size(),
            }
        );
        assert_eq!(writer.calls()[0].len(), 2);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.dequeued, 3);
        assert_eq!(snapshot.input_duplicates_dropped, 1);
        assert_eq!(snapshot.sources_persisted, 2);
        assert_conserved(snapshot);
    }

    #[tokio::test]
    async fn deduplication_resets_across_batch_boundaries() {
        let writer = ScriptWriter::new([Step::Ok, Step::Ok]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(1));
        let first = request(9);
        let mut second = request(9);
        second.seeders_bloom = bloom(0x07);
        send_all(&input, [first.clone(), second.clone()]).await;
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        assert_eq!(writer.calls().len(), 2);
        assert_eq!(writer.calls()[0][0].info_hash, first.info_hash);
        assert_eq!(writer.calls()[1][0].info_hash, second.info_hash);
        assert_ne!(writer.calls()[0][0].seeders, writer.calls()[1][0].seeders);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.input_duplicates_dropped, 0);
        assert_eq!(snapshot.sources_persisted, 2);
        assert_conserved(snapshot);
    }

    #[tokio::test]
    async fn raw_batch_limit_splits_one_thousand_and_carries_the_next_item() {
        let writer = ScriptWriter::new([Step::Ok, Step::Ok]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) = DhtPersistSourceWorker::new(receiver, writer.clone());
        let task = tokio::spawn(worker.run(crate::stage::test_stage_stop(pending())));
        send_all(&input, (0..1_001).map(request)).await;
        drop(input);

        assert_eq!(task.await.unwrap(), DhtPersistSourceWorkerExit::InputClosed);
        let calls = writer.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].len(), 1_000);
        assert_eq!(
            calls[1],
            vec![DhtSourceWrite {
                info_hash: id(1_000),
                seeders: request(1_000).seeders_bloom.approximated_size(),
                leechers: request(1_000).peers_bloom.approximated_size(),
            }]
        );
        assert_eq!(calls[0][0].info_hash, id(0));
        assert_eq!(calls[0][999].info_hash, id(999));
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.dequeued, 1_001);
        assert_eq!(snapshot.batches, 2);
        assert_eq!(snapshot.sources_persisted, 1_001);
        assert_conserved(snapshot);
    }

    #[tokio::test(start_paused = true)]
    async fn batch_deadline_is_first_item_relative_and_resets_after_each_flush() {
        let writer = ScriptWriter::new([Step::Ok, Step::Ok]);
        let (input, receiver) = dht_persist_source_channel();
        let mut timer_config = config(4);
        timer_config.batch_interval = Duration::from_secs(60);
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), timer_config);
        let task = tokio::spawn(worker.run(crate::stage::test_stage_stop(pending())));

        input.send(request(1)).await.unwrap();
        yield_until(|| stats.snapshot().dequeued == 1).await;
        tokio::time::advance(Duration::from_secs(59)).await;
        tokio::task::yield_now().await;
        assert_eq!(writer.calls().len(), 0);
        tokio::time::advance(Duration::from_secs(1)).await;
        yield_until(|| writer.calls().len() == 1).await;

        input.send(request(2)).await.unwrap();
        yield_until(|| stats.snapshot().dequeued == 2).await;
        tokio::time::advance(Duration::from_secs(59)).await;
        tokio::task::yield_now().await;
        assert_eq!(writer.calls().len(), 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        yield_until(|| writer.calls().len() == 2).await;
        drop(input);

        assert_eq!(task.await.unwrap(), DhtPersistSourceWorkerExit::InputClosed);
        assert_eq!(writer.calls()[0][0].info_hash, id(1));
        assert_eq!(writer.calls()[1][0].info_hash, id(2));
        assert_conserved(stats.snapshot());
    }

    #[tokio::test(start_paused = true)]
    async fn eof_is_immediate_when_empty_and_flushes_a_partial_batch() {
        let empty_writer = ScriptWriter::new([]);
        let (empty_input, empty_receiver) = dht_persist_source_channel();
        let (empty_worker, empty_stats) =
            DhtPersistSourceWorker::with_config(empty_receiver, empty_writer.clone(), config(3));
        drop(empty_input);
        assert_eq!(
            empty_worker
                .run(crate::stage::test_stage_stop(pending()))
                .await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        assert!(empty_writer.calls().is_empty());
        assert_eq!(
            empty_stats.snapshot(),
            DhtPersistSourceWorkerStats::default()
        );

        let writer = ScriptWriter::new([Step::Ok]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(3));
        send_all(&input, [request(3), request(4)]).await;
        drop(input);
        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        assert_eq!(writer.calls().len(), 1);
        assert_eq!(writer.calls()[0].len(), 2);
        assert_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn writer_rejection_classifies_only_that_atomic_batch_and_continues() {
        let writer = ScriptWriter::new([Step::Rejected("first"), Step::Ok]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(1));
        send_all(&input, [request(10), request(11)]).await;
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        assert_eq!(writer.calls()[0][0].info_hash, id(10));
        assert_eq!(writer.calls()[1][0].info_hash, id(11));
        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot,
            DhtPersistSourceWorkerStats {
                dequeued: 2,
                batches: 2,
                writer_calls: 2,
                writer_successes: 1,
                writer_rejections: 1,
                writer_sources_submitted: 2,
                sources_persisted: 1,
                writer_rejected_sources: 1,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
        assert_conserved(snapshot);
    }

    #[tokio::test]
    async fn writer_unknown_outcome_classifies_only_that_atomic_batch_and_continues() {
        let writer = ScriptWriter::new([Step::OutcomeUnknown("commit acknowledgement"), Step::Ok]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(1));
        send_all(&input, [request(12), request(13)]).await;
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        assert_eq!(writer.calls()[0][0].info_hash, id(12));
        assert_eq!(writer.calls()[1][0].info_hash, id(13));
        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot,
            DhtPersistSourceWorkerStats {
                dequeued: 2,
                batches: 2,
                writer_calls: 2,
                writer_successes: 1,
                writer_outcomes_unknown: 1,
                writer_sources_submitted: 2,
                sources_persisted: 1,
                writer_outcome_unknown_sources: 1,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
        assert_conserved(snapshot);
    }

    #[tokio::test(start_paused = true)]
    async fn a_saved_half_can_still_leave_out_a_source() {
        let writer = ScriptWriter::new([Step::Rejected("split"), Step::Ok, Step::LeftOut(id(2))]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(3));
        send_all(&input, [3, 1, 2].map(request)).await;
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        let calls: Vec<Vec<_>> = writer
            .calls()
            .iter()
            .map(|part| part.iter().map(|source| source.info_hash).collect())
            .collect();
        let keys = [3, 1, 2].map(id);
        assert_eq!(calls, [&keys[..], &keys[..1], &keys[1..]]);
        assert_eq!(
            stats.snapshot(),
            DhtPersistSourceWorkerStats {
                dequeued: 3,
                batches: 1,
                writer_calls: 1,
                writer_halvings: 1,
                writer_successes: 2,
                writer_sources_submitted: 3,
                sources_persisted: 2,
                sources_without_torrent: 1,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_source_without_a_torrent_is_counted_apart() {
        let writer = ScriptWriter::new([Step::LeftOut(id(2))]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(3));
        send_all(&input, (1..=3).map(request)).await;
        drop(input);
        worker.run(crate::stage::test_stage_stop(pending())).await;

        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot,
            DhtPersistSourceWorkerStats {
                dequeued: 3,
                batches: 1,
                writer_calls: 1,
                writer_successes: 1,
                writer_sources_submitted: 3,
                sources_persisted: 2,
                sources_without_torrent: 1,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
        assert_conserved(snapshot);
    }

    /// Each save counts the torrents as seen once more. So a part is saved again only if it certainly was
    /// not: the first half here, and not the second.
    #[tokio::test(start_paused = true)]
    async fn sources_that_may_be_saved_are_not_saved_again() {
        let writer = ScriptWriter::new([
            Step::Rejected("one of them"),
            Step::Busy,
            Step::Busy,
            Step::Ok,
            Step::OutcomeUnknown("no reply"),
        ]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(4));
        send_all(&input, (1..=4).map(request)).await;
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        let calls: Vec<Vec<_>> = (writer.calls().iter())
            .map(|call| call.iter().map(|source| source.info_hash).collect())
            .collect();
        let (first, second) = (vec![id(1), id(2)], vec![id(3), id(4)]);
        let all = [first.clone(), second.clone()].concat();
        assert_eq!(calls, [all, first.clone(), first.clone(), first, second]);
        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot,
            DhtPersistSourceWorkerStats {
                dequeued: 4,
                batches: 1,
                writer_calls: 1,
                writer_halvings: 1,
                writer_successes: 1,
                writer_outcomes_unknown: 1,
                writer_busy: 2,
                writer_sources_submitted: 4,
                sources_persisted: 2,
                writer_outcome_unknown_sources: 2,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
        assert_conserved(snapshot);
    }

    /// Three sources get no commit reply. The rest can split and try again.
    /// A stop while the database is busy costs different work than a stop in a write.
    #[tokio::test(start_paused = true)]
    async fn an_unknown_part_leaves_its_siblings_to_their_own_answers() {
        #[derive(Clone, Copy, Debug)]
        enum Last {
            Saved,
            Refused,
            Between,
            Writing,
        }

        let requests = [7, 1, 6, 2, 5, 4, 3].map(request);
        let rows = requests.each_ref().map(|r| DhtSourceWrite {
            info_hash: r.info_hash,
            seeders: r.seeders_bloom.approximated_size(),
            leechers: r.peers_bloom.approximated_size(),
        });
        for missing in [None, Some(id(2)), Some(id(5))] {
            for last in [Last::Saved, Last::Refused, Last::Between, Last::Writing] {
                let started = Arc::new(Notify::new());
                let mut steps = vec![
                    Step::Rejected("split"),
                    Step::OutcomeUnknown("first three"),
                    Step::Rejected("split the other four"),
                    missing.map_or(Step::Ok, Step::LeftOut),
                    Step::Busy,
                ];
                let mut calls = vec![&rows[..], &rows[..3], &rows[3..], &rows[3..5], &rows[5..]];
                if !matches!(last, Last::Between) {
                    calls.push(&rows[5..]);
                }
                let omitted = u64::from(missing.is_some());
                let mut expected = DhtPersistSourceWorkerStats {
                    dequeued: 7,
                    batches: 1,
                    writer_calls: 1,
                    writer_halvings: 2,
                    writer_successes: 1,
                    writer_outcomes_unknown: 1,
                    writer_busy: 1,
                    writer_sources_submitted: 7,
                    sources_persisted: 2 - omitted,
                    sources_without_torrent: omitted,
                    writer_outcome_unknown_sources: 3,
                    ..DhtPersistSourceWorkerStats::default()
                };
                match last {
                    Last::Saved => {
                        steps.push(Step::Ok);
                        expected.writer_successes += 1;
                        expected.sources_persisted += 2;
                    }
                    Last::Refused => {
                        steps.extend([
                            Step::Rejected("last pair"),
                            Step::Rejected("one"),
                            Step::Ok,
                        ]);
                        calls.extend([&rows[5..6], &rows[6..]]);
                        expected.writer_halvings += 1;
                        expected.writer_successes += 1;
                        expected.writer_rejections = 1;
                        expected.writer_rejected_sources = 1;
                        expected.sources_persisted += 1;
                    }
                    Last::Between => expected.shutdown_batch_dropped = 2,
                    Last::Writing => {
                        steps.push(Step::Wait(Arc::clone(&started)));
                        expected.shutdown_write_abandoned = 2;
                        expected.shutdown_writer_calls_abandoned = 1;
                    }
                }
                let writer = ScriptWriter::new(steps);
                let (input, receiver) = dht_persist_source_channel();
                let (worker, stats) =
                    DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(7));
                send_all(&input, requests.iter().cloned()).await;
                drop(input);

                let stop_stats = stats.clone();
                let stop_started = Arc::clone(&started);
                let stop = async move {
                    match last {
                        Last::Between => {
                            yield_until(|| stop_stats.snapshot().not_saving_for.is_some()).await
                        }
                        Last::Writing => stop_started.notified().await,
                        _ => pending().await,
                    }
                };
                let exit = tokio::time::timeout(
                    Duration::from_secs(30),
                    worker.run(crate::stage::test_stage_stop(stop)),
                )
                .await
                .expect("the last pair neither finished nor stopped");
                assert_eq!(
                    writer.calls(),
                    calls,
                    "parts at {last:?}, missing {missing:?}"
                );
                let wanted = match last {
                    Last::Saved | Last::Refused => DhtPersistSourceWorkerExit::InputClosed,
                    _ => DhtPersistSourceWorkerExit::Shutdown {
                        queued_dropped: 0,
                        batch_dropped: as_usize(expected.shutdown_batch_dropped),
                        write_abandoned: as_usize(expected.shutdown_write_abandoned),
                    },
                };
                assert_eq!(exit, wanted, "exit at {last:?}, missing {missing:?}");
                assert_eq!(
                    stats.snapshot(),
                    expected,
                    "counts at {last:?}, missing {missing:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn ready_shutdown_before_intake_drains_queue_and_rejects_later_sends() {
        let writer = ScriptWriter::new([]);
        let (input, receiver) = dht_persist_source_channel();
        send_all(&input, [request(20), request(21)]).await;
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(3));

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(ready(()))).await,
            DhtPersistSourceWorkerExit::Shutdown {
                queued_dropped: 2,
                batch_dropped: 0,
                write_abandoned: 0,
            }
        );
        assert!(writer.calls().is_empty());
        assert_eq!(
            stats.snapshot(),
            DhtPersistSourceWorkerStats {
                shutdown_queued_dropped: 2,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
        assert!(input.send(request(22)).await.is_err());
        assert_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn shutdown_is_polled_before_each_additional_prequeued_receive() {
        let writer = ScriptWriter::new([]);
        let (input, receiver) = dht_persist_source_channel();
        send_all(&input, [request(25), request(26), request(27)]).await;
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(3));
        let polls = Arc::new(AtomicUsize::new(0));

        assert_eq!(
            worker
                .run(crate::stage::test_stage_stop(PendingThenReady {
                    polls: Arc::clone(&polls),
                }))
                .await,
            DhtPersistSourceWorkerExit::Shutdown {
                queued_dropped: 2,
                batch_dropped: 1,
                write_abandoned: 0,
            }
        );
        assert_eq!(polls.load(Ordering::Relaxed), 2);
        assert!(writer.calls().is_empty());
        assert_eq!(
            stats.snapshot(),
            DhtPersistSourceWorkerStats {
                dequeued: 1,
                shutdown_queued_dropped: 2,
                shutdown_batch_dropped: 1,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
        assert!(input.send(request(28)).await.is_err());
        assert_conserved(stats.snapshot());
    }

    #[tokio::test(start_paused = true)]
    async fn zero_deadline_wins_before_each_additional_prequeued_receive() {
        let writer = ScriptWriter::new([Step::Ok, Step::Ok, Step::Ok]);
        let (input, receiver) = dht_persist_source_channel();
        send_all(&input, [request(35), request(36), request(37)]).await;
        drop(input);
        let (worker, stats) = DhtPersistSourceWorker::with_config(
            receiver,
            writer.clone(),
            DhtPersistSourceWorkerConfig {
                batch_limit: NonZeroUsize::new(1_000).unwrap(),
                batch_interval: Duration::ZERO,
                ..DhtPersistSourceWorkerConfig::default()
            },
        );

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtPersistSourceWorkerExit::InputClosed
        );
        let calls = writer.calls();
        assert_eq!(calls.len(), 3);
        assert_eq!(
            calls.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![1, 1, 1]
        );
        assert_eq!(calls[0][0].info_hash, id(35));
        assert_eq!(calls[1][0].info_hash, id(36));
        assert_eq!(calls[2][0].info_hash, id(37));
        assert_eq!(
            stats.snapshot(),
            DhtPersistSourceWorkerStats {
                dequeued: 3,
                batches: 3,
                writer_calls: 3,
                writer_successes: 3,
                writer_sources_submitted: 3,
                sources_persisted: 3,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
        assert_conserved(stats.snapshot());
    }

    #[tokio::test]
    async fn shutdown_while_collecting_drops_raw_batch_and_queued_suffix() {
        let writer = ScriptWriter::new([]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(5));
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(worker.run(crate::stage::test_stage_stop(async move {
            let _ = shutdown_receiver.await;
        })));
        input.send(request(30)).await.unwrap();
        yield_until(|| stats.snapshot().dequeued == 1).await;
        send_all(&input, [request(31), request(32), request(33)]).await;
        shutdown_sender.send(()).unwrap();

        assert_eq!(
            task.await.unwrap(),
            DhtPersistSourceWorkerExit::Shutdown {
                queued_dropped: 3,
                batch_dropped: 1,
                write_abandoned: 0,
            }
        );
        assert!(writer.calls().is_empty());
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.shutdown_queued_dropped, 3);
        assert_eq!(snapshot.shutdown_batch_dropped, 1);
        assert_conserved(snapshot);
    }

    #[tokio::test]
    async fn shutdown_cancels_pending_writer_and_truthfully_abandons_unique_writes() {
        let dropped = Arc::new(AtomicBool::new(false));
        let writer = Arc::new(BlockingWriter {
            entered: Notify::new(),
            dropped: Arc::clone(&dropped),
            calls: Mutex::new(Vec::new()),
        });
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(2));
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(worker.run(crate::stage::test_stage_stop(async move {
            let _ = shutdown_receiver.await;
        })));
        let first = request(40);
        let mut duplicate = request(40);
        duplicate.seeders_bloom = bloom(0xff);
        send_all(&input, [first, duplicate]).await;
        tokio::time::timeout(Duration::from_secs(5), writer.entered.notified())
            .await
            .expect("writer did not start");
        input.send(request(41)).await.unwrap();
        shutdown_sender.send(()).unwrap();

        assert_eq!(
            task.await.unwrap(),
            DhtPersistSourceWorkerExit::Shutdown {
                queued_dropped: 1,
                batch_dropped: 0,
                write_abandoned: 1,
            }
        );
        assert!(dropped.load(Ordering::Relaxed));
        assert_eq!(writer.calls.lock().unwrap().len(), 1);
        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot,
            DhtPersistSourceWorkerStats {
                dequeued: 2,
                batches: 1,
                input_duplicates_dropped: 1,
                writer_calls: 1,
                writer_sources_submitted: 1,
                shutdown_queued_dropped: 1,
                shutdown_write_abandoned: 1,
                shutdown_writer_calls_abandoned: 1,
                ..DhtPersistSourceWorkerStats::default()
            }
        );
        assert_conserved(snapshot);
    }

    /// Three sources need another try. Four have yet to be visited after the split.
    /// A stop accounts for all seven, even when only three are at the writer.
    #[tokio::test(start_paused = true)]
    async fn a_stop_at_the_first_part_accounts_for_the_waiting_sibling() {
        #[derive(Clone, Copy, Debug)]
        enum Stop {
            Waiting,
            Writing,
            Never,
        }

        let requests = [7, 1, 6, 2, 5, 4, 3].map(request);
        let rows = requests.each_ref().map(|r| DhtSourceWrite {
            info_hash: r.info_hash,
            seeders: r.seeders_bloom.approximated_size(),
            leechers: r.peers_bloom.approximated_size(),
        });
        let (first, second) = rows.split_at(3);
        for at in [Stop::Waiting, Stop::Writing, Stop::Never] {
            let started = Arc::new(Notify::new());
            let mut steps = vec![Step::Rejected("split"), Step::Busy];
            let mut calls = vec![&rows[..], first];
            let mut expected = DhtPersistSourceWorkerStats {
                dequeued: 7,
                batches: 1,
                writer_calls: 1,
                writer_halvings: 1,
                writer_busy: 1,
                writer_sources_submitted: 7,
                ..DhtPersistSourceWorkerStats::default()
            };
            match at {
                Stop::Waiting => expected.shutdown_batch_dropped = 7,
                Stop::Writing => {
                    steps.push(Step::Wait(Arc::clone(&started)));
                    calls.push(first);
                    expected.shutdown_write_abandoned = 7;
                    expected.shutdown_writer_calls_abandoned = 1;
                }
                Stop::Never => {
                    steps.extend([Step::Ok, Step::Ok]);
                    calls.extend([first, second]);
                    expected.writer_successes = 2;
                    expected.sources_persisted = 7;
                }
            }

            let writer = ScriptWriter::new(steps);
            let (input, receiver) = dht_persist_source_channel();
            let (worker, stats) =
                DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(7));
            send_all(&input, requests.iter().cloned()).await;
            drop(input);

            let stop_stats = stats.clone();
            let stop_started = Arc::clone(&started);
            let stop = async move {
                match at {
                    Stop::Waiting => {
                        yield_until(|| stop_stats.snapshot().not_saving_for.is_some()).await
                    }
                    Stop::Writing => stop_started.notified().await,
                    Stop::Never => pending().await,
                }
            };
            let exit = tokio::time::timeout(
                Duration::from_secs(30),
                worker.run(crate::stage::test_stage_stop(stop)),
            )
            .await
            .expect("the split neither finished nor stopped");
            assert_eq!(writer.calls(), calls, "parts at {at:?}");
            let wanted = match at {
                Stop::Never => DhtPersistSourceWorkerExit::InputClosed,
                _ => DhtPersistSourceWorkerExit::Shutdown {
                    queued_dropped: 0,
                    batch_dropped: as_usize(expected.shutdown_batch_dropped),
                    write_abandoned: as_usize(expected.shutdown_write_abandoned),
                },
            };
            assert_eq!(exit, wanted, "exit at {at:?}");
            assert_eq!(stats.snapshot(), expected, "counts at {at:?}");
        }
    }

    #[tokio::test]
    async fn shutdown_signaled_by_successful_final_writer_wins_over_eof() {
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let writer = Arc::new(SignalingWriter {
            signal: Mutex::new(Some(shutdown_sender)),
            calls: AtomicUsize::new(0),
        });
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) =
            DhtPersistSourceWorker::with_config(receiver, writer.clone(), config(1));
        input.send(request(50)).await.unwrap();
        drop(input);

        assert_eq!(
            worker
                .run(crate::stage::test_stage_stop(async move {
                    let _ = shutdown_receiver.await;
                }))
                .await,
            DhtPersistSourceWorkerExit::Shutdown {
                queued_dropped: 0,
                batch_dropped: 0,
                write_abandoned: 0,
            }
        );
        assert_eq!(writer.calls.load(Ordering::Relaxed), 1);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.sources_persisted, 1);
        assert_eq!(snapshot.shutdown_write_abandoned, 0);
        assert_conserved(snapshot);
    }

    #[tokio::test]
    async fn dropping_unrun_worker_closes_receiver_without_classifying_input() {
        let writer = ScriptWriter::new([]);
        let (input, receiver) = dht_persist_source_channel();
        let (worker, stats) = DhtPersistSourceWorker::new(receiver, writer);
        drop(worker);
        assert!(input.send(request(60)).await.is_err());
        assert_eq!(stats.snapshot(), DhtPersistSourceWorkerStats::default());
    }
}
