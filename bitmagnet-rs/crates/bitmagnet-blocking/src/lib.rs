//! Buffered info-hash blocking policy above an atomic persistence boundary.
//!
//! This crate owns the concurrency, publication, and PostgreSQL persistence
//! semantics of Go's blocking manager. Application lifecycle and consumer
//! wiring remain deliberately deferred; the atomic store stays an internal
//! implementation detail.
//!
//! Construction does not connect to PostgreSQL, create or migrate its schema,
//! or validate large-object permissions. The manager supplies only in-process
//! serialization: it adds no cross-process locking, automatic retry, timed or
//! shutdown flush, consumer wiring, or application lifecycle registration. An
//! ambiguous commit outcome is reported as failure and never publishes new
//! in-memory state, but this is not a claim that the server could not have
//! committed.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bitmagnet_bloom::{DecrementStartSource, RandomDecrementStartSource, StableBloomFilter};
use bitmagnet_model::InfoHash;
use chrono::{DateTime, Utc};
use sqlx::PgPool;
use thiserror::Error;
use tokio::sync::Mutex;

mod filter;
mod pg;
mod versions;

pub use filter::{blocked, delete_and_block, BlockError};
pub use versions::{delete_unchanged, input_versions, still_there, DeleteTarget, InputVersion};

/// Validate one persisted Go-production `blocked_torrents` stable Bloom filter.
///
/// This uses the exact production geometry and rejects truncated or trailing
/// bytes, allowing a serving process to fail startup before accepting deletes.
pub fn validate_go_blocked_torrents_filter(
    bytes: &[u8],
) -> Result<(), bitmagnet_bloom::StableBloomCodecError> {
    pg::validate_go_blocked_torrents_filter(bytes)
}

/// Go production's maximum buffered unique hash count.
const DEFAULT_MAX_BUFFER_SIZE: NonZeroUsize = NonZeroUsize::new(1_000).unwrap();
/// Go production's maximum delay between successful persistent flushes.
const DEFAULT_MAX_FLUSH_WAIT: Duration = Duration::from_secs(5 * 60);

type BoxError = Box<dyn Error + Send + Sync + 'static>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BlockingConfig {
    max_buffer_size: NonZeroUsize,
    max_flush_wait: Duration,
}

impl Default for BlockingConfig {
    fn default() -> Self {
        Self {
            max_buffer_size: DEFAULT_MAX_BUFFER_SIZE,
            max_flush_wait: DEFAULT_MAX_FLUSH_WAIT,
        }
    }
}

/// Failure returned by an atomic persistence operation.
#[derive(Debug, Error)]
pub enum BlockingError {
    #[error("atomic blocking-store commit failed")]
    Store(#[source] BoxError),
}

impl BlockingError {
    /// The part of the PostgreSQL store's commit that failed, or `None` when
    /// the failure came from another store.
    #[must_use]
    pub fn store_op(&self) -> Option<BlockingStoreOp> {
        match self {
            Self::Store(source) => source
                .downcast_ref::<pg::PostgresBlockingStoreError>()
                .map(pg::PostgresBlockingStoreError::op),
        }
    }
}

/// The part of the PostgreSQL store's one-transaction commit that failed.
///
/// A least-privilege role needs a different grant for each: the delete fires
/// the `deleted_torrents` audit trigger as the deleting role, and the filter
/// is a large object with its own ACL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockingStoreOp {
    /// Beginning or committing the transaction.
    Transaction,
    /// `DELETE FROM torrents`, including its `deleted_torrents` audit trigger,
    /// and for a classified torrent the row locks before it, which need
    /// `UPDATE` on at least one column of `torrents`, `torrent_hints` and
    /// `torrent_contents`.
    DeleteTorrents,
    /// Locking, reading, or rewriting the `blocked_torrents` filter: its
    /// `bloom_filters` row and its large object.
    BloomFilter,
}

impl BlockingStoreOp {
    pub const ALL: [Self; 3] = [Self::Transaction, Self::DeleteTorrents, Self::BloomFilter];

    /// The op's log and metric label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Transaction => "transaction",
            Self::DeleteTorrents => "delete_torrents",
            Self::BloomFilter => "bloom_filter",
        }
    }
}

/// The observable result of one caller-driven blocking finalization attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockingFinalizeOutcome {
    /// No hashes were buffered at the serialized observation point, so the
    /// store was not consulted. Another manager clone may enqueue work later.
    NothingPending,
    /// One non-empty atomic store commit succeeded.
    Flushed {
        /// Number of unique hashes in the committed in-memory buffer,
        /// including those of torrents that it left alone.
        unique_hash_count: usize,
    },
}

/// Object-safe seam for a caller-owned blocking-manager finalization hook.
///
/// One call makes at most one atomic store commit attempt and owns no retry,
/// deadline, or background task. Store failure or cancellation retains the
/// local buffer and last published filter/time. The decrement-start source may
/// already have advanced, and either condition can have an ambiguous remote
/// commit outcome. A later caller-chosen retry may therefore repeat a commit
/// that the server accepted; this interface makes no exactly-once claim.
#[async_trait]
pub trait BlockingFinalizer: Send + Sync {
    /// Finalize the currently buffered hashes once, if any.
    async fn finalize(&self) -> Result<BlockingFinalizeOutcome, BlockingError>;
}

struct CommittedFilter {
    filter: StableBloomFilter,
    /// Sampled after the filter write and before metadata work and commit.
    flushed_at: Instant,
}

/// What the next flush may do with the torrent that has a waiting hash by then.
#[derive(Debug, PartialEq, Eq)]
enum Waiting {
    /// Delete it whatever it is: someone asked for the hash to be blocked.
    Blocked,
    /// Delete it only if it is still this version, which was classified.
    Classified(InputVersion),
}

/// Atomic store boundary for delete, load/create, mutation, persistence, and
/// commit. `Ok` may be returned only after the store observes a successful
/// commit. Error, cancellation, or an ambiguous commit outcome never permits
/// the manager to publish new in-memory state.
#[async_trait]
trait AtomicBlockingStore: Send {
    /// Deletes the torrents of `blocked` and those of `classified` that are
    /// still the version named there, and adds to the filter every hash whose
    /// torrent is gone.
    async fn commit(
        &mut self,
        blocked: &[InfoHash],
        classified: &[DeleteTarget],
        decrement_starts: &mut (dyn DecrementStartSource + Send),
    ) -> Result<CommittedFilter, BoxError>;
}

#[derive(Clone, Copy, Debug)]
struct ClockSample {
    monotonic: Instant,
    wall: DateTime<Utc>,
}

trait BlockingClock: Send + Sync {
    fn now(&self) -> ClockSample;
}

#[derive(Clone, Copy, Debug, Default)]
struct SystemBlockingClock;

impl BlockingClock for SystemBlockingClock {
    fn now(&self) -> ClockSample {
        ClockSample {
            monotonic: Instant::now(),
            wall: Utc::now(),
        }
    }
}

struct Inner {
    store: Box<dyn AtomicBlockingStore>,
    clock: Arc<dyn BlockingClock>,
    buffer: HashMap<InfoHash, Waiting>,
    filter: Option<StableBloomFilter>,
    last_flushed_at: Option<Instant>,
    decrement_starts: Box<dyn DecrementStartSource + Send>,
}

/// Cloneable handle to one serialized blocking policy state machine.
#[derive(Clone)]
pub struct BlockingManager {
    inner: Arc<Mutex<Inner>>,
    config: BlockingConfig,
}

impl fmt::Debug for BlockingManager {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlockingManager")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl BlockingManager {
    /// Construct a PostgreSQL-backed blocking manager.
    ///
    /// Construction is lazy and does not acquire a database connection. The
    /// first policy operation that needs a checkpoint performs the transaction.
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self::with_max_flush_wait(pool, DEFAULT_MAX_FLUSH_WAIT)
    }

    /// Construct a PostgreSQL-backed blocking manager whose operations flush
    /// once `max_flush_wait` has passed since the last flush (Go's is five
    /// minutes), keeping Go's buffer bound.
    #[must_use]
    pub fn with_max_flush_wait(pool: PgPool, max_flush_wait: Duration) -> Self {
        let config = BlockingConfig {
            max_flush_wait,
            ..BlockingConfig::default()
        };
        let clock: Arc<dyn BlockingClock> = Arc::new(SystemBlockingClock);
        Self {
            inner: Arc::new(Mutex::new(Inner {
                store: Box::new(pg::PostgresAtomicBlockingStore::new(pool, clock.clone())),
                clock,
                buffer: HashMap::with_capacity(config.max_buffer_size.get()),
                filter: None,
                last_flushed_at: None,
                decrement_starts: Box::new(RandomDecrementStartSource::new()),
            })),
            config,
        }
    }

    /// Return hashes that remain eligible, preserving input order and
    /// duplicates. Exact buffered membership takes precedence over the
    /// probabilistic persistent filter.
    pub async fn filter(&self, info_hashes: &[InfoHash]) -> Result<Vec<InfoHash>, BlockingError> {
        let mut inner = self.inner.lock().await;
        if inner.filter.is_none() || should_flush(&inner, self.config) {
            flush_locked(&mut inner).await?;
        }

        let filter = inner
            .filter
            .as_ref()
            .expect("successful initial checkpoint publishes a filter");
        Ok(info_hashes
            .iter()
            .copied()
            .filter(|info_hash| {
                !inner.buffer.contains_key(info_hash) && !filter.test(info_hash.as_slice())
            })
            .collect())
    }

    /// Buffer hashes and optionally force their atomic persistence.
    ///
    /// The flush deletes whatever torrents have these hashes by then. To delete
    /// torrents for what they were when they were read, use [`Self::delete`].
    pub async fn block(&self, info_hashes: &[InfoHash], flush: bool) -> Result<(), BlockingError> {
        let mut inner = self.inner.lock().await;
        inner
            .buffer
            .extend(info_hashes.iter().map(|hash| (*hash, Waiting::Blocked)));
        if flush || should_flush(&inner, self.config) {
            flush_locked(&mut inner).await?;
        }
        Ok(())
    }

    /// Buffer torrents to delete, and persist the buffer if that is due.
    ///
    /// The flush deletes and blocks each one only if it is still the version
    /// that was classified. One that is gone by then is blocked. One that was
    /// written since, or came back, is neither, and the manager forgets it: it
    /// is up to whoever classifies it next.
    pub async fn delete(&self, targets: &[DeleteTarget]) -> Result<(), BlockingError> {
        let mut inner = self.inner.lock().await;
        for DeleteTarget { info_hash, version } in targets {
            let classified = Waiting::Classified(version.clone());
            match inner.buffer.entry(*info_hash) {
                Entry::Vacant(entry) => drop(entry.insert(classified)),
                Entry::Occupied(mut entry) => {
                    if let Waiting::Classified(_) = entry.get() {
                        entry.insert(classified);
                    }
                }
            }
        }
        if should_flush(&inner, self.config) {
            flush_locked(&mut inner).await?;
        }
        Ok(())
    }

    /// The delay after a flush past which the next operation flushes too.
    /// Nothing flushes a buffered hash on time alone: a caller without
    /// frequent operations finalizes on this period itself.
    #[must_use]
    pub const fn max_flush_wait(&self) -> Duration {
        self.config.max_flush_wait
    }

    /// Persist a non-empty buffer, discarding the typed finalization outcome.
    /// An empty public flush is deliberately a no-op and does not initialize or
    /// reload the filter.
    pub async fn flush(&self) -> Result<(), BlockingError> {
        <Self as BlockingFinalizer>::finalize(self)
            .await
            .map(|_| ())
    }

    #[cfg(test)]
    fn new_for_test(
        store: Box<dyn AtomicBlockingStore>,
        clock: Arc<dyn BlockingClock>,
        decrement_starts: Box<dyn DecrementStartSource + Send>,
        config: BlockingConfig,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                store,
                clock,
                buffer: HashMap::with_capacity(config.max_buffer_size.get()),
                filter: None,
                last_flushed_at: None,
                decrement_starts,
            })),
            config,
        }
    }
}

#[async_trait]
impl BlockingFinalizer for BlockingManager {
    async fn finalize(&self) -> Result<BlockingFinalizeOutcome, BlockingError> {
        let mut inner = self.inner.lock().await;
        let unique_hash_count = inner.buffer.len();
        if unique_hash_count == 0 {
            return Ok(BlockingFinalizeOutcome::NothingPending);
        }

        flush_locked(&mut inner).await?;
        Ok(BlockingFinalizeOutcome::Flushed { unique_hash_count })
    }
}

fn should_flush(inner: &Inner, config: BlockingConfig) -> bool {
    if inner.buffer.len() >= config.max_buffer_size.get() {
        return true;
    }
    let Some(last_flushed_at) = inner.last_flushed_at else {
        return true;
    };
    inner
        .clock
        .now()
        .monotonic
        .saturating_duration_since(last_flushed_at)
        >= config.max_flush_wait
}

async fn flush_locked(inner: &mut Inner) -> Result<(), BlockingError> {
    // HashMap iteration order is intentionally unspecified, matching Go's map.
    let (mut blocked, mut classified) = (Vec::new(), Vec::new());
    for (&info_hash, waiting) in &inner.buffer {
        match waiting {
            Waiting::Blocked => blocked.push(info_hash),
            Waiting::Classified(version) => classified.push(DeleteTarget {
                info_hash,
                version: version.clone(),
            }),
        }
    }
    let committed = inner
        .store
        .commit(&blocked, &classified, inner.decrement_starts.as_mut())
        .await
        .map_err(BlockingError::Store)?;
    inner.buffer.clear();
    inner.filter = Some(committed.filter);
    inner.last_flushed_at = Some(committed.flushed_at);
    Ok(())
}

#[cfg(test)]
mod tests;
