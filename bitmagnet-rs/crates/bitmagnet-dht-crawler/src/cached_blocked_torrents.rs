//! Authoritative in-memory cached blocked-torrents filter for the DHT crawler triage path.
//!
//! Reading the 25 MB `blocked_torrents` large object once per refresh interval (`60s`) via
//! [`bitmagnet_blocking::read_filter`] and probing [`StableBloomFilter::test`] in RAM replaces
//! thousands of per-batch `lo_get()` calls on PostgreSQL.
//!
//! Save-time safety (`docs/dev/rust-rewrite/spec/blocked_while_saving.spock`) remains enforced
//! directly against PostgreSQL by [`bitmagnet_blocking::blocked_until_the_end`] inside
//! `PgDhtTorrentBatchWriter`.
//!
//! Invariants enforced by this module:
//! - **ABA / stale-refresh safety:** a local block committed while an async refresh is in flight
//!   has `entry_epoch > load_start_epoch` and is preserved when the refresh installs its snapshot.
//! - **Overflow-eviction safety:** if `locally_blocked` reaches `max_local_overrides`, the cache
//!   clears local overrides, invalidates the snapshot, and records `evicted_at_epoch = epoch`;
//!   any in-flight refresh with `load_start_epoch < evicted_at_epoch` discards its stale read and
//!   reloads under `refresh_lock`.
//! - **Write-through only after commit:** `block()` and `mark_if_absent()` record a local override
//!   only after PostgreSQL commits (`Ok(())` / `Ok(true)`). Failed writes never pollute the cache.
//! - **Fail closed on refresh error:** database errors, timeouts, and damaged filters never
//!   publish an empty snapshot or extend `loaded_at`.
//! - **Capture-time freshness bound:** `load_started_at` is recorded **before** `read_filter()`
//!   starts. If `read_filter()` returns after `refresh_interval` has already elapsed, the
//!   already-expired snapshot is discarded and the call fails closed without installing or
//!   serving it. Otherwise the snapshot is installed with `loaded_at = load_started_at` so total
//!   staleness from capture stays strictly `< refresh_interval`.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
#[cfg(test)]
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_bloom::StableBloomFilter;
use bitmagnet_model::InfoHash;
use tokio::time::Instant;

use crate::{
    DhtInfoHashBlockFilter, DhtInfoHashBlocker, DhtLookupError, DhtOtherNameMarker,
    PgBlockedTorrents, RequestMetaInfoCollaboratorError,
};

/// Default TTL for the in-memory blocked-torrents filter snapshot.
pub(crate) const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// Maximum number of locally committed block overrides held in RAM before forcing a reload.
pub(crate) const MAX_LOCAL_OVERRIDES: usize = 10_000;

/// Underlying persistence boundary for [`CachedBlockedTorrents`].
#[async_trait]
pub(crate) trait BlockedFilterSource: Send + Sync {
    /// Reads the complete blocked-torrents filter snapshot from authoritative storage.
    async fn read_filter(&self) -> Result<Option<StableBloomFilter>, DhtLookupError>;

    /// Commits a direct crawler block to authoritative storage.
    async fn block(&self, id: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError>;

    /// Commits a second-name block if neither hash has a saved row. Returns `true` only when
    /// this call added `requested` and committed.
    async fn mark_if_absent(
        &self,
        requested: InfoHash,
        other: InfoHash,
    ) -> Result<bool, RequestMetaInfoCollaboratorError>;
}

#[async_trait]
impl BlockedFilterSource for PgBlockedTorrents {
    async fn read_filter(&self) -> Result<Option<StableBloomFilter>, DhtLookupError> {
        bitmagnet_blocking::read_filter(self.reader())
            .await
            .map_err(DhtLookupError::no_answer)
    }

    async fn block(&self, id: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError> {
        DhtInfoHashBlocker::block(self, id).await
    }

    async fn mark_if_absent(
        &self,
        requested: InfoHash,
        other: InfoHash,
    ) -> Result<bool, RequestMetaInfoCollaboratorError> {
        DhtOtherNameMarker::mark_if_absent(self, requested, other).await
    }
}

struct CachedSnapshot {
    filter: Option<Arc<StableBloomFilter>>,
    loaded_at: Instant,
}

struct CacheState {
    snapshot: Option<CachedSnapshot>,
    epoch: u64,
    evicted_at_epoch: u64,
    locally_blocked: HashMap<InfoHash, u64>,
}

impl CacheState {
    fn new() -> Self {
        Self {
            snapshot: None,
            epoch: 0,
            evicted_at_epoch: 0,
            locally_blocked: HashMap::new(),
        }
    }
}

/// One non-transactional snapshot of [`CachedBlockedTorrents`] metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CachedBlockedTorrentsStats {
    /// Triage filter calls satisfied from the in-memory Bloom snapshot without a DB read.
    pub cache_hits: u64,
    /// Authoritative `read_filter()` reloads that succeeded and installed a snapshot.
    pub refreshes_ok: u64,
    /// Authoritative `read_filter()` reloads that returned an error and failed closed.
    pub refreshes_error: u64,
    /// In-flight `read_filter()` reloads discarded without installing because either the read
    /// exceeded `refresh_interval` before completion (failing closed) or an overflow eviction
    /// occurred before installation (triggering a fresh reload).
    pub refreshes_stale_discarded: u64,
    /// Current number of locally committed block overrides held in RAM.
    pub local_overrides: u64,
    /// Total number of cap-overflow evictions that cleared local overrides and forced reload.
    pub local_override_evictions: u64,
}

#[derive(Default)]
struct CachedBlockedTorrentsStatsInner {
    cache_hits: AtomicU64,
    refreshes_ok: AtomicU64,
    refreshes_error: AtomicU64,
    refreshes_stale_discarded: AtomicU64,
    local_overrides: AtomicU64,
    local_override_evictions: AtomicU64,
}

/// Cloneable, sender-free view of [`CachedBlockedTorrents`] counters and gauge.
#[derive(Clone, Default)]
pub(crate) struct CachedBlockedTorrentsStatsHandle {
    inner: Arc<CachedBlockedTorrentsStatsInner>,
}

impl CachedBlockedTorrentsStatsHandle {
    #[must_use]
    pub(crate) fn snapshot(&self) -> CachedBlockedTorrentsStats {
        let inner = &self.inner;
        CachedBlockedTorrentsStats {
            cache_hits: inner.cache_hits.load(Ordering::Relaxed),
            refreshes_ok: inner.refreshes_ok.load(Ordering::Relaxed),
            refreshes_error: inner.refreshes_error.load(Ordering::Relaxed),
            refreshes_stale_discarded: inner.refreshes_stale_discarded.load(Ordering::Relaxed),
            local_overrides: inner.local_overrides.load(Ordering::Relaxed),
            local_override_evictions: inner.local_override_evictions.load(Ordering::Relaxed),
        }
    }

    fn record_cache_hit(&self) {
        increment_saturating(&self.inner.cache_hits);
    }

    fn record_refresh_ok(&self) {
        increment_saturating(&self.inner.refreshes_ok);
    }

    fn record_refresh_error(&self) {
        increment_saturating(&self.inner.refreshes_error);
    }

    fn record_refresh_stale_discarded(&self) {
        increment_saturating(&self.inner.refreshes_stale_discarded);
    }

    fn set_local_overrides(&self, count: usize) {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        self.inner.local_overrides.store(count, Ordering::Relaxed);
    }

    fn record_local_override_eviction(&self) {
        increment_saturating(&self.inner.local_override_evictions);
    }
}

fn increment_saturating(counter: &AtomicU64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(1))
    });
}

/// Bounded-TTL in-memory cache of the blocked-torrents Bloom filter with write-through local
/// overrides and single-flight refresh.
pub(crate) struct CachedBlockedTorrents<S = PgBlockedTorrents> {
    source: S,
    refresh_interval: Duration,
    max_local_overrides: usize,
    state: Mutex<CacheState>,
    refresh_lock: tokio::sync::Mutex<()>,
    stats: CachedBlockedTorrentsStatsHandle,
}

impl<S> CachedBlockedTorrents<S> {
    /// Creates a lazy cache with production defaults (`60s` refresh interval, `10_000` local
    /// overrides). Construction performs no I/O and starts no background tasks.
    #[must_use]
    pub(crate) fn new(source: S) -> Self {
        Self {
            source,
            refresh_interval: DEFAULT_REFRESH_INTERVAL,
            max_local_overrides: MAX_LOCAL_OVERRIDES,
            state: Mutex::new(CacheState::new()),
            refresh_lock: tokio::sync::Mutex::new(()),
            stats: CachedBlockedTorrentsStatsHandle::default(),
        }
    }

    /// Returns a cloneable, sender-free handle to cache metrics.
    #[must_use]
    pub(crate) fn stats(&self) -> CachedBlockedTorrentsStatsHandle {
        self.stats.clone()
    }

    /// Overrides the snapshot refresh TTL.
    #[must_use]
    pub(crate) fn with_refresh_interval(mut self, refresh_interval: Duration) -> Self {
        self.refresh_interval = refresh_interval;
        self
    }

    /// Overrides the local-override cap (used in tests and formal verification drivers).
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_max_local_overrides(mut self, max_local_overrides: NonZeroUsize) -> Self {
        self.max_local_overrides = max_local_overrides.get();
        self
    }

    fn lock_state(&self) -> MutexGuard<'_, CacheState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn try_filter_cached(&self, info_hashes: &[InfoHash], now: Instant) -> Option<Vec<InfoHash>> {
        let (filter, candidates) = {
            let state = self.lock_state();
            let snapshot = state.snapshot.as_ref()?;
            if now.saturating_duration_since(snapshot.loaded_at) >= self.refresh_interval {
                return None;
            }
            let filter = snapshot.filter.clone();
            let candidates = filter_not_locally_blocked(&state.locally_blocked, info_hashes);
            (filter, candidates)
        };
        Some(filter_against_bloom(filter.as_deref(), candidates))
    }

    fn record_local_block(&self, id: InfoHash) {
        let mut state = self.lock_state();
        state.epoch = state.epoch.saturating_add(1);
        let epoch = state.epoch;
        if let Entry::Occupied(mut entry) = state.locally_blocked.entry(id) {
            entry.insert(epoch);
            return;
        }
        if state.locally_blocked.len() >= self.max_local_overrides {
            state.locally_blocked.clear();
            state.snapshot = None;
            state.evicted_at_epoch = epoch;
            self.stats.set_local_overrides(0);
            self.stats.record_local_override_eviction();
            return;
        }
        state.locally_blocked.insert(id, epoch);
        self.stats.set_local_overrides(state.locally_blocked.len());
    }

    #[cfg(test)]
    pub(crate) fn inspect_for_test(&self) -> CacheInspection {
        let state = self.lock_state();
        CacheInspection {
            has_snapshot: state.snapshot.is_some(),
            loaded_at: state.snapshot.as_ref().map(|s| s.loaded_at),
            snapshot_filter: state.snapshot.as_ref().and_then(|s| s.filter.clone()),
            epoch: state.epoch,
            evicted_at_epoch: state.evicted_at_epoch,
            locally_blocked: state.locally_blocked.clone(),
        }
    }

    #[cfg(test)]
    pub(crate) fn clear_local_overrides_for_bug_test(&self) {
        let mut state = self.lock_state();
        state.locally_blocked.clear();
        self.stats.set_local_overrides(0);
    }

    #[cfg(test)]
    pub(crate) fn record_local_block_for_bug_test(&self, id: InfoHash) {
        self.record_local_block(id);
    }

    #[cfg(test)]
    pub(crate) fn install_empty_snapshot_for_bug_test(&self) {
        let mut state = self.lock_state();
        state.snapshot = Some(CachedSnapshot {
            filter: None,
            loaded_at: Instant::now(),
        });
    }

    #[cfg(test)]
    pub(crate) fn reset_loaded_at_to_now_for_bug_test(&self) {
        let mut state = self.lock_state();
        if let Some(snapshot) = state.snapshot.as_mut() {
            snapshot.loaded_at = Instant::now();
        }
    }

    #[cfg(test)]
    pub(crate) fn install_snapshot_at_now_for_bug_test(
        &self,
        filter: Option<StableBloomFilter>,
        load_start_epoch: u64,
    ) {
        let mut state = self.lock_state();
        state.snapshot = Some(CachedSnapshot {
            filter: filter.map(Arc::new),
            loaded_at: Instant::now(),
        });
        state
            .locally_blocked
            .retain(|_, &mut entry_epoch| entry_epoch > load_start_epoch);
    }
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct CacheInspection {
    pub(crate) has_snapshot: bool,
    pub(crate) loaded_at: Option<Instant>,
    pub(crate) snapshot_filter: Option<Arc<StableBloomFilter>>,
    pub(crate) epoch: u64,
    pub(crate) evicted_at_epoch: u64,
    pub(crate) locally_blocked: HashMap<InfoHash, u64>,
}

fn filter_not_locally_blocked(
    locally_blocked: &HashMap<InfoHash, u64>,
    info_hashes: &[InfoHash],
) -> Vec<InfoHash> {
    if locally_blocked.is_empty() {
        info_hashes.to_vec()
    } else {
        info_hashes
            .iter()
            .copied()
            .filter(|id| !locally_blocked.contains_key(id))
            .collect()
    }
}

fn filter_against_bloom(
    filter: Option<&StableBloomFilter>,
    candidates: Vec<InfoHash>,
) -> Vec<InfoHash> {
    match filter {
        None => candidates,
        Some(filter) => candidates
            .into_iter()
            .filter(|id| !filter.test(id.as_slice()))
            .collect(),
    }
}

#[async_trait]
impl<S: BlockedFilterSource> DhtInfoHashBlockFilter for CachedBlockedTorrents<S> {
    async fn filter(&self, info_hashes: &[InfoHash]) -> Result<Vec<InfoHash>, DhtLookupError> {
        if info_hashes.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(eligible) = self.try_filter_cached(info_hashes, Instant::now()) {
            self.stats.record_cache_hit();
            return Ok(eligible);
        }

        let _refresh_guard = self.refresh_lock.lock().await;
        loop {
            if let Some(eligible) = self.try_filter_cached(info_hashes, Instant::now()) {
                self.stats.record_cache_hit();
                return Ok(eligible);
            }
            let load_start_epoch = self.lock_state().epoch;
            let load_started_at = Instant::now();
            let loaded = match self.source.read_filter().await {
                Ok(loaded) => loaded,
                Err(error) => {
                    self.stats.record_refresh_error();
                    return Err(error);
                }
            };
            let finished_at = Instant::now();
            if finished_at.saturating_duration_since(load_started_at) >= self.refresh_interval {
                self.stats.record_refresh_stale_discarded();
                return Err(DhtLookupError::no_answer(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "blocked-torrents filter snapshot expired during read",
                )));
            }
            let filter = loaded.map(Arc::new);

            let candidates = {
                let mut state = self.lock_state();
                if load_start_epoch < state.evicted_at_epoch {
                    // An overflow eviction cleared `locally_blocked` while `read_filter()` was
                    // in flight. Discard the stale read and reload so no evicted local block
                    // can be missed.
                    self.stats.record_refresh_stale_discarded();
                    continue;
                }
                state.snapshot = Some(CachedSnapshot {
                    filter: filter.clone(),
                    loaded_at: load_started_at,
                });
                state
                    .locally_blocked
                    .retain(|_, &mut entry_epoch| entry_epoch > load_start_epoch);
                self.stats.set_local_overrides(state.locally_blocked.len());
                self.stats.record_refresh_ok();
                filter_not_locally_blocked(&state.locally_blocked, info_hashes)
            };
            return Ok(filter_against_bloom(filter.as_deref(), candidates));
        }
    }
}

#[async_trait]
impl<S: BlockedFilterSource> DhtInfoHashBlocker for CachedBlockedTorrents<S> {
    async fn block(&self, id: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError> {
        self.source.block(id).await?;
        self.record_local_block(id);
        Ok(())
    }
}

#[async_trait]
impl<S: BlockedFilterSource> DhtOtherNameMarker for CachedBlockedTorrents<S> {
    async fn mark_if_absent(
        &self,
        requested: InfoHash,
        other: InfoHash,
    ) -> Result<bool, RequestMetaInfoCollaboratorError> {
        let added = self.source.mark_if_absent(requested, other).await?;
        if added {
            self.record_local_block(requested);
        }
        Ok(added)
    }
}

#[cfg(test)]
#[path = "cached_blocked_torrents_drive.rs"]
mod drive;

#[cfg(test)]
#[path = "cached_blocked_torrents_campaign.rs"]
mod campaign;

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use bitmagnet_bloom::{DecrementStartSource, StableBloomGeometry};
    use tokio::sync::{oneshot, Notify};

    use super::*;

    struct ZeroStarts;

    impl DecrementStartSource for ZeroStarts {
        fn next_start(&mut self, _cell_count: NonZeroUsize) -> usize {
            0
        }
    }

    fn test_geometry() -> StableBloomGeometry {
        // Zero decrement cells so test fixtures never age out entries probabilistically.
        StableBloomGeometry::new(4_096, 2, 5, 0).expect("valid test geometry")
    }

    fn build_filter(hashes: &BTreeSet<InfoHash>) -> Option<StableBloomFilter> {
        if hashes.is_empty() {
            return None;
        }
        let mut filter = StableBloomFilter::new(test_geometry());
        let mut starts = ZeroStarts;
        for hash in hashes {
            filter.add(hash.as_slice(), &mut starts);
        }
        Some(filter)
    }

    fn hash(id: u8) -> InfoHash {
        let mut bytes = [0_u8; 20];
        bytes[19] = id;
        InfoHash::new(bytes)
    }

    type ReadOutcome = Result<Option<StableBloomFilter>, String>;

    struct MockSource {
        db_blocked: Mutex<BTreeSet<InfoHash>>,
        read_calls: AtomicUsize,
        fail_reads: AtomicBool,
        fail_writes: AtomicBool,
        mark_returns_false: AtomicBool,
        paused_read: Mutex<Option<oneshot::Receiver<ReadOutcome>>>,
        read_started: Notify,
    }

    impl MockSource {
        fn new() -> Self {
            Self {
                db_blocked: Mutex::new(BTreeSet::new()),
                read_calls: AtomicUsize::new(0),
                fail_reads: AtomicBool::new(false),
                fail_writes: AtomicBool::new(false),
                mark_returns_false: AtomicBool::new(false),
                paused_read: Mutex::new(None),
                read_started: Notify::new(),
            }
        }

        fn external_block(&self, id: InfoHash) {
            self.db_blocked.lock().unwrap().insert(id);
        }

        fn pause_next_read(&self) -> oneshot::Sender<Result<Option<StableBloomFilter>, String>> {
            let (tx, rx) = oneshot::channel();
            *self.paused_read.lock().unwrap() = Some(rx);
            tx
        }

        fn snapshot_now(&self) -> Option<StableBloomFilter> {
            let blocked = self.db_blocked.lock().unwrap();
            build_filter(&blocked)
        }
    }

    #[async_trait]
    impl BlockedFilterSource for MockSource {
        async fn read_filter(&self) -> Result<Option<StableBloomFilter>, DhtLookupError> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            let paused = self.paused_read.lock().unwrap().take();
            if let Some(rx) = paused {
                self.read_started.notify_waiters();
                let result = rx.await.expect("test releases paused read");
                return result.map_err(|msg| DhtLookupError::no_answer(std::io::Error::other(msg)));
            }
            if self.fail_reads.load(Ordering::SeqCst) {
                return Err(DhtLookupError::no_answer(std::io::Error::other(
                    "simulated db read error",
                )));
            }
            Ok(self.snapshot_now())
        }

        async fn block(&self, id: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError> {
            if self.fail_writes.load(Ordering::SeqCst) {
                return Err(RequestMetaInfoCollaboratorError::from(
                    std::io::Error::other("simulated db write error"),
                ));
            }
            self.db_blocked.lock().unwrap().insert(id);
            Ok(())
        }

        async fn mark_if_absent(
            &self,
            requested: InfoHash,
            _other: InfoHash,
        ) -> Result<bool, RequestMetaInfoCollaboratorError> {
            if self.fail_writes.load(Ordering::SeqCst) {
                return Err(RequestMetaInfoCollaboratorError::from(
                    std::io::Error::other("simulated db mark error"),
                ));
            }
            if self.mark_returns_false.load(Ordering::SeqCst) {
                return Ok(false);
            }
            self.db_blocked.lock().unwrap().insert(requested);
            Ok(true)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fast_path_uses_zero_db_queries_within_ttl_and_refreshes_on_expiry() {
        let source = Arc::new(MockSource::new());
        source.external_block(hash(1));
        let cache = CachedBlockedTorrents::new(Arc::clone(&source))
            .with_refresh_interval(Duration::from_secs(60));

        // Initial call loads once from DB.
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), [hash(2)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 1);

        // Repeated calls within TTL hit RAM only (0 additional DB queries).
        source.external_block(hash(2));
        tokio::time::advance(Duration::from_secs(59)).await;
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), [hash(2)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 1);

        // Advancing past TTL triggers a reload that observes external_block(hash(2)).
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), []);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn local_block_during_inflight_refresh_is_never_lost() {
        let source = Arc::new(MockSource::new());
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(Duration::from_secs(60)),
        );

        // Pause the initial read_filter() with an empty DB snapshot.
        let release = source.pause_next_read();
        let stale_snapshot = source.snapshot_now();
        let refresh_task = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2)]).await })
        };
        source.read_started.notified().await;

        // Commit a local block while the stale DB read is in flight.
        cache.block(hash(1)).await.unwrap();

        // Now complete the stale read (which did NOT contain hash(1)).
        release.send(Ok(stale_snapshot)).unwrap();
        let first_result = refresh_task.await.unwrap().unwrap();
        assert_eq!(first_result, [hash(2)]);

        // Subsequent fast-path queries MUST still see hash(1) as blocked!
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), [hash(2)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn cap_overflow_during_inflight_refresh_discards_stale_read_and_reloads() {
        let source = Arc::new(MockSource::new());
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(Duration::from_secs(60))
                .with_max_local_overrides(NonZeroUsize::new(1).unwrap()),
        );

        // Start a refresh while DB is empty.
        let release = source.pause_next_read();
        let stale_snapshot = source.snapshot_now();
        let refresh_task = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2), hash(3)]).await })
        };
        source.read_started.notified().await;

        // Commit two local blocks: the second overflows max_local_overrides = 1, clearing
        // locally_blocked and recording evicted_at_epoch = 2.
        cache.block(hash(1)).await.unwrap();
        cache.block(hash(2)).await.unwrap();
        assert!(cache.inspect_for_test().locally_blocked.is_empty());
        assert!(!cache.inspect_for_test().has_snapshot);

        // Release the stale read. CachedBlockedTorrents must detect load_start_epoch <
        // evicted_at_epoch, discard it, and reload from DB (which now has hash(1) and hash(2)).
        release.send(Ok(stale_snapshot)).unwrap();
        let result = refresh_task.await.unwrap().unwrap();
        assert_eq!(result, [hash(3)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            cache.filter(&[hash(1), hash(2), hash(3)]).await.unwrap(),
            [hash(3)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_error_fails_closed_without_publishing_empty_or_extending_ttl() {
        let source = Arc::new(MockSource::new());
        source.external_block(hash(1));
        source.fail_reads.store(true, Ordering::SeqCst);
        let cache = CachedBlockedTorrents::new(Arc::clone(&source))
            .with_refresh_interval(Duration::from_secs(60));

        // Initial error fails closed and does not install a snapshot.
        let err = cache.filter(&[hash(1), hash(2)]).await.unwrap_err();
        assert!(matches!(err, DhtLookupError::NoAnswer { .. }));
        assert!(!cache.inspect_for_test().has_snapshot);

        // Once DB recovers, load succeeds.
        source.fail_reads.store(false, Ordering::SeqCst);
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), [hash(2)]);

        // Expire the snapshot, then fail reads again: must fail closed and NOT extend loaded_at.
        tokio::time::advance(Duration::from_secs(60)).await;
        source.fail_reads.store(true, Ordering::SeqCst);
        let err = cache.filter(&[hash(1), hash(2)]).await.unwrap_err();
        assert!(matches!(err, DhtLookupError::NoAnswer { .. }));
        // A second immediate call must also fail closed (TTL was NOT extended).
        let err = cache.filter(&[hash(1), hash(2)]).await.unwrap_err();
        assert!(matches!(err, DhtLookupError::NoAnswer { .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn failed_writes_and_unmarked_other_names_do_not_pollute_cache() {
        let source = Arc::new(MockSource::new());
        let cache = CachedBlockedTorrents::new(Arc::clone(&source))
            .with_refresh_interval(Duration::from_secs(60));

        // Warm empty snapshot.
        assert_eq!(
            cache.filter(&[hash(1), hash(2)]).await.unwrap(),
            [hash(1), hash(2)]
        );

        // Failed block() must not record hash(1).
        source.fail_writes.store(true, Ordering::SeqCst);
        assert!(cache.block(hash(1)).await.is_err());
        assert!(cache.mark_if_absent(hash(2), hash(1)).await.is_err());
        assert_eq!(
            cache.filter(&[hash(1), hash(2)]).await.unwrap(),
            [hash(1), hash(2)]
        );

        // mark_if_absent returning Ok(false) must not record hash(2).
        source.fail_writes.store(false, Ordering::SeqCst);
        source.mark_returns_false.store(true, Ordering::SeqCst);
        assert!(!cache.mark_if_absent(hash(2), hash(1)).await.unwrap());
        assert_eq!(
            cache.filter(&[hash(1), hash(2)]).await.unwrap(),
            [hash(1), hash(2)]
        );

        // mark_if_absent returning Ok(true) records hash(2) immediately.
        source.mark_returns_false.store(false, Ordering::SeqCst);
        assert!(cache.mark_if_absent(hash(2), hash(1)).await.unwrap());
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), [hash(1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_callers_share_one_single_flight_refresh() {
        let source = Arc::new(MockSource::new());
        source.external_block(hash(1));
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(Duration::from_secs(60)),
        );

        let release = source.pause_next_read();
        let snapshot = source.snapshot_now();
        let t1 = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2)]).await })
        };
        source.read_started.notified().await;
        let t2 = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(3)]).await })
        };
        tokio::task::yield_now().await;

        release.send(Ok(snapshot)).unwrap();
        assert_eq!(t1.await.unwrap().unwrap(), [hash(2)]);
        assert_eq!(t2.await.unwrap().unwrap(), [hash(3)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_read_within_ttl_measures_freshness_from_capture_not_install() {
        let source = Arc::new(MockSource::new());
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(Duration::from_secs(60)),
        );

        // Capture old (empty) DB snapshot at t = 0.
        let t0 = Instant::now();
        let release = source.pause_next_read();
        let old_snapshot = source.snapshot_now();
        let refresh_task = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2)]).await })
        };
        source.read_started.notified().await;

        // Commit an external block at t = 1s while the read is in flight.
        tokio::time::advance(Duration::from_secs(1)).await;
        source.external_block(hash(1));

        // Delay the reply until t = 20s (within the 60s TTL measured from capture).
        tokio::time::advance(Duration::from_secs(19)).await;
        release.send(Ok(old_snapshot)).unwrap();
        assert_eq!(refresh_task.await.unwrap().unwrap(), [hash(1), hash(2)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 1);
        assert_eq!(cache.inspect_for_test().loaded_at, Some(t0));

        // At t = 59s (39s after install, 59s after capture): still within capture TTL (0 DB reads).
        tokio::time::advance(Duration::from_secs(39)).await;
        assert_eq!(
            cache.filter(&[hash(1), hash(2)]).await.unwrap(),
            [hash(1), hash(2)]
        );
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 1);

        // At t = 60s (40s after install, 60s after capture): capture TTL expired, MUST refresh
        // and observe external_block(hash(1)) instead of serving stale until t = 80s.
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), [hash(2)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_read_already_expired_on_arrival_is_discarded_and_bounded() {
        let source = Arc::new(MockSource::new());
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(Duration::from_secs(60)),
        );

        // 1. First read delayed 65s (> 60s TTL): must NOT install or serve as fresh, fails closed.
        let release = source.pause_next_read();
        let stale_snapshot = source.snapshot_now();
        let refresh_task = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2)]).await })
        };
        source.read_started.notified().await;
        tokio::time::advance(Duration::from_secs(1)).await;
        source.external_block(hash(1));
        tokio::time::advance(Duration::from_secs(64)).await;
        release.send(Ok(stale_snapshot)).unwrap();
        let err = refresh_task.await.unwrap().unwrap_err();
        assert!(matches!(err, DhtLookupError::NoAnswer { .. }));
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 1);
        assert!(!cache.inspect_for_test().has_snapshot);

        // 2. Repeated slow read hitting exact TTL boundary (60s): also bounded (1 attempt, fails
        // closed without infinite retry loop).
        let release = source.pause_next_read();
        let stale_snapshot = source.snapshot_now();
        let refresh_task = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2)]).await })
        };
        source.read_started.notified().await;
        tokio::time::advance(Duration::from_secs(60)).await;
        release.send(Ok(stale_snapshot)).unwrap();
        let err = refresh_task.await.unwrap().unwrap_err();
        assert!(matches!(err, DhtLookupError::NoAnswer { .. }));
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 2);
        assert!(!cache.inspect_for_test().has_snapshot);

        // 3. Subsequent fast read succeeds, installs with capture timestamp, and hits RAM cache.
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), [hash(2)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 3);
        let warm_loaded_at = cache.inspect_for_test().loaded_at.unwrap();
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), [hash(2)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 3);

        // 4. After snapshot expires, an already-expired replacement read must NOT extend the old
        // snapshot's TTL or overwrite it.
        tokio::time::advance(Duration::from_secs(60)).await;
        let release = source.pause_next_read();
        let stale_snapshot = source.snapshot_now();
        let refresh_task = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2)]).await })
        };
        source.read_started.notified().await;
        tokio::time::advance(Duration::from_secs(61)).await;
        release.send(Ok(stale_snapshot)).unwrap();
        let err = refresh_task.await.unwrap().unwrap_err();
        assert!(matches!(err, DhtLookupError::NoAnswer { .. }));
        assert_eq!(cache.inspect_for_test().loaded_at, Some(warm_loaded_at));
    }

    #[tokio::test(start_paused = true)]
    async fn slow_read_expired_on_arrival_increments_stale_discarded_and_conserves_counters() {
        let source = Arc::new(MockSource::new());
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(Duration::from_secs(60)),
        );
        let stats = cache.stats();

        // Slow read exceeding refresh_interval (65s > 60s): fails closed, does not install a
        // snapshot, increments refreshes_stale_discarded, and preserves counter conservation.
        let release = source.pause_next_read();
        let stale_snapshot = source.snapshot_now();
        let refresh_task = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2)]).await })
        };
        source.read_started.notified().await;
        tokio::time::advance(Duration::from_secs(65)).await;
        release.send(Ok(stale_snapshot)).unwrap();

        let err = refresh_task.await.unwrap().unwrap_err();
        assert!(matches!(err, DhtLookupError::NoAnswer { .. }));
        assert!(!cache.inspect_for_test().has_snapshot);
        assert_eq!(
            stats.snapshot(),
            CachedBlockedTorrentsStats {
                refreshes_stale_discarded: 1,
                ..CachedBlockedTorrentsStats::default()
            }
        );

        // Slow read at exact refresh_interval boundary (60s == 60s): also discarded fail-closed.
        let release = source.pause_next_read();
        let stale_snapshot = source.snapshot_now();
        let refresh_task = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2)]).await })
        };
        source.read_started.notified().await;
        tokio::time::advance(Duration::from_secs(60)).await;
        release.send(Ok(stale_snapshot)).unwrap();

        let err = refresh_task.await.unwrap().unwrap_err();
        assert!(matches!(err, DhtLookupError::NoAnswer { .. }));
        assert!(!cache.inspect_for_test().has_snapshot);

        // Subsequent DB error and fresh read round out all three outcomes.
        source.fail_reads.store(true, Ordering::SeqCst);
        assert!(cache.filter(&[hash(1), hash(2)]).await.is_err());
        source.fail_reads.store(false, Ordering::SeqCst);
        assert_eq!(
            cache.filter(&[hash(1), hash(2)]).await.unwrap(),
            [hash(1), hash(2)]
        );
        assert_eq!(
            cache.filter(&[hash(1), hash(2)]).await.unwrap(),
            [hash(1), hash(2)]
        );

        let snap = stats.snapshot();
        assert_eq!(
            snap,
            CachedBlockedTorrentsStats {
                cache_hits: 1,
                refreshes_ok: 1,
                refreshes_error: 1,
                refreshes_stale_discarded: 2,
                local_overrides: 0,
                local_override_evictions: 0,
            }
        );
        assert_eq!(
            source.read_calls.load(Ordering::SeqCst) as u64,
            snap.refreshes_ok + snap.refreshes_error + snap.refreshes_stale_discarded
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_slow_read_releases_refresh_lock_for_next_caller() {
        let source = Arc::new(MockSource::new());
        source.external_block(hash(1));
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(Duration::from_secs(60)),
        );

        let _release = source.pause_next_read();
        let timed_out =
            tokio::time::timeout(Duration::from_secs(10), cache.filter(&[hash(1), hash(2)])).await;
        assert!(timed_out.is_err(), "caller timed out while read was slow");
        assert!(!cache.inspect_for_test().has_snapshot);

        // Dropping the timed-out future released refresh_lock so the next caller succeeds cleanly.
        assert_eq!(cache.filter(&[hash(1), hash(2)]).await.unwrap(), [hash(2)]);
        assert_eq!(source.read_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn stats_account_exactly_for_hits_refreshes_errors_stale_discards_and_evictions() {
        let source = Arc::new(MockSource::new());
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(Duration::from_secs(60))
                .with_max_local_overrides(NonZeroUsize::new(2).unwrap()),
        );
        let stats = cache.stats();
        assert_eq!(stats.snapshot(), CachedBlockedTorrentsStats::default());

        // Empty batch does not touch DB or count as a cache hit.
        assert_eq!(cache.filter(&[]).await.unwrap(), []);
        assert_eq!(stats.snapshot(), CachedBlockedTorrentsStats::default());

        // Initial load failure increments refreshes_error only.
        source.fail_reads.store(true, Ordering::SeqCst);
        assert!(cache.filter(&[hash(1)]).await.is_err());
        assert_eq!(
            stats.snapshot(),
            CachedBlockedTorrentsStats {
                refreshes_error: 1,
                ..CachedBlockedTorrentsStats::default()
            }
        );

        // Concurrent single-flight load: leader increments refreshes_ok, coalesced waiter
        // hits the newly installed snapshot and increments cache_hits.
        source.fail_reads.store(false, Ordering::SeqCst);
        let release = source.pause_next_read();
        let initial_snapshot = source.snapshot_now();
        let t1 = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1)]).await })
        };
        source.read_started.notified().await;
        let t2 = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(2)]).await })
        };
        tokio::task::yield_now().await;
        release.send(Ok(initial_snapshot)).unwrap();
        assert_eq!(t1.await.unwrap().unwrap(), [hash(1)]);
        assert_eq!(t2.await.unwrap().unwrap(), [hash(2)]);
        assert_eq!(
            stats.snapshot(),
            CachedBlockedTorrentsStats {
                cache_hits: 1,
                refreshes_ok: 1,
                refreshes_error: 1,
                ..CachedBlockedTorrentsStats::default()
            }
        );

        // Fast-path hit increments cache_hits.
        assert_eq!(cache.filter(&[hash(1)]).await.unwrap(), [hash(1)]);
        assert_eq!(stats.snapshot().cache_hits, 2);

        // Local overrides gauge tracks exact map size; re-blocking same hash keeps count 1.
        cache.block(hash(1)).await.unwrap();
        assert_eq!(stats.snapshot().local_overrides, 1);
        cache.block(hash(1)).await.unwrap();
        assert_eq!(stats.snapshot().local_overrides, 1);
        assert!(cache.mark_if_absent(hash(2), hash(1)).await.unwrap());
        assert_eq!(stats.snapshot().local_overrides, 2);

        // Expire TTL, start an in-flight refresh, and overflow max_local_overrides (2 -> 3rd key)
        // while the read is in flight.
        tokio::time::advance(Duration::from_secs(60)).await;
        let release = source.pause_next_read();
        let stale_snapshot = source.snapshot_now();
        let refresh_task = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.filter(&[hash(1), hash(2), hash(3), hash(4)]).await })
        };
        source.read_started.notified().await;

        cache.block(hash(3)).await.unwrap();
        assert_eq!(stats.snapshot().local_overrides, 0);
        assert_eq!(stats.snapshot().local_override_evictions, 1);

        // Release stale read: must discard it (refreshes_stale_discarded == 1) and reload
        // (refreshes_ok == 2).
        release.send(Ok(stale_snapshot)).unwrap();
        assert_eq!(refresh_task.await.unwrap().unwrap(), [hash(4)]);
        assert_eq!(
            stats.snapshot(),
            CachedBlockedTorrentsStats {
                cache_hits: 2,
                refreshes_ok: 2,
                refreshes_error: 1,
                refreshes_stale_discarded: 1,
                local_overrides: 0,
                local_override_evictions: 1,
            }
        );

        // Add one local override and refresh after TTL: override is pruned once absorbed.
        cache.block(hash(5)).await.unwrap();
        assert_eq!(stats.snapshot().local_overrides, 1);
        tokio::time::advance(Duration::from_secs(60)).await;
        assert_eq!(cache.filter(&[hash(4), hash(5)]).await.unwrap(), [hash(4)]);
        assert_eq!(stats.snapshot().local_overrides, 0);
        assert_eq!(stats.snapshot().refreshes_ok, 3);
        assert_eq!(
            source.read_calls.load(Ordering::SeqCst) as u64,
            stats.snapshot().refreshes_ok
                + stats.snapshot().refreshes_error
                + stats.snapshot().refreshes_stale_discarded
        );
    }

    #[async_trait]
    impl BlockedFilterSource for Arc<MockSource> {
        async fn read_filter(&self) -> Result<Option<StableBloomFilter>, DhtLookupError> {
            (**self).read_filter().await
        }

        async fn block(&self, id: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError> {
            (**self).block(id).await
        }

        async fn mark_if_absent(
            &self,
            requested: InfoHash,
            other: InfoHash,
        ) -> Result<bool, RequestMetaInfoCollaboratorError> {
            (**self).mark_if_absent(requested, other).await
        }
    }
}
