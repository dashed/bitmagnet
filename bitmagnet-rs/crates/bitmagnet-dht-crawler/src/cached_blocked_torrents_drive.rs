//! Drives the real Rust [`CachedBlockedTorrents`] through
//! `docs/dev/rust-rewrite/spec/cached_block_filter.spock` via `spock test`
//! (`docs/dev/rust-rewrite/spec/drive-cached-block-filter.sh`).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_bloom::{DecrementStartSource, StableBloomFilter, StableBloomGeometry};
use bitmagnet_model::InfoHash;
use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::{BlockedFilterSource, CachedBlockedTorrents};
use crate::{
    DhtInfoHashBlockFilter as _, DhtInfoHashBlocker as _, DhtLookupError, DhtOtherNameMarker as _,
    RequestMetaInfoCollaboratorError,
};

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_CACHED_BLOCK_FILTER";
const TICK: Duration = Duration::from_secs(30);
const HASH_NAMES: [&str; 2] = ["h1", "h2"];

struct ZeroStarts;

impl DecrementStartSource for ZeroStarts {
    fn next_start(&mut self, _cell_count: NonZeroUsize) -> usize {
        0
    }
}

fn test_geometry() -> StableBloomGeometry {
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

fn hash_of(name: &str) -> InfoHash {
    let id = match name {
        "h1" => 1_u8,
        "h2" => 2_u8,
        other => panic!("unexpected hash atom {other}"),
    };
    let mut bytes = [0_u8; 20];
    bytes[19] = id;
    InfoHash::new(bytes)
}

fn name_of(hash: InfoHash) -> &'static str {
    match hash.as_bytes()[19] {
        1 => "h1",
        2 => "h2",
        other => panic!("unexpected hash byte {other}"),
    }
}

fn all_hashes() -> [InfoHash; 2] {
    [hash_of("h1"), hash_of("h2")]
}

#[derive(Clone, Debug)]
struct Setup {
    ttl: u64,
    max_local: NonZeroUsize,
    max_epoch: u64,
    bug: Option<String>,
}

impl Setup {
    fn parse(words: &str) -> Self {
        let mut setup = Self {
            ttl: 2,
            max_local: NonZeroUsize::new(1).unwrap(),
            max_epoch: 32,
            bug: None,
        };
        for word in words.split_whitespace() {
            let (name, value) = word.split_once('=').expect("NAME=VALUE");
            match name {
                "ttl" => setup.ttl = value.parse().expect("ttl"),
                "max_local" => {
                    setup.max_local = NonZeroUsize::new(value.parse().expect("max_local")).unwrap();
                }
                "max_epoch" => setup.max_epoch = value.parse().expect("max_epoch"),
                "bug" => setup.bug = Some(value.to_owned()),
                other => panic!("{other} is no setting"),
            }
        }
        setup
    }

    fn has_bug(&self, name: &str) -> bool {
        self.bug.as_deref() == Some(name)
    }
}

struct PendingRead {
    captured_db: BTreeSet<InfoHash>,
    reply: oneshot::Sender<Result<Option<StableBloomFilter>, String>>,
}

struct ControlledSource {
    db_blocked: Mutex<BTreeSet<InfoHash>>,
    fail_writes: AtomicBool,
    pending_read: Mutex<Option<PendingRead>>,
    read_calls: Mutex<usize>,
}

impl ControlledSource {
    fn new() -> Self {
        Self {
            db_blocked: Mutex::new(BTreeSet::new()),
            fail_writes: AtomicBool::new(false),
            pending_read: Mutex::new(None),
            read_calls: Mutex::new(0),
        }
    }

    fn db_names(&self) -> Vec<&'static str> {
        self.db_blocked
            .lock()
            .unwrap()
            .iter()
            .copied()
            .map(name_of)
            .collect()
    }

    fn has_pending_read(&self) -> bool {
        self.pending_read.lock().unwrap().is_some()
    }

    fn take_pending_read(&self) -> Option<PendingRead> {
        self.pending_read.lock().unwrap().take()
    }

    fn captured_names(&self) -> Vec<&'static str> {
        self.pending_read
            .lock()
            .unwrap()
            .as_ref()
            .map(|p| p.captured_db.iter().copied().map(name_of).collect())
            .unwrap_or_default()
    }
}

#[async_trait]
impl BlockedFilterSource for Arc<ControlledSource> {
    async fn read_filter(&self) -> Result<Option<StableBloomFilter>, DhtLookupError> {
        *self.read_calls.lock().unwrap() += 1;
        let captured_db = self.db_blocked.lock().unwrap().clone();
        let (tx, rx) = oneshot::channel();
        {
            let mut slot = self.pending_read.lock().unwrap();
            assert!(
                slot.is_none(),
                "single-flight refresh_lock must prevent concurrent read_filter calls"
            );
            *slot = Some(PendingRead {
                captured_db,
                reply: tx,
            });
        }
        let result = rx
            .await
            .expect("driver releases parked read_filter before drop");
        result.map_err(|msg| DhtLookupError::no_answer(std::io::Error::other(msg)))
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
        self.db_blocked.lock().unwrap().insert(requested);
        Ok(true)
    }
}

struct Drive {
    setup: Setup,
    runtime: Runtime,
    source: Arc<ControlledSource>,
    cache: Arc<CachedBlockedTorrents<Arc<ControlledSource>>>,
    local_committed: BTreeSet<InfoHash>,
    inflight_task: Option<JoinHandle<Result<Vec<InfoHash>, DhtLookupError>>>,
    refresh_start_epoch: u64,
    refresh_started_at: Option<Instant>,
    snapshot_captured_at: Option<Instant>,
    last_filter_ok: bool,
    last_filter_eligible: Vec<&'static str>,
    failed_open: bool,
    served_expired: bool,
    use_mark_next: bool,
}

impl Drive {
    fn begin(setup: Setup) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("paused Tokio runtime builds");
        let source = Arc::new(ControlledSource::new());
        let effective_ttl = if setup.has_bug("never-refreshes") {
            Duration::from_secs(365 * 24 * 60 * 60)
        } else {
            TICK * u32::try_from(setup.ttl).expect("ttl fits u32")
        };
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(effective_ttl)
                .with_max_local_overrides(setup.max_local),
        );
        Self {
            setup,
            runtime,
            source,
            cache,
            local_committed: BTreeSet::new(),
            inflight_task: None,
            refresh_start_epoch: 0,
            refresh_started_at: None,
            snapshot_captured_at: None,
            last_filter_ok: false,
            last_filter_eligible: Vec::new(),
            failed_open: false,
            served_expired: false,
            use_mark_next: false,
        }
    }

    fn settle(&self) {
        self.runtime.block_on(async {
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
        });
    }

    fn snapshot_age_ticks(&self) -> u64 {
        let info = self.cache.inspect_for_test();
        let Some(loaded_at) = info.loaded_at else {
            return 0;
        };
        let now = self.runtime.block_on(async { Instant::now() });
        let elapsed = now.saturating_duration_since(loaded_at);
        (elapsed.as_secs() / TICK.as_secs()).min(self.setup.ttl)
    }

    fn snapshot_capture_age_ticks(&self) -> u64 {
        let info = self.cache.inspect_for_test();
        if !info.has_snapshot {
            return 0;
        }
        let Some(captured_at) = self.snapshot_captured_at else {
            return 0;
        };
        let now = self.runtime.block_on(async { Instant::now() });
        let elapsed = now.saturating_duration_since(captured_at);
        (elapsed.as_secs() / TICK.as_secs()).min(self.setup.ttl)
    }

    fn refresh_age_ticks(&self) -> u64 {
        if self.inflight_task.is_none() {
            return 0;
        }
        let Some(started_at) = self.refresh_started_at else {
            return 0;
        };
        let now = self.runtime.block_on(async { Instant::now() });
        let elapsed = now.saturating_duration_since(started_at);
        (elapsed.as_secs() / TICK.as_secs()).min(self.setup.ttl)
    }

    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        match action.strip_prefix("State::").unwrap_or(action) {
            "filter_fast" => {
                if self.inflight_task.is_some() {
                    return false;
                }
                let info = self.cache.inspect_for_test();
                let age = self.snapshot_age_ticks();
                let capture_age = self.snapshot_capture_age_ticks();
                if !info.has_snapshot {
                    return false;
                }
                if age >= self.setup.ttl && !self.setup.has_bug("never-refreshes") {
                    return false;
                }
                let reads_before = *self.source.read_calls.lock().unwrap();
                let hashes = all_hashes();
                let result = self.runtime.block_on(self.cache.filter(&hashes));
                let reads_after = *self.source.read_calls.lock().unwrap();
                assert_eq!(
                    reads_before, reads_after,
                    "fast path must execute zero DB queries"
                );
                let eligible = result.expect("fast path must succeed");
                self.last_filter_ok = true;
                self.last_filter_eligible = eligible.into_iter().map(name_of).collect();
                if age >= self.setup.ttl || capture_age >= self.setup.ttl {
                    self.served_expired = true;
                }
                true
            }
            "refresh_start" => {
                if self.inflight_task.is_some() {
                    return false;
                }
                let info = self.cache.inspect_for_test();
                let age = self.snapshot_age_ticks();
                if info.has_snapshot && age < self.setup.ttl {
                    return false;
                }
                if info.has_snapshot && self.setup.has_bug("never-refreshes") {
                    return false;
                }
                self.refresh_start_epoch = info.epoch;
                self.refresh_started_at = Some(self.runtime.block_on(async { Instant::now() }));
                let cache = Arc::clone(&self.cache);
                let hashes = all_hashes();
                let handle = self
                    .runtime
                    .spawn(async move { cache.filter(&hashes).await });
                self.settle();
                assert!(
                    self.source.has_pending_read(),
                    "slow path must issue read_filter() under single-flight refresh_lock"
                );
                self.inflight_task = Some(handle);
                true
            }
            "refresh_ok" => {
                if self.inflight_task.is_none() {
                    return false;
                }
                let refresh_age = self.refresh_age_ticks();
                if refresh_age >= self.setup.ttl && !self.setup.has_bug("clocks-from-install") {
                    return false;
                }
                let pending = self
                    .source
                    .take_pending_read()
                    .expect("inflight refresh must have a pending read");
                let info_before = self.cache.inspect_for_test();
                let will_retry = self.refresh_start_epoch < info_before.evicted_at_epoch;
                let filter = build_filter(&pending.captured_db);
                if refresh_age >= self.setup.ttl {
                    // Only reachable under `bug=clocks-from-install`: fixed Rust rejects the
                    // already-expired read; inject the bug by installing it clocked at now.
                    let handle = self.inflight_task.take().unwrap();
                    pending.reply.send(Ok(filter)).expect("send ok read");
                    let result = self.runtime.block_on(handle).expect("refresh task joined");
                    assert!(
                        matches!(result, Err(DhtLookupError::NoAnswer { .. })),
                        "fixed cache must fail closed on already-expired read"
                    );
                    self.cache.install_snapshot_at_now_for_bug_test(
                        build_filter(&pending.captured_db),
                        self.refresh_start_epoch,
                    );
                    self.snapshot_captured_at = self.refresh_started_at.take();
                    self.refresh_start_epoch = 0;
                    let eligible = self
                        .runtime
                        .block_on(self.cache.filter(&all_hashes()))
                        .expect("bug-installed snapshot serves");
                    self.last_filter_ok = true;
                    self.last_filter_eligible = eligible.into_iter().map(name_of).collect();
                    self.served_expired = true;
                    return true;
                }
                pending.reply.send(Ok(filter)).expect("send ok read");
                self.settle();

                if will_retry {
                    // The real CachedBlockedTorrents loop discarded the stale snapshot and
                    // issued a fresh read_filter() under refresh_lock.
                    assert!(
                        self.source.has_pending_read(),
                        "cap-eviction retry must start a fresh read_filter() immediately"
                    );
                    self.refresh_start_epoch = self.cache.inspect_for_test().epoch;
                    self.refresh_started_at = Some(self.runtime.block_on(async { Instant::now() }));
                } else {
                    let handle = self.inflight_task.take().unwrap();
                    let eligible = self
                        .runtime
                        .block_on(handle)
                        .expect("refresh task joined")
                        .expect("refresh_ok must succeed");
                    if self.setup.has_bug("clears-local") {
                        self.cache.clear_local_overrides_for_bug_test();
                    }
                    if self.setup.has_bug("clocks-from-install") {
                        self.cache.reset_loaded_at_to_now_for_bug_test();
                    }
                    self.snapshot_captured_at = self.refresh_started_at.take();
                    self.refresh_start_epoch = 0;
                    self.last_filter_ok = true;
                    self.last_filter_eligible = eligible.into_iter().map(name_of).collect();
                }
                true
            }
            "refresh_expired" => {
                if self.inflight_task.is_none() {
                    return false;
                }
                let refresh_age = self.refresh_age_ticks();
                if refresh_age < self.setup.ttl || self.setup.has_bug("clocks-from-install") {
                    return false;
                }
                let handle = self.inflight_task.take().unwrap();
                let pending = self
                    .source
                    .take_pending_read()
                    .expect("inflight refresh must have a pending read");
                let info_before = self.cache.inspect_for_test();
                let filter = build_filter(&pending.captured_db);
                pending
                    .reply
                    .send(Ok(filter))
                    .expect("send expired ok read");
                let result = self.runtime.block_on(handle).expect("refresh task joined");
                assert!(
                    matches!(result, Err(DhtLookupError::NoAnswer { .. })),
                    "slow read exceeding TTL must fail closed with NoAnswer"
                );
                let info_after = self.cache.inspect_for_test();
                assert_eq!(
                    info_before.has_snapshot, info_after.has_snapshot,
                    "expired refresh must not install or clear a snapshot"
                );
                assert_eq!(
                    info_before.loaded_at, info_after.loaded_at,
                    "expired refresh must not extend loaded_at"
                );
                self.refresh_started_at = None;
                self.refresh_start_epoch = 0;
                self.last_filter_ok = false;
                true
            }
            "refresh_fail" => {
                let Some(handle) = self.inflight_task.take() else {
                    return false;
                };
                let pending = self
                    .source
                    .take_pending_read()
                    .expect("inflight refresh must have a pending read");
                pending
                    .reply
                    .send(Err("simulated db failure".to_owned()))
                    .expect("send err read");
                let result = self.runtime.block_on(handle).expect("refresh task joined");
                assert!(
                    matches!(result, Err(DhtLookupError::NoAnswer { .. })),
                    "refresh failure must fail closed with NoAnswer"
                );
                self.refresh_started_at = None;
                self.refresh_start_epoch = 0;
                if self.setup.has_bug("fails-open") {
                    self.cache.install_empty_snapshot_for_bug_test();
                    self.snapshot_captured_at =
                        Some(self.runtime.block_on(async { Instant::now() }));
                    self.last_filter_ok = true;
                    self.failed_open = true;
                } else {
                    self.last_filter_ok = false;
                }
                true
            }
            "local_block_commit" => {
                let info = self.cache.inspect_for_test();
                if info.epoch >= self.setup.max_epoch {
                    return false;
                }
                let h = hash_of(args[0].as_str().expect("hash arg"));
                self.source.fail_writes.store(false, Ordering::SeqCst);
                if self.use_mark_next {
                    let other = if h == hash_of("h1") {
                        hash_of("h2")
                    } else {
                        hash_of("h1")
                    };
                    let added = self
                        .runtime
                        .block_on(self.cache.mark_if_absent(h, other))
                        .expect("mark_if_absent commits");
                    assert!(added);
                } else {
                    self.runtime
                        .block_on(self.cache.block(h))
                        .expect("block commits");
                }
                self.use_mark_next = !self.use_mark_next;
                self.local_committed.insert(h);
                true
            }
            "local_block_fail" => {
                let info = self.cache.inspect_for_test();
                if info.epoch >= self.setup.max_epoch {
                    return false;
                }
                let h = hash_of(args[0].as_str().expect("hash arg"));
                self.source.fail_writes.store(true, Ordering::SeqCst);
                let result = self.runtime.block_on(self.cache.block(h));
                self.source.fail_writes.store(false, Ordering::SeqCst);
                assert!(result.is_err(), "failed local write must return Err");
                if self.setup.has_bug("marks-before-commit") {
                    self.cache.record_local_block_for_bug_test(h);
                }
                true
            }
            "external_block_commit" => {
                let h = hash_of(args[0].as_str().expect("hash arg"));
                let mut db = self.source.db_blocked.lock().unwrap();
                if db.contains(&h) {
                    return false;
                }
                db.insert(h);
                true
            }
            "tick" => {
                let info = self.cache.inspect_for_test();
                let snap_can_tick = info.has_snapshot
                    && (self.snapshot_age_ticks() < self.setup.ttl
                        || self.snapshot_capture_age_ticks() < self.setup.ttl);
                let refresh_can_tick =
                    self.inflight_task.is_some() && self.refresh_age_ticks() < self.setup.ttl;
                if !snap_can_tick && !refresh_can_tick {
                    return false;
                }
                self.runtime.block_on(tokio::time::advance(TICK));
                true
            }
            other => panic!("unexpected action {other}"),
        }
    }

    fn state(&self) -> Value {
        let info = self.cache.inspect_for_test();
        let snapshot_blocked: Vec<&str> = match info.snapshot_filter.as_deref() {
            None => Vec::new(),
            Some(filter) => HASH_NAMES
                .iter()
                .copied()
                .filter(|name| filter.test(hash_of(name).as_slice()))
                .collect(),
        };
        let locally_blocked: BTreeMap<&str, u64> = info
            .locally_blocked
            .iter()
            .map(|(&h, &ep)| (name_of(h), ep))
            .collect();
        let local_committed: Vec<&str> =
            self.local_committed.iter().copied().map(name_of).collect();
        json!({
            "db_blocked": self.source.db_names(),
            "local_committed": local_committed,
            "epoch": info.epoch,
            "evicted_at_epoch": info.evicted_at_epoch,
            "locally_blocked": locally_blocked,
            "has_snapshot": info.has_snapshot,
            "snapshot_blocked": snapshot_blocked,
            "snapshot_age": self.snapshot_age_ticks(),
            "snapshot_capture_age": self.snapshot_capture_age_ticks(),
            "refresh_inflight": self.inflight_task.is_some(),
            "refresh_start_epoch": self.refresh_start_epoch,
            "refresh_age": self.refresh_age_ticks(),
            "refresh_snapshot": self.source.captured_names(),
            "last_filter_ok": self.last_filter_ok,
            "last_filter_eligible": self.last_filter_eligible,
            "failed_open": self.failed_open,
            "served_expired": self.served_expired,
            "refused_valid": false,
        })
    }
}

impl Drop for Drive {
    fn drop(&mut self) {
        if let Some(pending) = self.source.take_pending_read() {
            let _ = pending.reply.send(Err("driver shutdown".to_owned()));
        }
        if let Some(handle) = self.inflight_task.take() {
            let _ = self.runtime.block_on(handle);
        }
    }
}

/// Answers `spock test` on stdio. Returns immediately when invoked by plain `cargo test`.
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
    let setup = Setup::parse(&std::env::var(SETUP).expect("driver setup"));
    let mut driver: Option<Drive> = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a JSON request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                let d = driver.insert(Drive::begin(setup.clone()));
                json!({ "state": d.state() })
            }
            "step" => {
                let d = driver.as_mut().expect("reset before step");
                let action = request["action"].as_str().unwrap();
                let args = request["args"].as_array().unwrap();
                let outcome = if d.step(action, args) {
                    "took"
                } else {
                    "refused"
                };
                json!({ "outcome": outcome, "state": d.state() })
            }
            "quit" => break,
            other => panic!("unknown op {other}"),
        };
        writeln!(replies, "{reply}").expect("write reply to spock");
        replies.flush().expect("flush reply to spock");
    }
}
