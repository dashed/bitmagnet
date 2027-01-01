//! Ephyra randomized campaign for [`CachedBlockedTorrents`], cross-checking real Rust
//! concurrent execution histories against BOTH Everystate (`CachedBlockFilter.tla`, `-hidden 0`)
//! and Lean 4 (`Conformance/CachedBlockFilter.lean`).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_bloom::{DecrementStartSource, StableBloomFilter, StableBloomGeometry};
use bitmagnet_campaign::everystate::Model;
use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_model::InfoHash;
use serde_json::{json, Value};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::{BlockedFilterSource, CachedBlockedTorrents};
use crate::{
    DhtInfoHashBlockFilter as _, DhtInfoHashBlocker as _, DhtLookupError, DhtOtherNameMarker as _,
    RequestMetaInfoCollaboratorError,
};

const TICK: Duration = Duration::from_secs(30);
const HASH_COUNT: usize = 3;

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

fn hash_by_id(id: usize) -> InfoHash {
    let mut bytes = [0_u8; 20];
    bytes[19] = u8::try_from(id + 1).expect("small hash id");
    InfoHash::new(bytes)
}

fn id_of_hash(hash: InfoHash) -> usize {
    usize::from(hash.as_bytes()[19] - 1)
}

fn hash_name(id: usize) -> &'static str {
    match id {
        0 => "h1",
        1 => "h2",
        2 => "h3",
        other => panic!("unexpected hash id {other}"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    FilterFast,
    RefreshStart,
    RefreshOk,
    RefreshFail,
    LocalBlockCommit(usize),
    LocalMarkCommit(usize),
    LocalBlockFail(usize),
    ExternalBlockCommit(usize),
    Tick,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct History {
    ttl: u64,
    max_local: usize,
    ops: Vec<Op>,
}

fn gen_history(g: &mut Source) -> History {
    let op = gens::frequency(vec![
        (7, BoxGen::new(gens::constant(Op::FilterFast))),
        (8, BoxGen::new(gens::constant(Op::RefreshStart))),
        (8, BoxGen::new(gens::constant(Op::RefreshOk))),
        (4, BoxGen::new(gens::constant(Op::RefreshFail))),
        (
            6,
            BoxGen::new(gens::int(0..HASH_COUNT).map(Op::LocalBlockCommit)),
        ),
        (
            4,
            BoxGen::new(gens::int(0..HASH_COUNT).map(Op::LocalMarkCommit)),
        ),
        (
            4,
            BoxGen::new(gens::int(0..HASH_COUNT).map(Op::LocalBlockFail)),
        ),
        (
            5,
            BoxGen::new(gens::int(0..HASH_COUNT).map(Op::ExternalBlockCommit)),
        ),
        (7, BoxGen::new(gens::constant(Op::Tick))),
    ]);
    History {
        ttl: g.draw(&gens::int(1..=3u64)),
        max_local: g.draw(&gens::int(1..=2usize)),
        ops: g.draw(&gens::vec(op).len(6..=28)),
    }
}

fn shrink_history(
    history: &History,
    visit: &mut dyn FnMut(History) -> ControlFlow<()>,
) -> ControlFlow<()> {
    let len = history.ops.len();
    let mut chunk = len;
    while chunk > 0 {
        for start in (0..len).step_by(chunk) {
            let mut smaller = history.clone();
            smaller.ops.drain(start..len.min(start + chunk));
            if !smaller.ops.is_empty() {
                visit(smaller)?;
            }
        }
        chunk /= 2;
    }
    if history.ttl > 1 {
        let mut smaller = history.clone();
        smaller.ttl -= 1;
        visit(smaller)?;
    }
    if history.max_local > 1 {
        let mut smaller = history.clone();
        smaller.max_local -= 1;
        visit(smaller)?;
    }
    ControlFlow::Continue(())
}

struct PendingRead {
    captured_db: BTreeSet<InfoHash>,
    reply: oneshot::Sender<Result<Option<StableBloomFilter>, String>>,
}

struct CampaignSource {
    db_blocked: Mutex<BTreeSet<InfoHash>>,
    fail_writes: AtomicBool,
    pending_read: Mutex<Option<PendingRead>>,
    read_calls: Mutex<usize>,
}

impl CampaignSource {
    fn new() -> Self {
        Self {
            db_blocked: Mutex::new(BTreeSet::new()),
            fail_writes: AtomicBool::new(false),
            pending_read: Mutex::new(None),
            read_calls: Mutex::new(0),
        }
    }

    fn take_pending_read(&self) -> Option<PendingRead> {
        self.pending_read.lock().unwrap().take()
    }

    fn has_pending_read(&self) -> bool {
        self.pending_read.lock().unwrap().is_some()
    }

    fn captured_names(&self) -> Vec<&'static str> {
        self.pending_read
            .lock()
            .unwrap()
            .as_ref()
            .map(|p| {
                p.captured_db
                    .iter()
                    .copied()
                    .map(|h| hash_name(id_of_hash(h)))
                    .collect()
            })
            .unwrap_or_default()
    }
}

#[async_trait]
impl BlockedFilterSource for Arc<CampaignSource> {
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
        let result = rx.await.expect("harness releases parked read_filter");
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

struct Harness {
    ttl: u64,
    max_local: usize,
    runtime: tokio::runtime::Runtime,
    source: Arc<CampaignSource>,
    cache: Arc<CachedBlockedTorrents<Arc<CampaignSource>>>,
    local_committed: BTreeSet<InfoHash>,
    inflight_task: Option<JoinHandle<Result<Vec<InfoHash>, DhtLookupError>>>,
    refresh_start_epoch: u64,
    refresh_started_at: Option<Instant>,
    snapshot_captured_at: Option<Instant>,
    last_filter_ok: bool,
}

impl Harness {
    fn new(ttl: u64, max_local: usize) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("paused Tokio runtime builds");
        let source = Arc::new(CampaignSource::new());
        let cache = Arc::new(
            CachedBlockedTorrents::new(Arc::clone(&source))
                .with_refresh_interval(TICK * u32::try_from(ttl).expect("ttl fits u32"))
                .with_max_local_overrides(NonZeroUsize::new(max_local).unwrap()),
        );
        Self {
            ttl,
            max_local,
            runtime,
            source,
            cache,
            local_committed: BTreeSet::new(),
            inflight_task: None,
            refresh_start_epoch: 0,
            refresh_started_at: None,
            snapshot_captured_at: None,
            last_filter_ok: false,
        }
    }

    fn settle(&self) {
        self.runtime.block_on(async {
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
        });
    }

    fn all_hashes() -> [InfoHash; HASH_COUNT] {
        [hash_by_id(0), hash_by_id(1), hash_by_id(2)]
    }

    fn snapshot_age_ticks(&self) -> u64 {
        let info = self.cache.inspect_for_test();
        let Some(loaded_at) = info.loaded_at else {
            return 0;
        };
        let now = self.runtime.block_on(async { Instant::now() });
        let elapsed = now.saturating_duration_since(loaded_at);
        (elapsed.as_secs() / TICK.as_secs()).min(self.ttl)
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
        (elapsed.as_secs() / TICK.as_secs()).min(self.ttl)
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
        (elapsed.as_secs() / TICK.as_secs()).min(self.ttl)
    }

    fn snapshot_blocked_ids(&self) -> Vec<usize> {
        let info = self.cache.inspect_for_test();
        let Some(filter) = info.snapshot_filter.as_deref() else {
            return Vec::new();
        };
        (0..HASH_COUNT)
            .filter(|&id| filter.test(hash_by_id(id).as_slice()))
            .collect()
    }

    fn observe_lean(&self) -> Value {
        let info = self.cache.inspect_for_test();
        let db_blocked: Vec<usize> = self
            .source
            .db_blocked
            .lock()
            .unwrap()
            .iter()
            .copied()
            .map(id_of_hash)
            .collect();
        let local_committed: Vec<usize> = self
            .local_committed
            .iter()
            .copied()
            .map(id_of_hash)
            .collect();
        let locally_blocked: Vec<[u64; 2]> = info
            .locally_blocked
            .iter()
            .map(|(&h, &ep)| [id_of_hash(h) as u64, ep])
            .collect();
        json!({
            "ttl": self.ttl,
            "max_local": self.max_local,
            "db_blocked": db_blocked,
            "local_committed": local_committed,
            "epoch": info.epoch,
            "evicted_at_epoch": info.evicted_at_epoch,
            "locally_blocked": locally_blocked,
            "has_snapshot": info.has_snapshot,
            "snapshot_blocked": self.snapshot_blocked_ids(),
            "snapshot_age": self.snapshot_age_ticks(),
            "snapshot_capture_age": self.snapshot_capture_age_ticks(),
            "refresh_inflight": self.inflight_task.is_some(),
            "refresh_age": self.refresh_age_ticks(),
            "last_filter_ok": self.last_filter_ok,
            "failed_open": false,
            "served_expired": false,
            "refused_valid": false,
        })
    }

    fn observe_tla(&self) -> Value {
        let info = self.cache.inspect_for_test();
        let db_blocked: Vec<&str> = self
            .source
            .db_blocked
            .lock()
            .unwrap()
            .iter()
            .copied()
            .map(|h| hash_name(id_of_hash(h)))
            .collect();
        let local_committed: Vec<&str> = self
            .local_committed
            .iter()
            .copied()
            .map(|h| hash_name(id_of_hash(h)))
            .collect();
        let mut locally_blocked = BTreeMap::new();
        for id in 0..HASH_COUNT {
            let ep = info
                .locally_blocked
                .get(&hash_by_id(id))
                .copied()
                .unwrap_or(0);
            locally_blocked.insert(hash_name(id), ep);
        }
        let snapshot_blocked: Vec<&str> = self
            .snapshot_blocked_ids()
            .into_iter()
            .map(hash_name)
            .collect();
        json!({
            "dbBlocked": db_blocked,
            "localCommitted": local_committed,
            "epoch": info.epoch,
            "evictedAtEpoch": info.evicted_at_epoch,
            "locallyBlocked": locally_blocked,
            "hasSnapshot": info.has_snapshot,
            "snapshotBlocked": snapshot_blocked,
            "snapshotAge": self.snapshot_age_ticks(),
            "snapshotCaptureAge": self.snapshot_capture_age_ticks(),
            "refreshInflight": self.inflight_task.is_some(),
            "refreshStartEpoch": self.refresh_start_epoch,
            "refreshAge": self.refresh_age_ticks(),
            "refreshSnapshot": self.source.captured_names(),
            "lastFilterOk": self.last_filter_ok,
            "failedOpen": false,
            "servedExpired": false,
            "refusedValid": false,
        })
    }

    fn check_invariants(&self) -> Result<(), Refusal> {
        let info = self.cache.inspect_for_test();
        let db = self.source.db_blocked.lock().unwrap().clone();
        if info.locally_blocked.len() > self.max_local {
            return Err(Refusal::new(
                "locally_blocked exceeded max_local",
                format!(
                    "len={} > max={}",
                    info.locally_blocked.len(),
                    self.max_local
                ),
            ));
        }
        for &h in info.locally_blocked.keys() {
            if !db.contains(&h) {
                return Err(Refusal::new(
                    "uncommitted hash in locally_blocked",
                    format!("{h:?}"),
                ));
            }
        }
        if info.has_snapshot {
            let age = self.snapshot_age_ticks();
            let capture_age = self.snapshot_capture_age_ticks();
            if age != capture_age {
                return Err(Refusal::new(
                    "snapshot age diverged from capture age",
                    format!("snapshot_age={age}, capture_age={capture_age}"),
                ));
            }
            let snap_ids: BTreeSet<usize> = self.snapshot_blocked_ids().into_iter().collect();
            for &id in &snap_ids {
                if !db.contains(&hash_by_id(id)) {
                    return Err(Refusal::new(
                        "uncommitted hash in snapshot",
                        format!("id={id}"),
                    ));
                }
            }
            for &h in &self.local_committed {
                if !snap_ids.contains(&id_of_hash(h)) && !info.locally_blocked.contains_key(&h) {
                    return Err(Refusal::new(
                        "locally committed block lost from active cache",
                        format!("{h:?}"),
                    ));
                }
            }
        }
        Ok(())
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if let Some(pending) = self.source.take_pending_read() {
            let _ = pending.reply.send(Err("harness shutdown".to_owned()));
        }
        if let Some(handle) = self.inflight_task.take() {
            let _ = self.runtime.block_on(handle);
        }
    }
}

struct Played {
    seen: Seen,
    lean_states: Vec<Value>,
    tla_trace: Vec<Value>,
    ttl: u64,
    max_local: usize,
    max_epoch: u64,
}

fn play(history: &History) -> Result<Played, Refusal> {
    let mut h = Harness::new(history.ttl, history.max_local);
    h.check_invariants()?;
    let mut lean_states = vec![h.observe_lean()];
    let mut tla_trace = vec![json!({ "state": h.observe_tla() })];
    let mut seen = Seen::nothing();

    for &op in &history.ops {
        match op {
            Op::FilterFast => {
                if h.inflight_task.is_some() {
                    continue;
                }
                let info = h.cache.inspect_for_test();
                if !info.has_snapshot || h.snapshot_age_ticks() >= h.ttl {
                    continue;
                }
                let reads_before = *h.source.read_calls.lock().unwrap();
                let eligible = h
                    .runtime
                    .block_on(h.cache.filter(&Harness::all_hashes()))
                    .map_err(|err| Refusal::new("fast path failed", format!("{err}")))?;
                let reads_after = *h.source.read_calls.lock().unwrap();
                if reads_before != reads_after {
                    return Err(Refusal::new(
                        "fast path issued a DB query",
                        format!("before={reads_before}, after={reads_after}"),
                    ));
                }
                for &committed in &h.local_committed {
                    if eligible.contains(&committed) {
                        return Err(Refusal::new(
                            "fast path returned locally committed blocked hash as eligible",
                            format!("{committed:?}"),
                        ));
                    }
                }
                h.last_filter_ok = true;
                seen.mark(true, "fast path RAM hit");
                h.check_invariants()?;
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "FilterFast",
                    "state": h.observe_tla(),
                }));
            }
            Op::RefreshStart => {
                if h.inflight_task.is_some() {
                    continue;
                }
                let info = h.cache.inspect_for_test();
                if info.has_snapshot && h.snapshot_age_ticks() < h.ttl {
                    continue;
                }
                let was_expired = info.has_snapshot;
                h.refresh_start_epoch = info.epoch;
                h.refresh_started_at = Some(h.runtime.block_on(async { Instant::now() }));
                let cache = Arc::clone(&h.cache);
                let handle = h
                    .runtime
                    .spawn(async move { cache.filter(&Harness::all_hashes()).await });
                h.settle();
                if !h.source.has_pending_read() {
                    return Err(Refusal::new(
                        "refresh_start did not invoke read_filter",
                        "expected pending read",
                    ));
                }
                h.inflight_task = Some(handle);
                seen.mark(!was_expired, "initial or post-eviction refresh started");
                seen.mark(was_expired, "expired TTL refresh started");
                h.check_invariants()?;
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "RefreshStart",
                    "state": h.observe_tla(),
                }));
            }
            Op::RefreshOk => {
                if h.inflight_task.is_none() {
                    continue;
                }
                let refresh_age = h.refresh_age_ticks();
                let pending = h.source.take_pending_read().expect("pending read");
                let info_before = h.cache.inspect_for_test();
                let filter = build_filter(&pending.captured_db);
                if refresh_age >= h.ttl {
                    let handle = h.inflight_task.take().unwrap();
                    pending.reply.send(Ok(filter)).unwrap();
                    let res = h.runtime.block_on(handle).expect("join");
                    if !matches!(res, Err(DhtLookupError::NoAnswer { .. })) {
                        return Err(Refusal::new(
                            "slow refresh exceeding TTL did not fail closed",
                            format!("{res:?}"),
                        ));
                    }
                    let info_after = h.cache.inspect_for_test();
                    if info_after.has_snapshot != info_before.has_snapshot
                        || info_after.loaded_at != info_before.loaded_at
                    {
                        return Err(Refusal::new(
                            "slow refresh exceeding TTL mutated snapshot",
                            format!("before={info_before:?}, after={info_after:?}"),
                        ));
                    }
                    h.refresh_started_at = None;
                    h.refresh_start_epoch = 0;
                    h.last_filter_ok = false;
                    seen.mark(
                        true,
                        "slow refresh exceeding TTL discarded and failed closed",
                    );
                    h.check_invariants()?;
                    lean_states.push(h.observe_lean());
                    tla_trace.push(json!({
                        "action": "RefreshExpired",
                        "state": h.observe_tla(),
                    }));
                    continue;
                }

                let had_concurrent_local = info_before
                    .locally_blocked
                    .values()
                    .any(|&ep| ep > h.refresh_start_epoch);
                let will_retry = h.refresh_start_epoch < info_before.evicted_at_epoch;
                pending.reply.send(Ok(filter)).unwrap();
                h.settle();
                if will_retry {
                    if !h.source.has_pending_read() {
                        return Err(Refusal::new(
                            "cap eviction during refresh did not retry read_filter",
                            "expected second pending read",
                        ));
                    }
                    h.refresh_start_epoch = h.cache.inspect_for_test().epoch;
                    h.refresh_started_at = Some(h.runtime.block_on(async { Instant::now() }));
                    seen.mark(true, "stale refresh retried after cap eviction");
                } else {
                    let handle = h.inflight_task.take().unwrap();
                    let eligible =
                        h.runtime.block_on(handle).expect("join").map_err(|err| {
                            Refusal::new("refresh_ok returned Err", format!("{err}"))
                        })?;
                    for &committed in &h.local_committed {
                        if eligible.contains(&committed) {
                            return Err(Refusal::new(
                                "refresh_ok returned locally committed blocked hash as eligible",
                                format!("{committed:?}"),
                            ));
                        }
                    }
                    h.snapshot_captured_at = h.refresh_started_at.take();
                    h.refresh_start_epoch = 0;
                    h.last_filter_ok = true;
                    if h.snapshot_age_ticks() != refresh_age {
                        return Err(Refusal::new(
                            "installed snapshot age did not match capture-time refresh age",
                            format!(
                                "snapshot_age={}, refresh_age={refresh_age}",
                                h.snapshot_age_ticks()
                            ),
                        ));
                    }
                    seen.mark(true, "refresh succeeded");
                    seen.mark(
                        refresh_age > 0,
                        "slow refresh within TTL installed with capture-time age",
                    );
                    seen.mark(
                        had_concurrent_local,
                        "concurrent local block preserved across stale refresh",
                    );
                }
                h.check_invariants()?;
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "RefreshOk",
                    "state": h.observe_tla(),
                }));
            }
            Op::RefreshFail => {
                let Some(handle) = h.inflight_task.take() else {
                    continue;
                };
                let pending = h.source.take_pending_read().expect("pending read");
                let before_has_snap = h.cache.inspect_for_test().has_snapshot;
                pending
                    .reply
                    .send(Err("simulated db failure".to_owned()))
                    .unwrap();
                let res = h.runtime.block_on(handle).expect("join");
                if !matches!(res, Err(DhtLookupError::NoAnswer { .. })) {
                    return Err(Refusal::new(
                        "refresh failure did not fail closed",
                        format!("{res:?}"),
                    ));
                }
                if h.cache.inspect_for_test().has_snapshot != before_has_snap {
                    return Err(Refusal::new(
                        "refresh failure mutated snapshot presence",
                        format!("before={before_has_snap}"),
                    ));
                }
                h.refresh_started_at = None;
                h.refresh_start_epoch = 0;
                h.last_filter_ok = false;
                seen.mark(true, "refresh failed closed");
                h.check_invariants()?;
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "RefreshFail",
                    "state": h.observe_tla(),
                }));
            }
            Op::LocalBlockCommit(id) | Op::LocalMarkCommit(id) => {
                let hash = hash_by_id(id);
                let evicted_before = h.cache.inspect_for_test().evicted_at_epoch;
                let inflight_now = h.inflight_task.is_some();
                h.source.fail_writes.store(false, Ordering::SeqCst);
                if matches!(op, Op::LocalMarkCommit(_)) {
                    let other = hash_by_id((id + 1) % HASH_COUNT);
                    let added = h
                        .runtime
                        .block_on(h.cache.mark_if_absent(hash, other))
                        .map_err(|err| Refusal::new("mark_if_absent failed", format!("{err}")))?;
                    assert!(added);
                    seen.mark(true, "local mark_if_absent committed");
                } else {
                    h.runtime
                        .block_on(h.cache.block(hash))
                        .map_err(|err| Refusal::new("block failed", format!("{err}")))?;
                    seen.mark(true, "local block committed");
                }
                h.local_committed.insert(hash);
                let evicted_after = h.cache.inspect_for_test().evicted_at_epoch;
                seen.mark(evicted_after > evicted_before, "local override cap evicted");
                seen.mark(
                    inflight_now,
                    "local block committed during inflight refresh",
                );
                h.check_invariants()?;
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "LocalBlockCommit",
                    "params": [hash_name(id)],
                    "state": h.observe_tla(),
                }));
            }
            Op::LocalBlockFail(id) => {
                let hash = hash_by_id(id);
                h.source.fail_writes.store(true, Ordering::SeqCst);
                let res = h.runtime.block_on(h.cache.block(hash));
                h.source.fail_writes.store(false, Ordering::SeqCst);
                if res.is_ok() {
                    return Err(Refusal::new(
                        "failed local block unexpectedly succeeded",
                        format!("id={id}"),
                    ));
                }
                seen.mark(true, "failed local block did not pollute cache");
                h.check_invariants()?;
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "LocalBlockFail",
                    "params": [hash_name(id)],
                    "state": h.observe_tla(),
                }));
            }
            Op::ExternalBlockCommit(id) => {
                let hash = hash_by_id(id);
                let mut db = h.source.db_blocked.lock().unwrap();
                if db.contains(&hash) {
                    continue;
                }
                db.insert(hash);
                drop(db);
                seen.mark(true, "external block committed");
                h.check_invariants()?;
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "ExternalBlockCommit",
                    "params": [hash_name(id)],
                    "state": h.observe_tla(),
                }));
            }
            Op::Tick => {
                let info = h.cache.inspect_for_test();
                let snap_can_tick = info.has_snapshot && h.snapshot_age_ticks() < h.ttl;
                let refresh_can_tick = h.inflight_task.is_some() && h.refresh_age_ticks() < h.ttl;
                if !snap_can_tick && !refresh_can_tick {
                    continue;
                }
                h.runtime.block_on(tokio::time::advance(TICK));
                seen.mark(
                    info.has_snapshot && h.snapshot_age_ticks() >= h.ttl,
                    "snapshot expired on tick",
                );
                seen.mark(
                    h.inflight_task.is_some() && h.refresh_age_ticks() >= h.ttl,
                    "inflight refresh expired on tick",
                );
                h.check_invariants()?;
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "Tick",
                    "state": h.observe_tla(),
                }));
            }
        }
    }

    let max_epoch = h.cache.inspect_for_test().epoch + 1;
    Ok(Played {
        seen,
        lean_states,
        tla_trace,
        ttl: h.ttl,
        max_local: h.max_local,
        max_epoch,
    })
}

fn everystate_allows(played: &Played) -> Result<(), Refusal> {
    Model {
        name: "cached-block-filter",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/cached_block_filter/CachedBlockFilter.tla"),
        config: format!(
            "INIT Init\nNEXT Next\nCONSTANTS\n  Hashes = {{\"h1\", \"h2\", \"h3\"}}\n  TTL = {}\n  MaxLocal = {}\n  MaxEpoch = {}\n  Fault = \"None\"\nINVARIANT Safety\n",
            played.ttl, played.max_local, played.max_epoch
        ),
        files: Vec::new(),
        hidden: 0,
    }
    .allows(&played.tla_trace)
}

struct LeanChecker {
    _process: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl LeanChecker {
    fn start() -> Self {
        let program = std::env::var("BITMAGNET_LEAN_CACHED_BLOCK_FILTER").expect(
            "BITMAGNET_LEAN_CACHED_BLOCK_FILTER names the `cached-block-filter` binary built by `lake build`",
        );
        let mut process = Command::new(&program)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap_or_else(|error| panic!("start {program}: {error}"));
        Self {
            input: process.stdin.take().expect("piped stdin"),
            output: BufReader::new(process.stdout.take().expect("piped stdout")),
            _process: process,
        }
    }

    fn accepts(&mut self, states: &[Value]) -> bool {
        let query = json!(states);
        writeln!(self.input, "{query}").expect("write to Lean checker");
        self.input.flush().expect("flush Lean checker");
        let mut line = String::new();
        self.output
            .read_line(&mut line)
            .expect("read Lean checker response");
        serde_json::from_str::<bool>(&line)
            .unwrap_or_else(|error| panic!("Lean checker returned {line:?}: {error}"))
    }
}

/// Fast deterministic Ephyra campaign run on every `cargo test -p bitmagnet-dht-crawler`.
#[test]
fn randomized_cached_filter_sequences_preserve_all_invariants() {
    let config = Config::default()
        .name("cached_block_filter_unit")
        .seed(20_261_224)
        .tests(128)
        .no_regressions();
    let generator = gen_history.with_shrink(shrink_history);
    let report = bitmagnet_campaign::run(&config, generator, |history| {
        play(&history).map(|played| played.seen)
    });
    assert_seen(
        &report,
        [
            ("fast path RAM hit", 1),
            ("initial or post-eviction refresh started", 1),
            ("expired TTL refresh started", 1),
            ("refresh succeeded", 1),
            ("slow refresh within TTL installed with capture-time age", 1),
            ("slow refresh exceeding TTL discarded and failed closed", 1),
            ("refresh failed closed", 1),
            ("local block committed", 1),
            ("local mark_if_absent committed", 1),
            ("failed local block did not pollute cache", 1),
            ("external block committed", 1),
            ("snapshot expired on tick", 1),
            ("inflight refresh expired on tick", 1),
            ("local block committed during inflight refresh", 1),
            ("concurrent local block preserved across stale refresh", 1),
            ("local override cap evicted", 1),
            ("stale refresh retried after cap eviction", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (128, 128));
    assert!(!report.stopped_by_budget && report.discarded == 0);

    // Deterministic regression sequence exercising slow reads (both within TTL and exceeding
    // TTL), concurrent stale refresh, cap eviction retry, failed local write, refresh failure,
    // and capture-time TTL expiry in one trace.
    let regression = History {
        ttl: 2,
        max_local: 1,
        ops: vec![
            Op::RefreshStart,
            Op::Tick,
            Op::Tick,
            Op::RefreshOk, // Exceeds TTL -> discarded & failed closed
            Op::RefreshStart,
            Op::LocalBlockCommit(0),
            Op::LocalBlockFail(1),
            Op::Tick,      // Slow read within TTL (age 1 of 2)
            Op::RefreshOk, // Installed with capture-time age 1
            Op::FilterFast,
            Op::ExternalBlockCommit(2),
            Op::Tick, // Capture-time age reaches TTL (2) after 1 more tick
            Op::RefreshStart,
            Op::RefreshFail,
            Op::RefreshStart,
            Op::LocalMarkCommit(1),
            Op::LocalBlockCommit(2),
            Op::RefreshOk,
            Op::RefreshOk,
            Op::FilterFast,
        ],
    };
    let played = play(&regression).expect("deterministic regression holds");
    let last = played.lean_states.last().unwrap();
    assert_eq!(last["has_snapshot"], true);
    assert_eq!(last["snapshot_blocked"], json!([0, 1, 2]));
}

/// Full 4-layer conformance campaign: drives randomized histories against the real Rust
/// `CachedBlockedTorrents` and cross-checks EVERY trace against BOTH Everystate
/// (`CachedBlockFilter.tla`, `-hidden 0`) and Lean 4 (`Conformance/CachedBlockFilter.lean`),
/// plus negative controls proving both checkers reject lost local blocks, uncommitted
/// overrides, fail-open errors, and clocking from install instead of capture.
#[test]
#[ignore = "the release job runs generated cached_block_filter histories with Everystate and Lean"]
fn cached_block_filter_histories_conform_to_everystate_and_lean() {
    let lean = Mutex::new(LeanChecker::start());
    let config = Config::default()
        .name("cached_block_filter_histories")
        .seed(20_261_224)
        .tests(96)
        .no_regressions();
    let generator = gen_history.with_shrink(shrink_history);
    let report = bitmagnet_campaign::run(&config, generator, |history| {
        let played = play(&history)?;
        everystate_allows(&played)?;
        let accepted = lean
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .accepts(&played.lean_states);
        if !accepted {
            return Err(Refusal::new(
                "Lean Conformance.CachedBlockFilter rejected a real history",
                json!(played.lean_states),
            ));
        }
        Ok(played.seen)
    });
    assert_seen(
        &report,
        [
            ("fast path RAM hit", 1),
            ("initial or post-eviction refresh started", 1),
            ("expired TTL refresh started", 1),
            ("refresh succeeded", 1),
            ("slow refresh within TTL installed with capture-time age", 1),
            ("slow refresh exceeding TTL discarded and failed closed", 1),
            ("refresh failed closed", 1),
            ("local block committed", 1),
            ("local mark_if_absent committed", 1),
            ("failed local block did not pollute cache", 1),
            ("external block committed", 1),
            ("snapshot expired on tick", 1),
            ("inflight refresh expired on tick", 1),
            ("local block committed during inflight refresh", 1),
            ("concurrent local block preserved across stale refresh", 1),
            ("local override cap evicted", 1),
            ("stale refresh retried after cap eviction", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (96, 96));
    assert!(!report.stopped_by_budget && report.discarded == 0);

    // Negative controls: both Everystate and Lean must reject corrupted histories.
    let sample = play(&History {
        ttl: 2,
        max_local: 1,
        ops: vec![
            Op::RefreshStart,
            Op::LocalBlockCommit(0),
            Op::RefreshOk,
            Op::FilterFast,
        ],
    })
    .expect("sample history");
    assert!(everystate_allows(&sample).is_ok());
    assert!(lean
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .accepts(&sample.lean_states));

    // 1. Corrupt locally_blocked after stale refresh (loses committed local block h1).
    let mut lost_local = Played {
        seen: Seen::nothing(),
        lean_states: sample.lean_states.clone(),
        tla_trace: sample.tla_trace.clone(),
        ttl: sample.ttl,
        max_local: sample.max_local,
        max_epoch: sample.max_epoch,
    };
    lost_local.lean_states[3]["locally_blocked"] = json!([]);
    lost_local.tla_trace[3]["state"]["locallyBlocked"] = json!({"h1": 0, "h2": 0, "h3": 0});
    assert!(
        everystate_allows(&lost_local).is_err(),
        "Everystate must reject losing a committed local block on stale refresh"
    );
    assert!(
        !lean
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .accepts(&lost_local.lean_states),
        "Lean must reject losing a committed local block on stale refresh"
    );

    // 2. Inject an uncommitted hash into locally_blocked (marks before commit).
    let mut uncommitted = Played {
        seen: Seen::nothing(),
        lean_states: sample.lean_states.clone(),
        tla_trace: sample.tla_trace.clone(),
        ttl: sample.ttl,
        max_local: sample.max_local,
        max_epoch: sample.max_epoch,
    };
    uncommitted.lean_states[1]["locally_blocked"] = json!([[1, 1]]);
    uncommitted.tla_trace[1]["state"]["locallyBlocked"] = json!({"h1": 0, "h2": 1, "h3": 0});
    assert!(
        everystate_allows(&uncommitted).is_err(),
        "Everystate must reject an uncommitted local override"
    );
    assert!(
        !lean
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .accepts(&uncommitted.lean_states),
        "Lean must reject an uncommitted local override"
    );

    // 3. Corrupt failed_open = true (fails open on DB read error).
    let mut fail_open = Played {
        seen: Seen::nothing(),
        lean_states: sample.lean_states.clone(),
        tla_trace: sample.tla_trace.clone(),
        ttl: sample.ttl,
        max_local: sample.max_local,
        max_epoch: sample.max_epoch,
    };
    fail_open.lean_states[3]["failed_open"] = json!(true);
    fail_open.tla_trace[3]["state"]["failedOpen"] = json!(true);
    assert!(
        everystate_allows(&fail_open).is_err(),
        "Everystate must reject failing open on refresh error"
    );
    assert!(
        !lean
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .accepts(&fail_open.lean_states),
        "Lean must reject failing open on refresh error"
    );

    // 4. Corrupt a slow read within TTL so it clocks from install (`snapshot_age = 0` when
    // `snapshot_capture_age = 1`).
    let slow_sample = play(&History {
        ttl: 2,
        max_local: 1,
        ops: vec![Op::RefreshStart, Op::Tick, Op::RefreshOk, Op::FilterFast],
    })
    .expect("slow sample history");
    assert!(everystate_allows(&slow_sample).is_ok());
    assert!(lean
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .accepts(&slow_sample.lean_states));

    let mut clocked_from_install = Played {
        seen: Seen::nothing(),
        lean_states: slow_sample.lean_states.clone(),
        tla_trace: slow_sample.tla_trace.clone(),
        ttl: slow_sample.ttl,
        max_local: slow_sample.max_local,
        max_epoch: slow_sample.max_epoch,
    };
    clocked_from_install.lean_states[3]["snapshot_age"] = json!(0);
    clocked_from_install.tla_trace[3]["state"]["snapshotAge"] = json!(0);
    assert!(
        everystate_allows(&clocked_from_install).is_err(),
        "Everystate must reject clocking snapshot freshness from install instead of capture"
    );
    assert!(
        !lean
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .accepts(&clocked_from_install.lean_states),
        "Lean must reject clocking snapshot freshness from install instead of capture"
    );
}
