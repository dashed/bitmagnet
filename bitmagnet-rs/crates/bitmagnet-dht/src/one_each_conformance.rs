//! Randomized Ephyra campaign and multi-oracle conformance checks for [`OneEach`], [`NodeLanes`],
//! and [`KTable`] `leave_out` exclusion.
//!
//! Exercises direct `offer`, multi-lane `offer_to_any`, waiting cancellation (`give_up`), worker
//! `start_work` / `drop_gone` / `finish_work`, table `drop_node`, producer `take_except`
//! (`get_nodes_for_sample_infohashes` + `get_oldest_nodes`), and lane `stop` against the real Rust
//! implementation, shrinking failing histories automatically.
//!
//! Cross-checks observed histories against BOTH:
//! - Everystate (`docs/dev/rust-rewrite/spec/one_question/OneQuestion.tla`)
//! - Lean 4 (`bitmagnet-lean/Conformance/OneEach.lean`, via `BITMAGNET_LEAN_ONE_EACH`)
//!
//! Run locally with both oracles:
//! ```sh
//! (cd bitmagnet-lean && lake build --wfail one-each)
//! BITMAGNET_LEAN_ONE_EACH=$PWD/bitmagnet-lean/.lake/build/bin/one-each \
//!   cargo test -p bitmagnet-dht --lib one_each_conformance -- --ignored --nocapture
//! ```

use std::collections::BTreeSet;
use std::future::Future;
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bitmagnet_campaign::everystate::Model;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use serde_json::{json, Value};

use super::*;
use crate::one_each::NotQueued;
use crate::{KTable, KTableClock, KTableCommand, KTableNodeHandle, NodeId, RoutingNode};

const LANES: [NodeLane; 3] = NodeLane::ALL;
const LANE_NAMES: [&str; 3] = ["pings", "finds", "samples"];
const ADDR_NAMES: [&str; 4] = ["a", "b", "c", "d"];
const ROOM: usize = 1;
const WORKERS: usize = 2;
const SEED: u64 = 2026_1231;

struct FixedClock(std::time::Instant);

impl KTableClock for FixedClock {
    fn now(&self) -> std::time::Instant {
        self.0
    }
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    let mut cx = Context::from_waker(Waker::noop());
    Pin::new(future).poll(&mut cx)
}

fn addr_of(addr_idx: usize) -> SocketAddr {
    let octet = u8::try_from(addr_idx + 1).expect("address index fits in u8");
    SocketAddr::from(([192, 0, 2, octet], 6881))
}

fn node_of(addr_idx: usize) -> RoutingNode {
    let octet = u8::try_from(addr_idx + 1).expect("address index fits in u8");
    let mut id = [0u8; 20];
    id[0] = octet;
    id[19] = 1;
    RoutingNode {
        id: NodeId::from(id),
        addr: addr_of(addr_idx),
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Op {
    Offer { lane: usize, addr: usize },
    OfferToAny { addr: usize },
    GiveUp { pick: usize },
    StartWork { lane: usize },
    FinishWork { lane: usize, pick: usize },
    DropNode { addr: usize },
    ProducerTakeExcept { lane: usize },
    Stop { lane: usize },
}

fn gen_ops(max_len: usize) -> BoxGen<Vec<Op>> {
    let lane = || gens::int(0..=(LANES.len() - 1));
    let addr = || gens::int(0..=(ADDR_NAMES.len() - 1));
    let pick_wait = || gens::int(0..=3_usize);
    let pick_ask = || gens::int(0..=(WORKERS - 1));
    let op = gens::frequency(vec![
        (
            6,
            BoxGen::new((lane(), addr()).map(|(lane, addr)| Op::Offer { lane, addr })),
        ),
        (4, BoxGen::new(addr().map(|addr| Op::OfferToAny { addr }))),
        (2, BoxGen::new(pick_wait().map(|pick| Op::GiveUp { pick }))),
        (6, BoxGen::new(lane().map(|lane| Op::StartWork { lane }))),
        (
            5,
            BoxGen::new((lane(), pick_ask()).map(|(lane, pick)| Op::FinishWork { lane, pick })),
        ),
        (3, BoxGen::new(addr().map(|addr| Op::DropNode { addr }))),
        (
            4,
            BoxGen::new(lane().map(|lane| Op::ProducerTakeExcept { lane })),
        ),
        (1, BoxGen::new(lane().map(|lane| Op::Stop { lane }))),
    ]);
    gens::vec(op).len(1..=max_len).boxed()
}

enum PendingFuture {
    Direct(Pin<Box<dyn Future<Output = Result<NodePlace, NotQueued>> + 'static>>),
    Any(Pin<Box<dyn Future<Output = Result<NodeLane, NotQueued>> + 'static>>),
}

struct WaitingEntry {
    addr: usize,
    lanes: Vec<usize>,
    future: PendingFuture,
}

struct Harness {
    table: KTable,
    clock_now: std::time::Instant,
    lanes: Arc<NodeLanes>,
    inputs: [DhtDiscoveredNodeRouteInput; 3],
    receivers: [DhtDiscoveredNodeRouteReceiver; 3],
    queued: [Vec<usize>; 3],
    asking: [Vec<(usize, HeldNode)>; 3],
    waiting: Vec<WaitingEntry>,
    stopped: [bool; 3],
    gone: BTreeSet<usize>,
    asked_ever: BTreeSet<usize>,
    everystate_trace: Vec<Value>,
    lean_trace: Vec<Value>,
}

impl Harness {
    fn new() -> Self {
        let now = std::time::Instant::now();
        let table = KTable::with_clock(NodeId::from([0xff; 20]), Arc::new(FixedClock(now)));
        for addr_idx in 0..ADDR_NAMES.len() {
            table.put_node(node_of(addr_idx));
        }
        let room = NonZeroUsize::new(ROOM).expect("room > 0");
        let (lanes, receivers) = NodeLanes::new([room; 3]);
        let lanes = Arc::new(lanes);
        let inputs = LANES.map(|lane| lanes.input(lane));
        let mut harness = Self {
            table,
            clock_now: now,
            lanes,
            inputs,
            receivers,
            queued: std::array::from_fn(|_| Vec::new()),
            asking: std::array::from_fn(|_| Vec::new()),
            waiting: Vec::new(),
            stopped: [false; 3],
            gone: BTreeSet::new(),
            asked_ever: BTreeSet::new(),
            everystate_trace: Vec::new(),
            lean_trace: Vec::new(),
        };
        harness
            .record_snapshot(None, None)
            .expect("initial state is safe");
        harness
    }

    fn handle_for(&self, addr_idx: usize) -> Option<KTableNodeHandle> {
        self.table.node_handle(node_of(addr_idx).id)
    }

    fn permits_in_lane(&self, lane: usize) -> Vec<usize> {
        let asked = self.inputs[lane].already_asked();
        (0..ADDR_NAMES.len())
            .filter(|&addr_idx| asked(addr_of(addr_idx)))
            .collect()
    }

    fn occupied_in_lane(&self, lane: usize) -> Vec<usize> {
        let mut out = BTreeSet::new();
        for &a in &self.queued[lane] {
            out.insert(a);
        }
        for &(a, _) in &self.asking[lane] {
            out.insert(a);
        }
        for w in &self.waiting {
            if w.lanes.contains(&lane) {
                out.insert(w.addr);
            }
        }
        out.into_iter().collect()
    }

    fn assert_invariants(&self, producer_except: Option<(usize, &[usize])>) -> Result<(), Refusal> {
        for (lane, &lane_name) in LANE_NAMES.iter().enumerate() {
            let permits = self.permits_in_lane(lane);
            let occupied = self.occupied_in_lane(lane);
            if permits != occupied {
                return Err(Refusal::new(
                    "permit-occupancy bijection broken",
                    format!("lane {lane_name}: permits={permits:?}, occupied={occupied:?}"),
                ));
            }
            for (addr_idx, addr_name) in ADDR_NAMES.iter().enumerate() {
                let q = self.queued[lane].iter().filter(|&&x| x == addr_idx).count();
                let a = self.asking[lane]
                    .iter()
                    .filter(|&&(x, _)| x == addr_idx)
                    .count();
                let w = self
                    .waiting
                    .iter()
                    .filter(|e| e.addr == addr_idx && e.lanes.contains(&lane))
                    .count();
                if q + a + w > 1 {
                    return Err(Refusal::new(
                        "per-lane address mutual exclusion broken",
                        format!("lane {lane_name} addr {addr_name}: q={q}, a={a}, w={w}"),
                    ));
                }
            }
            if self.stopped[lane] {
                if !self.queued[lane].is_empty() {
                    return Err(Refusal::new(
                        "stopped lane still has queued items",
                        format!("lane {lane_name}: {:?}", self.queued[lane]),
                    ));
                }
                if self.waiting.iter().any(|w| w.lanes.contains(&lane)) {
                    return Err(Refusal::new(
                        "stopped lane still has waiting offers",
                        format!("lane {lane_name}"),
                    ));
                }
                let asking_set: Vec<usize> = {
                    let s: BTreeSet<usize> = self.asking[lane].iter().map(|&(a, _)| a).collect();
                    s.into_iter().collect()
                };
                if permits != asking_set {
                    return Err(Refusal::new(
                        "stopped lane kept non-asking permits",
                        format!("lane {lane_name}: permits={permits:?}, asking={asking_set:?}"),
                    ));
                }
            }
        }
        if let Some((lane, returned)) = producer_except {
            let occupied = self.occupied_in_lane(lane);
            for &addr_idx in returned {
                if occupied.contains(&addr_idx) {
                    return Err(Refusal::new(
                        "producer except returned an occupied address",
                        format!(
                            "lane {}: returned {addr_idx}, occupied={occupied:?}",
                            LANE_NAMES[lane]
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    fn everystate_snapshot(&self, action: Option<&str>) -> Value {
        let mut permits = serde_json::Map::new();
        let mut queued = serde_json::Map::new();
        let mut asking = serde_json::Map::new();
        let mut stopped = serde_json::Map::new();
        for (lane, &lane_name) in LANE_NAMES.iter().enumerate() {
            let name = lane_name.to_owned();
            permits.insert(
                name.clone(),
                json!(self
                    .permits_in_lane(lane)
                    .into_iter()
                    .map(|a| ADDR_NAMES[a])
                    .collect::<Vec<_>>()),
            );
            queued.insert(
                name.clone(),
                json!(self.queued[lane]
                    .iter()
                    .map(|&a| ADDR_NAMES[a])
                    .collect::<Vec<_>>()),
            );
            asking.insert(
                name.clone(),
                json!(self.asking[lane]
                    .iter()
                    .map(|&(a, _)| ADDR_NAMES[a])
                    .collect::<Vec<_>>()),
            );
            stopped.insert(name, json!(self.stopped[lane]));
        }
        let waiting: Vec<Value> = self
            .waiting
            .iter()
            .map(|w| {
                json!({
                    "addr": ADDR_NAMES[w.addr],
                    "lanes": w.lanes.iter().map(|&l| LANE_NAMES[l]).collect::<Vec<_>>(),
                })
            })
            .collect();
        let gone: Vec<&str> = self.gone.iter().map(|&a| ADDR_NAMES[a]).collect();
        let asked_ever: Vec<&str> = self.asked_ever.iter().map(|&a| ADDR_NAMES[a]).collect();
        let mut state = serde_json::Map::new();
        state.insert("permits".into(), Value::Object(permits));
        state.insert("queued".into(), Value::Object(queued));
        state.insert("asking".into(), Value::Object(asking));
        state.insert("waiting".into(), Value::Array(waiting));
        state.insert("stopped".into(), Value::Object(stopped));
        state.insert("gone".into(), json!(gone));
        state.insert("badRefusal".into(), json!(false));
        state.insert("askedGone".into(), json!(false));
        state.insert("askedEver".into(), json!(asked_ever));
        match action {
            Some(action) => json!({ "action": action, "state": Value::Object(state) }),
            None => json!({ "state": Value::Object(state) }),
        }
    }

    fn lean_snapshot(&self, producer_except: Option<(usize, &[usize])>) -> Value {
        let lanes: Vec<usize> = (0..LANES.len()).collect();
        let permits: Vec<Value> = (0..LANES.len())
            .map(|l| json!([l, self.permits_in_lane(l)]))
            .collect();
        let queued: Vec<Value> = (0..LANES.len())
            .map(|l| json!([l, self.queued[l]]))
            .collect();
        let asking: Vec<Value> = (0..LANES.len())
            .map(|l| {
                let addrs: Vec<usize> = self.asking[l].iter().map(|&(a, _)| a).collect();
                json!([l, addrs])
            })
            .collect();
        let waiting: Vec<Value> = self
            .waiting
            .iter()
            .map(|w| json!({ "addr": w.addr, "lanes": w.lanes }))
            .collect();
        let stopped: Vec<Value> = (0..LANES.len())
            .map(|l| json!([l, self.stopped[l]]))
            .collect();
        let mut obj = serde_json::Map::new();
        obj.insert("lanes".into(), json!(lanes));
        obj.insert("permits".into(), json!(permits));
        obj.insert("queued".into(), json!(queued));
        obj.insert("asking".into(), json!(asking));
        obj.insert("waiting".into(), json!(waiting));
        obj.insert("stopped".into(), json!(stopped));
        if let Some((lane, returned)) = producer_except {
            obj.insert(
                "producer_except".into(),
                json!({ "lane": lane, "returned": returned }),
            );
        }
        Value::Object(obj)
    }

    fn record_snapshot(
        &mut self,
        everystate_action: Option<&str>,
        producer_except: Option<(usize, &[usize])>,
    ) -> Result<(), Refusal> {
        self.assert_invariants(producer_except)?;
        if everystate_action.is_some() || self.everystate_trace.is_empty() {
            self.everystate_trace
                .push(self.everystate_snapshot(everystate_action));
        }
        self.lean_trace.push(self.lean_snapshot(producer_except));
        Ok(())
    }

    fn restore_live_if_unqueued(&mut self, addr_idx: usize) {
        let still_queued = (0..LANES.len()).any(|l| self.queued[l].contains(&addr_idx));
        if !still_queued && self.gone.remove(&addr_idx) {
            self.table.put_node(node_of(addr_idx));
        }
    }

    /// Poll waiting offers that include `lane` after a slot opened in `lane`, completing the first
    /// one that becomes ready as an explicit `EnterFromWaiting` transition.
    fn promote_waiter(&mut self, lane: usize, seen: &mut Seen) -> Result<(), Refusal> {
        let mut idx = 0;
        while idx < self.waiting.len() {
            if !self.waiting[idx].lanes.contains(&lane) {
                idx += 1;
                continue;
            }
            let ready = match &mut self.waiting[idx].future {
                PendingFuture::Direct(fut) => match poll_once(fut) {
                    Poll::Ready(Ok(place)) => {
                        place.fill();
                        Some(Ok(lane))
                    }
                    Poll::Ready(Err(err)) => Some(Err(err)),
                    Poll::Pending => None,
                },
                PendingFuture::Any(fut) => match poll_once(fut) {
                    Poll::Ready(Ok(chosen)) => Some(Ok(chosen as usize)),
                    Poll::Ready(Err(err)) => Some(Err(err)),
                    Poll::Pending => None,
                },
            };
            match ready {
                Some(Ok(chosen_lane)) => {
                    let entry = self.waiting.remove(idx);
                    self.queued[chosen_lane].push(entry.addr);
                    seen.mark(true, "entered from waiting");
                    self.record_snapshot(Some("EnterWaitingAny"), None)?;
                    return Ok(());
                }
                Some(Err(NotQueued::Closed)) => {
                    self.waiting.remove(idx);
                }
                Some(Err(NotQueued::AlreadyThere)) => {
                    return Err(Refusal::new(
                        "waiting offer failed with AlreadyThere",
                        format!("lane {}", LANE_NAMES[lane]),
                    ));
                }
                None => idx += 1,
            }
        }
        Ok(())
    }

    fn apply(&mut self, op: &Op, seen: &mut Seen) -> Result<(), Refusal> {
        match *op {
            Op::Offer { lane, addr } => {
                if self.stopped[lane] {
                    return Ok(());
                }
                let Some(handle) = self.handle_for(addr) else {
                    return Ok(());
                };
                let input = self.inputs[lane].clone();
                let mut fut: Pin<Box<dyn Future<Output = Result<NodePlace, NotQueued>> + 'static>> =
                    Box::pin(async move { input.reserve(handle).await });
                match poll_once(&mut fut) {
                    Poll::Ready(Ok(place)) => {
                        place.fill();
                        self.queued[lane].push(addr);
                        seen.mark(true, "direct offer queued");
                        self.record_snapshot(Some("Offer"), None)?;
                    }
                    Poll::Ready(Err(NotQueued::AlreadyThere)) => {
                        seen.mark(true, "offer refused");
                        self.record_snapshot(Some("OfferRefused"), None)?;
                    }
                    Poll::Ready(Err(NotQueued::Closed)) => {
                        return Err(Refusal::new("open lane reported Closed", LANE_NAMES[lane]));
                    }
                    Poll::Pending => {
                        self.waiting.push(WaitingEntry {
                            addr,
                            lanes: vec![lane],
                            future: PendingFuture::Direct(fut),
                        });
                        seen.mark(true, "direct offer waited");
                        self.record_snapshot(Some("Offer"), None)?;
                    }
                }
            }
            Op::OfferToAny { addr } => {
                let open: Vec<usize> = (0..LANES.len()).filter(|&l| !self.stopped[l]).collect();
                if open.is_empty() {
                    return Ok(());
                }
                let Some(handle) = self.handle_for(addr) else {
                    return Ok(());
                };
                let lanes = Arc::clone(&self.lanes);
                let mut fut: Pin<Box<dyn Future<Output = Result<NodeLane, NotQueued>> + 'static>> =
                    Box::pin(async move { lanes.offer_to_any(handle).await });
                match poll_once(&mut fut) {
                    Poll::Ready(Ok(chosen)) => {
                        self.queued[chosen as usize].push(addr);
                        seen.mark(true, "offer_to_any queued");
                        self.record_snapshot(Some("OfferToAny"), None)?;
                    }
                    Poll::Ready(Err(NotQueued::AlreadyThere)) => {
                        seen.mark(true, "offer_to_any refused");
                        self.record_snapshot(Some("OfferRefused"), None)?;
                    }
                    Poll::Ready(Err(NotQueued::Closed)) => {
                        return Err(Refusal::new(
                            "offer_to_any closed with open lanes",
                            open.len(),
                        ));
                    }
                    Poll::Pending => {
                        self.waiting.push(WaitingEntry {
                            addr,
                            lanes: open,
                            future: PendingFuture::Any(fut),
                        });
                        seen.mark(true, "offer_to_any waited");
                        self.record_snapshot(Some("OfferToAny"), None)?;
                    }
                }
            }
            Op::GiveUp { pick } => {
                if self.waiting.is_empty() {
                    return Ok(());
                }
                let idx = pick % self.waiting.len();
                let entry = self.waiting.remove(idx);
                drop(entry);
                seen.mark(true, "waiting offer gave up");
                self.record_snapshot(Some("GiveUpAny"), None)?;
            }
            Op::StartWork { lane } => {
                if self.stopped[lane]
                    || self.queued[lane].is_empty()
                    || self.asking[lane].len() >= WORKERS
                {
                    return Ok(());
                }
                let expected = self.queued[lane].remove(0);
                let held = {
                    let mut fut = Box::pin(self.receivers[lane].recv_held());
                    match poll_once(&mut fut) {
                        Poll::Ready(Some(held)) => held,
                        other => {
                            return Err(Refusal::new(
                                "non-empty lane did not yield immediately",
                                format!("lane {}: ready={}", LANE_NAMES[lane], other.is_ready()),
                            ));
                        }
                    }
                };
                if let Some(remote) = held.dispatch_addr() {
                    if lane_key(remote) != held.key() {
                        return Err(Refusal::new(
                            "dispatch_addr returned an address outside the held permit key",
                            format!(
                                "lane {}: remote={remote}, permit={:?}",
                                LANE_NAMES[lane],
                                held.key()
                            ),
                        ));
                    }
                    self.asking[lane].push((expected, held));
                    self.asked_ever.insert(expected);
                    seen.mark(true, "worker started query");
                    self.record_snapshot(Some("StartWork"), None)?;
                } else {
                    drop(held);
                    self.restore_live_if_unqueued(expected);
                    seen.mark(true, "gone node dropped before query");
                    self.record_snapshot(Some("DropGone"), None)?;
                }
                self.promote_waiter(lane, seen)?;
            }
            Op::FinishWork { lane, pick } => {
                if self.asking[lane].is_empty() {
                    return Ok(());
                }
                let idx = pick % self.asking[lane].len();
                let (_, held) = self.asking[lane].remove(idx);
                drop(held);
                seen.mark(true, "worker finished query");
                self.record_snapshot(Some("FinishAny"), None)?;
            }
            Op::DropNode { addr } => {
                let queued_somewhere = (0..LANES.len()).any(|l| self.queued[l].contains(&addr));
                if !queued_somewhere || self.gone.contains(&addr) {
                    return Ok(());
                }
                self.table.batch_command(&[KTableCommand::DropNode {
                    id: node_of(addr).id,
                }]);
                self.gone.insert(addr);
                seen.mark(true, "queued node dropped from table");
                self.record_snapshot(Some("MarkGone"), None)?;
            }
            Op::ProducerTakeExcept { lane } => {
                let limit = NonZeroUsize::new(ADDR_NAMES.len()).expect("addrs > 0");
                let samples = self.table.get_nodes_for_sample_infohashes(
                    limit,
                    self.inputs[lane].already_asked(),
                    |left| left - 1,
                );
                let late = self.clock_now + Duration::from_secs(1);
                let oldest = self.table.get_oldest_nodes(
                    late,
                    Some(limit),
                    self.inputs[lane].already_asked(),
                );
                let to_indices = |nodes: &[KTableNodeHandle]| -> Vec<usize> {
                    let mut ids: Vec<usize> = nodes
                        .iter()
                        .map(|h| usize::from(h.id().as_bytes()[0]) - 1)
                        .collect();
                    ids.sort_unstable();
                    ids
                };
                let sample_ids = to_indices(&samples);
                let oldest_ids = to_indices(&oldest);
                if sample_ids != oldest_ids {
                    return Err(Refusal::new(
                        "sample_infohashes and oldest_nodes disagreed on excluded addresses",
                        format!("samples={sample_ids:?}, oldest={oldest_ids:?}"),
                    ));
                }
                let expected_eligible: Vec<usize> = (0..ADDR_NAMES.len())
                    .filter(|a| !self.gone.contains(a) && !self.occupied_in_lane(lane).contains(a))
                    .collect();
                if sample_ids != expected_eligible {
                    return Err(Refusal::new(
                        "producer except missed an eligible node or returned an occupied one",
                        format!(
                            "lane {}: got={sample_ids:?}, expected={expected_eligible:?}",
                            LANE_NAMES[lane]
                        ),
                    ));
                }
                seen.mark(true, "producer excluded occupied addresses");
                self.record_snapshot(None, Some((lane, &sample_ids)))?;
            }
            Op::Stop { lane } => {
                if self.stopped[lane] {
                    return Ok(());
                }
                self.receivers[lane].close();
                let _drained = self.receivers[lane].drain();
                self.stopped[lane] = true;
                self.queued[lane].clear();
                // Poll every waiting future that included `lane`: direct waiters resolve to
                // `Closed` and drop their permit; multi-lane waiters release `lane`'s bit and
                // keep waiting on remaining open lanes (or finish `Closed` if none remain).
                let mut i = 0;
                while i < self.waiting.len() {
                    if !self.waiting[i].lanes.contains(&lane) {
                        i += 1;
                        continue;
                    }
                    self.waiting[i].lanes.retain(|&l| l != lane);
                    let closed = match &mut self.waiting[i].future {
                        PendingFuture::Direct(fut) => match poll_once(fut) {
                            Poll::Ready(Err(NotQueued::Closed)) => true,
                            other => {
                                return Err(Refusal::new(
                                    "direct waiter did not close after lane stop",
                                    format!("ready={}", other.is_ready()),
                                ));
                            }
                        },
                        PendingFuture::Any(fut) => match poll_once(fut) {
                            Poll::Ready(Err(NotQueued::Closed)) => true,
                            Poll::Pending => false,
                            Poll::Ready(other) => {
                                return Err(Refusal::new(
                                    "offer_to_any resolved unexpectedly on stop",
                                    format!("{other:?}"),
                                ));
                            }
                        },
                    };
                    if closed || self.waiting[i].lanes.is_empty() {
                        self.waiting.remove(i);
                    } else {
                        i += 1;
                    }
                }
                let gone_snapshot: Vec<usize> = self.gone.iter().copied().collect();
                for addr_idx in gone_snapshot {
                    self.restore_live_if_unqueued(addr_idx);
                }
                seen.mark(true, "lane stopped cleanly");
                self.record_snapshot(Some("Stop"), None)?;
            }
        }
        Ok(())
    }
}

fn everystate_model() -> Model<'static> {
    let lanes = LANE_NAMES
        .iter()
        .map(|name| format!("\"{name}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let addrs = ADDR_NAMES
        .iter()
        .map(|name| format!("\"{name}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let config = format!(
        "SPECIFICATION Spec\n\
         CONSTANTS\n\
           Lanes = {{{lanes}}}\n\
           Addrs = {{{addrs}}}\n\
           Room = {ROOM}\n\
           Workers = {WORKERS}\n\
           AllowStop = TRUE\n\
           AllowGone = TRUE\n\
           AllowGiveUp = TRUE\n\
           Fault = \"None\"\n\
         INVARIANT Safety\n"
    );
    Model {
        name: "one-question",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/one_question/OneQuestion.tla"),
        config,
        files: Vec::new(),
        hidden: 0,
    }
}

struct LeanOracle {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl LeanOracle {
    fn start() -> Self {
        let path = std::env::var_os("BITMAGNET_LEAN_ONE_EACH")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../../bitmagnet-lean/.lake/build/bin/one-each")
            });
        let mut child = Command::new(&path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap_or_else(|error| {
                panic!(
                    "run {}: {error}. Build it with `(cd bitmagnet-lean && lake build --wfail one-each)`.",
                    path.display()
                )
            });
        let stdin = child.stdin.take().expect("lean stdin");
        let stdout = BufReader::new(child.stdout.take().expect("lean stdout"));
        Self {
            child,
            stdin,
            stdout,
        }
    }

    fn allows(&mut self, trace: &[Value]) -> Result<bool, Refusal> {
        let line = serde_json::to_string(trace).expect("serialize lean trace");
        writeln!(self.stdin, "{line}").expect("write to lean oracle");
        self.stdin.flush().expect("flush lean oracle");
        let mut reply = String::new();
        let read = self
            .stdout
            .read_line(&mut reply)
            .expect("read from lean oracle");
        if read == 0 {
            return Err(Refusal::new("lean oracle exited early", "eof"));
        }
        serde_json::from_str::<bool>(reply.trim())
            .map_err(|e| Refusal::new("lean oracle returned non-bool", format!("{e}: {reply:?}")))
    }
}

impl Drop for LeanOracle {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn run_ops(ops: &[Op]) -> Result<(Harness, Seen), Refusal> {
    let mut harness = Harness::new();
    let mut seen = Seen::default();
    for op in ops {
        harness.apply(op, &mut seen)?;
    }
    Ok((harness, seen))
}

const REQUIRED_SEEN: [(&str, u64); 14] = [
    ("direct offer queued", 1),
    ("direct offer waited", 1),
    ("offer refused", 1),
    ("offer_to_any queued", 1),
    ("offer_to_any waited", 1),
    ("offer_to_any refused", 1),
    ("entered from waiting", 1),
    ("waiting offer gave up", 1),
    ("worker started query", 1),
    ("worker finished query", 1),
    ("queued node dropped from table", 1),
    ("gone node dropped before query", 1),
    ("producer excluded occupied addresses", 1),
    ("lane stopped cleanly", 1),
];

#[test]
fn randomized_node_lanes_and_ktable_history_keeps_every_invariant() {
    let config = Config::default()
        .name("one_each_local")
        .seed(SEED)
        .tests(120)
        .no_regressions();
    let report = bitmagnet_campaign::run(&config, gen_ops(60), |ops: Vec<Op>| {
        run_ops(&ops).map(|(_, seen)| seen)
    });
    assert_seen(&report, REQUIRED_SEEN);
}

#[test]
#[ignore = "runs Everystate and Lean 4 conformance checkers against generated NodeLanes + KTable histories"]
fn one_each_conformance() {
    let model = everystate_model();
    let lean = Mutex::new(LeanOracle::start());
    let config = Config::default()
        .name("one_each_conformance")
        .seed(SEED)
        .tests(48)
        .no_regressions();

    let report = bitmagnet_campaign::run(&config, gen_ops(45), |ops: Vec<Op>| {
        let (harness, seen) = run_ops(&ops)?;
        model.allows(&harness.everystate_trace)?;
        let lean_ok = lean.lock().unwrap().allows(&harness.lean_trace)?;
        if !lean_ok {
            return Err(Refusal::new(
                "Lean Conformance/OneEach rejected a valid history",
                format!("steps={}", harness.lean_trace.len()),
            ));
        }
        Ok(seen)
    });
    assert_seen(&report, REQUIRED_SEEN);

    // Negative controls: deliberately broken histories MUST be rejected by Everystate AND Lean 4.
    let mut base = Harness::new();
    let mut scratch = Seen::default();
    base.apply(&Op::Offer { lane: 0, addr: 0 }, &mut scratch)
        .unwrap();
    base.apply(&Op::StartWork { lane: 0 }, &mut scratch)
        .unwrap();

    // Control 1: duplicate address in the same lane (breaks PerLaneMutex / per_lane_mutex).
    let mut dup_es = base.everystate_trace.clone();
    let mut bad_es = base.everystate_snapshot(Some("Offer"));
    bad_es["state"]["queued"]["pings"] = json!(["a"]);
    dup_es.push(bad_es);
    assert!(
        model.allows(&dup_es).is_err(),
        "Everystate must reject duplicate address in the same lane"
    );

    let mut dup_lean = base.lean_trace.clone();
    let mut bad_lean = base.lean_snapshot(None);
    bad_lean["queued"][0][1] = json!([0]);
    dup_lean.push(bad_lean);
    assert!(
        !lean.lock().unwrap().allows(&dup_lean).unwrap(),
        "Lean must reject duplicate address in the same lane"
    );

    // Control 2: permit leaked after worker finishes (breaks PermitBijection / permit_bijection).
    let mut leak_es = base.everystate_trace.clone();
    let mut bad_leak_es = base.everystate_snapshot(Some("FinishAny"));
    bad_leak_es["state"]["asking"]["pings"] = json!([]);
    leak_es.push(bad_leak_es);
    assert!(
        model.allows(&leak_es).is_err(),
        "Everystate must reject a permit leaked after FinishWork"
    );

    let mut leak_lean = base.lean_trace.clone();
    let mut bad_leak_lean = base.lean_snapshot(None);
    bad_leak_lean["asking"][0][1] = json!([]);
    leak_lean.push(bad_leak_lean);
    assert!(
        !lean.lock().unwrap().allows(&leak_lean).unwrap(),
        "Lean must reject a permit leaked after FinishWork"
    );

    // Control 3: producer except returns an occupied address (breaks except_excludes_occupied).
    let mut except_lean = base.lean_trace.clone();
    except_lean.push(base.lean_snapshot(Some((0, &[0]))));
    assert!(
        !lean.lock().unwrap().allows(&except_lean).unwrap(),
        "Lean must reject producer_except returning an occupied address"
    );
}
