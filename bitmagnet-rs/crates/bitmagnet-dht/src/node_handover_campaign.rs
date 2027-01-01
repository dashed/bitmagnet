//! Ephyra randomized campaign for [`NodeHandover`], cross-checking real Rust
//! execution histories against both Everystate (`NodeHandover.tla`) and Lean 4
//! (`Conformance/NodeHandover.lean`).

use std::io::{BufRead, BufReader, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use bitmagnet_campaign::everystate::Model;
use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use serde_json::{json, Value};

use super::{NodeHandover, NodeHandoverStats, NODE_HANDOVER_TIMEOUT};
use crate::{dht_discovery_channel, DhtDiscoveryReceiver, NodeId, RoutingNode};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Offer(usize),
    Drain,
    Timeout,
    CloseReceiver,
    Stop,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct History {
    max_handovers: usize,
    queue_cap: usize,
    ops: Vec<Op>,
}

fn gen_history(g: &mut Source) -> History {
    let op = gens::frequency(vec![
        (2, BoxGen::new(gens::constant(Op::Offer(0)))),
        (8, BoxGen::new(gens::constant(Op::Offer(1)))),
        (8, BoxGen::new(gens::constant(Op::Offer(2)))),
        (6, BoxGen::new(gens::constant(Op::Offer(3)))),
        (8, BoxGen::new(gens::constant(Op::Drain))),
        (5, BoxGen::new(gens::constant(Op::Timeout))),
        (2, BoxGen::new(gens::constant(Op::CloseReceiver))),
        (2, BoxGen::new(gens::constant(Op::Stop))),
    ]);
    History {
        max_handovers: g.draw(&gens::int(1..=3usize)),
        queue_cap: g.draw(&gens::int(1..=3usize)),
        ops: g.draw(&gens::vec(op).len(4..=24)),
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
    if history.max_handovers > 1 {
        let mut smaller = history.clone();
        smaller.max_handovers -= 1;
        visit(smaller)?;
    }
    if history.queue_cap > 1 {
        let mut smaller = history.clone();
        smaller.queue_cap -= 1;
        visit(smaller)?;
    }
    ControlFlow::Continue(())
}

struct Harness {
    max_handovers: usize,
    queue_cap: usize,
    runtime: tokio::runtime::Runtime,
    handover: NodeHandover,
    receiver: DhtDiscoveryReceiver,
    drained: u64,
    receiver_closed: bool,
    stopped: bool,
    next_id: u64,
}

impl Harness {
    fn new(max_handovers: usize, queue_cap: usize) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("paused Tokio runtime builds");
        let (sender, receiver) = dht_discovery_channel(NonZeroUsize::new(queue_cap).unwrap());
        let handover = NodeHandover::with_config(
            sender,
            NonZeroUsize::new(max_handovers).unwrap(),
            NODE_HANDOVER_TIMEOUT,
        );
        Self {
            max_handovers,
            queue_cap,
            runtime,
            handover,
            receiver,
            drained: 0,
            receiver_closed: false,
            stopped: false,
            next_id: 1,
        }
    }

    fn settle(&mut self) {
        self.runtime.block_on(async {
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
        });
    }

    fn make_nodes(&mut self, count: usize) -> Vec<RoutingNode> {
        let mut nodes = Vec::with_capacity(count);
        for _ in 0..count {
            let id_num = self.next_id;
            self.next_id += 1;
            let mut bytes = [0_u8; 20];
            bytes[12..20].copy_from_slice(&id_num.to_be_bytes());
            nodes.push(RoutingNode {
                id: NodeId::from(bytes),
                addr: SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::new(192, 0, 2, (id_num % 250 + 1) as u8)),
                    6881,
                ),
            });
        }
        nodes
    }

    fn queue_len(&self) -> u64 {
        self.handover.stats().queued.saturating_sub(self.drained)
    }

    fn observe_lean(&self) -> Value {
        let stats = self.handover.stats();
        json!({
            "max_handovers": self.max_handovers,
            "queue_cap": self.queue_cap,
            "queue": self.queue_len(),
            "receiver_closed": self.receiver_closed,
            "stopped": self.stopped,
            "active_handovers": stats.active_handovers,
            "in_flight": stats.in_flight,
            "offered": stats.offered,
            "queued": stats.queued,
            "dropped_full": stats.dropped_full,
            "dropped_timed_out": stats.dropped_timed_out,
            "dropped_closed": stats.dropped_closed,
            "dropped_stopped": stats.dropped_stopped,
        })
    }

    fn observe_tla(&self) -> Value {
        let stats = self.handover.stats();
        json!({
            "queue": self.queue_len(),
            "receiverClosed": self.receiver_closed,
            "stopped": self.stopped,
            "stopRetained": self.stopped,
            "activeHandovers": stats.active_handovers,
            "permitsHeld": stats.active_handovers,
            "inFlight": stats.in_flight,
            "workerBlocked": false,
            "offered": stats.offered,
            "queued": stats.queued,
            "droppedFull": stats.dropped_full,
            "droppedTimedOut": stats.dropped_timed_out,
            "droppedClosed": stats.dropped_closed,
            "droppedStopped": stats.dropped_stopped,
        })
    }

    fn check_invariants(
        &self,
        prev: Option<NodeHandoverStats>,
    ) -> Result<NodeHandoverStats, Refusal> {
        let s = self.handover.stats();
        if s.active_handovers > self.max_handovers as u64 {
            return Err(Refusal::new(
                "active_handovers exceeded max_handovers",
                format!("{s:?}, max={}", self.max_handovers),
            ));
        }
        let sum = s.queued
            + s.dropped_full
            + s.dropped_timed_out
            + s.dropped_closed
            + s.dropped_stopped
            + s.in_flight;
        if s.offered != sum {
            return Err(Refusal::new(
                "node conservation violated",
                format!("offered={} != sum={sum}, stats={s:?}", s.offered),
            ));
        }
        if (s.active_handovers == 0) != (s.in_flight == 0) {
            return Err(Refusal::new(
                "active_handovers and in_flight disagree on emptiness",
                format!("{s:?}"),
            ));
        }
        if self.stopped && (s.active_handovers != 0 || s.in_flight != 0) {
            return Err(Refusal::new(
                "stopped handover left active tasks or in_flight nodes",
                format!("{s:?}"),
            ));
        }
        if self.receiver_closed && (s.active_handovers != 0 || s.in_flight != 0) {
            return Err(Refusal::new(
                "closed discovery receiver left active tasks or in_flight nodes",
                format!("{s:?}"),
            ));
        }
        if self.queue_len() > self.queue_cap as u64 {
            return Err(Refusal::new(
                "discovery queue exceeded capacity",
                format!("queue={} > cap={}", self.queue_len(), self.queue_cap),
            ));
        }
        if let Some(p) = prev {
            if s.offered < p.offered
                || s.queued < p.queued
                || s.dropped_full < p.dropped_full
                || s.dropped_timed_out < p.dropped_timed_out
                || s.dropped_closed < p.dropped_closed
                || s.dropped_stopped < p.dropped_stopped
            {
                return Err(Refusal::new(
                    "counter decreased monotonically",
                    format!("prev={p:?}, next={s:?}"),
                ));
            }
        }
        Ok(s)
    }
}

struct Played {
    seen: Seen,
    lean_states: Vec<Value>,
    tla_trace: Vec<Value>,
    max_handovers: usize,
    queue_cap: usize,
    max_offered: u64,
}

fn play(history: &History) -> Result<Played, Refusal> {
    let mut h = Harness::new(history.max_handovers, history.queue_cap);
    let mut prev = Some(h.check_invariants(None)?);
    let mut lean_states = vec![h.observe_lean()];
    let mut tla_trace = vec![json!({ "state": h.observe_tla() })];
    let mut seen = Seen::nothing();

    for &op in &history.ops {
        match op {
            Op::Offer(n) => {
                let was_stopped = h.stopped;
                let was_closed = h.receiver_closed;
                let nodes = h.make_nodes(n);
                let _enter = h.runtime.enter();
                h.handover.offer(nodes);
                drop(_enter);
                h.settle();
                seen.mark(n == 0, "empty offer");
                seen.mark(n > 0 && was_stopped, "offer after stop");
                seen.mark(n > 0 && !was_stopped && was_closed, "offer after close");
                let cur = h.check_invariants(prev)?;
                prev = Some(cur);
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "Offer",
                    "params": [n],
                    "state": h.observe_tla(),
                }));
            }
            Op::Drain => {
                if h.queue_len() == 0 {
                    continue;
                }
                assert!(h.receiver.try_recv().is_ok());
                h.drained += 1;
                h.settle();
                seen.mark(true, "drained a node");
                let cur = h.check_invariants(prev)?;
                prev = Some(cur);
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "Drain",
                    "state": h.observe_tla(),
                }));
            }
            Op::Timeout => {
                if h.stopped || h.handover.stats().active_handovers == 0 {
                    continue;
                }
                let active_before = h.handover.stats().active_handovers;
                h.runtime.block_on(tokio::time::advance(
                    NODE_HANDOVER_TIMEOUT + Duration::from_millis(1),
                ));
                h.settle();
                let cur = h.check_invariants(prev)?;
                prev = Some(cur);
                lean_states.push(h.observe_lean());
                // All active tasks expire together at the paused deadline; in the
                // TLA+ model each task expires via a `Timeout(1)` step, so emit one
                // `Timeout` step when a single handover expired and omit action label
                // (letting Everystate match `active_before` hidden `Timeout` steps)
                // when multiple expired simultaneously.
                if active_before == 1 {
                    tla_trace.push(json!({
                        "action": "TimeoutOne",
                        "state": h.observe_tla(),
                    }));
                } else {
                    tla_trace.push(json!({ "state": h.observe_tla() }));
                }
            }
            Op::CloseReceiver => {
                if h.receiver_closed {
                    continue;
                }
                h.receiver_closed = true;
                h.receiver.close();
                h.settle();
                let cur = h.check_invariants(prev)?;
                prev = Some(cur);
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "CloseReceiver",
                    "state": h.observe_tla(),
                }));
            }
            Op::Stop => {
                if h.stopped {
                    continue;
                }
                let zero_receivers = h.handover.stop_receiver_count() == 0;
                h.stopped = true;
                h.runtime.block_on(h.handover.stop_and_drain());
                h.settle();
                seen.mark(zero_receivers, "stop with zero active receivers");
                let cur = h.check_invariants(prev)?;
                prev = Some(cur);
                lean_states.push(h.observe_lean());
                tla_trace.push(json!({
                    "action": "Stop",
                    "state": h.observe_tla(),
                }));
            }
        }
    }

    // Always end with clean stop_and_drain so terminal drain invariants are verified.
    if !h.stopped {
        let zero_receivers = h.handover.stop_receiver_count() == 0;
        h.stopped = true;
        h.runtime.block_on(h.handover.stop_and_drain());
        h.settle();
        seen.mark(zero_receivers, "stop with zero active receivers");
        let cur = h.check_invariants(prev)?;
        prev = Some(cur);
        lean_states.push(h.observe_lean());
        tla_trace.push(json!({
            "action": "Stop",
            "state": h.observe_tla(),
        }));
    }

    let end = prev.unwrap();
    seen.mark(end.queued > 0, "queued nodes");
    seen.mark(end.dropped_full > 0, "dropped when full");
    seen.mark(end.dropped_timed_out > 0, "dropped on timeout");
    seen.mark(end.dropped_closed > 0, "dropped on receiver close");
    seen.mark(end.dropped_stopped > 0, "dropped on stop");
    seen.mark(
        end.in_flight == 0 && end.active_handovers == 0,
        "drained to zero",
    );

    Ok(Played {
        seen,
        lean_states,
        tla_trace,
        max_handovers: h.max_handovers,
        queue_cap: h.queue_cap,
        max_offered: end.offered.max(1),
    })
}

fn everystate_allows(played: &Played) -> Result<(), Refusal> {
    Model {
        name: "node-handover",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/node_handover/NodeHandover.tla"),
        config: format!(
            "INIT Init\nNEXT Next\nCONSTANTS\n  MaxHandovers = {}\n  QueueCap = {}\n  MaxBatch = 3\n  MaxOffered = {}\n  Fault = \"None\"\nINVARIANT Safety\n",
            played.max_handovers, played.queue_cap, played.max_offered
        ),
        files: Vec::new(),
        hidden: u32::try_from(played.max_handovers).expect("max_handovers fits u32"),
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
        let program = std::env::var("BITMAGNET_LEAN_NODE_HANDOVER").expect(
            "BITMAGNET_LEAN_NODE_HANDOVER names the `node-handover` binary built by `lake build`",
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

    fn accepts(&mut self, drained: bool, states: &[Value]) -> bool {
        let query = json!([drained, states]);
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

/// Fast deterministic Ephyra campaign run on every `cargo test -p bitmagnet-dht`.
#[test]
fn randomized_handover_histories_preserve_bounds_and_conservation() {
    let config = Config::default()
        .name("node_handover_unit")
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
            ("empty offer", 1),
            ("queued nodes", 1),
            ("drained a node", 1),
            ("dropped when full", 1),
            ("dropped on timeout", 1),
            ("dropped on receiver close", 1),
            ("dropped on stop", 1),
            ("offer after stop", 1),
            ("offer after close", 1),
            ("stop with zero active receivers", 1),
            ("drained to zero", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (128, 128));
    assert!(!report.stopped_by_budget && report.discarded == 0);

    // Deterministic regression sequence covering every drop path in one run.
    let regression = History {
        max_handovers: 1,
        queue_cap: 1,
        ops: vec![
            Op::Offer(0),
            Op::Offer(2),
            Op::Offer(3),
            Op::Drain,
            Op::Offer(2),
            Op::Timeout,
            Op::Offer(2),
            Op::CloseReceiver,
            Op::Offer(1),
            Op::Stop,
            Op::Offer(1),
        ],
    };
    let played = play(&regression).expect("deterministic regression history holds");
    let last = played.lean_states.last().unwrap();
    assert_eq!(last["offered"], 11);
    assert_eq!(last["queued"], 2);
    assert_eq!(last["dropped_full"], 3);
    assert_eq!(last["dropped_timed_out"], 2);
    assert_eq!(last["dropped_closed"], 3);
    assert_eq!(last["dropped_stopped"], 1);
    assert_eq!(last["in_flight"], 0);
    assert_eq!(last["active_handovers"], 0);
}

/// Full 4-layer conformance campaign: drives randomized histories against the real Rust
/// `NodeHandover` and cross-checks EVERY trace against both Everystate (`NodeHandover.tla`)
/// and Lean 4 (`Conformance/NodeHandover.lean`), plus negative controls proving both
/// checkers reject violated conservation and exceeded concurrency bounds.
#[test]
#[ignore = "the release job runs generated node_handover histories with Everystate and Lean"]
fn handover_histories_conform_to_everystate_and_lean() {
    let lean = Mutex::new(LeanChecker::start());
    let config = Config::default()
        .name("node_handover_histories")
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
            .accepts(true, &played.lean_states);
        if !accepted {
            return Err(Refusal::new(
                "Lean Conformance.NodeHandover rejected a real handover history",
                json!(played.lean_states),
            ));
        }
        Ok(played.seen)
    });
    assert_seen(
        &report,
        [
            ("empty offer", 1),
            ("queued nodes", 1),
            ("drained a node", 1),
            ("dropped when full", 1),
            ("dropped on timeout", 1),
            ("dropped on receiver close", 1),
            ("dropped on stop", 1),
            ("offer after stop", 1),
            ("offer after close", 1),
            ("stop with zero active receivers", 1),
            ("drained to zero", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (96, 96));
    assert!(!report.stopped_by_budget && report.discarded == 0);

    // Negative controls: both Everystate and Lean must reject silent drops and bound breaches.
    let sample = play(&History {
        max_handovers: 1,
        queue_cap: 1,
        ops: vec![Op::Offer(2), Op::Offer(2), Op::Stop],
    })
    .expect("sample history");
    assert!(everystate_allows(&sample).is_ok());
    assert!(lean
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .accepts(true, &sample.lean_states));

    // 1. Corrupt dropped_full (silent drop breaking exact conservation).
    let mut silent_drop = Played {
        seen: Seen::nothing(),
        lean_states: sample.lean_states.clone(),
        tla_trace: sample.tla_trace.clone(),
        max_handovers: sample.max_handovers,
        queue_cap: sample.queue_cap,
        max_offered: sample.max_offered,
    };
    silent_drop.lean_states[2]["dropped_full"] = json!(0);
    silent_drop.tla_trace[2]["state"]["droppedFull"] = json!(0);
    assert!(
        everystate_allows(&silent_drop).is_err(),
        "Everystate must reject a silent drop"
    );
    assert!(
        !lean
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .accepts(true, &silent_drop.lean_states),
        "Lean must reject a silent drop"
    );

    // 2. Corrupt active_handovers > max_handovers (unbounded tasks).
    let mut unbounded = Played {
        seen: Seen::nothing(),
        lean_states: sample.lean_states.clone(),
        tla_trace: sample.tla_trace.clone(),
        max_handovers: sample.max_handovers,
        queue_cap: sample.queue_cap,
        max_offered: sample.max_offered,
    };
    unbounded.lean_states[1]["active_handovers"] = json!(2);
    unbounded.tla_trace[1]["state"]["activeHandovers"] = json!(2);
    unbounded.tla_trace[1]["state"]["permitsHeld"] = json!(2);
    assert!(
        everystate_allows(&unbounded).is_err(),
        "Everystate must reject active_handovers > max_handovers"
    );
    assert!(
        !lean
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .accepts(true, &unbounded.lean_states),
        "Lean must reject active_handovers > max_handovers"
    );

    // 3. Corrupt a post-stop offer after a zero-receiver stop to enqueue nodes
    // and leave an active task (the #777 missed-stop failure mode).
    let zero_rx_stop = play(&History {
        max_handovers: 1,
        queue_cap: 1,
        ops: vec![Op::Stop, Op::Offer(2)],
    })
    .expect("zero-receiver stop history");
    assert!(everystate_allows(&zero_rx_stop).is_ok());
    assert!(lean
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .accepts(true, &zero_rx_stop.lean_states));

    let mut missed_stop = Played {
        seen: Seen::nothing(),
        lean_states: zero_rx_stop.lean_states.clone(),
        tla_trace: zero_rx_stop.tla_trace.clone(),
        max_handovers: zero_rx_stop.max_handovers,
        queue_cap: zero_rx_stop.queue_cap,
        max_offered: zero_rx_stop.max_offered,
    };
    missed_stop.lean_states[2]["queue"] = json!(1);
    missed_stop.lean_states[2]["queued"] = json!(1);
    missed_stop.lean_states[2]["active_handovers"] = json!(1);
    missed_stop.lean_states[2]["in_flight"] = json!(1);
    missed_stop.lean_states[2]["dropped_stopped"] = json!(0);
    missed_stop.tla_trace[2]["state"]["queue"] = json!(1);
    missed_stop.tla_trace[2]["state"]["queued"] = json!(1);
    missed_stop.tla_trace[2]["state"]["activeHandovers"] = json!(1);
    missed_stop.tla_trace[2]["state"]["permitsHeld"] = json!(1);
    missed_stop.tla_trace[2]["state"]["inFlight"] = json!(1);
    missed_stop.tla_trace[2]["state"]["droppedStopped"] = json!(0);
    assert!(
        everystate_allows(&missed_stop).is_err(),
        "Everystate must reject post-stop forwarding after a zero-receiver stop"
    );
    assert!(
        !lean
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .accepts(true, &missed_stop.lean_states),
        "Lean must reject post-stop forwarding after a zero-receiver stop"
    );
}
