//! Drives the real Rust [`NodeHandover`] through `docs/dev/rust-rewrite/spec/node_handover.spock`
//! via `spock test` (`docs/dev/rust-rewrite/spec/drive-node-handover.sh`).

use std::io::{BufRead as _, Write as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::runtime::Runtime;

use super::{NodeHandover, NODE_HANDOVER_TIMEOUT};
use crate::{dht_discovery_channel, DhtDiscoveryReceiver, NodeId, RoutingNode};

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_NODE_HANDOVER";

#[derive(Clone, Debug)]
struct Setup {
    max_handovers: NonZeroUsize,
    queue_cap: NonZeroUsize,
    max_batch: usize,
    max_offered: u64,
    bug: Option<String>,
}

impl Setup {
    fn parse(words: &str) -> Self {
        let mut setup = Self {
            max_handovers: NonZeroUsize::new(2).unwrap(),
            queue_cap: NonZeroUsize::new(2).unwrap(),
            max_batch: 3,
            max_offered: 64,
            bug: None,
        };
        for word in words.split_whitespace() {
            let (name, value) = word.split_once('=').expect("NAME=VALUE");
            match name {
                "max_handovers" => {
                    setup.max_handovers =
                        NonZeroUsize::new(value.parse().expect("max_handovers")).unwrap();
                }
                "queue_cap" => {
                    setup.queue_cap = NonZeroUsize::new(value.parse().expect("queue_cap")).unwrap();
                }
                "max_batch" => setup.max_batch = value.parse().expect("max_batch"),
                "max_offered" => setup.max_offered = value.parse().expect("max_offered"),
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

struct Drive {
    setup: Setup,
    runtime: Runtime,
    handover: NodeHandover,
    receiver: DhtDiscoveryReceiver,
    drained: u64,
    receiver_closed: bool,
    stopped: bool,
    next_id: u64,
    /// Only used by `bug=leak-permit` negative control.
    leaked_permits: u64,
}

impl Drive {
    fn begin(setup: Setup) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("paused Tokio runtime builds");
        let (sender, receiver) = dht_discovery_channel(setup.queue_cap);
        let effective_max = if setup.has_bug("unbounded") {
            NonZeroUsize::new(64).unwrap()
        } else {
            setup.max_handovers
        };
        let handover = NodeHandover::with_config(sender, effective_max, NODE_HANDOVER_TIMEOUT);
        Self {
            setup,
            runtime,
            handover,
            receiver,
            drained: 0,
            receiver_closed: false,
            stopped: false,
            next_id: 1,
            leaked_permits: 0,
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

    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        match action.strip_prefix("State::").unwrap_or(action) {
            "offer" => {
                let n = usize::try_from(args[0].as_u64().expect("offer count")).unwrap();
                if n > self.setup.max_batch
                    || self.handover.stats().offered + n as u64 > self.setup.max_offered
                {
                    return false;
                }
                let before_active = self.handover.stats().active_handovers;
                let nodes = self.make_nodes(n);
                let _enter = self.runtime.enter();
                self.handover.offer(nodes);
                drop(_enter);
                self.settle();
                if self.setup.has_bug("leak-permit")
                    && n > 0
                    && !self.stopped
                    && !self.receiver_closed
                    && self.handover.stats().active_handovers == before_active
                {
                    self.leaked_permits += 1;
                }
                true
            }
            "drain" => {
                if self.queue_len() == 0 {
                    return false;
                }
                let got = self.receiver.try_recv();
                assert!(got.is_ok(), "queue_len > 0 must yield a queued node");
                self.drained += 1;
                self.settle();
                true
            }
            "advance_timeout" => {
                if self.stopped || self.handover.stats().active_handovers == 0 {
                    return false;
                }
                self.runtime.block_on(tokio::time::advance(
                    NODE_HANDOVER_TIMEOUT + Duration::from_millis(1),
                ));
                self.settle();
                true
            }
            "close_receiver" => {
                if self.receiver_closed {
                    return false;
                }
                self.receiver_closed = true;
                self.receiver.close();
                self.settle();
                true
            }
            "stop" => {
                if self.stopped {
                    return false;
                }
                self.stopped = true;
                if self.setup.has_bug("lose-stop-zero-receivers")
                    && self.handover.stop_receiver_count() == 0
                {
                    // Simulates watch::Sender::send(true) failing with zero active
                    // receivers and leaving the stored watch value false.
                    return true;
                }
                self.runtime.block_on(self.handover.stop_and_drain());
                self.settle();
                true
            }
            "deliver" | "timeout" => false,
            other => panic!("unexpected action {other}"),
        }
    }

    fn state(&self) -> Value {
        let stats = self.handover.stats();
        let dropped_full = if self.setup.has_bug("drop-silently") {
            0
        } else {
            stats.dropped_full
        };
        let dropped_timed_out = if self.setup.has_bug("drop-silently") {
            0
        } else {
            stats.dropped_timed_out
        };
        let permits_held = stats.active_handovers + self.leaked_permits;
        json!({
            "queue": self.queue_len(),
            "receiver_closed": self.receiver_closed,
            "stopped": self.stopped,
            "active_handovers": stats.active_handovers,
            "permits_held": permits_held,
            "in_flight": stats.in_flight,
            "worker_blocked": false,
            "offered": stats.offered,
            "queued": stats.queued,
            "dropped_full": dropped_full,
            "dropped_timed_out": dropped_timed_out,
            "dropped_closed": stats.dropped_closed,
            "dropped_stopped": stats.dropped_stopped,
        })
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
