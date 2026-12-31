//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/dht_busy_address.spock`
//! with the real [`DhtOutboundRateLimiter`] under a paused Tokio clock. `drive-dht-busy-address.sh`
//! starts it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{BufRead as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::rate::Rate;
use super::{DhtAddressBusy, DhtOutboundRateLimiter};

/// Where the replies go. The test harness prints to stdout too, which spock reads.
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
/// LONGEST of the model, and an optional intentional bug name.
const SETUP: &str = "SPOCK_DRIVE_DHT_BUSY_ADDRESS";

const BUSY: [&str; 2] = ["b1", "b2"];

fn busy_addr(name: &str) -> SocketAddr {
    match name {
        "b1" => (Ipv4Addr::new(192, 0, 2, 1), 6881).into(),
        "b2" => (Ipv4Addr::new(192, 0, 2, 2), 6881).into(),
        _ => panic!("{name} is no busy address"),
    }
}

struct WaitingTask {
    handle: JoinHandle<Result<(), DhtAddressBusy>>,
    outcome: oneshot::Receiver<Result<(), DhtAddressBusy>>,
}

struct Driver {
    runtime: Runtime,
    limiter: DhtOutboundRateLimiter,
    waiting: BTreeMap<&'static str, VecDeque<WaitingTask>>,
    asking: BTreeSet<&'static str>,
    kept: usize,
    others: usize,
    in_a_row: usize,
    refused: BTreeSet<&'static str>,
    next_other_ip: u32,
}

impl Driver {
    fn start() -> Self {
        let setup = std::env::var(SETUP).expect("the longest wait of the model");
        let mut setup = setup.split_whitespace();
        let longest: u64 = setup.next().unwrap().parse().unwrap();
        let bug = setup.next().unwrap_or("");
        let longest_wait = match bug {
            "" => Duration::from_secs(longest),
            "no-limit" => Duration::from_secs(3_600),
            "refuses-everybody" => Duration::ZERO,
            other => panic!("{other} is no bug"),
        };

        let runtime = Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("build paused Tokio runtime");

        let limiter = runtime.block_on(async {
            // Burst of 1, 1 turn per second; pre-drain each busy address so every busy address is
            // already at its 1-turn/tick ceiling before the first request arrives.
            let limiter = DhtOutboundRateLimiter::with_rate(
                Rate::new(Duration::from_secs(1), 1),
                longest_wait,
            );
            for name in BUSY {
                limiter
                    .wait(busy_addr(name))
                    .await
                    .expect("initial burst turn is immediate");
            }
            limiter
        });

        let waiting = BUSY
            .into_iter()
            .map(|name| (name, VecDeque::new()))
            .collect();
        Self {
            runtime,
            limiter,
            waiting,
            asking: BTreeSet::new(),
            kept: 0,
            others: 0,
            in_a_row: 0,
            refused: BTreeSet::new(),
            next_other_ip: 1,
        }
    }

    fn settle(&self) {
        self.runtime.block_on(async {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        });
    }

    fn step(&mut self, action: &str, args: &[Value]) {
        match action {
            "request_for_a_busy_address" => {
                let name = BUSY
                    .into_iter()
                    .find(|&b| b == args[0].as_str().unwrap())
                    .expect("known busy address");
                self.in_a_row += 1;
                let addr = busy_addr(name);
                let limiter = self.limiter.clone();
                let refused_before = self.limiter.refused();
                let (tx, mut rx) = oneshot::channel();
                let handle = self.runtime.spawn(async move {
                    let result = limiter.wait(addr).await;
                    let _ = tx.send(result);
                    result
                });
                self.settle();
                match rx.try_recv() {
                    Ok(Err(DhtAddressBusy)) => {
                        assert_eq!(self.limiter.refused(), refused_before + 1);
                        let _ = self.runtime.block_on(handle).unwrap();
                        self.refused.insert(name);
                    }
                    Ok(Ok(())) => {
                        // Unexpected immediate admission (e.g. if a bug broke rate limiting).
                        let _ = self.runtime.block_on(handle).unwrap();
                        self.asking.insert(name);
                        self.kept += 1;
                    }
                    Err(oneshot::error::TryRecvError::Empty) => {
                        self.waiting.get_mut(name).unwrap().push_back(WaitingTask {
                            handle,
                            outcome: rx,
                        });
                        self.kept += 1;
                    }
                    Err(oneshot::error::TryRecvError::Closed) => {
                        panic!("wait task panicked");
                    }
                }
            }
            "request_for_another" => {
                let n = self.next_other_ip;
                self.next_other_ip += 1;
                let ip = Ipv4Addr::new(
                    10,
                    ((n >> 16) & 0xff) as u8,
                    ((n >> 8) & 0xff) as u8,
                    (n & 0xff) as u8,
                );
                let addr: SocketAddr = (ip, 6881).into();
                let limiter = self.limiter.clone();
                let result = self
                    .runtime
                    .block_on(async move { limiter.wait(addr).await });
                assert_eq!(result, Ok(()), "fresh address must get an immediate turn");
                self.others += 1;
                self.in_a_row = 0;
            }
            "tick" => {
                self.kept -= self.asking.len();
                self.asking.clear();
                self.others = 0;
                self.refused.clear();

                let idle: Vec<&'static str> = BUSY
                    .into_iter()
                    .filter(|name| self.waiting[name].is_empty())
                    .collect();

                self.runtime.block_on(async {
                    tokio::time::advance(Duration::from_secs(1)).await;
                });
                self.settle();

                for name in BUSY {
                    let queue = self.waiting.get_mut(name).unwrap();
                    let mut granted = 0usize;
                    while let Some(front) = queue.front_mut() {
                        if let Ok(result) = front.outcome.try_recv() {
                            let task = queue.pop_front().unwrap();
                            let _ = self.runtime.block_on(task.handle).unwrap();
                            assert_eq!(result, Ok(()), "admitted wait must succeed at its turn");
                            granted += 1;
                        } else {
                            break;
                        }
                    }
                    if granted > 0 {
                        assert_eq!(granted, 1, "at most one turn per tick per busy address");
                        self.asking.insert(name);
                    }
                }

                // Keep idle busy addresses saturated at the tick boundary so their burst stays 0.
                for name in idle {
                    let limiter = self.limiter.clone();
                    let result = self
                        .runtime
                        .block_on(async move { limiter.wait(busy_addr(name)).await });
                    assert_eq!(result, Ok(()));
                }
            }
            other => panic!("{other} is no action"),
        }
    }

    fn state(&self) -> Value {
        let total_waiting: usize = self.waiting.values().map(VecDeque::len).sum();
        assert_eq!(
            usize::try_from(self.limiter.waiting()).unwrap(),
            total_waiting,
            "real limiter waiting count must match tracked waiting tasks"
        );
        let waiting: Vec<_> = BUSY
            .into_iter()
            .map(|name| json!([name, self.waiting[name].len()]))
            .collect();
        let asking: Vec<_> = self.asking.iter().copied().collect();
        let refused: Vec<_> = self.refused.iter().copied().collect();
        json!({
            "waiting": waiting,
            "asking": asking,
            "kept": self.kept,
            "others": self.others,
            "in_a_row": self.in_a_row,
            "refused": refused,
        })
    }
}

/// Answers `spock test`. Without it there is nothing to do here.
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
    let mut driver = Driver::start();
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        match request["op"].as_str().unwrap() {
            "reset" => driver = Driver::start(),
            "step" => {
                let action = request["action"].as_str().unwrap();
                let args = request["args"].as_array().unwrap();
                driver.step(action.rsplit("::").next().unwrap(), args);
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        }
        writeln!(replies, "{}", json!({ "state": driver.state() })).unwrap();
    }
}
