//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/hash_rest.spock` with the
//! real [`DhtTriedInfoHashes`], and with the code that goes through a sample.
//! `drive-hash-rest-rust.sh` starts it.
//!
//! The driver says what time it is, what a node sends and how a lookup ends. The state is read
//! from the memory and the filters. The driver itself only knows which lookups run, what is
//! saved, and when it asks a node again, for which it uses the crawler's own calculation.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};
use std::net::Ipv4Addr;
use std::time::Duration;

use serde_json::{json, Value};

use super::*;
use crate::dht_sample_infohashes_worker::{choose, next_sample_at};

/// Where the replies go. The test harness prints to stdout too, which spock reads.
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
/// What is wrong on purpose, or `right`.
const SETUP: &str = "SPOCK_DRIVE_HASH_REST";

/// What the model has: a tick, ROOM, TAKES, REMEMBERS, and LATER as a node says it.
const TICK: Duration = Duration::from_secs(600);
const ROOM: usize = 2;
const TAKES: usize = 2;
const REMEMBERS: u32 = 3;
const INTERVAL_SECONDS: i64 = 1200;

/// The last bits say how a hash rests: g is as before, h rests by address, and i for everybody.
const HASHES: [(&str, u8); 3] = [("g", 1), ("h", 2), ("i", 4)];
const NODES: [&str; 2] = ["a", "b"];

type Lookup = (String, String);

struct Driver {
    mistake: String,
    tried: DhtTriedInfoHashes,
    running: BTreeSet<Lookup>,
    saved: BTreeSet<String>,
    next_sample: BTreeMap<&'static str, Instant>,
}

fn id(name: &str) -> InfoHash {
    let (_, last) = HASHES.into_iter().find(|(hash, _)| *hash == name).unwrap();
    let mut bytes = [name.as_bytes()[0]; 20];
    bytes[19] = last;
    InfoHash::from_slice(&bytes).unwrap()
}

fn addr(node: &str) -> IpAddr {
    Ipv4Addr::new(192, 0, 2, node.as_bytes()[0]).into()
}

fn ticks(time: Duration) -> u128 {
    time.as_millis().div_ceil(TICK.as_millis())
}

fn text(value: &Value) -> String {
    value.as_str().unwrap().to_owned()
}

impl Resting {
    fn known(&self, info_hash: InfoHash, sender: IpAddr) -> Known {
        let key = self.key(info_hash, sender);
        self.with_bucket(key, |bucket, now| known(bucket, key, now))
    }
}

impl Driver {
    fn start() -> Self {
        let mistake = std::env::var(SETUP).expect("what is wrong on purpose");
        let mut tried = DhtTriedInfoHashes::with_size(Some(DhtWhichHashesRest::Half), 1, ROOM);
        tried.lately = DhtInfoHashDeduper::timed(TICK * REMEMBERS);
        let resting = Arc::get_mut(tried.resting.as_mut().unwrap()).unwrap();
        resting.lately = DhtInfoHashDeduper::timed(TICK * REMEMBERS);
        Self {
            mistake,
            tried,
            running: BTreeSet::new(),
            saved: BTreeSet::new(),
            next_sample: NODES.map(|node| (node, Instant::now())).into(),
        }
    }

    fn resting(&self) -> &Resting {
        self.tried.resting.as_ref().unwrap()
    }

    /// Whether the step was one that the crawler can take.
    async fn step(&mut self, action: &str, args: &[Value]) -> bool {
        match action {
            "time_passes" => {
                let by = u32::try_from(args[0].as_u64().unwrap()).unwrap();
                tokio::time::advance(TICK * by).await;
                true
            }
            "sample" => {
                let order: Vec<_> = args[1].as_array().unwrap().iter().map(text).collect();
                self.sample(&text(&args[0]), &order)
            }
            "ends" => {
                let lookup = (text(&args[0]["hash"]), text(&args[0]["node"]));
                self.end(lookup, args[1].as_str().unwrap())
            }
            _ => panic!("{action} is no step of the model"),
        }
    }

    fn sample(&mut self, node: &str, order: &[String]) -> bool {
        let next = self.next_sample.get_mut(node).unwrap();
        if *next > Instant::now() {
            return false;
        }
        let resting = self.tried.resting.as_ref().unwrap();
        let mut names = order.iter();
        let mut samples = order.iter().map(|name| id(name));
        let taken = choose(&mut samples, TAKES, |info_hash| {
            let name = names.next().unwrap();
            let goes_on = match self.mistake.as_str() {
                "refuses-everything" => false,
                "never-rests" if resting.known(info_hash, addr(node)).rests => {
                    !resting.lately.test_or_add(info_hash)
                }
                "filter-renews" if !resting.known(info_hash, addr(node)).rests => {
                    let goes_on = self.tried.goes_on(info_hash, addr(node));
                    if !goes_on {
                        let _ = resting.lately.test_and_add(info_hash);
                    }
                    goes_on
                }
                "skips-renew-the-rest" if resting.known(info_hash, addr(node)).rests => {
                    let key = resting.key(info_hash, addr(node));
                    resting.with_bucket(key, |bucket, now| {
                        ended(bucket, key, now, DhtLookupEnd::Found);
                        ended(bucket, key, now, DhtLookupEnd::Unreadable);
                    });
                    false
                }
                _ => self.tried.goes_on(info_hash, addr(node)),
            };
            goes_on.then(|| name.clone())
        });
        let now = Instant::now();
        *next = next_sample_at(now.into_std(), INTERVAL_SECONDS, taken.len()).into();
        // The triage finds out in the database which of them are saved.
        let unsaved = taken.into_iter().filter(|name| !self.saved.contains(name));
        self.running
            .extend(unsaved.map(|name| (name, node.to_owned())));
        true
    }

    fn end(&mut self, lookup: Lookup, end: &str) -> bool {
        if !self.running.remove(&lookup) {
            return false;
        }
        let (name, node) = lookup;
        let end = match (end, self.mistake.as_str()) {
            ("Busy", "busy-is-a-failure")
            | ("NoAnswer", "silence-is-a-failure")
            | ("Unreadable", "unreadable-is-a-failure")
            | ("Failed", _) => DhtLookupEnd::Failed,
            ("Found", _) => DhtLookupEnd::Found,
            ("Unreadable", _) => DhtLookupEnd::Unreadable,
            ("Busy", _) => DhtLookupEnd::Busy,
            ("NoAnswer", _) => DhtLookupEnd::NoAnswer,
            ("NoRoom", _) => DhtLookupEnd::NoRoom,
            _ => panic!("{end} is no end of the model"),
        };
        let is_full = !self.has(&name, &node) && self.used() == ROOM;
        // Only a lookup that needs a new rest can lose it. A find still has to be saved.
        if self.mistake == "full-forgets-the-new"
            && is_full
            && matches!(
                end,
                DhtLookupEnd::Failed | DhtLookupEnd::Unreadable | DhtLookupEnd::Busy
            )
        {
            return true;
        }
        self.tried.ended(id(&name), addr(&node), end);
        if end == DhtLookupEnd::Found {
            self.saved.insert(name);
        }
        true
    }

    fn used(&self) -> usize {
        let entries = self.resting().entries.lock().unwrap();
        entries
            .iter()
            .filter(|entry| **entry != Entry::FREE)
            .count()
    }

    /// Whether anything is remembered of the hash. If so, a find would leave a place free.
    fn has(&self, name: &str, node: &str) -> bool {
        let key = self.resting().key(id(name), addr(node));
        self.resting().with_bucket(key, |bucket, now| {
            let mut found = bucket.to_vec();
            ended(&mut found, key, now, DhtLookupEnd::Found);
            found != bucket
        })
    }

    fn state(&self) -> Value {
        let resting = self.resting();
        let (mut memory, mut filter) = (Vec::new(), Vec::new());
        for (name, _) in HASHES {
            for node in NODES {
                let key = resting.key(id(name), addr(node));
                let by_address = key.group == Group::ByAddress;
                if !self.has(name, node) || !by_address && node != NODES[0] {
                    continue;
                }
                // For how long it would rest, also if it is there only to compare with.
                let key_that_rests = Key {
                    group: Group::ByHash,
                    ..key
                };
                let (failures, rest) = resting.with_bucket(key, |bucket, now| {
                    let left = (0..=360)
                        .find(|left| !known(bucket, key_that_rests, now + left).rests)
                        .expect("nothing rests for longer than six hours");
                    (known(bucket, key, now).failures, left.div_ceil(10))
                });
                let node = by_address.then_some(node);
                memory.push(json!([
                    { "hash": name, "node": node },
                    { "failures": failures, "rest": rest },
                ]));
            }
            let lately = match resting.key(id(name), addr(NODES[0])).group {
                Group::AsBefore => &self.tried.lately,
                Group::ByHash | Group::ByAddress => &resting.lately,
            };
            let left = ticks(lately.time_left(id(name)));
            if left > 0 {
                filter.push(json!([name, left]));
            }
        }
        assert_eq!(self.used(), memory.len());
        let now = Instant::now();
        let wait = self.next_sample.iter().map(|(node, next)| {
            let left = ticks(next.saturating_duration_since(now));
            json!([node, left])
        });
        let running = self.running.iter();
        json!({
            "memory": memory,
            "filter": filter,
            "running": running.map(|(hash, node)| json!({ "hash": hash, "node": node })).collect::<Vec<_>>(),
            "saved": self.saved,
            "wait": wait.collect::<Vec<_>>(),
        })
    }
}

/// Answers `spock test`. Without it there is nothing to do here.
#[tokio::test(start_paused = true)]
async fn drive() {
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
        let mut was_taken = true;
        match request["op"].as_str().unwrap() {
            "reset" => driver = Driver::start(),
            "step" => {
                let action = request["action"].as_str().unwrap();
                let args = request["args"].as_array().unwrap();
                was_taken = driver.step(action.rsplit("::").next().unwrap(), args).await;
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        }
        let outcome = if was_taken { "took" } else { "refused" };
        let reply = json!({ "outcome": outcome, "state": driver.state() });
        writeln!(replies, "{reply}").unwrap();
    }
}
