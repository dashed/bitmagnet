//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/dht_memory_budget.spock` with the real [`Budget`].
//! `drive-memory-budget-rust.sh` starts it.
//!
//! What is real: the budget and its shares. A request that finds no room waits in
//! [`Share::resize`], and this only looks at it again if it was woken up. What is
//! not: the peers, the saving, and how long something takes. The driver says when a
//! time is up, and whoever waited goes away then.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{BufRead as _, Write as _};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use serde_json::{json, Value};

use super::*;

/// The constants of the model `budget`.
const LIMITS: Limits = Limits {
    all: 5,
    growing: 4,
    part: 3,
    small: 2,
};
const TIME: u32 = 2;
const NAMES: [&str; 4] = ["a", "b", "c", "d"];

struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

type Grown = (Share, Result<(), BudgetError>);

struct Waiting {
    grows: Pin<Box<dyn Future<Output = Grown>>>,
    woken: Arc<Woken>,
}

impl Waiting {
    fn new(mut share: Share, size: usize) -> Self {
        let until = Instant::now() + Duration::from_secs(24 * 60 * 60);
        Self {
            grows: Box::pin(async move {
                let grown = share.resize(size, until).await;
                (share, grown)
            }),
            // It looks for room at once.
            woken: Arc::new(Woken(AtomicBool::new(true))),
        }
    }

    /// Whoever isn't woken up doesn't find out that there is room.
    fn look(&mut self) -> Poll<Grown> {
        if !self.woken.0.swap(false, Ordering::SeqCst) {
            return Poll::Pending;
        }
        let waker = Waker::from(Arc::clone(&self.woken));
        self.grows.as_mut().poll(&mut Context::from_waker(&waker))
    }
}

/// Who has the share.
#[derive(Default)]
enum Room {
    #[default]
    Nobody,
    Request(Share),
    Waiting(Waiting),
}

struct One {
    phase: &'static str,
    pieces: usize,
    age: u32,
    room: Room,
}

impl One {
    /// It gives back what it has.
    fn new(phase: &'static str) -> Self {
        Self {
            phase,
            pieces: 0,
            age: 0,
            room: Room::Nobody,
        }
    }

    fn is_open(&self) -> bool {
        matches!(self.phase, "Reads" | "Waits")
    }

    fn held(&self) -> usize {
        match &self.room {
            Room::Nobody => 0,
            Room::Request(share) => share.part.has() as usize,
            // The one who waits has the share. The sum shows whether it is as it was.
            Room::Waiting(_) => self.pieces,
        }
    }

    /// Returns whether there was room for one more piece.
    fn takes_a_piece(&mut self) -> bool {
        let mut waiting = match std::mem::take(&mut self.room) {
            Room::Request(share) => Waiting::new(share, self.pieces + 1),
            Room::Waiting(waiting) => waiting,
            Room::Nobody => panic!("an open request has a share"),
        };
        match waiting.look() {
            Poll::Ready((share, Ok(()))) => {
                self.phase = "Reads";
                self.pieces += 1;
                self.room = Room::Request(share);
                return true;
            }
            Poll::Ready((_, Err(BudgetError::NoRoom))) => *self = Self::new("NoRoom"),
            Poll::Ready((_, Err(BudgetError::NeverFits))) => *self = Self::new("Failed"),
            Poll::Pending => {
                self.phase = "Waits";
                self.room = Room::Waiting(waiting);
            }
        }
        false
    }
}

struct Driven {
    budget: Budget,
    requests: BTreeMap<&'static str, One>,
    mistake: String,
}

impl Driven {
    fn start(mistake: &str) -> Self {
        let mut limits = LIMITS;
        match mistake {
            "right" | "refuses-everything" | "keeps-the-room-of-a-failed-one" => {}
            "goes-on-without-room" => {
                limits.all = u64::MAX;
                limits.growing = u64::MAX;
            }
            "large-ones-may-take-all" => limits.growing = limits.all,
            "one-may-take-all" => limits.part = limits.all,
            "nobody-is-small" => limits.small = 0,
            _ => panic!("{mistake} is no mistake"),
        }
        Self {
            budget: Budget::with_limits(limits),
            requests: NAMES.map(|name| (name, One::new("Idle"))).into(),
            mistake: mistake.to_owned(),
        }
    }

    fn state(&self) -> Value {
        let requests: Vec<_> = self
            .requests
            .iter()
            .map(|(name, one)| {
                let (phase, pieces, age) = (one.phase, one.pieces, one.age);
                json!([name, { "phase": phase, "pieces": pieces, "room": one.held(), "age": age }])
            })
            .collect();
        let held = self.requests.values().map(One::held).sum::<usize>();
        assert_eq!(self.budget.stats().held, held, "{requests:?}");
        json!({ "requests": requests })
    }

    /// Returns whether the step could be taken.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        if self.mistake == "refuses-everything" {
            return false;
        }
        if action == "time_passes" {
            let open = self.requests.values_mut().filter(|one| one.is_open());
            let mut open: Vec<_> = open.collect();
            if open.iter().any(|one| one.age >= TIME) {
                return false;
            }
            open.iter_mut().for_each(|one| one.age += 1);
            return true;
        }
        let name = args[0].as_str().unwrap();
        let one = self.requests.get_mut(name).expect("one of the requests");
        let is_enabled = match action {
            "asks" => !one.is_open() && one.phase != "Whole",
            "piece_comes" | "fails" => one.phase == "Reads",
            "gets_room" => one.phase == "Waits",
            "is_whole" => one.phase == "Reads" && one.pieces > 0,
            "time_is_up" => one.is_open() && one.age >= TIME,
            "is_saved" => one.phase == "Whole",
            _ => panic!("{action} is no step"),
        };
        if !is_enabled {
            return false;
        }
        match action {
            "asks" => {
                *one = One::new("Reads");
                one.room = Room::Request(self.budget.share());
            }
            "piece_comes" => {
                one.takes_a_piece();
            }
            "gets_room" => return one.takes_a_piece(),
            "is_whole" => {
                one.phase = "Whole";
                one.age = 0;
            }
            "fails" if self.mistake == "keeps-the-room-of-a-failed-one" => {
                one.phase = "Failed";
                one.pieces = 0;
                one.age = 0;
            }
            "time_is_up" if one.phase == "Waits" => *one = One::new("NoRoom"),
            "fails" | "time_is_up" => *one = One::new("Failed"),
            _ => *one = One::new("Saved"),
        }
        true
    }
}

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_MEMORY_BUDGET";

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
    let mistake = std::env::var(SETUP).expect("what is wrong, or `right`");
    // Whoever waits has a time limit, and that needs a runtime.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let _inside = runtime.enter();
    let mut driven = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                let driven = driven.insert(Driven::start(&mistake));
                json!({ "state": driven.state() })
            }
            "step" => {
                let driven = driven.as_mut().expect("a reset");
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = driven.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": driven.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}
