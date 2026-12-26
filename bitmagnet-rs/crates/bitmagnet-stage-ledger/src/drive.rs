//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/stage_ledger.spock` with a real ledger.
//! `drive-stage-ledger.sh` starts it.

use std::collections::BTreeMap;
use std::io::{BufRead as _, Write as _};

use serde_json::{json, Value};

use super::*;

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_STAGE_LEDGER";

struct Stage {
    ledger: Ledger,
    batches: BTreeMap<String, Entry>,
    /// Breaks it on purpose.
    bug: Option<String>,
    /// How many batches with hashes ended in each way.
    ended: BTreeMap<&'static str, u32>,
    /// How many have to by which run, or most steps are empty ones.
    ends: Option<(u32, u64)>,
}

/// The ways in which a batch ends. The last is not up to who ends it: a side effect still ran.
const ENDS: [&str; 5] = [
    "Worked",
    "GaveUp",
    "Dropped",
    "Panicked",
    "a side effect was dropped",
];

impl Stage {
    fn new(setup: &str) -> Self {
        let words = setup.split_whitespace();
        let mut words: BTreeMap<_, _> = words.filter_map(|word| word.split_once('=')).collect();
        let limit = words.remove("limit").expect("limit=N");
        Self {
            ledger: Ledger::new(limit.parse().expect("a limit")),
            batches: BTreeMap::new(),
            bug: words.remove("bug").map(str::to_owned),
            ended: ENDS.map(|how| (how, 0)).into(),
            ends: words.remove("ends").map(|ends| {
                let (least, run) = ends.split_once('@').expect("ends=N@RUN");
                (
                    least.parse().expect("a number"),
                    run.parse().expect("a run"),
                )
            }),
        }
    }

    /// A run starts with new books. What the runs before have reached stays.
    fn reset(&mut self, setup: &str, run: u64) -> Result<(), String> {
        let ended = std::mem::take(&mut self.ended);
        *self = Self {
            ended,
            ..Self::new(setup)
        };
        match self.ends {
            Some((least, by)) if by == run && self.ended.values().any(|count| *count < least) => {
                Err(format!(
                    "too few batches with hashes ended by run {run}: {:?}",
                    self.ended
                ))
            }
            _ => Ok(()),
        }
    }

    fn has_bug(&self, name: &str) -> bool {
        self.bug.as_deref() == Some(name)
    }

    /// Takes a step. `false` if the ledger refuses it, or if there is no batch to take
    /// it with.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        if self.has_bug("refuses-everything") {
            return false;
        }
        match action {
            "take" => {
                // What it says is the caller's business. The books have it either way.
                let _ = self.ledger.take();
                return true;
            }
            "close" => {
                self.ledger.close();
                return true;
            }
            _ => {}
        }
        let name = args[0].as_str().expect("a batch").to_owned();
        if action == "start" {
            if self.batches.contains_key(&name) {
                return false;
            }
            let entry = self.ledger.start();
            let started = entry.is_some();
            self.batches.extend(entry.map(|entry| (name, entry)));
            return started;
        }
        let forgets = self.has_bug("forgets-a-batch");
        let Some(entry) = self.batches.get_mut(&name) else {
            return false;
        };
        match action {
            "find" => self.ledger.find(entry),
            "hold_back" => self.ledger.hold_back(entry),
            "go_on" => self.ledger.go_on(entry),
            "only_hands_on" => self.ledger.only_hands_on(entry),
            "hand_on" => {
                let how = if args[1].as_bool().expect("whether it is taken") {
                    HandedOn::Taken
                } else {
                    HandedOn::Refused
                };
                return self.ledger.hand_on(entry, how);
            }
            "done" => {
                let items = args[1].as_u64().expect("a number of hashes");
                return self.ledger.done(entry, items);
            }
            "act" => entry.act(),
            "has_acted" => entry.has_acted(),
            "end" => {
                let entry = self.batches.remove(&name).expect("it is there");
                if forgets {
                    return true;
                }
                let how = match args[1].as_str().expect("how it ended") {
                    "Worked" => Ending::Worked,
                    "GaveUp" => Ending::GaveUp,
                    "Dropped" => Ending::Dropped,
                    "Panicked" => Ending::Panicked,
                    other => panic!("{other} is no ending"),
                };
                if entry.items() > 0 {
                    let as_said = ENDS.iter().find(|end| args[1] == **end);
                    let sure = !entry.acts || how == Ending::Panicked;
                    let end = if sure {
                        as_said.expect("a way to end")
                    } else {
                        &ENDS[4]
                    };
                    *self.ended.get_mut(end).expect("it is one of them") += 1;
                }
                self.ledger.end(entry, how);
            }
            other => panic!("{other} is no action"),
        }
        true
    }

    /// The state of the model, in its words.
    fn state(&self) -> Value {
        let each = |none: Value, value: fn(&Entry) -> Value| {
            ["A", "B", "C"]
                .map(|name| json!([name, self.batches.get(name).map_or(none.clone(), value)]))
                .to_vec()
        };
        // Named one by one, so that a new number has to be thought of here.
        let Counts {
            free,
            working,
            held_back,
            handing_on,
            works_ended,
            taken,
            filling,
            at_work,
            worked,
            gave_up,
            dropped,
            unsure,
            failed,
            queue_dropped,
            found,
            waiting,
            handed_on,
            refused,
            results_dropped,
            acts_dropped,
        } = self.ledger.counts();
        json!({
            "batches": self.batches.keys().collect::<Vec<_>>(),
            "items": each(json!(0), |entry| json!(entry.items)),
            "waits": each(json!(0), |entry| json!(entry.waiting)),
            "acts": each(json!(false), |entry| json!(entry.acts)),
            "place": each(json!("Works"), |entry| json!(format!("{:?}", entry.place))),
            "is_closed": self.ledger.is_closed,
            "free": free,
            "working": working,
            "held_back": held_back,
            "handing_on": handing_on,
            "works_ended": works_ended,
            "taken": taken,
            "filling": filling,
            "at_work": at_work,
            "worked": worked,
            "gave_up": gave_up,
            "dropped": dropped,
            "unsure": unsure,
            "failed": failed,
            "queue_dropped": queue_dropped,
            "found": found,
            "waiting": waiting,
            "handed_on": handed_on,
            "refused": refused,
            "results_dropped": results_dropped,
            "acts_dropped": acts_dropped,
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
    let setup = std::env::var(SETUP).expect("the model's constants");
    let mut stage = Stage::new(&setup);
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                // Spock does not look at how a driver ends, so it has to say this in a run.
                match stage.reset(&setup, request["run"].as_u64().expect("a run")) {
                    Ok(()) => json!({ "state": stage.state() }),
                    Err(error) => json!({ "error": error }),
                }
            }
            "step" => {
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = stage.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": stage.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}

/// What `ends` is for: a driver that ends batches without hashes, or not in each way, is refused.
#[test]
fn a_driver_whose_batches_end_empty_is_refused() {
    let setup = "limit=1 ends=2@3";
    let mut stage = Stage::new(setup);
    let runs = |stage: &mut Stage, hashes: usize, acts: bool, how: &str| {
        let taken = (0..hashes).all(|_| stage.step("take", &[]));
        assert!(taken && stage.step("start", &[json!("A")]));
        assert!(!acts || stage.step("act", &[json!("A")]));
        assert!(stage.step("end", &[json!("A"), json!(how)]));
    };
    for how in ["Worked", "GaveUp", "Dropped", "Panicked"] {
        runs(&mut stage, 1, false, how);
        runs(&mut stage, 1, false, how);
        // These have no hashes, so they don't count.
        runs(&mut stage, 0, true, how);
        runs(&mut stage, 0, true, how);
    }
    runs(&mut stage, 1, true, "Dropped");
    assert_eq!(stage.reset(setup, 2), Ok(()));
    let refused = stage.reset(setup, 3).unwrap_err();
    assert!(
        refused.contains(r#""a side effect was dropped": 1"#),
        "{refused}"
    );
    runs(&mut stage, 1, true, "Dropped");
    assert_eq!(stage.reset(setup, 3), Ok(()));
}
