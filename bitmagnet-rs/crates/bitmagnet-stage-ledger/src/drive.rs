//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/stage_ledger.spock` with a real ledger.
//! `drive-stage-ledger.sh` starts it.

use std::collections::BTreeMap;
use std::io::{BufRead as _, Write as _};

use serde_json::{json, Value};

use super::*;

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_STAGE_LEDGER";

/// The first and the last reason. The others have to stay at 0.
const FIRST: usize = 0;
const LAST: usize = REASONS - 1;

struct Stage {
    ledger: Ledger,
    batches: BTreeMap<String, Entry>,
    /// Refuses the steps that end a stage, as the model does then.
    is_calm: bool,
    /// Breaks it on purpose.
    bug: Option<String>,
    /// How many batches with hashes ended in each way.
    ended: BTreeMap<&'static str, u32>,
    /// How many have to by which run, or most steps are empty ones.
    ends: Option<(u32, u64)>,
}

/// The ways in which a batch ends. The last is not up to who ends it: a side effect still ran.
const ENDS: [&str; 8] = [
    "LeftForFirst",
    "LeftForLast",
    "LeftForNoSuchReason",
    "WentOn",
    "GaveUp",
    "Dropped",
    "Panicked",
    "a side effect was dropped",
];

impl Stage {
    fn new(setup: &str) -> Self {
        let words = setup.split_whitespace();
        let mut words: BTreeMap<_, _> = words.filter_map(|word| word.split_once('=')).collect();
        let mut number = |name: &str| {
            let word = words.remove(name).expect("a number");
            word.parse().expect("a number above 0")
        };
        let (limit, size) = (number("limit"), number("size"));
        Self {
            ledger: Ledger::new(limit, size),
            batches: BTreeMap::new(),
            is_calm: words.remove("is") == Some("calm"),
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
            "has_waited" => {
                self.ledger.is_due();
                return true;
            }
            "task_ended" => {
                let has_panicked = args[0].as_bool().expect("whether it panicked");
                return !(self.is_calm && has_panicked) && self.ledger.task_ended(has_panicked);
            }
            "close" | "time_is_up" | "nobody_sends_any_more" => {
                if !self.is_calm {
                    match action {
                        "close" => self.ledger.close(),
                        "time_is_up" => self.ledger.time_is_up(),
                        _ => self.ledger.nobody_sends(),
                    }
                }
                return !self.is_calm;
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
            "leave" => {
                let items = args[1].as_u64().expect("a number of hashes");
                let reason = match args[2].as_str().expect("a reason") {
                    "First" => FIRST,
                    "Last" => LAST,
                    "NoSuchReason" => REASONS,
                    other => panic!("{other} is no reason"),
                };
                return self.ledger.leave(entry, items, reason);
            }
            "pass" => return self.ledger.pass(entry),
            "act" => entry.act(),
            "has_acted" => entry.has_acted(),
            "end" => {
                let entry = self.batches.remove(&name).expect("it is there");
                if forgets {
                    return true;
                }
                let how = match args[1].as_str().expect("how it ended") {
                    "LeftForFirst" => Ending::Left(FIRST),
                    "LeftForLast" => Ending::Left(LAST),
                    "LeftForNoSuchReason" => Ending::Left(REASONS),
                    "WentOn" => Ending::WentOn,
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
                        &ENDS[ENDS.len() - 1]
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
            went_on,
            left,
            unexplained,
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
        assert!(left[FIRST + 1..LAST].iter().all(|&items| items == 0));
        let (next, has_time) = self.ledger.turn();
        let says = match next {
            Next::Start => "Start".to_owned(),
            Next::Close => "Close".to_owned(),
            Next::Wait(wait) => what_it_hears(wait),
            Next::End(ended) => format!("End{ended:?}"),
        };
        json!({
            "batches": self.batches.keys().collect::<Vec<_>>(),
            "items": each(json!(0), |entry| json!(entry.items)),
            "waits": each(json!(0), |entry| json!(entry.waiting)),
            "acts": each(json!(false), |entry| json!(entry.acts)),
            "place": each(json!("Works"), |entry| json!(format!("{:?}", entry.place))),
            "is_closed": self.ledger.is_closed,
            "tasks": self.ledger.tasks,
            "nobody_sends": self.ledger.nobody_sends,
            "is_due": self.ledger.is_due,
            "is_time_up": !has_time,
            "has_panicked": self.ledger.has_panicked,
            "says": says,
            "free": free,
            "working": working,
            "held_back": held_back,
            "handing_on": handing_on,
            "works_ended": works_ended,
            "taken": taken,
            "filling": filling,
            "at_work": at_work,
            "worked": worked,
            "went_on": went_on,
            "left_for_first": left[FIRST],
            "left_for_last": left[LAST],
            "unexplained": unexplained,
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

/// The name of what the loop waits for, made of what its guards ask. So a wrong guard shows too.
fn what_it_hears(wait: Wait) -> String {
    let hears = [
        (wait.is_for_an_item(), "Item"),
        (wait.is_until_due(), "Due"),
        (wait.is_for_a_task(), "Task"),
    ];
    let names: Vec<_> = hears
        .iter()
        .filter(|(hears, _)| *hears)
        .map(|(_, name)| *name)
        .collect();
    names.join("Or")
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
    let setup = "limit=1 size=1 ends=2@3";
    let mut stage = Stage::new(setup);
    let batch = json!("A");
    let runs = |stage: &mut Stage, is_empty: bool, acts: bool, how: &str| {
        assert!(stage.step("take", &[]) && stage.step("start", std::slice::from_ref(&batch)));
        // Its hash leaves before the batch ends.
        let leaves = [batch.clone(), json!(1), json!("First")];
        assert!(!is_empty || stage.step("leave", &leaves));
        assert!(!acts || stage.step("act", std::slice::from_ref(&batch)));
        assert!(stage.step("end", &[batch.clone(), json!(how)]));
    };
    for how in &ENDS[..ENDS.len() - 1] {
        runs(&mut stage, false, false, how);
        runs(&mut stage, false, false, how);
        // These don't count.
        runs(&mut stage, true, true, how);
        runs(&mut stage, true, true, how);
    }
    runs(&mut stage, false, true, "Dropped");
    assert_eq!(stage.reset(setup, 2), Ok(()));
    let refused = stage.reset(setup, 3).unwrap_err();
    assert!(
        refused.contains(r#""a side effect was dropped": 1"#),
        "{refused}"
    );
    runs(&mut stage, false, true, "Dropped");
    assert_eq!(stage.reset(setup, 3), Ok(()));
}
