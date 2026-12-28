//! Two jobs on one queue, through a handoff and back.

mod competition;
mod trace;

use std::collections::BTreeMap;
use std::process::Command;
use std::time::Duration;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_commit_trace::reader::{Checker, Reader, Recording, Verdict};
use bitmagnet_live_parity::oracle::GoProcess;
use serde::Deserialize;
use serde_json::{json, Value};

const MODEL: Reader = Reader {
    spec: "docs/dev/rust-rewrite/spec/both_workers.spock",
    model: "driven_handoff",
    fields: &[
        "mode",
        "admission",
        "moves",
        "status",
        "priority",
        "retries",
        "overdue",
        "torrents",
        "written",
        "go",
        "rust",
        "refused",
        "settled_by",
        "settles",
    ],
};

// When both jobs are due they have different ranks. Verify the signed
// priorities on every read before reducing them to the three model values.
fn rank(priority: i32) -> i32 {
    match priority.cmp(&20) {
        std::cmp::Ordering::Less => 0,
        std::cmp::Ordering::Equal => 1,
        std::cmp::Ordering::Greater => 2,
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    state: Value,
}

struct Walk<'a> {
    driver: &'a mut GoProcess,
    checker: &'a mut Checker,
    priorities: Vec<(&'static str, i32)>,
    trace: Recording,
    seen: Seen,
}

impl<'a> Walk<'a> {
    fn new(driver: &'a mut GoProcess, checker: &'a mut Checker) -> Self {
        Self {
            driver,
            checker,
            priorities: vec![],
            seen: Seen::nothing(),
            trace: Recording {
                lines: vec![],
                end: None,
            },
        }
    }

    fn observe(&mut self, request: Value) -> Result<Value, Refusal> {
        let Reply { mut state } = self.driver.ask(&request.to_string()).expect("both workers");
        let fields = state.as_object().expect("a state");
        assert_eq!(fields.len(), MODEL.fields.len());
        assert!(MODEL.fields.iter().all(|key| fields.contains_key(*key)));
        if state["priority"] != json!(self.priorities) {
            return Err(Refusal::new(
                "a priority changed on the queue",
                format!(
                    "after {request}, expected {:?}, saw {state}",
                    self.priorities
                ),
            ));
        }
        if request["op"] == "read" {
            let rows = &state["priority"];
            self.seen
                .mark(true, format!("first priority {}", rows[0][1]));
            self.seen
                .mark(true, format!("late priority {}", rows[1][1]));
        }
        for (pair, &(_, p)) in state["priority"]
            .as_array_mut()
            .expect("the observed pairs")
            .iter_mut()
            .zip(&self.priorities)
        {
            pair[1] = json!(rank(p));
        }
        Ok(state)
    }

    fn step(&mut self, action: &str, mut args: Value, held: Option<&str>) -> Result<(), Refusal> {
        let state = self.observe(json!({"op":"step","action":action,"args":args}))?;
        if action == "enqueue" {
            args[1] = json!(rank(self.priorities.last().expect("a new job").1));
        }
        if action == "go_polls" && state["go"] == json!(["j2"]) {
            self.seen
                .mark(state["mode"] == "Standby", "standby Go claimed");
            self.seen
                .mark(state["mode"] == "Active", "active Go claimed");
        }
        let line = json!({"action":action, "args":args, "state":state});
        self.trace.lines.push(line.to_string());
        // A finish would wait for a claim that might never come. Stop at
        // the first wrong poll, with the observed prefix and Spock's reason.
        let want = json!(held.as_slice());
        if (action == "go_polls" && state["go"] != want)
            || (action == "rust_polls" && state["rust"] != want)
        {
            let why = self
                .checker
                .refusal(&self.trace)
                .expect("a trace of the handoff");
            return Err(Refusal::new(
                format!("unexpected claim at {action}"),
                format!("expected {want}, saw {line}, Spock {why:?}"),
            ));
        }
        Ok(())
    }

    fn enqueue(&mut self, job: &'static str, p: i32, due: bool) -> Result<(), Refusal> {
        self.priorities.push((job, p));
        self.step("enqueue", json!([job, p, due, true]), None)
    }

    fn go(&mut self, job: Option<&str>) -> Result<(), Refusal> {
        self.step("go_polls", json!([]), job)
    }

    fn rust(&mut self, job: Option<&str>) -> Result<(), Refusal> {
        self.step("rust_polls", json!([]), job)
    }

    fn tick(&mut self) -> Result<(), Refusal> {
        self.step("tick", json!([]), None)
    }

    fn handoff(
        mut self,
        first: i32,
        late: i32,
        standby: bool,
    ) -> Result<(Seen, Recording), Refusal> {
        let initial = self.observe(json!({"op":"reset"}))?;
        self.trace.lines.push(json!({"state":initial}).to_string());

        // Go tries the first job. Once the retry is due, bounded Rust
        // must claim through 20, and leave anything higher until sole.
        self.enqueue("j1", first, false)?;
        self.go(None)?;
        self.rust(None)?;
        self.tick()?;
        self.go(Some("j1"))?;
        self.step("go_finishes", json!([false]), None)?;
        self.step("switch_go", json!(["Standby"]), None)?;
        self.rust(None)?;
        self.go(None)?;
        self.tick()?;
        self.go(None)?;
        let beside = rank(first) <= 1;
        self.rust(beside.then_some("j1"))?;
        if beside {
            self.step("rust_finishes", json!([true]), None)?;
        }
        self.step("switch_rust", json!(["Sole"]), None)?;
        if !beside {
            self.rust(Some("j1"))?;
            self.step("rust_finishes", json!([true]), None)?;
        }

        // Even a job old enough for standby must be left to sole Rust.
        self.step("switch_go", json!(["Off"]), None)?;
        self.enqueue("j2", late, true)?;
        for _ in 0..3 {
            self.tick()?;
        }
        self.go(None)?;
        self.rust(Some("j2"))?;
        self.step("rust_finishes", json!([false]), None)?;

        // On the way back the retry exceeds the bound. Give it to Go
        // after the full lag, or make Go active a tick earlier.
        self.step("switch_go", json!(["Standby"]), None)?;
        self.step("switch_rust", json!(["BesideGo"]), None)?;
        self.rust(None)?;
        self.tick()?;
        self.rust(None)?;
        self.tick()?;
        self.tick()?;
        self.go(None)?;
        if standby {
            self.tick()?;
        } else {
            self.step("switch_go", json!(["Active"]), None)?;
        }
        self.go(Some("j2"))?;
        self.step("go_finishes", json!([true]), None)?;
        if standby {
            self.step("switch_go", json!(["Active"]), None)?;
        }
        self.go(None)?;
        self.rust(None)?;

        let end = self.observe(json!({"op":"read"}))?;
        self.trace.end = Some(end.clone());
        let verdict = self.checker.read(&self.trace);
        if !matches!(verdict, Verdict::Conforms(_)) {
            return Err(Refusal::new(
                "outside the handoff model",
                format!("{verdict:?}"),
            ));
        }
        if end["written"] != json!(["j1", "j2"])
            || end["retries"] != json!([["j1", 1], ["j2", 1]])
            || end["status"] != json!([["j1", "Processed"], ["j2", "Processed"]])
            || end["settles"] != json!([["j1", 1], ["j2", 1]])
            || end["settled_by"] != json!([["j1", "Rust"], ["j2", "Go"]])
        {
            return Err(Refusal::new(
                "the two retries did not settle once each",
                end,
            ));
        }
        // A conforming prefix could end before the two empty polls.
        let lines = 36 + usize::from(!beside) + usize::from(standby);
        assert_eq!(self.trace.lines.len(), lines);
        trace::check(&self.trace)?;
        self.seen.mark(true, "replayed by Everystate");
        Ok((self.seen, self.trace))
    }
}

fn workers() -> GoProcess {
    GoProcess::spawn(
        Command::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docs/dev/rust-rewrite/spec/drive-both-workers.sh"
        ))
        .arg("priorities"),
    )
    .expect("start both workers")
}

#[test]
#[ignore = "needs POSTGRES_DSN, Go and the Rust worker"]
fn both_workers_observe_the_priority_bound_through_a_handoff() {
    const FIRST: [i32; 9] = [20, 21, 4, 10, 0, 19, -1, i32::MIN, i32::MAX];
    const LATE: [i32; 2] = [21, i32::MAX];
    let mut checker = MODEL.open().expect("the handoff model");
    let mut driver = workers();
    let config = Config::default()
        .name("priority_handoff")
        .seed(20_261_227)
        .tests(64)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let inputs = (
        gens::pick_from(FIRST.to_vec()),
        gens::pick_from(LATE.to_vec()),
        gens::bool(),
    );
    let mut examples = BTreeMap::new();
    let report = run(&config, inputs, |(first, late, standby)| {
        let (seen, recorded) =
            Walk::new(&mut driver, &mut checker).handoff(first, late, standby)?;
        if matches!(first, 20 | 21) {
            examples.entry(first).or_insert(recorded);
        }
        Ok(seen)
    });
    driver.finish().expect("the workers stopped and cleaned up");
    assert_seen(&report, FIRST.map(|p| (format!("first priority {p}"), 1)));
    assert_seen(&report, LATE.map(|p| (format!("late priority {p}"), 1)));
    assert_seen(
        &report,
        [
            ("active Go claimed", 1),
            ("standby Go claimed", 1),
            ("replayed by Everystate", 64),
        ],
    );
    trace::controls(&mut checker, &examples[&20], &examples[&21]);
}
