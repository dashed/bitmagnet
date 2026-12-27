//! Two jobs due together. Observe the actual lock before allowing the handler to run.

use std::{path::Path, time::Duration};

use bitmagnet_campaign::{assert_seen, everystate::Model, prelude::*, run, Refusal, Seen};
use bitmagnet_commit_trace::reader::{Reason, Recording, Verdict};
use serde_json::{json, Value};

use super::{workers, Walk, MODEL};

const JOBS: [&str; 2] = ["j1", "j2"];

// Start the chart with both jobs due. The columns in the recording are in ID
// order. Project them to lower and higher priority, also for the actual locks.
fn replay(lines: &[String], lower: usize) -> Result<(), Refusal> {
    let events: Vec<_> = lines
        .iter()
        .enumerate()
        .map(|(seen, line)| {
            let step: Value = serde_json::from_str(line).expect("a handoff step");
            let s = &step["state"];
            let held = |side: &str| match s[side].as_array().expect("observed locks").as_slice() {
                [] => 0,
                [id] if id == JOBS[lower] => 1,
                [id] if id == JOBS[1 - lower] => 2,
                other => panic!("unexpected locks {other:?}"),
            };
            assert_eq!(s["priority"][lower][1], 0);
            let mut event = json!({"state":{
                "parity":seen%2, "mode":s["mode"], "admission":s["admission"], "moves":s["moves"],
                "low":s["status"][lower][1], "high":s["status"][1-lower][1],
                "rank":s["priority"][1-lower][1], "rust":held("rust"), "go":held("go"),
                "written":s["written"].as_array().expect("content rows").len()
            }});
            if seen > 0 {
                let action = match step["action"]
                    .as_str()
                    .expect("a step after the pair is due")
                {
                    "switch_go" => "ChangeGo",
                    "switch_rust" => "ChangeRust",
                    "rust_polls" => "RustPoll",
                    "go_polls" => "GoPoll",
                    "rust_finishes" => "RustFinish",
                    "go_finishes" => "GoFinish",
                    other => panic!("unexpected step {other}"),
                };
                event["action"] = json!(action);
                if matches!(action, "ChangeGo" | "ChangeRust") {
                    event["params"] = step["args"].clone();
                }
            }
            event
        })
        .collect();
    Model {
        name: "competing",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/competing_jobs/Competing.tla"),
        config: "INIT Init\nNEXT Next\nCONSTANTS\n    Guarded = TRUE\n    BoundWhenSole = FALSE\nINVARIANT Safe\n".into(),
        files: Vec::new(),
        hidden: 0,
    }
    .allows(&events)
}

impl Walk<'_> {
    fn alone(&mut self, sole: bool) -> Result<(), Refusal> {
        if sole {
            self.step("switch_rust", json!(["Sole"]), None)?;
            self.step("switch_go", json!(["Off"]), None)
        } else {
            self.step("switch_go", json!(["Active"]), None)?;
            self.step("switch_rust", json!(["BesideGo"]), None)
        }
    }

    fn compete(
        mut self,
        sample: usize,
        low: i32,
        high: i32,
        lower: usize,
        retry: bool,
        sole: bool,
    ) -> Result<Seen, Refusal> {
        let initial = self.observe(json!({"op":"reset"}))?;
        self.trace.lines.push(json!({"state":initial}).to_string());
        for (i, id) in JOBS.into_iter().enumerate() {
            self.enqueue(
                id,
                if i == lower { low } else { high },
                !retry || i == lower,
            )?;
        }
        if retry {
            // Go fails the lower job while the higher one is still scheduled.
            self.go(Some(JOBS[lower]))?;
            self.step("go_finishes", json!([false]), None)?;
            self.tick()?;
        }
        let start = self.trace.lines.len() - 1;
        if sole {
            self.alone(true)?;
        }
        // Pending beats retry, but only among jobs this worker can take.
        let higher_wins = retry && (sole || high == 20);
        let first = lower ^ usize::from(higher_wins);
        let poll = self.trace.lines.len();
        self.rust(Some(JOBS[first]))?;
        self.step("rust_finishes", json!([true]), None)?;

        // Change ownership between the two finishes. A shared worker must
        // explicitly pass over the remaining high job, including on rollback.
        let over = high > 20 && !higher_wins;
        if over && !sole {
            self.rust(None)?;
        }
        self.alone(!sole)?;
        let other = JOBS[1 - first];
        let to_go = over && sole;
        if to_go {
            self.rust(None)?;
            self.go(Some(other))?;
            self.step("go_finishes", json!([true]), None)?;
        } else {
            self.rust(Some(other))?;
            self.step("rust_finishes", json!([true]), None)?;
        }
        if !sole {
            self.alone(false)?;
        }
        self.go(None)?;
        self.rust(None)?;
        let end = self.observe(json!({"op":"read"}))?;
        self.trace.end = Some(end.clone());
        let verdict = self.checker.read(&self.trace);
        if !matches!(verdict, Verdict::Conforms(_)) {
            return Err(Refusal::new(
                "outside the competing job model",
                format!("{verdict:?}"),
            ));
        }
        if end["written"] != json!(JOBS)
            || end["settles"] != json!([["j1", 1], ["j2", 1]])
            || end["status"] != json!([["j1", "Processed"], ["j2", "Processed"]])
            || end["settled_by"]
                != json!(JOBS.map(|id| (id, if to_go && id == other { "Go" } else { "Rust" })))
            || end["retries"] != json!(JOBS.map(|id| (id, usize::from(retry && id == JOBS[lower]))))
        {
            return Err(Refusal::new("both competitors must settle once", end));
        }
        assert_eq!(self.trace.lines.len() - start, 11 + usize::from(over));
        replay(&self.trace.lines[start..], lower)?;

        // Wrong job and no progress. Both readers must refuse the leading
        // lock at this exact poll, without a subsequent finish to help them.
        let picked: Value =
            serde_json::from_str(&self.trace.lines[poll]).expect("the leading poll");
        for wrong in [json!([other]), json!([])] {
            let mut prefix = Recording {
                lines: self.trace.lines[..=poll].to_vec(),
                end: None,
            };
            let mut changed = picked.clone();
            assert_ne!(changed["state"]["rust"], wrong);
            changed["state"]["rust"] = wrong;
            prefix.lines[poll] = changed.to_string();
            assert_eq!(
                self.checker.refusal(&prefix).expect("a readable poll"),
                Some(((poll + 1) as u32, Reason::fields(["rust"])))
            );
            let why = replay(&prefix.lines[start..], lower).expect_err("wrong leading job");
            let n = poll - start + 1;
            assert_eq!(why.reason(), "the model refuses RustPoll");
            assert!(
                why.shown()
                    .contains(&format!("line {n} (observation {n} of {n})")),
                "{why}"
            );
        }

        // Raw priorities were checked at every step before ranking. Keep
        // them with the observed decision for comparison with Lean.
        let s = &picked["state"];
        println!(
            "competing {}",
            json!({"sample":sample,"priorities":self.priorities,"poll":s})
        );
        let mut seen = Seen::nothing();
        seen.mark(true, "replayed and both wrong polls refused");
        seen.mark(s["status"][lower][1] == "Pending", "both pending");
        seen.mark(
            s["status"][lower][1] == "Retry" && s["rust"] == json!([JOBS[lower]]),
            "shared takes retry",
        );
        seen.mark(
            s["rust"] == json!([JOBS[1 - lower]]) && high == 20,
            "pending at the bound wins",
        );
        seen.mark(
            s["rust"] == json!([JOBS[1 - lower]]) && high > 20,
            "sole takes above bound first",
        );
        seen.mark(
            end["settled_by"][1 - first][1] == "Go",
            "Go takes remaining job",
        );
        seen.mark(low == i32::MIN, "minimum signed priority");
        seen.mark(high == i32::MAX, "maximum signed priority");
        Ok(seen)
    }
}

#[test]
#[ignore = "needs POSTGRES_DSN, Go and the Rust worker"]
fn two_due_jobs_compete_through_a_handoff() {
    let mut checker = MODEL.open().expect("the handoff model");
    let mut driver = workers();
    let config = Config::default()
        .name("competing_jobs")
        .seed(20_261_227)
        .tests(64)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let inputs = (
        gens::pick_from(vec![19, 0, -1, i32::MIN]),
        gens::pick_from(vec![20, 21, i32::MAX]),
        (gens::bool(), gens::bool(), gens::bool()),
    );
    // Generated inputs can repeat. Number each observation before running the case.
    let mut sample = 0;
    let report = run(&config, inputs, |(low, high, (reverse, retry, sole))| {
        sample += 1;
        Walk::new(&mut driver, &mut checker).compete(
            sample,
            low,
            high,
            usize::from(reverse),
            retry,
            sole,
        )
    });
    driver.finish().expect("the workers stopped and cleaned up");
    assert_seen(
        &report,
        [
            ("replayed and both wrong polls refused", 64),
            ("both pending", 1),
            ("shared takes retry", 1),
            ("pending at the bound wins", 1),
            ("sole takes above bound first", 1),
            ("Go takes remaining job", 1),
            ("minimum signed priority", 1),
            ("maximum signed priority", 1),
        ],
    );
}
