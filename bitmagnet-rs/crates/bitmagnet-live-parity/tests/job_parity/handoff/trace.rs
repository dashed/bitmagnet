//! Replay Spock's observations in Everystate. No step is inferred between two rows.

use std::path::Path;

use bitmagnet_campaign::{everystate::Model, Refusal};
use bitmagnet_commit_trace::reader::{Checker, Reason, Recording};
use serde_json::{json, Value};

fn observed(seen: usize, line: &str) -> Value {
    let line: Value = serde_json::from_str(line).expect("a handoff step");
    let state = &line["state"];
    let rows = |name: &str| state[name].as_array().expect("observed rows").as_slice();
    let job = rows("priority").len();
    // Only the most recently enqueued job can still be waiting. Look up its
    // columns by ID. A settled earlier job still contributes to the totals.
    let id = rows("priority").last().map(|pair| &pair[0]);
    let column = |name: &str, absent: Value| {
        rows(name)
            .iter()
            .find(|pair| Some(&pair[0]) == id)
            .map_or(absent, |pair| pair[1].clone())
    };
    let holder = match (rows("go"), rows("rust")) {
        ([], []) => "None",
        ([j], []) if Some(j) == id => "Go",
        ([], [j]) if Some(j) == id => "Rust",
        _ => panic!("a lock outside the serial handoff: {state}"),
    };
    let finishes: u64 = rows("settles")
        .iter()
        .map(|pair| pair[1].as_u64().expect("settlements"))
        .sum();
    let mut event = json!({"state":{
        "seen":seen, "mode":state["mode"], "admission":state["admission"],
        "moves":state["moves"], "job":job, "rank":column("priority", json!(0)),
        "phase":column("status", json!("Absent")), "age":column("overdue", json!(0)),
        "holder":holder, "retries":column("retries", json!(0)),
        "by":column("settled_by", json!("None")), "finishes":finishes,
        "files":rows("written").len()
    }});
    if seen == 0 {
        assert!(line.get("action").is_none());
        return event;
    }
    let args = &line["args"];
    let action = match line["action"].as_str().expect("an action") {
        "enqueue" => {
            assert_eq!(Some(&args[0]), id);
            assert_eq!(args[3], json!(true), "one torrent per job");
            event["params"] = json!([job, args[1], args[2]]);
            "Submit"
        }
        "go_polls" => "GoPoll",
        "rust_polls" => "RustPoll",
        "go_finishes" => "GoFinish",
        "rust_finishes" => "RustFinish",
        "tick" => "Tick",
        "switch_go" => "ChangeGo",
        "switch_rust" => "ChangeRust",
        other => panic!("unmapped handoff action {other}"),
    };
    event["action"] = json!(action);
    if action != "Submit" && !args.as_array().expect("arguments").is_empty() {
        event["params"] = args.clone();
    }
    event
}

pub(super) fn check(trace: &Recording) -> Result<(), Refusal> {
    let run: Vec<_> = trace
        .lines
        .iter()
        .enumerate()
        .map(|(i, line)| observed(i, line))
        .collect();
    if trace.end.is_some() {
        let n = run.len();
        assert_eq!(run[n - 2]["action"], "GoPoll");
        assert_eq!(run[n - 1]["action"], "RustPoll");
    }
    Model {
        name: "priority-handoff",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/priority_handoff/PriorityHandoff.tla"),
        config: "INIT Init\nNEXT Next\n".into(),
        files: Vec::new(),
        hidden: 0,
    }
    .allows(&run)
}

// Change one field of a real run. Each checker has to refuse that very step,
// even if an earlier poll with the same name was allowed.
pub(super) fn controls(checker: &mut Checker, at: &Recording, over: &Recording) {
    for (trace, n, field, wrong, action) in [
        (at, 6, "go", json!([]), "GoPoll"),
        (at, 9, "rust", json!(["j1"]), "RustPoll"),
        (at, 13, "rust", json!([]), "RustPoll"),
        (over, 13, "rust", json!(["j1"]), "RustPoll"),
        (over, 15, "rust", json!([]), "RustPoll"),
        (at, 21, "go", json!(["j2"]), "GoPoll"),
        (at, 22, "rust", json!([]), "RustPoll"),
        (at, 28, "rust", json!(["j2"]), "RustPoll"),
        (at, 31, "go", json!(["j2"]), "GoPoll"),
        (
            at,
            34,
            "settled_by",
            json!([["j1", "Rust"], ["j2", "Rust"]]),
            "GoFinish",
        ),
    ] {
        let mut prefix = Recording {
            lines: trace.lines[..n].to_vec(),
            end: None,
        };
        let last = &mut prefix.lines[n - 1];
        let mut step: Value = serde_json::from_str(last).expect("a handoff step");
        assert_ne!(step["state"][field], wrong);
        step["state"][field] = wrong;
        *last = step.to_string();
        let refusal = checker.refusal(&prefix).expect("a readable trace");
        assert_eq!(refusal, Some((n as u32, Reason::fields([field]))));
        let why = check(&prefix).expect_err("Everystate accepted a wrong observation");
        assert_eq!(why.reason(), format!("the model refuses {action}"));
        assert!(
            why.shown()
                .contains(&format!("line {n} (observation {n} of {n})")),
            "{why}"
        );
    }
}
