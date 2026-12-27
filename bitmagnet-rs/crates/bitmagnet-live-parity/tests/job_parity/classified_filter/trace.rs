//! Replay exactly the observed actions. Each hash has separate membership
//! observations for the torrent table and the filter. Losing a row and
//! losing a mark must not cancel one another out.

use std::path::Path;

use bitmagnet_campaign::{everystate::Model, Refusal};
use bitmagnet_commit_trace::reader::{Checker, Reason, Recording, Verdict};
use serde_json::{json, Value};

pub(super) fn member(state: &Value, field: &str, name: &str) -> Value {
    state[field]
        .as_array()
        .expect("processes")
        .iter()
        .find(|pair| pair[0] == name)
        .expect("a process")[1]
        .clone()
}

fn observed(seen: usize, line: &str, [seed, ordinary, held]: [u8; 3]) -> Value {
    let line: Value = serde_json::from_str(line).expect("a shared-filter observation");
    let state = &line["state"];
    let row = |id| {
        let has = |name: &str| state[name].as_array().expect("hashes").contains(&json!(id));
        match (has("there"), has("filter")) {
            (true, false) => "Live",
            (false, true) => "Blocked",
            (false, false) => "Gone",
            (true, true) => "Both",
        }
    };
    let mut event = json!({"state":{
        "seen":seen,"seed":row(seed),"ordinary":row(ordinary),"held":row(held),
        "manager":member(state,"at","go"),"classified":member(state,"at","rust"),
        "denied":state["refused"]==held,"failed":member(state,"failed","rust")==json!([held])
    }});
    if seen == 0 {
        assert!(line.get("action").is_none());
        return event;
    }
    let args = &line["args"];
    let action = match line["action"].as_str().expect("an action") {
        "begin" if args == &json!(["go", [seed]]) => "Warm",
        "begin" if args == &json!(["go", [ordinary]]) => "BeginGo",
        "begin" if args == &json!(["rust", [held]]) && state["refused"] == held => "Decline",
        "begin" if args == &json!(["rust", [held]]) => "BeginClassified",
        "commit" if args == &json!(["go"]) && seen == 2 => "PublishSeed",
        "commit" if args == &json!(["go"]) => "CommitGo",
        "commit" if args == &json!(["rust"]) => "CommitClassified",
        "refuse" if args == &json!([held]) => "Refuse",
        "refuse_ends" if args == &json!([]) => "Allow",
        other => panic!("unmapped {other} with {args}"),
    };
    event["action"] = json!(action);
    event
}

pub(super) fn check(trace: &Recording, ids: [u8; 3]) -> Result<(), Refusal> {
    let events: Vec<_> = trace
        .lines
        .iter()
        .enumerate()
        .map(|(seen, line)| observed(seen, line, ids))
        .collect();
    Model {
        name: "classified-filter",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/classified_filter/SharedFilter.tla"),
        config:
            "INIT Init\nNEXT Next\nCONSTANTS\n    ReadsEarly = FALSE\n    NeverPublishes = FALSE\n"
                .into(),
        files: Vec::new(),
        hidden: 0,
    }
    .allows(&events)?;
    if trace.end.is_some() {
        assert_eq!(events.len(), 10);
        // Conformance/AfterWait.lean takes these same observed states.
        println!("filter observations {}", Value::Array(events));
    }
    Ok(())
}

pub(super) fn controls(checker: &mut Checker, run: &Recording, ids: [u8; 3]) {
    let [seed, _, held] = ids;
    let mut lost_first = [seed, held];
    lost_first.sort_unstable();
    for (n, field, wrong, action) in [
        (5, "failed", json!([["go", []], ["rust", []]]), "Decline"),
        (
            8,
            "at",
            json!([["go", "ToCommit"], ["rust", "ToCommit"]]),
            "BeginClassified",
        ),
        (9, "filter", json!([seed]), "CommitGo"),
        (10, "filter", json!(lost_first), "CommitClassified"),
        (10, "there", json!([held]), "CommitClassified"),
    ] {
        let mut prefix = Recording {
            lines: run.lines[..n].to_vec(),
            end: None,
        };
        let last = &mut prefix.lines[n - 1];
        let mut step: Value = serde_json::from_str(last).expect("a recorded action");
        assert_ne!(step["state"][field], wrong);
        step["state"][field] = wrong;
        *last = step.to_string();
        let refusal = checker.refusal(&prefix).expect("a readable trace");
        assert_eq!(refusal, Some((n as u32, Reason::fields([field]))));
        let why = check(&prefix, ids).expect_err("Everystate accepted a wrong observation");
        assert_eq!(why.reason(), format!("the model refuses {action}"));
        assert!(
            why.shown()
                .contains(&format!("line {n} (observation {n} of {n})")),
            "{why}"
        );
    }
    let mut late = run.clone();
    late.end.as_mut().expect("a reread")["there"] = json!([held]);
    assert!(matches!(checker.read(&late), Verdict::EndsElsewhere { .. }));
}
