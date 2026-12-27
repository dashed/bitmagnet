//! Two processes on the original shared_filter driver. In this campaign
//! the model's immediate writer (rust) is Go's WithClassifiedDeletion.
//! The buffered writer (go) is its ordinary manager. Rust still observes
//! the filter and PostgreSQL independently of either process.

mod trace;

use std::process::Command;
use std::time::Duration;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_commit_trace::reader::{Checker, Reader, Recording, Verdict};
use bitmagnet_live_parity::oracle::GoProcess;
use serde::Deserialize;
use serde_json::{json, Value};

const MODEL: Reader = Reader {
    spec: "docs/dev/rust-rewrite/spec/shared_filter.spock",
    model: "shared_filter",
    fields: &[
        "there", "filter", "at", "wants", "holds", "written", "refused", "failed", "owed", "skips",
        "faults", "returned",
    ],
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    outcome: String,
    state: Value,
}

fn observe(driver: &mut GoProcess, request: Value) -> Value {
    let Reply { outcome, state } = driver.ask(&request.to_string()).expect("shared filter");
    assert_eq!(outcome, "took", "request {request}");
    let fields = state.as_object().expect("a state");
    assert_eq!(fields.len(), MODEL.fields.len());
    assert!(MODEL.fields.iter().all(|field| fields.contains_key(*field)));
    state
}

fn history(
    driver: &mut GoProcess,
    checker: &mut Checker,
    ids: [u8; 3],
    classified_first: bool,
) -> Result<Recording, Refusal> {
    let [seed, ordinary, held] = ids;
    let (a, b) = if classified_first {
        (("rust", held), ("go", ordinary))
    } else {
        (("go", ordinary), ("rust", held))
    };
    let initial = observe(driver, json!({"op":"reset"}));
    let mut trace = Recording {
        lines: vec![json!({"state":initial}).to_string()],
        end: None,
    };
    for (action, args) in [
        ("begin", json!(["go", [seed]])),
        ("commit", json!(["go"])),
        ("refuse", json!([held])),
        ("begin", json!(["rust", [held]])),
        ("refuse_ends", json!([])),
        ("begin", json!([a.0, [a.1]])),
        ("begin", json!([b.0, [b.1]])),
        ("commit", json!([a.0])),
        ("commit", json!([b.0])),
    ] {
        let state = observe(driver, json!({"op":"step","action":action,"args":args}));
        trace
            .lines
            .push(json!({"action":action,"args":args,"state":state}).to_string());
        // Do not release a commit that a failed or absent writer never reached.
        let expected = match trace.lines.len() {
            2 => Some(("go", "ToCommit")),
            5 => Some(("rust", "Idle")),
            7 => Some((a.0, "ToCommit")),
            8 => Some((b.0, "ForTheFilter")),
            9 => Some((b.0, "ToCommit")),
            _ => None,
        };
        if let Some((name, phase)) = expected {
            if trace::member(&state, "at", name) != phase {
                return Err(Refusal::new(
                    "a writer missed its turn",
                    format!("line {} {state}", trace.lines.len()),
                ));
            }
        }
        if trace.lines.len() == 5 && trace::member(&state, "failed", "rust") != json!([held]) {
            return Err(Refusal::new(
                "the classified deletion ignored a refusal",
                state,
            ));
        }
    }
    let end = observe(driver, json!({"op":"step","action":"read","args":[]}));
    trace.end = Some(end.clone());
    let spock = checker.read(&trace);
    let native = trace::check(&trace, ids);
    if !matches!(spock, Verdict::Conforms(_)) || native.is_err() {
        return Err(Refusal::new(
            "outside the shared filter model",
            format!("Spock {spock:?}, Everystate {native:?}"),
        ));
    }
    if end["there"] != json!([]) || end["filter"] != json!([0, 1, 2]) {
        return Err(Refusal::new("the three deletions did not finish", end));
    }
    Ok(trace)
}

#[test]
#[ignore = "needs POSTGRES_DSN, Go, jq and Everystate"]
fn the_classified_writer_and_the_manager_keep_each_others_marks() {
    let mut checker = MODEL.open().expect("shared_filter");
    let mut driver = GoProcess::spawn(
        Command::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docs/dev/rust-rewrite/spec/drive-shared-filter.sh"
        ))
        .arg("classified"),
    )
    .expect("start the two Go writers and Rust observer");
    let config = Config::default()
        .name("classified_filter")
        .seed(20_261_227)
        .tests(4)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let inputs = gens::pick_from(vec![
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ]);
    let mut example = None;
    let report = run(&config, inputs, |ids| {
        let mut seen = Seen::nothing();
        for first in [false, true] {
            let recording = history(&mut driver, &mut checker, ids, first)?;
            seen.mark(
                true,
                if first {
                    "the manager waited"
                } else {
                    "the classified writer waited"
                },
            );
            seen.mark(true, "retried a refused deletion");
            seen.mark(true, "replayed by Everystate and Spock");
            if !first && example.is_none() {
                example = Some((recording, ids));
            }
        }
        Ok(seen)
    });
    driver.finish().expect("the driver dropped its copy");
    assert_seen(
        &report,
        [
            ("the classified writer waited", 4),
            ("the manager waited", 4),
            ("retried a refused deletion", 4),
            ("replayed by Everystate and Spock", 4),
        ],
    );
    let (recording, ids) = example.expect("a completed history");
    trace::controls(&mut checker, &recording, ids);
}
