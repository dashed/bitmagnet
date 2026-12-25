//! The reader's verdicts, on traces written by hand. No database is needed.

use bitmagnet_commit_trace::process_torrent::{COMMITS, UNOBSERVED};
use bitmagnet_commit_trace::reader::{
    Campaign, Expected, Reader, Reason, Recording, Refusal, Verdict,
};
use serde_json::{json, Value};

/// One good torrent, queued, filed and settled.
fn good() -> Vec<Value> {
    let state = |active: Value, persisted: Value, rows: Value| json!({"active": active, "deleted": [], "failed": [], "misfiled": [], "persisted": persisted, "rows": rows});
    let waiting = json!([[["local"], 0]]);
    let row = |became: &str| json!([[["local"], [became]]]);
    let mut first = state(json!([]), json!([]), json!([]));
    first["kind[local]"] = json!("Good");
    let settled = state(json!([]), json!(["local"]), row("Processed"));
    let mut polled = settled.clone();
    polled["blocked"] = json!([]);
    vec![
        json!({ "state": first }),
        json!({"action": "enqueue", "args": [["local"]],
               "state": state(waiting.clone(), json!([]), row("Active"))}),
        json!({"action": "persist", "args": [],
               "state": state(waiting, json!(["local"]), row("Active"))}),
        json!({"action": "settle", "args": [], "state": settled}),
        json!({"action": "polled", "args": [], "state": polled}),
    ]
}

fn recording(lines: &[Value]) -> Recording {
    let mut end = good().pop().expect("a line")["state"].take();
    end.as_object_mut()
        .expect("a state")
        .retain(|field, _| COMMITS.fields.contains(&field.as_str()));
    Recording {
        lines: lines.iter().map(Value::to_string).collect(),
        end: Some(end),
    }
}

/// A verdict without Spock's report, which says how long it took.
fn gist(verdict: &Verdict) -> String {
    match verdict {
        Verdict::Refused(refusal) => format!("{} {:?}", refusal.line, refusal.reason),
        other => format!("{other:?}"),
    }
}

fn read(lines: &[Value]) -> Verdict {
    let verdict = COMMITS.read(&recording(lines));
    // The model that is compiled once says the same, also after another run.
    let mut checker = COMMITS.open().expect("the model");
    for lines in [&good()[..], lines] {
        let again = checker.read(&recording(lines));
        if lines == good() {
            assert!(matches!(again, Verdict::Conforms(_)), "{again}");
        } else {
            assert_eq!(gist(&again), gist(&verdict));
        }
        let refusal = checker.refusal(&recording(lines));
        match again {
            Verdict::Conforms(_) => assert_eq!(refusal, Ok(None)),
            Verdict::Refused(Refusal { line, reason, .. }) => {
                assert_eq!(refusal, Ok(Some((line, reason))));
            }
            other => assert!(refusal.is_err(), "{refusal:?}, but {other}"),
        }
    }
    verdict
}

#[track_caller]
fn refused(lines: &[Value], line: u32, reason: Reason) {
    match read(lines) {
        Verdict::Refused(refusal) => {
            assert_eq!(
                (refusal.line, &refusal.reason),
                (line, &reason),
                "{}",
                refusal.report
            );
        }
        other => panic!("{other}"),
    }
}

#[test]
fn a_good_run_conforms() {
    let mut campaign = Campaign::default();
    campaign.add("good", &read(&good()));
    campaign.finish(&Expected {
        seen: &["enqueue", "persist", "polled", "settle"],
        inferred: &["classify"],
        not_taken: &[
            "carve",
            "change",
            "crash",
            "fail_to_persist",
            "insert_owed",
            "leave",
            "publish",
            "publish_nothing",
            "refused_write",
            "reject",
            "split_or_fail",
        ],
        unobserved: UNOBSERVED,
    });
}

#[test]
fn each_refusal_has_its_own_reason() {
    // A settle with no job claimed.
    let mut lines = good();
    lines.remove(2);
    refused(&lines, 3, Reason::NotEnabled);
    // A job of another torrent than the one that was queued.
    let mut lines = good();
    lines[1]["args"] = json!([["found"]]);
    refused(&lines, 2, Reason::Arguments);
    // A row that is gone, where one that was settled should be.
    let mut lines = good();
    lines[3]["state"]["rows"] = json!([[["local"], ["Missing"]]]);
    refused(&lines, 4, Reason::fields(["rows"]));
    // A hash that is blocked although its torrent is still there.
    let mut lines = good();
    lines[4]["state"]["blocked"] = json!(["local"]);
    refused(&lines, 5, Reason::fields(["blocked"]));
    // A commit that is no step, and changes nothing that the model knows of.
    let mut lines = good();
    let mut extra = lines[4].clone();
    extra
        .as_object_mut()
        .expect("a line")
        .retain(|key, _| key == "state");
    lines.push(extra);
    refused(&lines, 6, Reason::Unexplained);
}

#[test]
fn a_run_that_stops_early_ends_elsewhere() {
    let lines = good();
    for kept in 1..=3 {
        let verdict = read(&lines[..kept]);
        assert!(
            matches!(verdict, Verdict::EndsElsewhere { .. }),
            "{kept} lines: {verdict}"
        );
    }
    let undecided = Recording {
        end: None,
        ..recording(&lines)
    };
    assert!(matches!(COMMITS.read(&undecided), Verdict::Undecided));
}

#[test]
fn what_is_no_trace_is_not_refused() {
    let spoilt = |change: fn(&mut Value)| {
        let mut lines = good();
        change(&mut lines[2]);
        read(&lines)
    };
    for verdict in [
        spoilt(|line| line["state"]["persisted"] = json!(["nobody"])),
        spoilt(|line| line["state"]["active"] = json!([[["local"], "none"]])),
        spoilt(|line| line["state"]["lost"] = json!([])),
        spoilt(|line| line["state"]["failed"] = Value::Null),
        spoilt(|line| line["args"] = json!(["local"])),
        spoilt(|line| *line = json!("persist")),
    ] {
        assert!(
            matches!(verdict, Verdict::Malformed { line: Some(3), .. }),
            "{verdict}"
        );
    }
    assert!(matches!(read(&[]), Verdict::Malformed { .. }));
    let mut text = recording(&good());
    text.lines[2].truncate(20);
    assert!(matches!(
        COMMITS.read(&text),
        Verdict::Malformed { line: Some(3), .. }
    ));
}

#[test]
fn a_model_that_is_not_there_is_no_verdict() {
    for reader in [
        Reader {
            model: "nobody",
            ..COMMITS
        },
        Reader {
            spec: "docs/dev/rust-rewrite/spec/nothing.spock",
            ..COMMITS
        },
    ] {
        let verdict = reader.read(&recording(&good()));
        assert!(matches!(verdict, Verdict::Broken(_)), "{verdict}");
    }
}

#[test]
#[should_panic(expected = "the campaign has no runs")]
fn a_campaign_without_runs_fails() {
    Campaign::default().finish(&Expected {
        seen: &[],
        inferred: &[],
        not_taken: &[],
        unobserved: &[],
    });
}

#[test]
#[should_panic(expected = "the steps taken")]
fn a_campaign_that_misses_a_step_fails() {
    let mut campaign = Campaign::default();
    campaign.add("good", &read(&good()));
    campaign.finish(&Expected {
        seen: &["enqueue", "persist", "polled", "settle", "split_or_fail"],
        inferred: &["classify"],
        not_taken: &[
            "carve",
            "change",
            "crash",
            "fail_to_persist",
            "insert_owed",
            "leave",
            "publish",
            "publish_nothing",
            "refused_write",
            "reject",
        ],
        unobserved: UNOBSERVED,
    });
}
