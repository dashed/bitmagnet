//! The reader beside the `spock` binary: on the runs that `worker_pg` recorded, it must say
//! what `docs/dev/rust-rewrite/spec/campaigns.txt` says.

use std::path::Path;

use bitmagnet_commit_trace::reader::{Reader, Reason, Recording, Verdict};
use serde_json::Value;

/// Where `SPOCK_TRACE_DIR` has the runs that are recorded after each poll.
const FOLDER: &str = "sole_settlement";

const fn model(model: &'static str) -> Reader {
    Reader {
        spec: "docs/dev/rust-rewrite/spec/sole_settlement.spock",
        model,
        fields: &["active", "failed", "persisted"],
    }
}

fn recorded(run: &str) -> Recording {
    let dir = std::env::var("SPOCK_TRACE_DIR").expect("SPOCK_TRACE_DIR, as worker_pg had it");
    let path = Path::new(&dir).join(FOLDER).join(format!("{run}.jsonl"));
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let lines: Vec<String> = text.lines().map(str::to_owned).collect();
    let mut last: Value = serde_json::from_str(lines.last().expect("a line")).expect("a line");
    // These have no other read of the database to compare with.
    let end = Some(last["state"].take());
    Recording { lines, end }
}

#[test]
#[ignore = "requires SPOCK_TRACE_DIR with the runs of worker_pg's sole-mode tests"]
fn the_reader_agrees_with_the_binary_on_the_recorded_runs() {
    for run in [
        "carve",
        "redo",
        "retry-key-check-500",
        "retry-transport",
        "split",
        "split-rollback",
        "transport-error",
    ] {
        let verdict = model("traces").read(&recorded(run));
        assert!(matches!(verdict, Verdict::Conforms(_)), "{run}: {verdict}");
    }
    for (broken, run, line) in [
        ("traces_split_a_single_torrent", "split", 4),
        ("traces_publish_after_the_settle", "carve", 3),
        ("traces_publish_after_the_settle", "redo", 3),
        ("traces_publish_after_the_settle", "transport-error", 3),
    ] {
        match model(broken).read(&recorded(run)) {
            Verdict::Refused(refusal) => assert_eq!(
                (refusal.line, refusal.reason),
                (line, Reason::Rule("no_torrent_lost".to_owned())),
                "{broken}, {run}: {}",
                refusal.report
            ),
            other => panic!("{broken}, {run}: {other}"),
        }
    }
}
