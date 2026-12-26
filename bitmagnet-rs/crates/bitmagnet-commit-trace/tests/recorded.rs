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
        fields: &["active", "deleted", "failed", "persisted", "rows"],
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

fn fields_of(names: &[&str]) -> Reason {
    Reason::Fields(names.iter().map(|&name| name.to_owned()).collect())
}

#[test]
#[ignore = "requires SPOCK_TRACE_DIR with the runs of worker_pg's sole-mode tests"]
fn the_reader_agrees_with_the_binary_on_the_recorded_runs() {
    for run in [
        "carve",
        "delete-alone",
        "delete-beside-failed",
        "delete-beside-good",
        "delete-changed",
        "delete-redo",
        "redo",
        "retry-key-check-500",
        "retry-transport",
        "split",
        "split-rollback",
        "split-rollback-at-settle",
        "transport-error",
    ] {
        let verdict = model("traces").read(&recorded(run));
        assert!(matches!(verdict, Verdict::Conforms(_)), "{run}: {verdict}");
    }
    for (broken, run) in [
        ("traces_delete_needs_a_neighbour", "delete-beside-good"),
        ("traces_deletes_a_changed_torrent", "delete-alone"),
    ] {
        let verdict = model(broken).read(&recorded(run));
        assert!(
            matches!(verdict, Verdict::Conforms(_)),
            "{broken}, {run}: {verdict}"
        );
    }
    for (broken, run, line, fields) in [
        // Split into itself, the job is done and an identical one waits. The real one fails.
        (
            "traces_split_a_single_torrent",
            "split",
            5,
            &["active", "failed", "rows"][..],
        ),
        (
            "traces_carves_into_the_retry_job",
            "carve",
            3,
            &["active", "rows"],
        ),
        (
            "traces_delete_needs_a_neighbour",
            "delete-alone",
            3,
            &["deleted"],
        ),
        (
            "traces_delete_needs_a_neighbour",
            "delete-beside-failed",
            3,
            &["active", "deleted", "rows"],
        ),
        // The broken one may also leave the job as it is. An identical job waits after both, and
        // only its rows say that the real worker has ended the old one.
        (
            "traces_deletes_a_changed_torrent",
            "delete-changed",
            4,
            &["rows"],
        ),
    ] {
        match model(broken).read(&recorded(run)) {
            Verdict::Refused(refusal) => assert_eq!(
                (refusal.line, refusal.reason),
                (line, fields_of(fields)),
                "{broken}, {run}: {}",
                refusal.report
            ),
            other => panic!("{broken}, {run}: {other}"),
        }
    }
}
