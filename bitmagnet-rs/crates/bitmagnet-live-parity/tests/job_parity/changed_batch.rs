//! A save can have both an answer and a missing subset. The input may
//! change after the real classifier has read it. Also refuse each insert
//! separately, then read all three tables after the handler has returned.

use std::{ops::ControlFlow, path::PathBuf, time::Duration};

use bitmagnet_campaign::{assert_seen, prelude::*, run, Refusal, Seen};
use bitmagnet_live_parity::oracle::GoProcess;
use serde::{Deserialize, Serialize};

// Hint rewrite, failing insert, position of the present ID, absent IDs.
type Input = [u8; 4];

fn input(g: &mut Source) -> Input {
    [g.int(0..=2), g.int(0..=2), g.int(0..=3), g.int(0..=3)]
}

fn smaller(x: &Input, visit: &mut dyn FnMut(Input) -> ControlFlow<()>) -> ControlFlow<()> {
    for i in [3, 2, 1, 0] {
        for limit in 0..x[i] {
            let mut y = *x;
            y[i] = limit;
            visit(y)?;
        }
    }
    ControlFlow::Continue(())
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Effects {
    stale: bool,
    fault: String,
    outcome: String,
    saved: usize,
    jobs: usize,
    tags: usize,
    current: bool,
    subset: bool,
}

fn observed(go: &mut GoProcess, x: Input, lines: &mut Vec<u8>) -> Result<Seen, Refusal> {
    let [change, fault, order, support] = x;
    let row: Effects = go
        .ask(&serde_json::to_string(&x).unwrap())
        .expect("answer from the Go classification handler");
    let disposition = match (change, fault) {
        (0, 0) => "success",
        (0, _) => "ordinary",
        _ => "deferred",
    };
    let allowed = disposition == "success";
    let name = ["none", "queue_jobs", "torrent_contents"][usize::from(fault)];
    let expected = Effects {
        stale: change != 0,
        fault: name.to_owned(),
        outcome: disposition.to_owned(),
        saved: usize::from(allowed),
        jobs: usize::from(allowed),
        tags: 0,
        current: allowed,
        subset: allowed,
    };
    if row != expected {
        let reason = match (disposition, row.jobs, row.saved) {
            ("deferred", 1.., _) => "a changed answer published a child",
            ("deferred", _, 1..) => "a changed answer was saved",
            ("deferred", _, _) => "a change did not defer the request",
            ("ordinary", _, _) => "a failed write was not atomic",
            _ => "a current answer did not commit with its child",
        };
        return Err(Refusal::new(
            reason,
            format!("{x:?} expected {expected:?}, saw {row:?}"),
        ));
    }
    serde_json::to_writer(&mut *lines, &row).expect("record the observed answer");
    lines.push(b'\n');
    let mut seen = Seen::nothing();
    seen.mark(true, format!("{disposition} with {name}"));
    seen.mark(change == 2, "equal hint rewritten");
    seen.mark(order >= 2 && allowed, "repeated present ID saved once");
    seen.mark(support == 3 && allowed, "missing occurrences kept in order");
    Ok(seen)
}

#[test]
#[ignore = "needs POSTGRES_DSN and the Go queue server tests"]
fn changes_and_insert_failures_leave_no_partial_classification() {
    let mut go = GoProcess::start(
        "BITMAGNET_QUEUE_SERVER_TEST",
        "./internal/queue/server",
        "TestChangedBatchOracle",
        ("BITMAGNET_CHANGED_BATCH", "1"),
    )
    .expect("start the Go classification handler");
    let mut lines = Vec::new();
    let config = Config::default()
        .name("changed_batch")
        .seed(20_261_228)
        .tests(96)
        .timeout(Duration::from_secs(240))
        .no_regressions();
    let report = run(&config, input.with_shrink(smaller), |x| {
        observed(&mut go, x, &mut lines)
    });
    go.finish().expect("Go finished and cleaned up");
    assert_seen(
        &report,
        [
            ("success with none", 1),
            ("ordinary with queue_jobs", 1),
            ("ordinary with torrent_contents", 1),
            ("deferred with none", 1),
            ("deferred with queue_jobs", 1),
            ("deferred with torrent_contents", 1),
            ("equal hint rewritten", 1),
            ("repeated present ID saved once", 1),
            ("missing occurrences kept in order", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (96, 96));
    assert!(report.unique_tests >= 48);
    assert!(!report.stopped_by_budget && report.discarded == 0);
    if let Some(dir) = std::env::var_os("SPOCK_TRACE_DIR") {
        std::fs::create_dir_all(&dir).expect("trace directory");
        std::fs::write(PathBuf::from(dir).join("changed_generated.jsonl"), lines)
            .expect("write the observed classifications");
    }
}
