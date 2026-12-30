use std::path::Path;

use bitmagnet_campaign::everystate::Model;
use bitmagnet_commit_trace::reader::Recording;
use serde_json::{json, Value};

/// The statechart also reads the rows between choosing the fate of a COMMIT
/// and checking the worker's report. Spock sees one step for both.
pub(super) struct Observations {
    pub(super) scrapes: Recording,
    pub(super) commits: Vec<Value>,
}

// Both checkers allow partial observations. This test must measure each field
// every time and give both checkers the same readings.
impl Observations {
    pub(super) fn check_readings(&self) {
        let steps: Vec<Value> = self
            .scrapes
            .lines
            .iter()
            .map(|line| serde_json::from_str(line).expect("a scrape observation"))
            .collect();
        assert_eq!(steps.len(), 9);
        assert_eq!(self.commits.len(), 13);
        assert_eq!(steps[0], self.commits[0]);
        fields(&steps[0]["state"], &[]);
        for i in 0..4 {
            let hold = &self.commits[1 + 3 * i];
            let release = &self.commits[2 + 3 * i];
            let report = &self.commits[3 + 3 * i];
            assert_eq!(hold["action"], "Hold");
            assert_eq!(release["action"], "Release");
            assert_eq!(report["action"], "Report");
            fields(&hold["state"], &["sameJobs"]);
            fields(&release["state"], &["sameJobs", "outcome"]);
            fields(
                &report["state"],
                &[
                    "sameJobs",
                    "saved",
                    "missing",
                    "unknown",
                    "rejected",
                    "slow",
                    "written",
                    "uncertain",
                ],
            );
            let held = &steps[1 + 2 * i];
            let done = &steps[2 + 2 * i];
            assert_eq!(held["action"], "hold");
            assert_eq!(done["action"], release["state"]["outcome"]);
            fields(&held["state"], &[]);
            fields(&done["state"], &["saved", "missing", "unknown"]);
            for (step, commit) in [(held, hold), (done, report)] {
                for (key, value) in step["state"].as_object().unwrap() {
                    assert_eq!(&commit["state"][key], value, "{key}");
                }
            }
        }
        fields(self.scrapes.end.as_ref().expect("a final read"), &[]);
    }
}

fn fields(state: &Value, extra: &[&str]) {
    let common = ["held", "sightings", "peers"];
    let values = state.as_object().expect("a state");
    for name in common.iter().chain(extra) {
        assert!(!state[*name].is_null(), "missing {name}");
    }
    assert_eq!(values.len(), common.len() + extra.len());
}

pub(super) fn check(mut commits: Vec<Value>) {
    let chart = Model {
        name: "source-commits",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/source_commits/SourceCommit.tla"),
        config: "INIT Init\nNEXT Next\nCONSTANT Fault = \"normal\"\n".into(),
        files: Vec::new(),
        hidden: 0,
    };
    if let Err(why) = chart.allows(&commits) {
        panic!("{why}");
    }

    // Neither change is visible to Spock. Make the lost reply look like a
    // rollback at release only, then let the silent commit go too soon.
    let mut rolled_back = commits.clone();
    assert_eq!(rolled_back[5]["state"]["outcome"], "lost");
    rolled_back[5]["state"]["sightings"] = rolled_back[4]["state"]["sightings"].clone();
    assert_eq!(commits[11]["state"]["outcome"], "expired");
    commits[11]["state"]["held"] = json!(false);
    for (run, line) in [(rolled_back, 6), (commits, 12)] {
        let why = chart.allows(&run).expect_err("the changed release matched");
        assert_eq!(why.reason(), "the model refuses Release");
        assert!(
            why.shown()
                .contains(&format!("line {line} (observation {line} of 13)")),
            "{why}"
        );
    }
}
