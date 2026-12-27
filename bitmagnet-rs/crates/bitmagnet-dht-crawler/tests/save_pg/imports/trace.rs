//! Project the pair and the two job identities onto MixedWrites.tla.
//! The caller checks both hashes, their full payload and titles independently.

use std::path::Path;

use bitmagnet_campaign::everystate::Model;
use serde_json::{json, Value};

use super::{Database, Job};

pub(super) struct Observation {
    pub(super) jobs: Vec<Job>,
    pub(super) locked: Vec<String>,
    pub(super) state: Value,
}

impl Observation {
    pub(super) async fn read(db: &Database, rows: &[Value], jobs: Vec<Job>) -> Self {
        let project = |row: &Value| {
            let writes = row[4].as_u64().expect("number of writes");
            let title = row[10].as_str().expect("hint title");
            (writes, title.starts_with("new "))
        };
        assert_eq!(rows.len(), 2);
        let (version, fresh) = project(&rows[0]);
        assert_eq!(project(&rows[1]), (version, fresh));
        let locked = db.locked_jobs().await;
        let state = json!({
            "version": version,
            "fresh": fresh,
            "jobs": jobs.len(),
            "priority": jobs.last().expect("a job for the pair").row["priority"],
            "oldHeld": locked.contains(&jobs[0].id),
            "copyHeld": jobs.get(1).is_some_and(|job| locked.contains(&job.id)),
            "processed": jobs.iter().filter(|job| job.status == "processed").count(),
            "readVersion": 0
        });
        Self {
            jobs,
            locked,
            state,
        }
    }
}

pub(super) struct Trace(Vec<Value>);

impl Trace {
    pub(super) fn start(mut state: Value) -> Self {
        state["seen"] = json!(0);
        Self(vec![json!({"state": state})])
    }

    pub(super) fn saw(&mut self, action: &str, mut state: Value) {
        state["seen"] = json!(self.0.len());
        self.0.push(json!({"action": action, "state": state}));
    }

    pub(super) fn check(self) {
        let module = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/mixed_writes/MixedWrites.tla");
        let chart = Model {
            name: "mixed-writes",
            module,
            config: "INIT Init\nNEXT Next\nCONSTANTS\n ForgetsHint = FALSE\n NeverClaims = FALSE\n"
                .into(),
            files: Vec::new(),
            hidden: 0,
        };
        // A prefix can match. Require the whole run through both settlements.
        assert_eq!(self.0.len(), 6);
        assert_eq!(self.0[5]["action"], "Finish");
        if let Err(why) = chart.allows(&self.0) {
            panic!("{why}");
        }

        // Without the first copy, the next commit could hide the missing job.
        let mut missing = self.0.clone();
        let first = &mut missing[2]["state"];
        first["jobs"] = json!(1);
        first["priority"] = json!(0);
        first["copyHeld"] = json!(false);
        let mut skipped = self.0;
        skipped.remove(2);
        for (number, line) in skipped.iter_mut().enumerate() {
            line["state"]["seen"] = json!(number);
        }
        for (run, action) in [(missing, "FirstCommit"), (skipped, "SecondCommit")] {
            let why = chart.allows(&run).expect_err("the broken run matched");
            assert_eq!(why.reason(), format!("the model refuses {action}"));
            assert!(why.shown().contains("line 3 (observation"), "{why}");
        }
    }
}
