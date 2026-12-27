//! The talk with `spock test`, which picks the steps: one JSON object a line. The
//! harness prints to stdout, so the replies have a file of their own.

use std::io::{BufRead as _, Write as _};

use anyhow::Result;
use serde_json::{json, Value};

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";

/// Real code whose steps spock picks.
pub(super) trait Steps {
    /// Starts a new run. Two runs with the same seed start alike.
    async fn reset(&mut self, seed: u64) -> Result<()>;
    /// Takes this step. `false` if that isn't possible now.
    async fn step(&mut self, action: &str, args: &Value) -> Result<bool>;
    /// The model's state, read back from what the code has done.
    async fn state(&mut self) -> Result<Value>;
}

/// What the test in the spec passes, if spock has started this.
pub(super) fn settings(variable: &str) -> Option<String> {
    let settings = std::env::var(variable).ok();
    if settings.is_none() {
        println!("{variable} is not set, run by spock test");
    }
    settings
}

/// Takes the steps that spock asks for, until it has no more.
pub(super) async fn answer(drive: &mut impl Steps) {
    let replies = std::env::var_os(REPLIES).expect("the way back to spock");
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.expect("a request")).expect("JSON");
        let taken = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                let seed = request["seed"].as_u64().unwrap_or_default();
                drive.reset(seed).await.map(|()| true)
            }
            Some("step") => {
                let action = request["action"].as_str().unwrap_or_default();
                let action = action.rsplit("::").next().unwrap_or_default();
                drive.step(action, &request["args"]).await
            }
            _ => panic!("unknown request {request}"),
        };
        let reply = match taken {
            Ok(took) => (drive.state().await).map(
                |state| json!({ "outcome": if took { "took" } else { "refused" }, "state": state }),
            ),
            Err(error) => Err(error),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        writeln!(replies, "{reply}").expect("answer spock");
    }
}
