//! The JSON lines that `spock test` and a program it drives exchange on stdin and stdout,
//! and a clock that moves only when it is told to.

use std::io::{BufRead as _, Write as _};

use serde_json::{json, Value};

use crate::Outcome;

/// Real code whose steps spock picks.
pub(crate) trait Drive {
    /// Starts a new run.
    fn reset(&mut self) -> Outcome<()>;
    /// Whether the code took the step. If not, it must have changed nothing.
    fn step(&mut self, action: &str, args: &[Value]) -> Outcome<bool>;
    /// The model's fields, read back from the code.
    fn state(&mut self) -> Outcome<Value>;
}

/// Takes spock's requests until it says that it is done.
pub(crate) fn answer(drive: &mut impl Drive) -> Outcome<()> {
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let took = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => drive.reset().map(|()| true),
            Some("step") => {
                let action = request["action"].as_str().unwrap_or_default();
                let action = action.rsplit("::").next().unwrap_or_default();
                drive.step(
                    action,
                    request["args"].as_array().map_or(&[], Vec::as_slice),
                )
            }
            _ => Err(format!("unknown request {request}").into()),
        };
        let reply = took.and_then(|took| {
            let outcome = if took { "took" } else { "refused" };
            Ok(json!({ "outcome": outcome, "state": drive.state()? }))
        });
        let reply = reply.unwrap_or_else(|error| json!({ "error": error.to_string() }));
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{reply}")?;
        stdout.flush()?;
    }
    Ok(())
}

/// Its clock stands still, except for [`tokio::time::advance`]. Nothing that runs in it
/// may wait with no other task at work: Tokio would then move the clock by itself.
pub(crate) fn stopped_clock() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
}

/// Lets every task go on until it waits for something. Time does not move.
pub(crate) async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}
