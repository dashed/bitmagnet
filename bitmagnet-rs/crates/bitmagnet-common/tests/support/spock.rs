//! The talk of a driver with `spock test`: one JSON object a line, on standard input and output.
//! `spock skill` has the protocol.

use std::collections::BTreeMap;
use std::io::{BufRead as _, Write as _};

use anyhow::{bail, Context as _, Result};
use serde_json::{json, Value};

/// One run of a model, from its first state on.
pub(crate) trait Run: Sized {
    /// Whether the step was taken, or refused, or is unknown.
    async fn step(&mut self, action: &str, args: &Value) -> Result<Option<bool>>;
    /// What there is, read back.
    async fn state(&mut self) -> Result<Value>;
    /// Leaves nothing behind for the next run.
    async fn end(self) -> Result<()>;
}

/// The arguments of a test block, if `spock test` started this program and not `cargo test`.
pub(crate) fn args_of_spock() -> Result<Option<BTreeMap<String, String>>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // Only spock passes such an argument.
    let Some(("drive", given)) = args
        .split_first()
        .map(|(first, rest)| (first.as_str(), rest))
    else {
        println!("run by spock test, see docs/dev/rust-rewrite/spec");
        return Ok(None);
    };
    let pair = |arg: &String| {
        let (name, value) = arg.split_once('=').context("arguments are name=value")?;
        Ok((name.to_owned(), value.to_owned()))
    };
    given.iter().map(pair).collect::<Result<_>>().map(Some)
}

/// Takes the steps that spock asks for, until it has no more.
pub(crate) async fn answer_spock<R: Run>(start: impl AsyncFn() -> Result<R>) -> Result<()> {
    let mut run: Option<R> = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let took = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                if let Some(last) = run.take() {
                    last.end().await?;
                }
                match start().await {
                    Ok(started) => {
                        run = Some(started);
                        Ok(Some(true))
                    }
                    Err(error) => Err(error),
                }
            }
            Some("step") => {
                let run = run.as_mut().context("a step before a reset")?;
                let action = request["action"].as_str().unwrap_or_default();
                let action = action.rsplit("::").next().unwrap_or_default();
                run.step(action, &request["args"]).await
            }
            _ => bail!("unknown request {request}"),
        };
        let reply = match (took, &mut run) {
            (Ok(took), Some(run)) => run.state().await.map(|state| {
                let outcome = match took {
                    Some(true) => "took",
                    Some(false) => "refused",
                    None => "unsupported",
                };
                json!({ "outcome": outcome, "state": state })
            }),
            (Err(error), _) => Err(error),
            (Ok(_), None) => bail!("no run"),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{reply}")?;
        stdout.flush()?;
    }
    if let Some(last) = run {
        last.end().await?;
    }
    Ok(())
}
