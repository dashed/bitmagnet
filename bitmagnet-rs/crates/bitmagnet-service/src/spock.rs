//! What the drivers of this crate have in common: how spock asks, how it is answered, and a clock
//! that stands still.

use std::collections::BTreeMap;
use std::io::{BufRead as _, Write as _};
use std::str::FromStr;
use std::sync::mpsc;

use anyhow::{bail, ensure, Context as _, Error, Result};
use serde_json::{json, Value};

/// Where spock reads the replies. The test harness prints to stdout.
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";

/// The real code, as a model sees it.
pub(crate) trait Driven {
    async fn reset(&mut self, run: u64) -> Result<()>;

    async fn step(&mut self, action: &str, args: &[Value]) -> Result<Outcome>;

    /// What is seen of the real code now, written as the model's state.
    fn state(&self) -> Result<Value>;
}

pub(crate) enum Outcome {
    Took,
    Refused,
}

/// Does what spock asks for until it has no more.
pub(crate) async fn answer(driven: &mut impl Driven) -> Result<()> {
    let replies = std::env::var_os(REPLIES).with_context(|| format!("{REPLIES} not set"))?;
    let mut replies = std::fs::OpenOptions::new().write(true).open(replies)?;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let took = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                let run = request["run"].as_u64().unwrap_or_default();
                driven.reset(run).await.map(|()| Outcome::Took)
            }
            Some("step") => {
                let action = request["action"].as_str().context("no action")?;
                let action = action.rsplit("::").next().unwrap_or(action);
                let args = request["args"].as_array().map_or(&[][..], Vec::as_slice);
                driven.step(action, args).await
            }
            _ => bail!("unknown request {request}"),
        };
        let reply = took.and_then(|took| {
            let outcome = match took {
                Outcome::Took => "took",
                Outcome::Refused => "refused",
            };
            Ok(json!({ "outcome": outcome, "state": driven.state()? }))
        });
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        writeln!(replies, "{reply}")?;
    }
    Ok(())
}

/// The arguments of a driver, each as `name=value`.
pub(crate) struct Args(BTreeMap<String, String>);

impl Args {
    pub(crate) fn parse(args: &str) -> Result<Self> {
        let pairs = args.split_whitespace().map(|arg| {
            let pair = arg
                .split_once('=')
                .with_context(|| format!("{arg}: no `=`"))?;
            Ok((pair.0.to_owned(), pair.1.to_owned()))
        });
        Ok(Self(pairs.collect::<Result<_>>()?))
    }

    pub(crate) fn take<T>(&mut self, name: &str) -> Result<T>
    where
        T: FromStr,
        T::Err: Into<Error>,
    {
        self.maybe(name)?.with_context(|| format!("no {name}="))
    }

    pub(crate) fn maybe<T>(&mut self, name: &str) -> Result<Option<T>>
    where
        T: FromStr,
        T::Err: Into<Error>,
    {
        let value = self.0.remove(name).map(|value| {
            let parsed: Result<T> = value.parse::<T>().map_err(Into::into);
            parsed.with_context(|| format!("{name}={value}"))
        });
        value.transpose()
    }

    pub(crate) fn names(&mut self, name: &str) -> Result<Vec<String>> {
        let names: String = self.take(name)?;
        Ok(names.split(',').map(str::to_owned).collect())
    }

    /// Nothing may be left.
    pub(crate) fn end(self) -> Result<()> {
        ensure!(self.0.is_empty(), "unknown arguments {:?}", self.0);
        Ok(())
    }
}

/// From here on only a driver moves tokio's clock, until what this returns is dropped. Without a
/// blocking task the clock would jump to the next timer whenever all is still.
pub(crate) fn stop_the_clock() -> mpsc::Sender<()> {
    tokio::time::pause();
    let (running, never) = mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || never.recv());
    running
}

pub(crate) fn option(value: Option<Value>) -> Value {
    value.map_or(json!("None"), |value| json!({ "Some": value }))
}
