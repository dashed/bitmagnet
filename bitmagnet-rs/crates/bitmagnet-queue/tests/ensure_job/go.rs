//! A program in Go that takes part in a test: one of Go's own tests, which
//! answers a line of JSON with another.

use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use anyhow::{bail, Context as _, Result};
use serde_json::Value;

/// It ends at the end of its input.
pub(super) struct Go {
    process: Child,
    requests: Option<ChildStdin>,
    replies: BufReader<ChildStdout>,
}

impl Go {
    /// Starts this test. `program` is the variable that names the compiled tests,
    /// and `database` the one that tells it its database.
    pub(super) fn start(program: &str, test: &str, database: &str, url: &str) -> Result<Self> {
        let path = std::env::var(program).with_context(|| program.to_owned())?;
        let mut process = Command::new(path)
            .args(["-test.run", &format!("^{test}$")])
            .env(database, url)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .with_context(|| format!("start {test}"))?;
        let requests = process.stdin.take();
        let replies = BufReader::new(process.stdout.take().context("its stdout")?);
        Ok(Self {
            process,
            requests,
            replies,
        })
    }

    pub(super) fn ask(&mut self, request: &Value) -> Result<Value> {
        let requests = self.requests.as_mut().context("Go has ended")?;
        writeln!(requests, "{request}")?;
        let mut reply = String::new();
        self.replies.read_line(&mut reply)?;
        let reply: Value =
            serde_json::from_str(&reply).with_context(|| format!("Go says {reply:?}"))?;
        if let Some(error) = reply["error"].as_str() {
            bail!("Go: {error}");
        }
        Ok(reply)
    }
}

impl Drop for Go {
    fn drop(&mut self) {
        self.requests = None;
        let _ = self.process.wait();
    }
}
