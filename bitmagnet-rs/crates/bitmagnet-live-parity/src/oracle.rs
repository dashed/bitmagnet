//! The running Go code, asked one question at a time.

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Mutex, MutexGuard, OnceLock};

use anyhow::{ensure, Context, Result};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

/// The environment variable that holds the path of the built test binary of
/// Go's `internal/classifier`, whose `TestLiveOracle` answers.
const ORACLE_ENV: &str = "BITMAGNET_LIVE_ORACLE";

/// One request, in the shape Go's `liveOracleRequest` decodes.
#[derive(Debug, Default, Serialize)]
pub struct Request<'a> {
    pub op: &'a str,
    pub text: &'a str,
    pub other: &'a [String],
    pub hint: &'a str,
    pub date_valid: bool,
    pub flags: Option<&'a Value>,
    pub torrent: Option<&'a Value>,
}

/// A Go test binary that answers a line of input with a line of output.
pub struct GoProcess {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
}

impl GoProcess {
    /// Starts `test` of the binary that `path_env` names, which `setting`, an
    /// environment variable and its value, turns from a test into a server.
    pub fn start(path_env: &str, package: &str, test: &str, setting: (&str, &str)) -> Result<Self> {
        let path = std::env::var_os(path_env)
            .with_context(|| format!("set {path_env} to the output of `go test -c {package}`"))?;
        Self::spawn(
            Command::new(&path)
                .args([&format!("-test.run=^{test}$"), "-test.timeout=0"])
                .env(setting.0, setting.1),
        )
        .with_context(|| format!("start {}", path.display()))
    }

    /// The caller can also start a driver that builds both workers together.
    pub fn spawn(command: &mut Command) -> Result<Self> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().context("oracle stdout")?);
        Ok(Self {
            child,
            stdin,
            stdout,
        })
    }

    pub fn ask<T: DeserializeOwned>(&mut self, request: &str) -> Result<T> {
        let stdin = self.stdin.as_mut().context("oracle stdin")?;
        writeln!(stdin, "{request}")?;
        stdin.flush()?;
        self.read()
            .with_context(|| format!("ask the Go oracle {request}"))
    }

    /// Close the request stream and check the test and its cleanup.
    pub fn finish(mut self) -> Result<()> {
        drop(self.stdin.take());
        let mut end = String::new();
        std::io::Read::read_to_string(&mut self.stdout, &mut end)?;
        let status = self.child.wait()?;
        ensure!(status.success(), "Go driver exited with {status}");
        ensure!(
            end.trim() == "PASS",
            "Go driver did not report a clean pass"
        );
        Ok(())
    }

    /// The next line that Go writes.
    pub fn read<T: DeserializeOwned>(&mut self) -> Result<T> {
        let mut answer = String::new();
        ensure!(self.stdout.read_line(&mut answer)? > 0, "Go exited");
        serde_json::from_str(&answer).with_context(|| format!("decode {answer:?}"))
    }
}

impl Drop for GoProcess {
    /// Lets Go end its test, and so clean up.
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.wait();
    }
}

fn shared() -> MutexGuard<'static, GoProcess> {
    static ORACLE: OnceLock<Mutex<GoProcess>> = OnceLock::new();
    ORACLE
        .get_or_init(|| {
            let serve = ("BITMAGNET_LIVE_ORACLE_SERVE", "1");
            let package = "./internal/classifier";
            let oracle = GoProcess::start(ORACLE_ENV, package, "TestLiveOracle", serve);
            Mutex::new(oracle.expect("start the Go oracle"))
        })
        .lock()
        .expect("the Go oracle failed earlier in this run")
}

/// Ask the Go code. Panics when it cannot answer: a property must never pass
/// because Go was missing.
pub fn go<T: DeserializeOwned>(request: &Request<'_>) -> T {
    let request = serde_json::to_string(request).expect("a request");
    shared()
        .ask(&request)
        .expect("an answer from the Go oracle")
}
