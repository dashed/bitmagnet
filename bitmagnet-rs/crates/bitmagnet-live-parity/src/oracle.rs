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
pub const ORACLE_ENV: &str = "BITMAGNET_LIVE_ORACLE";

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

struct Oracle {
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl Oracle {
    fn start() -> Result<Self> {
        let path = std::env::var_os(ORACLE_ENV).with_context(|| {
            format!("set {ORACLE_ENV} to the output of `go test -c ./internal/classifier`")
        })?;
        let mut child = Command::new(&path)
            .args(["-test.run=^TestLiveOracle$", "-test.timeout=0"])
            .env("BITMAGNET_LIVE_ORACLE_SERVE", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .with_context(|| format!("start {}", path.display()))?;
        let stdin = child.stdin.take().context("oracle stdin")?;
        let stdout = BufReader::new(child.stdout.take().context("oracle stdout")?);
        Ok(Self {
            _child: child,
            stdin,
            stdout,
        })
    }

    fn ask<T: DeserializeOwned>(&mut self, request: &Request<'_>) -> Result<T> {
        let mut line = serde_json::to_string(request)?;
        line.push('\n');
        self.stdin.write_all(line.as_bytes())?;
        self.stdin.flush()?;

        let mut answer = String::new();
        ensure!(
            self.stdout.read_line(&mut answer)? > 0,
            "the Go oracle exited on {request:?}"
        );
        serde_json::from_str(&answer).with_context(|| format!("decode {answer:?}"))
    }
}

fn shared() -> MutexGuard<'static, Oracle> {
    static ORACLE: OnceLock<Mutex<Oracle>> = OnceLock::new();
    ORACLE
        .get_or_init(|| Mutex::new(Oracle::start().expect("start the Go oracle")))
        .lock()
        .expect("the Go oracle failed earlier in this run")
}

/// Ask the Go code. Panics when it cannot answer: a property must never pass
/// because Go was missing.
pub fn go<T: DeserializeOwned>(request: &Request<'_>) -> T {
    shared().ask(request).expect("an answer from the Go oracle")
}
