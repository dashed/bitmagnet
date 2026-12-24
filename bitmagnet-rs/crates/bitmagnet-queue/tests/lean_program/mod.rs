//! A definition of `bitmagnet-lean` as a program, and how a test compares with it.

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Mutex, PoisonError};

use ephyra::prelude::*;
use serde_json::Value;

struct Lean {
    _process: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Lean {
    fn start(variable: &str) -> Self {
        let program = std::env::var(variable)
            .unwrap_or_else(|_| panic!("{variable} names a program that `lake build` made"));
        let mut process = Command::new(&program)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap_or_else(|error| panic!("start {program}: {error}"));
        Self {
            input: process.stdin.take().expect("piped"),
            output: BufReader::new(process.stdout.take().expect("piped")),
            _process: process,
        }
    }

    fn ask(&mut self, operation: &Value) -> Value {
        writeln!(self.input, "{operation}").expect("the Lean program reads");
        let mut answer = String::new();
        self.output
            .read_line(&mut answer)
            .expect("the Lean program answers");
        serde_json::from_str(&answer)
            .unwrap_or_else(|error| panic!("{operation}: the answer is {answer:?}: {error}"))
    }
}

/// One program for a whole campaign.
pub(crate) struct Definition(Mutex<Lean>);

impl Definition {
    /// Starts the program that the environment variable names.
    pub(crate) fn start(variable: &str) -> Self {
        Self(Mutex::new(Lean::start(variable)))
    }

    pub(crate) fn ask(&self, operation: &Value) -> Value {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .ask(operation)
    }
}

/// Fixed inputs, so a run repeats exactly.
pub(crate) fn config(name: &str, tests: u64) -> Config {
    Config::default()
        .name(name)
        .seed(20_261_224)
        .tests(tests)
        .no_regressions()
}

/// Agreement on inputs that never reach a kind of step shows nothing about it:
/// each `kind` must have come up in at least one test in a hundred.
pub(crate) fn assert_agreed(report: &ephyra::Report, kinds: &[&str]) {
    println!("{report}");
    report.assert_passed();
    for kind in kinds {
        let seen = report.labels.get(*kind).copied().unwrap_or_default();
        assert!(
            seen * 100 >= report.tests,
            "{kind}: {seen} of {} tests",
            report.tests
        );
    }
}
