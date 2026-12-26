//! For the tests of services with a part beside their work. They include this file.

use std::future::Future;
use std::io::{self, Write};
use std::pin::Pin;
use std::process::{ExitCode, Termination as _};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use bitmagnet_common::serve::Listen;
use bitmagnet_program::{run, Program, StopLimit, Work};

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(line)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) type Part = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Runs a program whose part `what` ends by itself, once just so and once by a panic. Both times the
/// whole program has to end, as a failure that names the part.
///
/// `start` gets the part and an address, and returns the program's work.
pub(crate) fn the_program_ends_with<F>(
    what: &str,
    start: impl Fn(Part, Listen) -> F + Copy + Send + 'static,
) where
    F: Future<Output = anyhow::Result<Work<()>>>,
{
    for panics in [false, true] {
        let part: Part = Box::pin(async move { assert!(!panics, "on purpose") });
        let (ends, ended) = mpsc::channel();
        std::thread::spawn(move || ends.send(run_with(part, start)));
        let ended = ended.recv_timeout(Duration::from_secs(60));
        let (code, log) = ended.expect("the program does not go on without its part");
        assert_eq!(code, ExitCode::FAILURE, "{log}");
        let reason = format!("reason={what} ended by itself");
        assert!(log.contains(&reason), "panics: {panics}\n{log}");
    }
}

/// Its exit code, and what it logged on this thread.
fn run_with<F>(part: Part, start: impl Fn(Part, Listen) -> F) -> (ExitCode, String)
where
    F: Future<Output = anyhow::Result<Work<()>>>,
{
    let program = Program {
        name: "a service",
        http: (),
        start_within: Duration::from_secs(30),
        stop: StopLimit::Whole(Duration::from_secs(10)),
    };
    let log = Log::default();
    let writes = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writes.clone())
        .finish();
    let ended = tracing::subscriber::with_default(subscriber, || {
        run(program, async |_| {
            start(part, Listen::parse("127.0.0.1:0")).await
        })
    });
    let log = log.0.lock().unwrap().clone();
    (ended.report(), String::from_utf8(log).unwrap())
}
