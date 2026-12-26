//! A command that ends by itself, as a real process with real signals.

use std::io::{BufRead as _, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

use bitmagnet_program::{run_command, StopLimit};

const KIND: &str = "BITMAGNET_TEST_COMMAND";
/// Of a stop. The work has all but five seconds of it.
const LIMIT: Duration = Duration::from_secs(100);
/// The command says nothing for this long only if it is not going to. It is less than what a stop leaves
/// the work.
const PATIENCE: Duration = Duration::from_secs(60);
const DROPPED: &str = "the command did not end in time after a signal, and was dropped";

/// The command itself, in the process that the other tests start. Without them it does nothing.
#[test]
fn command() {
    let Ok(kind) = std::env::var(KIND) else {
        return;
    };
    let limit = match &*kind {
        "ignores its stop" => Duration::from_secs(4),
        _ => LIMIT,
    };
    let result = run_command(StopLimit::Whole(limit), |stop| {
        say("working");
        if kind == "begins slowly" {
            std::thread::sleep(Duration::from_secs(1));
        }
        async move {
            match &*kind {
                "begins slowly" | "waits" => stop.asked().await,
                "says what is left" => stop.time_is_up().await,
                "ignores its stop" => std::future::pending().await,
                "blocks its thread" => std::thread::sleep(2 * LIMIT),
                "fails" => anyhow::bail!("on purpose"),
                "panics" => panic!("on purpose"),
                _ => {}
            }
            Ok("done".to_owned())
        }
    });
    say(&result.unwrap_or_else(|error| error.to_string()));
}

/// The test program prints lines of its own.
const OURS: &str = "the command: ";

fn say(what: &str) {
    println!("\n{OURS}{what}");
}

struct Running {
    child: Child,
    said: Receiver<String>,
}

impl Running {
    /// Returns once the work has begun.
    fn start(kind: &str) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "command", "--nocapture"])
            .env(KIND, kind)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let (tell, said) = channel();
        std::thread::spawn(move || {
            for line in lines.map_while(Result::ok) {
                if let Some(line) = line.strip_prefix(OURS) {
                    // Whoever has heard enough is gone.
                    let _ = tell.send(line.to_owned());
                }
            }
        });
        let mut running = Self { child, said };
        assert_eq!(running.says().as_deref(), Some("working"));
        running
    }

    /// The next thing that it says, or nothing if it has ended or is silent for too long.
    fn says(&mut self) -> Option<String> {
        self.said.recv_timeout(PATIENCE).ok()
    }

    fn signal(&self) {
        let kill = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        assert!(kill.unwrap().success());
    }

    fn signal_twice(&mut self) {
        self.signal();
        // Two that come at once may count as one.
        std::thread::sleep(Duration::from_secs(1));
        let status = self.child.try_wait().unwrap();
        assert!(status.is_none(), "one is not enough");
        self.signal();
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn it_ends_by_itself() {
    assert_eq!(Running::start("ends").says().as_deref(), Some("done"));
}

#[test]
fn it_hears_a_signal() {
    let mut command = Running::start("waits");
    command.signal();
    assert_eq!(command.says().as_deref(), Some("done"));
}

/// The system would end it at once if nobody caught the signal.
#[test]
fn it_hears_a_signal_that_comes_before_the_work_has_begun() {
    let mut command = Running::start("begins slowly");
    command.signal();
    assert_eq!(command.says().as_deref(), Some("done"));
}

#[test]
fn a_second_signal_leaves_it_a_moment() {
    let mut command = Running::start("says what is left");
    command.signal_twice();
    assert_eq!(command.says().as_deref(), Some("done"));
}

#[test]
fn a_second_signal_ends_it_even_if_it_blocks_its_thread() {
    let mut command = Running::start("blocks its thread");
    command.signal_twice();
    assert_eq!(command.says().as_deref(), Some(DROPPED));
}

#[test]
fn it_is_dropped_at_its_limit() {
    let mut command = Running::start("ignores its stop");
    let began = Instant::now();
    command.signal();
    assert_eq!(command.says().as_deref(), Some(DROPPED));
    // Of the four seconds the work has three.
    assert!(began.elapsed() > Duration::from_secs(3));
}

#[test]
fn work_that_fails_or_panics_is_an_error() {
    let says = |kind| Running::start(kind).says();
    assert_eq!(says("fails").as_deref(), Some("on purpose"));
    assert_eq!(says("panics").as_deref(), Some("the command panicked"));
}
