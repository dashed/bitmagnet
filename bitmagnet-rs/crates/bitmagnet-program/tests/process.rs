//! Real processes with real signals: what a service manager sees of a program.

use std::io::{BufRead as _, BufReader, Lines};
use std::net::SocketAddr;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use bitmagnet_program::{run, run_command, Ended, Program, StopLimit, Work};

const KIND: &str = "BITMAGNET_TEST_PROGRAM";
const HTTP: &str = "BITMAGNET_TEST_PROGRAM_HTTP";
/// Of a stop. The work has all but five seconds of it.
const LIMIT: Duration = Duration::from_secs(100);

fn main() -> anyhow::Result<Ended> {
    if let Ok(kind) = std::env::var(KIND) {
        return program(&kind);
    }
    // Whoever asks for the ignored tests gets none.
    if std::env::args().any(|argument| argument == "--list") {
        std::process::exit(0);
    }
    for (name, test) in [
        (
            "a_signal_ends_a_program_well",
            a_signal_ends_a_program_well as fn(),
        ),
        (
            "a_second_signal_ends_work_that_ignores_the_first",
            a_second_signal_ends_work_that_ignores_the_first,
        ),
        (
            "a_signal_ends_a_slow_start_well",
            a_signal_ends_a_slow_start_well,
        ),
        ("a_failed_start_fails", a_failed_start_fails),
        (
            "work_that_ends_by_itself_fails",
            work_that_ends_by_itself_fails,
        ),
        (
            "without_its_address_a_program_starts_nothing",
            without_its_address_a_program_starts_nothing,
        ),
        (
            "a_command_ends_by_itself_or_at_a_signal",
            a_command_ends_by_itself_or_at_a_signal,
        ),
        (
            "a_second_signal_leaves_a_command_a_moment",
            a_second_signal_leaves_a_command_a_moment,
        ),
        (
            "a_second_signal_ends_a_command_that_blocks",
            a_second_signal_ends_a_command_that_blocks,
        ),
        (
            "one_signal_ends_a_command_at_its_limit",
            one_signal_ends_a_command_at_its_limit,
        ),
        (
            "a_command_that_fails_or_panics_has_no_result",
            a_command_that_fails_or_panics_has_no_result,
        ),
    ] {
        test();
        println!("test {name} ... ok");
    }
    // `Ended` is only for programs.
    std::process::exit(0)
}

fn program(kind: &str) -> anyhow::Result<Ended> {
    if let Some(kind) = kind.strip_prefix("command-") {
        return command(kind.to_owned());
    }
    let program = Program {
        name: "a program",
        http: std::env::var(HTTP)?.parse::<SocketAddr>()?,
        start_within: LIMIT,
        stop: StopLimit::Whole(LIMIT),
    };
    Ok(run(program, async |_| {
        println!("starting");
        match kind {
            "start-hangs" => std::future::pending().await,
            "start-fails" => anyhow::bail!("on purpose"),
            _ => {}
        }
        let kind = kind.to_owned();
        Ok(Work::new(
            axum::Router::new(),
            |stop| async move {
                println!("working");
                match &*kind {
                    "work-ends" => {}
                    "work-ignores-its-stop" => std::future::pending().await,
                    _ => stop.asked().await,
                }
            },
            |_| Ok(()),
        ))
    }))
}

/// Its last line is its result.
fn command(kind: String) -> anyhow::Result<Ended> {
    let limit = match &*kind {
        "ignores-its-stop" => Duration::from_secs(4),
        _ => LIMIT,
    };
    let result = run_command(StopLimit::Whole(limit), |stop| async move {
        println!("working");
        match &*kind {
            "waits" => stop.asked().await,
            "counts-what-is-left" => stop.time_is_up().await,
            "ignores-its-stop" => std::future::pending().await,
            "blocks" => std::thread::sleep(2 * LIMIT),
            "fails" => anyhow::bail!("on purpose"),
            "panics" => panic!("on purpose"),
            _ => {}
        }
        Ok(7)
    })?;
    Ok(Ended::after_printing(&result.to_string()))
}

struct Running {
    child: Child,
    said: Lines<BufReader<ChildStdout>>,
}

impl Running {
    fn start(kind: &str) -> Self {
        Self::start_on(kind, "127.0.0.1:0".parse().unwrap())
    }

    fn start_on(kind: &str, http: SocketAddr) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .env(KIND, kind)
            .env(HTTP, http.to_string())
            .env_remove("BITMAGNET_METRICS_ADDR")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let said = BufReader::new(child.stdout.take().unwrap()).lines();
        Self { child, said }
    }

    fn says(&mut self, line: &str) {
        assert_eq!(self.said.next().map(Result::unwrap).as_deref(), Some(line));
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

    fn exit_code(mut self) -> Option<i32> {
        assert!(self.said.next().is_none(), "it says nothing else");
        self.child.wait().unwrap().code()
    }
}

fn a_signal_ends_a_program_well() {
    let mut program = Running::start("work-waits");
    program.says("starting");
    program.says("working");
    program.signal();
    assert_eq!(program.exit_code(), Some(0));
}

fn a_second_signal_ends_work_that_ignores_the_first() {
    let mut program = Running::start("work-ignores-its-stop");
    program.says("starting");
    program.says("working");
    let began = Instant::now();
    program.signal_twice();
    assert_eq!(program.exit_code(), Some(1));
    assert!(began.elapsed() < LIMIT / 2, "{:?}", began.elapsed());
}

fn a_signal_ends_a_slow_start_well() {
    let mut program = Running::start("start-hangs");
    program.says("starting");
    program.signal();
    assert_eq!(program.exit_code(), Some(0));
}

fn a_failed_start_fails() {
    let mut program = Running::start("start-fails");
    program.says("starting");
    assert_eq!(program.exit_code(), Some(1));
}

fn work_that_ends_by_itself_fails() {
    let mut program = Running::start("work-ends");
    program.says("starting");
    program.says("working");
    assert_eq!(program.exit_code(), Some(1));
}

#[expect(clippy::disallowed_types, reason = "the address stays taken")]
fn without_its_address_a_program_starts_nothing() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let program = Running::start_on("work-waits", taken.local_addr().unwrap());
    assert_eq!(program.exit_code(), Some(1));
}

fn a_command_ends_by_itself_or_at_a_signal() {
    let mut command = Running::start("command-ends");
    command.says("working");
    command.says("7");
    assert_eq!(command.exit_code(), Some(0));

    let mut command = Running::start("command-waits");
    command.says("working");
    command.signal();
    command.says("7");
    assert_eq!(command.exit_code(), Some(0));
}

fn a_second_signal_leaves_a_command_a_moment() {
    let mut command = Running::start("command-counts-what-is-left");
    command.says("working");
    let began = Instant::now();
    command.signal_twice();
    command.says("7");
    assert_eq!(command.exit_code(), Some(0));
    assert!(began.elapsed() < LIMIT / 2, "{:?}", began.elapsed());
}

/// Even if it blocks its thread.
fn a_second_signal_ends_a_command_that_blocks() {
    let mut command = Running::start("command-blocks");
    command.says("working");
    let began = Instant::now();
    command.signal_twice();
    assert_eq!(command.exit_code(), Some(1));
    assert!(began.elapsed() < LIMIT / 2, "{:?}", began.elapsed());
}

fn one_signal_ends_a_command_at_its_limit() {
    let mut command = Running::start("command-ignores-its-stop");
    command.says("working");
    let began = Instant::now();
    command.signal();
    assert_eq!(command.exit_code(), Some(1));
    let took = began.elapsed();
    let limit = Duration::from_secs(3)..LIMIT / 2;
    assert!(limit.contains(&took), "{took:?}");
}

fn a_command_that_fails_or_panics_has_no_result() {
    for kind in ["command-fails", "command-panics"] {
        let mut command = Running::start(kind);
        command.says("working");
        assert_eq!(command.exit_code(), Some(1), "{kind}");
    }
}
