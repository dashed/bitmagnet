//! Real processes with real signals: what a service manager sees of a program.

use std::io::{BufRead as _, BufReader, Lines};
use std::net::SocketAddr;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use bitmagnet_program::{run, Ended, Program, StopLimit, Work};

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
    ] {
        test();
        println!("test {name} ... ok");
    }
    // `Ended` is only for programs.
    std::process::exit(0)
}

fn program(kind: &str) -> anyhow::Result<Ended> {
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
    program.signal();
    // Two that come at once may count as one.
    std::thread::sleep(Duration::from_secs(1));
    assert!(
        program.child.try_wait().unwrap().is_none(),
        "one is not enough"
    );
    program.signal();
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
