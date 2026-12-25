//! Real processes with real signals: what a service manager sees of a program.

#[allow(dead_code)] // The program of these tests is the test itself, and `Running` is for others.
mod support;

use std::io::{BufRead as _, BufReader, Lines, Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use bitmagnet_program::{run, Ended, Program, StopLimit, Work};
use support::{a_free_address, get};

const KIND: &str = "BITMAGNET_TEST_PROGRAM";
const HTTP: &str = "BITMAGNET_TEST_PROGRAM_HTTP";
const METRICS: &str = "BITMAGNET_METRICS_ADDR";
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
            "nobody_answers_who_asks_for_the_metrics_at_the_very_end",
            nobody_answers_who_asks_for_the_metrics_at_the_very_end,
        ),
        (
            "a_connection_that_is_closed_without_a_byte_is_no_answer",
            a_connection_that_is_closed_without_a_byte_is_no_answer,
        ),
        (
            "a_part_of_an_answer_is_an_error",
            a_part_of_an_answer_is_an_error,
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
        Self::start_with(kind, &[])
    }

    fn start_with(kind: &str, more: &[(&str, SocketAddr)]) -> Self {
        let more = more.iter().map(|(name, value)| (name, value.to_string()));
        let mut child = Command::new(std::env::current_exe().unwrap())
            .env(KIND, kind)
            .env(HTTP, "127.0.0.1:0")
            .env_remove(METRICS)
            .envs(more)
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
    let program = Running::start_with("work-waits", &[(HTTP, taken.local_addr().unwrap())]);
    assert_eq!(program.exit_code(), Some(1));
}

/// Its metrics are the last thing that a program ends, and it waits for nobody who reads them.
fn nobody_answers_who_asks_for_the_metrics_at_the_very_end() {
    let metrics = a_free_address();
    let mut program = Running::start_with("work-waits", &[(METRICS, metrics)]);
    program.says("starting");
    program.says("working");
    // Half a request, so that it is still under way at the end, however fast the program is.
    let mut late = TcpStream::connect(metrics).unwrap();
    late.write_all(b"GET /metrics HTTP/1.1\r\n").unwrap();
    program.signal();
    assert_eq!(program.exit_code(), Some(0));
    let mut answer = Vec::new();
    // It is an error if the program had not even taken the connection yet.
    let _ = late.read_to_end(&mut answer);
    assert_eq!(answer, b"");
}

/// The address of a server that reads one request, says this and closes the connection.
#[expect(clippy::disallowed_types, reason = "the listener is the server")]
fn a_server_that_only_says(answer: &'static [u8]) -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        // The request comes in one piece.
        assert!(stream.read(&mut [0; 1024]).unwrap() > 0);
        stream.write_all(answer).unwrap();
    });
    address
}

fn a_connection_that_is_closed_without_a_byte_is_no_answer() {
    assert_eq!(get(a_server_that_only_says(b""), "/"), None);
}

fn a_part_of_an_answer_is_an_error() {
    let whole = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nwell";
    let answer = get(a_server_that_only_says(whole), "/");
    assert_eq!(answer, Some((200, "well".to_owned())));
    for part in [&whole[..9], &whole[..30], &whole[..whole.len() - 1]] {
        let address = a_server_that_only_says(part);
        assert!(std::panic::catch_unwind(|| get(address, "/")).is_err());
    }
}
