//! A program as a service manager and a monitor see it. The tests of the programs include this file.

#[path = "../../../bitmagnet-common/tests/support/address.rs"]
mod address;

use std::io::{ErrorKind, Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub(crate) use address::a_free_address;

const PATIENCE: Duration = Duration::from_secs(60);

/// It never outlives its test, also if that fails.
///
/// What it says is shown only if the test fails. The test harness writes the name of a test before it
/// and its result after it, on the same line, and CI looks for both. A log in between hides them.
pub(crate) struct Running {
    child: Child,
    said: Option<JoinHandle<Vec<u8>>>,
}

impl Running {
    pub(crate) fn start(program: &str, set_up: impl FnOnce(&mut Command)) -> Self {
        let mut command = Command::new(program);
        command.env_clear();
        set_up(&mut command);
        let (mut reads, writes) = std::io::pipe().unwrap();
        command.stdout(writes.try_clone().unwrap()).stderr(writes);
        let child = command.spawn().unwrap();
        // Somebody has to read all the time, or a program that says much would wait.
        let said = std::thread::spawn(move || {
            let mut said = Vec::new();
            let _ = reads.read_to_end(&mut said);
            said
        });
        Self {
            child,
            said: Some(said),
        }
    }

    /// Asks again and again until the answer is yes. The program must not end in the meantime.
    pub(crate) fn runs_until(&mut self, what: &str, mut is_so: impl FnMut() -> bool) {
        let began = Instant::now();
        while !is_so() {
            assert!(began.elapsed() < PATIENCE, "never happened: {what}");
            assert_eq!(
                self.child.try_wait().unwrap(),
                None,
                "it ended before: {what}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    pub(crate) fn terminate(&self) {
        self.signal("TERM");
    }

    pub(crate) fn signal(&self, name: &str) {
        let kill = Command::new("kill")
            .args(["-s", name, &self.child.id().to_string()])
            .status();
        assert!(kill.unwrap().success());
    }

    /// Waits for its end, and returns what it said. The comparison is in here, so that a wrong code
    /// shows that. Nobody has a code who was killed.
    pub(crate) fn ends_with(mut self, code: impl Into<Option<i32>>) -> String {
        let began = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(began.elapsed() < PATIENCE, "it does not end");
            std::thread::sleep(Duration::from_millis(50));
        };
        assert_eq!(status.code(), code.into(), "{status}");
        self.said()
    }

    /// Only for a program that has ended.
    fn said(&mut self) -> String {
        let said = self.said.take().and_then(|said| said.join().ok());
        String::from_utf8_lossy(said.as_deref().unwrap_or_default()).into_owned()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if std::thread::panicking() {
            eprintln!("The program said:\n{}", self.said());
        }
    }
}

/// The status and the body, or nothing while nobody listens.
pub(crate) fn get(address: SocketAddr, path: &str) -> Option<(u16, String)> {
    ask(address, &format!("GET {path}"), "")
}

/// The same for any `method_and_path`. The body is JSON, if there is one.
pub(crate) fn ask(address: SocketAddr, method_and_path: &str, body: &str) -> Option<(u16, String)> {
    let mut stream = match TcpStream::connect(address) {
        Ok(stream) => stream,
        Err(error) if error.kind() == ErrorKind::ConnectionRefused => return None,
        Err(error) => panic!("{error}"),
    };
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    // An answer to HTTP/1.1 may come in chunks, and their lengths stand in the middle of its text.
    let request = format!(
        "{method_and_path} HTTP/1.0\r\nhost: program\r\nconnection: close\r\n\
         content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").expect("a head and a body");
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    Some((status, body.to_owned()))
}
