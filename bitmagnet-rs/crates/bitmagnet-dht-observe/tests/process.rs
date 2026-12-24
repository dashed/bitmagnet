//! The real program, from its start to the end that a signal asks for.

use std::io::{ErrorKind, Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(60);

fn a_free_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// The status and the body, or nothing while nobody listens.
fn get(address: SocketAddr, path: &str) -> Option<(u16, String)> {
    let mut stream = match TcpStream::connect(address) {
        Ok(stream) => stream,
        Err(error) if error.kind() == ErrorKind::ConnectionRefused => return None,
        Err(error) => panic!("{error}"),
    };
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nhost: observer\r\nconnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").expect("a head and a body");
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    Some((status, body.to_owned()))
}

/// Never leaves the program behind, also if the test fails.
struct Observer(Child);

impl Drop for Observer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn a_signal_ends_the_observer_well() {
    let http = a_free_address();
    let metrics = a_free_address();
    let mut observer = Observer(
        Command::new(env!("CARGO_BIN_EXE_bitmagnet-dht-observe"))
            .env_clear()
            .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
            .args(["--http-server-local-address", &http.to_string()])
            .args(["--dht-server-port", "0"])
            // Nobody answers there.
            .args(["--dht-crawler-bootstrap-nodes", "127.0.0.1:9"])
            .spawn()
            .unwrap(),
    );
    let began = Instant::now();
    while get(http, "/readyz").is_none_or(|(_, body)| !body.contains(r#""lifecycle":"ready""#)) {
        assert!(began.elapsed() < PATIENCE, "it does not start");
        assert_eq!(observer.0.try_wait().unwrap(), None, "it has ended");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(get(http, "/livez").unwrap().0, 200);
    assert_eq!(
        get(http, "/readyz").unwrap().0,
        503,
        "nobody has answered it"
    );
    let (status, metrics) = get(metrics, "/metrics").unwrap();
    assert_eq!(status, 200);
    assert!(metrics.contains("\nbitmagnet_dht_observe_runtime_active 1\n"));

    let kill = Command::new("kill")
        .args(["-TERM", &observer.0.id().to_string()])
        .status();
    assert!(kill.unwrap().success());
    let began = Instant::now();
    let status = loop {
        if let Some(status) = observer.0.try_wait().unwrap() {
            break status;
        }
        assert!(began.elapsed() < PATIENCE, "it does not stop");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(0));
}
