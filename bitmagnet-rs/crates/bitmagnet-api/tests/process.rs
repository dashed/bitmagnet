//! The real program, from its start to its end.

#[path = "../../bitmagnet-program/tests/support/silent_database.rs"]
mod silent_database;
#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use silent_database::a_signal_ends_the_wait_for_a_database;
use support::{a_free_address, ask, get, Running};

const GRACE: &str = "terminationGracePeriodSeconds";

fn start(database: &str, http: SocketAddr, settings: &[(&str, &str)]) -> Running {
    Running::start(env!("CARGO_BIN_EXE_bitmagnet-api"), |command| {
        command
            .env("BITMAGNET_POSTGRES_DSN", database)
            .envs(settings.iter().copied())
            .args(["--listen-addr", &http.to_string()]);
    })
}

#[test]
fn a_signal_ends_an_api_that_waits_for_its_database() {
    let said = a_signal_ends_the_wait_for_a_database(|database, http, metrics| {
        let settings = [
            ("BITMAGNET_METRICS_ADDR", &*metrics.to_string()),
            ("BITMAGNET_API_TIME_LIMIT", "30s"),
        ];
        start(database, http, &settings)
    });
    assert!(said.contains(&format!("{GRACE} of 38")), "{said}");
}

/// Says what PostgreSQL says to a client that it lets in. Returns when the client asks for something.
fn greets(client: &mut TcpStream) -> std::io::Result<()> {
    let mut length = [0; 4];
    client.read_exact(&mut length)?;
    let mut hello = vec![0; u32::from_be_bytes(length) as usize - length.len()];
    client.read_exact(&mut hello)?;
    // "You are in", and "I am ready, and there is no transaction".
    client.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")?;
    client.read_exact(&mut [0])
}

/// Its address, and the connections that have asked for something. They get no answer.
#[expect(clippy::disallowed_types, reason = "it is the database")]
fn a_database_that_only_greets() -> (String, mpsc::Receiver<TcpStream>) {
    let database = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = database.local_addr().unwrap();
    let (asks, asked) = mpsc::channel();
    std::thread::spawn(move || {
        for client in database.incoming() {
            let mut client = client.unwrap();
            if greets(&mut client).is_ok() && asks.send(client).is_err() {
                break;
            }
        }
    });
    let address = format!("postgres://nobody@{address}/none?sslmode=disable");
    (address, asked)
}

/// With the default limits, a search of 21 seconds is nearly the longest that there can be.
#[test]
fn a_stop_waits_for_a_request_that_takes_nearly_its_whole_limit() {
    let (database, asked) = a_database_that_only_greets();
    let http = a_free_address();
    let mut api = start(&database, http, &[("SEARCH_TIME_LIMIT", "21s")]);
    api.runs_until("it answers", || get(http, "/api/version").is_some());
    let client = std::thread::spawn(move || ask(http, "POST /api/torrents/search", "{}"));
    let connection = asked.recv_timeout(Duration::from_secs(60)).unwrap();

    let stopped = Instant::now();
    api.terminate();
    let (status, answer) = client.join().unwrap().unwrap();
    assert_eq!(status, 504, "{answer}");
    assert!(answer.contains("timed_out"), "{answer}");
    let waited = stopped.elapsed();
    assert!(waited > Duration::from_secs(19), "{waited:?}");
    // Nobody waits for the database at the end.
    drop((connection, asked));
    let said = api.ends_with(0);
    assert!(!said.contains(GRACE), "{said}");
}
