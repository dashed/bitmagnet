//! The real program, from its start to its end.

#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::net::TcpListener;

use support::{a_free_address, get, Running};

/// The database takes the connection and never says a word.
#[test]
fn a_signal_ends_an_api_that_waits_for_its_database() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    silent.set_nonblocking(true).unwrap();
    let database = format!("postgres://api@{}/none", silent.local_addr().unwrap());
    let (http, metrics) = (a_free_address(), a_free_address());
    let mut api = Running::start(env!("CARGO_BIN_EXE_bitmagnet-api"), |command| {
        command
            .env("BITMAGNET_POSTGRES_DSN", database)
            .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
            .args(["--listen-addr", &http.to_string()]);
    });
    let mut connection = None;
    api.runs_until("it asks its database", || {
        connection = silent.accept().ok();
        connection.is_some()
    });
    assert_eq!(
        get(metrics, "/metrics").unwrap().0,
        200,
        "whoever watches it sees the start"
    );

    api.terminate();
    assert_eq!(api.exit_code(), Some(0), "nothing was lost");
    drop(TcpListener::bind(http).expect("nobody has its address any more"));
}
