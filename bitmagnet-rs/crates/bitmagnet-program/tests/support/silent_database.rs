//! For the tests of programs that have a database. They include this file beside `support`.

use std::net::SocketAddr;
use std::time::Instant;

use crate::support::{a_free_address, get, Running};

/// Starts a program with a database that takes the connection and never says a word. That would hold
/// up the start for a long time, but a signal ends it well. Returns what the program said.
///
/// `start` gets the database's address, and those for HTTP and for the metrics.
#[expect(
    clippy::disallowed_types,
    reason = "it is the database, and later looks who has the port"
)]
pub(crate) fn a_signal_ends_the_wait_for_a_database(
    start: impl FnOnce(&str, SocketAddr, SocketAddr) -> Running,
) -> String {
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    silent.set_nonblocking(true).unwrap();
    let database = format!("postgres://nobody@{}/none", silent.local_addr().unwrap());
    let (http, metrics) = (a_free_address(), a_free_address());
    let began = Instant::now();
    let mut program = start(&database, http, metrics);
    let mut connection = None;
    program.runs_until("it asks its database", || {
        connection = silent.accept().ok();
        connection.is_some()
    });
    let accepted = began.elapsed();
    assert_eq!(
        get(metrics, "/metrics").unwrap().0,
        200,
        "whoever watches it sees the start (accepted at {accepted:?})"
    );
    let metrics_ok = began.elapsed();

    program.terminate();
    let termed = began.elapsed();
    let timeline =
        format!("accepted={accepted:?}, metrics_ok={metrics_ok:?}, term_sent={termed:?}");
    // Nothing was lost.
    let said = program.ends_with_note(0, &timeline);
    drop(std::net::TcpListener::bind(http).expect("nobody has its address any more"));
    said
}
