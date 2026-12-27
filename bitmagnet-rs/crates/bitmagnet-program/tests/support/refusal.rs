//! A listener closing while a request is still in flight. Include beside `support`.

use std::io::{self, ErrorKind};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use super::support::Running;

/// Keep the first request held until the listener refuses another connection.
/// A reset can race the stop. Even a connection that ends without a byte was accepted.
pub(crate) fn wait_for_refusal(program: &mut Running, address: SocketAddr) {
    program.runs_until("the listener refuses new connections", || {
        let probe = TcpStream::connect_timeout(&address, Duration::from_secs(1));
        refused(probe.map(drop)).expect("probe the closing listener")
    });
}

pub(crate) fn refused(probe: io::Result<()>) -> io::Result<bool> {
    match probe {
        Ok(()) => Ok(false),
        Err(error) => match error.kind() {
            ErrorKind::ConnectionRefused => Ok(true),
            ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::Interrupted
            | ErrorKind::TimedOut => Ok(false),
            _ => Err(error),
        },
    }
}
