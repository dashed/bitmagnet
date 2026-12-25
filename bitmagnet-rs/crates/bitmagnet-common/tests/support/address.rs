//! An address for a server that a test starts. Tests of other crates include this file.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Mutex;

use tokio::net::TcpSocket;

/// The sockets that keep the ports of this test program, until it ends.
static KEPT: Mutex<Vec<TcpSocket>> = Mutex::new(Vec::new());

/// A server can listen there, and nobody else gets the port while this test program runs.
///
/// A test that asks for a free port and gives it back can lose it before its server has it. So this
/// keeps a socket that has the port and doesn't listen. A server may have the port as well, because
/// both allow it with `SO_REUSEADDR`, as `TcpListener` and Go's `net.Listen` do. The system gives a port
/// that somebody has to nobody who asks for any free one. Until the server listens, clients are refused.
pub(crate) fn a_free_address() -> SocketAddr {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let address = socket.local_addr().unwrap();
    KEPT.lock().unwrap().push(socket);
    address
}
