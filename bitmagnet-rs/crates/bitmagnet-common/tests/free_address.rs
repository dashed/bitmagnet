//! What the tests that start a server need from their address.

#[path = "support/address.rs"]
mod address;

use std::io::ErrorKind;

use address::a_free_address;
use tokio::net::{TcpListener, TcpSocket, TcpStream};

#[tokio::test]
async fn nobody_else_gets_the_port() {
    let address = a_free_address();
    // Only whoever allows it, as servers do, may have the port as well.
    let other = TcpSocket::new_v4().unwrap();
    let refused = other.bind(address).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::AddrInUse);
    assert_ne!(a_free_address(), address);
}

#[tokio::test]
async fn one_server_after_the_other_can_listen_there() {
    let address = a_free_address();
    for _ in 0..2 {
        let refused = TcpStream::connect(address).await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ConnectionRefused);

        let server = TcpListener::bind(address).await.unwrap();
        let client = TcpStream::connect(address).await.unwrap();
        let (_, from) = server.accept().await.unwrap();
        assert_eq!(from, client.local_addr().unwrap());

        let second = TcpListener::bind(address).await.unwrap_err();
        assert_eq!(second.kind(), ErrorKind::AddrInUse, "only one at a time");
    }
}
