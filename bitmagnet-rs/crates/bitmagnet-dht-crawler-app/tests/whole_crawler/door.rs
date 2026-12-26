//! The way to a server, which can be shut. To a crawler that is a database that has gone.

use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

const KEPT: &str = "somebody keeps the door";
/// So long may a program that is just starting hold a copy of what this one had open.
const A_START_TAKES: Duration = Duration::from_secs(5);

pub(crate) struct Door {
    pub(crate) address: SocketAddr,
    is_open: watch::Sender<bool>,
}

impl Door {
    pub(crate) async fn before(server: SocketAddr) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await;
        let listener = listener.expect("listen for the crawler");
        let address = listener.local_addr().expect("the door's address");
        let (is_open, watched) = watch::channel(true);
        tokio::spawn(keep(listener, address, server, watched));
        Self { address, is_open }
    }

    /// Ends all connections, and refuses new ones.
    pub(crate) fn shut(&self) {
        self.is_open.send(false).expect(KEPT);
    }

    pub(crate) fn open(&self) {
        self.is_open.send(true).expect(KEPT);
    }
}

async fn keep(
    mut listener: TcpListener,
    address: SocketAddr,
    server: SocketAddr,
    mut is_open: watch::Receiver<bool>,
) {
    let mut passing = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (mut client, _) = accepted.expect("a connection");
                passing.spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(server).await {
                        let _ = copy_bidirectional(&mut client, &mut server).await;
                    }
                });
            }
            changed = is_open.changed() => {
                if changed.is_err() {
                    return;
                }
                if *is_open.borrow_and_update() {
                    continue;
                }
                drop(listener);
                // Nobody else gets the port, and it refuses connections until somebody listens.
                let place = take_again(address).await;
                passing.shutdown().await;
                if is_open.wait_for(|is_open| *is_open).await.is_err() {
                    return;
                }
                listener = place.listen(1_024).expect("listen again");
            }
        }
        while passing.try_join_next().is_some() {}
    }
}

/// The port of a listener that was closed. A program that another thread starts at that moment has a copy
/// of the listener, until it runs its own code.
async fn take_again(address: SocketAddr) -> TcpSocket {
    let began = Instant::now();
    loop {
        let place = TcpSocket::new_v4().expect("a socket");
        place.set_reuseaddr(true).expect("take the port again");
        match place.bind(address) {
            Ok(()) => return place,
            Err(error) if error.kind() == ErrorKind::AddrInUse => {
                assert!(
                    began.elapsed() < A_START_TAKES,
                    "the port that was ours: {error}"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Err(error) => panic!("the port that was ours: {error}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    /// Whether a new connection gets an answer from the server.
    async fn is_open(door: &Door) -> bool {
        match TcpStream::connect(door.address).await {
            Ok(mut stream) => {
                stream.write_all(b"a").await.expect("ask");
                stream.read_u8().await.expect("an answer") == b'a'
            }
            Err(error) => {
                assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
                false
            }
        }
    }

    #[tokio::test]
    async fn a_door_that_was_shut_opens_again() {
        let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = server.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = server.accept().await {
                tokio::spawn(async move {
                    let (mut reads, mut writes) = stream.split();
                    let _ = tokio::io::copy(&mut reads, &mut writes).await;
                });
            }
        });
        let door = Door::before(address).await;
        assert!(is_open(&door).await);
        for _ in 0..2 {
            let mut old = TcpStream::connect(door.address).await.unwrap();
            old.write_all(b"b").await.unwrap();
            assert_eq!(old.read_u8().await.unwrap(), b'b');
            door.shut();
            // The old connection ends, and there is no new one.
            assert!(old.read_u8().await.is_err());
            assert!(!is_open(&door).await);
            door.open();
            while !is_open(&door).await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}
