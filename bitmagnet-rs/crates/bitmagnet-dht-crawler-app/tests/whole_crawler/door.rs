//! The way to a server, which can be shut or fall silent. To a crawler that is a database that has gone,
//! or one that no longer answers.

use std::net::{Ipv4Addr, SocketAddr};

use tokio::io::{copy, copy_bidirectional, sink};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Open,
    Shut,
    Silent,
}

pub(crate) struct Door {
    pub(crate) address: SocketAddr,
    way: watch::Sender<Way>,
}

impl Door {
    pub(crate) async fn before(server: SocketAddr) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await;
        let listener = listener.expect("listen for the crawler");
        let address = listener.local_addr().expect("the door's address");
        let (way, watched) = watch::channel(Way::Open);
        tokio::spawn(keep(listener, address, server, watched));
        Self { address, way }
    }

    /// Ends all connections, and refuses new ones.
    pub(crate) fn shut(&self) {
        self.way.send_replace(Way::Shut);
    }

    /// Nothing comes through any more, and no connection ends. New ones are taken, and get no answer.
    /// All of them stay like this after the door has opened again.
    pub(crate) fn fall_silent(&self) {
        self.way.send_replace(Way::Silent);
    }

    pub(crate) fn open(&self) {
        self.way.send_replace(Way::Open);
    }
}

/// Lets everything through until the way falls silent. Then it only waits for the client to give up.
async fn pass(mut client: TcpStream, server: SocketAddr, mut way: watch::Receiver<Way>) {
    let Ok(mut server) = TcpStream::connect(server).await else {
        return;
    };
    tokio::select! {
        biased;
        _ = way.wait_for(|way| *way == Way::Silent) => {}
        _ = copy_bidirectional(&mut client, &mut server) => return,
    }
    let _ = copy(&mut client, &mut sink()).await;
}

async fn keep(
    mut listener: TcpListener,
    address: SocketAddr,
    server: SocketAddr,
    mut way: watch::Receiver<Way>,
) {
    let mut passing = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (client, _) = accepted.expect("a connection");
                passing.spawn(pass(client, server, way.clone()));
            }
            changed = way.changed() => {
                if changed.is_err() {
                    return;
                }
                if *way.borrow_and_update() != Way::Shut {
                    continue;
                }
                drop(listener);
                // Nobody else gets the port, and it refuses connections until somebody listens.
                let place = TcpSocket::new_v4().expect("a socket");
                place.set_reuseaddr(true).expect("take the port again");
                place.bind(address).expect("the port that was ours");
                passing.shutdown().await;
                if way.wait_for(|way| *way != Way::Shut).await.is_err() {
                    return;
                }
                listener = place.listen(1_024).expect("listen again");
            }
        }
        while passing.try_join_next().is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;
    use std::time::Duration;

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

    /// Says everything that it hears.
    async fn echo() -> SocketAddr {
        let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = server.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = server.accept().await {
                tokio::spawn(async move {
                    let (mut reads, mut writes) = stream.split();
                    let _ = copy(&mut reads, &mut writes).await;
                });
            }
        });
        address
    }

    async fn is_silent(stream: &mut TcpStream) -> bool {
        stream.write_all(b"c").await.expect("it is still open");
        let answer = tokio::time::timeout(Duration::from_millis(200), stream.read_u8());
        answer.await.is_err()
    }

    #[tokio::test]
    async fn a_door_that_fell_silent_keeps_its_connections() {
        let door = Door::before(echo().await).await;
        let mut old = TcpStream::connect(door.address).await.unwrap();
        assert!(!is_silent(&mut old).await);
        door.fall_silent();
        // Until the connection has heard of it.
        while !is_silent(&mut old).await {}
        let mut young = TcpStream::connect(door.address).await.unwrap();
        assert!(is_silent(&mut young).await);
        door.open();
        while !is_open(&door).await {}
        assert!(is_silent(&mut old).await && is_silent(&mut young).await);
    }

    #[tokio::test]
    async fn a_door_that_was_shut_opens_again() {
        let door = Door::before(echo().await).await;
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
