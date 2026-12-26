//! The way to a server, which can be shut or fall silent. To a program that is a database that has gone,
//! or one that no longer answers.

use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tokio::io::{copy, sink, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{watch, Notify};
use tokio::task::JoinSet;

const KEPT: &str = "somebody keeps the door";
/// So long may a program that is just starting hold a copy of what this one had open.
const A_START_TAKES: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Open,
    Shut,
    Silent,
}

/// Waits for a question with the last of these words, on the first connection that has asked with all the
/// others before, in this order. Without the quotes that Go puts around names.
struct Ear {
    words: &'static [&'static str],
    /// The client's port.
    heard: OnceLock<u16>,
    go_on: Notify,
}

/// What the ear knows of one connection.
#[derive(Default)]
struct Heard {
    /// How many of the words.
    words: usize,
    /// The end of what the client said, in which no word was found.
    last: Vec<u8>,
}

impl Ear {
    fn hears(&self, port: u16, heard: &mut Heard, says: &[u8]) -> bool {
        let last = &mut heard.last;
        last.extend(says.iter().filter(|byte| **byte != b'"'));
        while let Some(words) = self.words.get(heard.words) {
            let words = words.as_bytes();
            let Some(at) = last.windows(words.len()).position(|part| part == words) else {
                last.drain(..last.len().saturating_sub(words.len() - 1));
                return false;
            };
            last.drain(..at + words.len());
            heard.words += 1;
        }
        // Only once, and only for one of them.
        self.heard.set(port).is_ok()
    }
}

pub(crate) struct Door {
    pub(crate) address: SocketAddr,
    way: watch::Sender<Way>,
    ear: Option<Arc<Ear>>,
}

impl Door {
    pub(crate) async fn before(server: SocketAddr) -> Self {
        Self::start(server, None).await
    }

    /// The first question with the last of these words waits here, until somebody says how it goes on. The
    /// same client has said the others before, in this order.
    pub(crate) async fn listening(server: SocketAddr, words: &'static [&'static str]) -> Self {
        let ear = Ear {
            words,
            heard: OnceLock::new(),
            go_on: Notify::new(),
        };
        Self::start(server, Some(Arc::new(ear))).await
    }

    async fn start(server: SocketAddr, ear: Option<Arc<Ear>>) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await;
        let listener = listener.expect("listen for the crawler");
        let address = listener.local_addr().expect("the door's address");
        let (way, watched) = watch::channel(Way::Open);
        tokio::spawn(keep(listener, address, server, watched, ear.clone()));
        Self { address, way, ear }
    }

    /// The port of the client whose question waits, or has waited.
    pub(crate) fn heard(&self) -> Option<u16> {
        self.ear.as_ref()?.heard.get().copied()
    }

    /// Lets the question that waits through.
    pub(crate) fn go_on(&self) {
        self.ear.as_ref().expect("a question").go_on.notify_one();
    }

    pub(crate) fn is_silent(&self) -> bool {
        *self.way.borrow() == Way::Silent
    }

    /// Ends all connections, and refuses new ones.
    pub(crate) fn shut(&self) {
        self.way.send(Way::Shut).expect(KEPT);
    }

    /// Nothing comes through any more, not even that somebody has closed a connection. So the server keeps
    /// what a client had, such as a transaction and its locks, also if the client has given up. New
    /// connections are taken, and get no answer. All of them stay like this after the door has opened again.
    pub(crate) fn fall_silent(&self) {
        self.way.send(Way::Silent).expect(KEPT);
    }

    pub(crate) fn open(&self) {
        self.way.send(Way::Open).expect(KEPT);
    }
}

/// Lets everything through until the way falls silent. Then the server hears nothing more, until this ends.
async fn pass(
    mut client: TcpStream,
    server: SocketAddr,
    mut way: watch::Receiver<Way>,
    ear: Option<Arc<Ear>>,
) {
    let port = client.peer_addr().map_or(0, |address| address.port());
    let Ok(mut server) = TcpStream::connect(server).await else {
        return;
    };
    {
        let (mut asks, mut hears) = client.split();
        let (mut answers, mut gets) = server.split();
        let questions = async {
            let (mut buffer, mut heard) = (vec![0; 64 * 1024], Heard::default());
            while let Ok(length @ 1..) = asks.read(&mut buffer).await {
                let says = &buffer[..length];
                if let Some(ear) = &ear {
                    if ear.hears(port, &mut heard, says) {
                        ear.go_on.notified().await;
                    }
                }
                if gets.write_all(says).await.is_err() {
                    return;
                }
            }
        };
        tokio::select! {
            biased;
            _ = way.wait_for(|way| *way == Way::Silent) => {}
            () = questions => return,
            _ = copy(&mut answers, &mut hears) => return,
        }
    }
    // It reads on, so that the client can send as much as it likes.
    let _ = copy(&mut client, &mut sink()).await;
    std::future::pending().await
}

async fn keep(
    mut listener: TcpListener,
    address: SocketAddr,
    server: SocketAddr,
    mut way: watch::Receiver<Way>,
    ear: Option<Arc<Ear>>,
) {
    let mut passing = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (client, _) = accepted.expect("a connection");
                passing.spawn(pass(client, server, way.clone(), ear.clone()));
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
                let place = take_again(address).await;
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
    async fn a_question_waits_at_the_door() {
        let door = Door::listening(echo().await, &["first", "the words"]).await;
        let mut one = TcpStream::connect(door.address).await.unwrap();
        // The last ones alone say nothing. The others come in two parts, and with quotes.
        one.write_all(b"the words, first, \"the\" wo")
            .await
            .unwrap();
        let mut answer = [0; 26];
        one.read_exact(&mut answer).await.unwrap();
        assert_eq!(door.heard(), None);
        one.write_all(b"rds").await.unwrap();
        let answer = tokio::time::timeout(Duration::from_millis(200), one.read_u8());
        assert!(answer.await.is_err());
        assert_eq!(door.heard(), Some(one.local_addr().unwrap().port()));
        // Only the first question waits, and nobody else does.
        let mut other = TcpStream::connect(door.address).await.unwrap();
        other.write_all(b"first the words").await.unwrap();
        assert_eq!(other.read_u8().await.unwrap(), b'f');
        door.go_on();
        assert_eq!(one.read_u8().await.unwrap(), b'r');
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
