//! Stands between a queue worker and PostgreSQL, and breaks what they say.
//!
//! It finds two things in the worker's requests: the first statement of a claim
//! (`bitmagnet-queue`'s `claim.rs`), and the `COMMIT` of the same transaction.
//! It can fail or hold a claim, hold that `COMMIT`, and cut the connection on
//! either side. The worker is not changed for it, and cannot tell it from a
//! network and a server that do this.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::Result;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// The statement that each claim starts with, and nothing else runs.
const CLAIM: &[u8] = b"SET LOCAL lock_timeout = '30s'";

/// What becomes of the next claims.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Claims {
    Pass,
    /// The connection breaks.
    Fail,
    /// No answer comes, until this is changed.
    Hang,
}

/// What one connection lets through: less and less.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Flow {
    Open,
    /// The server gets everything, but the worker gets no answer.
    Unanswered,
    /// The server's side is closed, and the worker does not know it yet.
    Severed,
    Closed,
}

pub(crate) struct Proxy {
    pub(crate) address: SocketAddr,
    server: SocketAddr,
    claims: watch::Sender<Claims>,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    /// When each claim was sent.
    polls: Vec<Instant>,
    /// The connection of the last claim.
    claimer: Option<Arc<Link>>,
}

/// One connection of a worker.
pub(crate) struct Link {
    flow: watch::Sender<Flow>,
    /// Hold the claim's `COMMIT` when it comes.
    holds: watch::Sender<bool>,
    /// A claim or a `COMMIT` is held here.
    held: watch::Sender<bool>,
}

impl Link {
    /// Holds the `COMMIT` of the job that this connection has claimed.
    pub(crate) fn hold_commit(&self) {
        self.holds.send_replace(true);
    }

    pub(crate) fn let_commit_go(&self) {
        self.holds.send_replace(false);
    }

    /// The claim or the `COMMIT` has been sent, and is held.
    pub(crate) fn is_held(&self) -> bool {
        *self.held.borrow()
    }

    /// Lets the server do what it is sent, but keeps the answers.
    pub(crate) fn keep_answers(&self) {
        self.flow.send_replace(Flow::Unanswered);
    }

    /// The server loses the connection. The worker is told by [`Self::close`].
    pub(crate) fn sever(&self) {
        self.flow.send_replace(Flow::Severed);
    }

    pub(crate) fn close(&self) {
        self.flow.send_replace(Flow::Closed);
    }
}

impl Proxy {
    pub(crate) async fn start(server: SocketAddr) -> Result<Arc<Self>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = Arc::new(Self {
            address: listener.local_addr()?,
            server,
            claims: watch::Sender::new(Claims::Pass),
            seen: Mutex::default(),
        });
        let accepting = Arc::clone(&proxy);
        tokio::spawn(async move {
            while let Ok((worker, _)) = listener.accept().await {
                let proxy = Arc::clone(&accepting);
                tokio::spawn(async move { proxy.connect(worker).await });
            }
        });
        Ok(proxy)
    }

    pub(crate) fn set_claims(&self, claims: Claims) {
        self.claims.send_replace(claims);
    }

    /// How many claims have been sent.
    pub(crate) fn polls(&self) -> usize {
        self.seen.lock().expect("seen").polls.len()
    }

    pub(crate) fn poll(&self, number: usize) -> Option<Instant> {
        self.seen.lock().expect("seen").polls.get(number).copied()
    }

    /// The connection of the last claim.
    pub(crate) fn claimer(&self) -> Option<Arc<Link>> {
        self.seen.lock().expect("seen").claimer.clone()
    }

    async fn connect(&self, worker: TcpStream) {
        let Ok(server) = TcpStream::connect(self.server).await else {
            return;
        };
        let _ = (worker.set_nodelay(true), server.set_nodelay(true));
        let link = Arc::new(Link {
            flow: watch::Sender::new(Flow::Open),
            holds: watch::Sender::new(false),
            held: watch::Sender::new(false),
        });
        let (from_worker, to_worker) = worker.into_split();
        let (from_server, to_server) = server.into_split();
        tokio::spawn(answers(Arc::clone(&link), from_server, to_worker));
        // Whatever ends this, the server sees the connection close.
        let _ = self.requests(&link, from_worker, to_server).await;
        link.held.send_replace(false);
    }

    async fn requests(
        &self,
        link: &Arc<Link>,
        mut worker: OwnedReadHalf,
        mut server: OwnedWriteHalf,
    ) -> Result<()> {
        let mut flow = link.flow.subscribe();
        let mut buffer = Vec::new();
        let mut names = HashSet::new();
        let (mut started, mut claiming) = (false, false);
        loop {
            while let Some(message) = next_message(&mut buffer, &mut started) {
                let cut = match request(&message, &mut names) {
                    Request::Claim => {
                        claiming = true;
                        {
                            let mut seen = self.seen.lock().expect("seen");
                            seen.polls.push(Instant::now());
                            seen.claimer = Some(Arc::clone(link));
                        }
                        let mut claims = self.claims.subscribe();
                        link.held.send_replace(*claims.borrow() == Claims::Hang);
                        tokio::select! {
                            claims = claims.wait_for(|claims| *claims != Claims::Hang) => {
                                *claims? == Claims::Fail
                            }
                            _ = flow.wait_for(|flow| *flow >= Flow::Severed) => true,
                        }
                    }
                    Request::End { commits } => {
                        let ends_claim = std::mem::take(&mut claiming);
                        if commits && ends_claim && *link.holds.borrow() {
                            let mut holds = link.holds.subscribe();
                            link.held.send_replace(true);
                            tokio::select! {
                                _ = holds.wait_for(|holds| !*holds) => false,
                                _ = flow.wait_for(|flow| *flow >= Flow::Severed) => true,
                            }
                        } else {
                            false
                        }
                    }
                    Request::Other => false,
                };
                link.held.send_replace(false);
                if cut {
                    if *link.flow.borrow() != Flow::Severed {
                        link.close();
                    }
                    return Ok(());
                }
                server.write_all(&message).await?;
            }
            let read = tokio::select! {
                read = worker.read_buf(&mut buffer) => read?,
                _ = flow.wait_for(|flow| *flow >= Flow::Severed) => 0,
            };
            if read == 0 {
                return Ok(());
            }
        }
    }
}

/// Passes the server's answers on. The worker's side stays open while the flow
/// is `Unanswered` or `Severed`.
async fn answers(link: Arc<Link>, mut server: OwnedReadHalf, mut worker: OwnedWriteHalf) {
    let mut flow = link.flow.subscribe();
    let mut buffer = vec![0; 16 * 1024];
    loop {
        let read = tokio::select! {
            read = server.read(&mut buffer) => read.unwrap_or(0),
            _ = flow.wait_for(|flow| *flow == Flow::Closed) => return,
        };
        let open = flow.wait_for(|flow| matches!(flow, Flow::Open | Flow::Closed));
        let closed = open.await.map_or(true, |flow| *flow == Flow::Closed);
        if closed || read == 0 || worker.write_all(&buffer[..read]).await.is_err() {
            return;
        }
    }
}

/// Takes the next whole message off the front of `buffer`.
fn next_message(buffer: &mut Vec<u8>, started: &mut bool) -> Option<Vec<u8>> {
    // The first message has no type.
    let kind = usize::from(*started);
    let length = buffer.get(kind..kind + 4)?;
    let length = kind + u32::from_be_bytes(length.try_into().expect("four bytes")) as usize;
    if buffer.len() < length {
        return None;
    }
    *started = true;
    let rest = buffer.split_off(length);
    Some(std::mem::replace(buffer, rest))
}

enum Request {
    Claim,
    /// `COMMIT` or `ROLLBACK`.
    End {
        commits: bool,
    },
    Other,
}

/// `claims` has the names of the prepared statements that start a claim.
fn request(message: &[u8], claims: &mut HashSet<Vec<u8>>) -> Request {
    let Some((kind, body)) = message.split_first() else {
        return Request::Other;
    };
    let mut strings = body.get(4..).unwrap_or_default().split(|byte| *byte == 0);
    let (first, second) = (
        strings.next().unwrap_or_default(),
        strings.next().unwrap_or_default(),
    );
    match kind {
        b'P' if second == CLAIM => {
            claims.insert(first.to_owned());
            Request::Other
        }
        b'P' => {
            claims.remove(first);
            Request::Other
        }
        b'B' if claims.contains(second) => Request::Claim,
        b'Q' if first == b"COMMIT" => Request::End { commits: true },
        b'Q' if first == b"ROLLBACK" => Request::End { commits: false },
        _ => Request::Other,
    }
}
