//! Stands between a queue worker and PostgreSQL, and breaks what they say.
//!
//! It finds three things in the worker's requests: the statement of a claim
//! (`bitmagnet-queue`'s `claim.rs`), the one that settles its job, and the
//! `COMMIT` of the same transaction. It can fail or hold a claim, hold that
//! `COMMIT`, cut the connection on either side, and fall silent at a [`Moment`].
//! The worker is not changed for it, and cannot tell it from a network and a
//! server that do this.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;

use anyhow::Result;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// What a worker writes before the handler of a claimed job runs, and nothing else.
const NOTE: &[u8] = b"SELECT public.queue_job_start($1, $2::text::uuid)";
const BATCH_NOTE: &[u8] =
    b"SELECT public.process_torrent_batch_queue_job_start($1, $2::text::uuid)";
/// The first statement of the `process_torrent` handler, and of nothing else in that
/// program.
const READ: &[u8] = b"BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY;";

/// Statements before which a worker can be stopped.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(crate) enum Place {
    Claim,
    Note,
    Read,
}

/// How a worker goes on from a [`Place`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Then {
    /// The server gets the statement.
    Passes,
    /// The connection breaks, and the server never gets it.
    Breaks,
}

#[derive(Default)]
struct Stops {
    on: bool,
    /// Where a worker waits, and what it has been told since.
    waiting: BTreeMap<Place, Option<Then>>,
}

/// What becomes of the next claims.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Claims {
    Pass,
    /// The connection breaks.
    Fail,
    /// No answer comes, until this is changed.
    Hang,
}

/// When the worker's connections fall silent. The server gets the request of this
/// moment and does what it says, and the worker never hears of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Moment {
    AtTheClaim,
    /// The handler takes its snapshot after its start has committed.
    DuringTheJob,
    AtTheSettle,
    AtTheCommit,
    /// The first request after the `COMMIT`, by which the pool finds out whether the
    /// connection still works.
    OnTheWayBack,
}

struct Silence {
    at: Moment,
    /// All connections that are open then, and not only the one of that request.
    on_all: bool,
    /// Only a claim that started after this silence was requested can reach its job.
    /// A claim lost in an earlier poll might never have sent COMMIT or ROLLBACK.
    claiming: bool,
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
    stops: watch::Sender<Stops>,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    /// When each claim was sent.
    polls: Vec<Instant>,
    /// The connection of the last claim.
    claimer: Option<Arc<Link>>,
    links: Vec<Weak<Link>>,
    /// The next one, until it comes.
    silence: Option<Silence>,
}

/// One connection of a worker.
pub(crate) struct Link {
    flow: watch::Sender<Flow>,
    /// Hold the claim's `COMMIT` when it comes.
    holds: watch::Sender<bool>,
    /// A claim or a `COMMIT` is held here.
    held: watch::Sender<bool>,
    /// The server still has to answer.
    is_asked: AtomicBool,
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

    /// An answer is under way that the worker will hear.
    fn is_busy(&self) -> bool {
        self.is_asked.load(Ordering::SeqCst) && *self.flow.borrow() == Flow::Open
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
            stops: watch::Sender::default(),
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

    /// From now on a worker stops at each [`Place`].
    pub(crate) fn stop_everywhere(&self) {
        self.stops.send_modify(|stops| stops.on = true);
    }

    /// The places where a worker waits, and has not been told yet how to go on.
    pub(crate) fn stopped_at(&self) -> Vec<Place> {
        let stops = self.stops.borrow();
        let waiting = stops.waiting.iter().filter(|(_, then)| then.is_none());
        waiting.map(|(place, _)| *place).collect()
    }

    pub(crate) fn go_on(&self, from: Place, then: Then) {
        self.stops.send_modify(|stops| {
            if let Some(told) = stops.waiting.get_mut(&from) {
                *told = Some(then);
            }
        });
    }

    /// Breaks all connections that wait at a [`Place`], and returns when that is done.
    pub(crate) async fn break_all(&self) {
        for place in self.stopped_at() {
            self.go_on(place, Then::Breaks);
        }
        let mut stops = self.stops.subscribe();
        let _ = stops.wait_for(|stops| stops.waiting.is_empty()).await;
    }

    /// Whether the connection breaks here.
    async fn breaks_at(&self, place: Place) -> Result<bool> {
        let mut stops = self.stops.subscribe();
        if !stops.borrow().on {
            return Ok(false);
        }
        self.stops.send_modify(|stops| {
            stops.waiting.insert(place, None);
        });
        let told = |stops: &Stops| stops.waiting.get(&place).copied().flatten();
        let then = told(&*stops.wait_for(|stops| told(stops).is_some()).await?);
        self.stops.send_modify(|stops| {
            stops.waiting.remove(&place);
        });
        Ok(then == Some(Then::Breaks))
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

    /// The connections fall silent at this moment, once.
    pub(crate) fn fall_silent(&self, at: Moment, on_all: bool) {
        self.seen.lock().expect("seen").silence = Some(Silence {
            at,
            on_all,
            claiming: false,
        });
    }

    /// The silence has not come yet. It is called off if it hasn't.
    pub(crate) fn call_off(&self) -> bool {
        self.seen.lock().expect("seen").silence.take().is_some()
    }

    pub(crate) fn is_waiting_for_silence(&self) -> bool {
        self.seen.lock().expect("seen").silence.is_some()
    }

    /// The server still has to answer on a connection that is not silent.
    pub(crate) fn is_busy(&self) -> bool {
        let seen = self.seen.lock().expect("seen");
        let mut links = seen.links.iter().filter_map(Weak::upgrade);
        links.any(|link| link.is_busy())
    }

    /// A handler reads on another connection, after the start record. An earlier
    /// ping or a request to record the start is not yet a read.
    fn comes_to(&self, at: Option<Moment>, link: &Arc<Link>) {
        let mut seen = self.seen.lock().expect("seen");
        let is_other = !(seen.claimer.as_ref()).is_some_and(|claimer| Arc::ptr_eq(claimer, link));
        let Some(silence) = seen.silence.take_if(|silence| {
            Some(silence.at) == at
                && (silence.at != Moment::DuringTheJob || (silence.claiming && is_other))
        }) else {
            return;
        };
        link.keep_answers();
        if silence.on_all {
            let links = seen.links.iter().filter_map(Weak::upgrade);
            for other in links.filter(|other| *other.flow.borrow() == Flow::Open) {
                other.keep_answers();
            }
        }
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
            is_asked: AtomicBool::new(false),
        });
        {
            let mut seen = self.seen.lock().expect("seen");
            seen.links.retain(|link| link.strong_count() > 0);
            seen.links.push(Arc::downgrade(&link));
        }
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
        let mut names = HashMap::new();
        let (mut started, mut claiming, mut goes_back) = (false, false, false);
        loop {
            while let Some(message) = next_message(&mut buffer, &mut started) {
                let request = request(&message, &mut names);
                let mut moment = match request {
                    Request::At(Place::Claim) => Some(Moment::AtTheClaim),
                    Request::At(Place::Read) => Some(Moment::DuringTheJob),
                    Request::Settle => Some(Moment::AtTheSettle),
                    Request::End { commits: true } if claiming => Some(Moment::AtTheCommit),
                    _ => None,
                };
                if std::mem::take(&mut goes_back) {
                    moment = Some(Moment::OnTheWayBack);
                }
                let cut = match request {
                    Request::At(Place::Claim) => {
                        claiming = true;
                        {
                            let mut seen = self.seen.lock().expect("seen");
                            seen.polls.push(Instant::now());
                            seen.claimer = Some(Arc::clone(link));
                            if let Some(silence) = &mut seen.silence {
                                silence.claiming = true;
                            }
                        }
                        let mut claims = self.claims.subscribe();
                        link.held.send_replace(*claims.borrow() == Claims::Hang);
                        let fails = tokio::select! {
                            claims = claims.wait_for(|claims| *claims != Claims::Hang) => {
                                *claims? == Claims::Fail
                            }
                            _ = flow.wait_for(|flow| *flow >= Flow::Severed) => true,
                        };
                        fails || self.breaks_at(Place::Claim).await?
                    }
                    Request::At(place) => self.breaks_at(place).await?,
                    Request::End { commits } => {
                        let ends_claim = std::mem::take(&mut claiming);
                        if ends_claim {
                            if let Some(silence) = &mut self.seen.lock().expect("seen").silence {
                                silence.claiming = false;
                            }
                            goes_back = commits;
                        }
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
                    Request::Settle | Request::Other => false,
                };
                link.held.send_replace(false);
                if cut {
                    if *link.flow.borrow() != Flow::Severed {
                        link.close();
                    }
                    return Ok(());
                }
                link.is_asked.store(true, Ordering::SeqCst);
                if asks(&message) {
                    self.comes_to(moment, link);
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
        link.is_asked.store(false, Ordering::SeqCst);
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

#[derive(Clone, Copy)]
enum Request {
    /// It starts with the statement of this place.
    At(Place),
    /// The statement that settles the claimed job.
    Settle,
    /// `COMMIT` or `ROLLBACK`.
    End {
        commits: bool,
    },
    Other,
}

/// `names` has the prepared statements that claim or settle a job.
fn request(message: &[u8], names: &mut HashMap<Vec<u8>, Request>) -> Request {
    let Some((kind, body)) = message.split_first() else {
        return Request::Other;
    };
    let mut strings = body.get(4..).unwrap_or_default().split(|byte| *byte == 0);
    let (first, second) = (
        strings.next().unwrap_or_default(),
        strings.next().unwrap_or_default(),
    );
    match kind {
        b'P' => {
            names.insert(first.to_owned(), statement(second));
            Request::Other
        }
        b'B' => *names.get(second).unwrap_or(&Request::Other),
        b'Q' if first.starts_with(READ) => Request::At(Place::Read),
        b'Q' if first == b"COMMIT" => Request::End { commits: true },
        b'Q' if first == b"ROLLBACK" => Request::End { commits: false },
        _ => Request::Other,
    }
}

fn statement(sql: &[u8]) -> Request {
    if matches!(sql, NOTE | BATCH_NOTE) {
        return Request::At(Place::Note);
    }
    let sql = String::from_utf8_lossy(sql);
    let locks_a_job = sql.contains("FROM queue_jobs") && sql.contains("FOR UPDATE SKIP LOCKED");
    if (locks_a_job && !sql.contains("DELETE")) || sql.contains("process_torrent_batch_claim_job") {
        Request::At(Place::Claim)
    } else if sql.starts_with("UPDATE queue_jobs") || sql.contains("process_torrent_batch_settle") {
        Request::Settle
    } else {
        Request::Other
    }
}

/// Whether the message asks for something, as the ones that open a connection don't.
fn asks(message: &[u8]) -> bool {
    matches!(message[0], b'P' | b'B' | b'Q' | b'S')
}
