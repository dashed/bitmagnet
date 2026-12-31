//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/dht_loop.spock` with the real
//! [`DhtConcurrentSupervisor`]. `drive-dht-loop.sh` starts it.
//!
//! What is real: the loop with its places, its lane of refusals, its counters and its waits, and the
//! responder with a real table. What is not: the socket is only as good or bad as a step says, and
//! everybody is admitted who finds a place. The clock is tokio's, paused, and only a tick moves it.
//!
//! The state is what the socket sees of the loop, and what the loop counts.

use std::collections::VecDeque;
use std::future::{poll_fn, Future};
use std::io::{BufRead as _, Write as _};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tokio::sync::{oneshot, Semaphore};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;

use crate::failed_receive::GONE_AFTER;
use crate::{
    ByteString, CryptoTransactionIdIssuer, DatagramReceiver, DatagramSender,
    DhtConcurrentSupervisor, DhtConcurrentSupervisorExit, DhtDispatcher, DhtInboundAdmissionPolicy,
    DhtInboundRateLimitDenial, DhtInboundStats, DhtInboundStatsSnapshot, DhtResponder, KTable,
    KrpcMessage, MessageArgs, NodeId, ReceivedDatagram, TransactionRegistry,
};

/// The first wait after a failed receive.
const TICK: Duration = Duration::from_millis(100);
/// How often everybody gets a turn before the driver looks. No chain of wake-ups is as long.
const TURNS: usize = 100;

#[derive(Clone, Debug, Default)]
struct Setup {
    places: usize,
    refusals: usize,
    queries: usize,
    glitches: usize,
    bug: Option<String>,
}

impl Setup {
    fn parse(words: &str) -> Self {
        let mut setup = Self::default();
        for word in words.split_whitespace() {
            let (name, value) = word.split_once('=').expect("NAME=VALUE");
            let number = || value.parse::<usize>().expect("a number");
            match name {
                "places" => setup.places = number(),
                "refusals" => setup.refusals = number(),
                "queries" => setup.queries = number(),
                "glitches" => setup.glitches = number(),
                "gone_after" => assert_eq!(number(), GONE_AFTER as usize, "the real limit"),
                "bug" => setup.bug = Some(value.to_owned()),
                _ => panic!("{name} is no setting"),
            }
        }
        setup
    }

    fn has_bug(&self, name: &str) -> bool {
        self.bug.as_deref() == Some(name)
    }
}

/// A reply to `Bad` cannot be sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Peer {
    Good,
    Bad,
}

impl Peer {
    fn parse(name: &Value) -> Self {
        match name.as_str() {
            Some("Good") => Self::Good,
            Some("Bad") => Self::Bad,
            _ => panic!("{name} is no peer"),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Good => "Good",
            Self::Bad => "Bad",
        }
    }

    fn address(self) -> SocketAddr {
        match self {
            Self::Good => "192.0.2.1:6881",
            Self::Bad => "192.0.2.2:0",
        }
        .parse()
        .unwrap()
    }

    fn at(address: SocketAddr) -> Self {
        [Self::Good, Self::Bad]
            .into_iter()
            .find(|peer| peer.address() == address)
            .expect("a reply goes to who asked")
    }
}

#[derive(Debug, thiserror::Error)]
#[error("on purpose")]
struct Broken;

/// A send that is under way.
struct Sending {
    number: usize,
    to: Peer,
    is_refusal: bool,
    end: Option<oneshot::Sender<()>>,
}

#[derive(Default)]
struct Seen {
    waiting: VecDeque<Peer>,
    failing: usize,
    is_gone: bool,
    in_a_row: usize,
    in_all: usize,
    in_this_tick: usize,
    last_failure: Option<Instant>,
    /// The loop waits for a datagram.
    receives: bool,
    waker: Option<Waker>,
    /// The last datagram, and the counters before the loop took it.
    taken: Option<(Peer, DhtInboundStatsSnapshot)>,
    /// Refusals that the loop has counted as queued and that have not ended.
    refusals: VecDeque<Peer>,
    sends: Vec<Sending>,
    sends_begun: usize,
    replies_sent: usize,
}

impl Seen {
    /// What the loop made of the last datagram. It does that before it asks for the next.
    fn settle_last(&mut self, now: DhtInboundStatsSnapshot) {
        let Some((from, before)) = self.taken.take() else {
            return;
        };
        let changes = (
            now.admitted - before.admitted,
            now.rejection_queued - before.rejection_queued,
            now.rejection_queue_full_dropped - before.rejection_queue_full_dropped,
        );
        match changes {
            (1, 0, 0) | (0, 0, 1) => {}
            (0, 1, 0) => self.refusals.push_back(from),
            _ => panic!("one query is one of these: {changes:?}"),
        }
    }
}

#[derive(Clone)]
struct Socket {
    seen: Arc<Mutex<Seen>>,
    /// The counters of the loop, once that exists.
    stats: Arc<Mutex<Option<DhtInboundStats>>>,
}

impl Socket {
    fn see(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap()
    }

    fn counted(&self) -> DhtInboundStatsSnapshot {
        let stats = self.stats.lock().unwrap();
        stats.as_ref().expect("the loop exists").snapshot()
    }
}

/// Does this when the future that it belongs to is dropped.
struct OnDrop<F: FnMut()>(F);

impl<F: FnMut()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

impl DatagramReceiver for Socket {
    type Error = Broken;

    fn receive<'a>(
        &'a mut self,
        buffer: &'a mut [u8],
    ) -> Pin<Box<dyn Future<Output = Result<ReceivedDatagram, Self::Error>> + Send + 'a>> {
        Box::pin(async move {
            let socket = self.clone();
            let _end = OnDrop(move || socket.see().receives = false);
            poll_fn(|context| {
                let counted = self.counted();
                let mut seen = self.see();
                seen.settle_last(counted);
                if seen.is_gone || seen.failing > 0 {
                    if !seen.is_gone {
                        seen.failing -= 1;
                    }
                    seen.in_a_row += 1;
                    seen.in_all += 1;
                    seen.in_this_tick += 1;
                    seen.last_failure = Some(Instant::now());
                    return Poll::Ready(Err(Broken));
                }
                let Some(from) = seen.waiting.pop_front() else {
                    seen.receives = true;
                    seen.waker = Some(context.waker().clone());
                    return Poll::Pending;
                };
                seen.in_a_row = 0;
                seen.taken = Some((from, counted));
                let wire = a_ping();
                buffer[..wire.len()].copy_from_slice(&wire);
                Poll::Ready(Ok(ReceivedDatagram {
                    length: wire.len(),
                    source: from.address(),
                }))
            })
            .await
        })
    }
}

impl DatagramSender for Socket {
    type Error = Broken;

    fn send<'a>(
        &'a mut self,
        destination: SocketAddr,
        datagram: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
        let to = Peer::at(destination);
        let reply = KrpcMessage::decode_inbound(datagram).unwrap();
        let (end, ended) = oneshot::channel();
        let number = {
            let mut seen = self.see();
            seen.sends_begun += 1;
            let number = seen.sends_begun;
            seen.sends.push(Sending {
                number,
                to,
                is_refusal: reply.error.is_some(),
                end: Some(end),
            });
            number
        };
        let socket = self.clone();
        let gone = OnDrop(move || socket.see().sends.retain(|send| send.number != number));
        Box::pin(async move {
            let _gone = gone;
            ended.await.expect("the driver is there");
            match to {
                Peer::Good => Ok(()),
                Peer::Bad => Err(Broken),
            }
        })
    }
}

struct Everybody;

impl DhtInboundAdmissionPolicy for Everybody {
    fn admit(&self, _source: SocketAddr) -> Result<(), DhtInboundRateLimitDenial> {
        Ok(())
    }
}

fn a_ping() -> Vec<u8> {
    let message = KrpcMessage {
        transaction_id: ByteString::new(b"tt"),
        message_type: ByteString::new(b"q"),
        query: ByteString::new(b"ping"),
        args: Some(MessageArgs {
            id: NodeId::from_slice(&[b'p'; 20]).unwrap(),
            info_hash: None,
            target: None,
            token: ByteString::default(),
            port: None,
            implied_port: false,
            want: None,
            no_seed: 0,
            scrape: 0,
        }),
        response: None,
        error: None,
        observed_addr: None,
        read_only: false,
        client_id: ByteString::default(),
    };
    message.encode().unwrap()
}

type Exit = DhtConcurrentSupervisorExit<Broken>;

struct Dht {
    setup: Setup,
    runtime: Runtime,
    socket: Socket,
    places: Arc<Semaphore>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<Exit>>,
    exit: Option<Result<Exit, JoinError>>,

    // What the steps did.
    asked: usize,
    glitches: usize,
    gone_for: Option<usize>,
    was_told: bool,
}

impl Dht {
    fn start(setup: Setup) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let socket = Socket {
            seen: Arc::default(),
            stats: Arc::default(),
        };
        let table = KTable::new(NodeId::from_slice(&[b'l'; 20]).unwrap());
        let responder = DhtResponder::with_token_secret(table, *b"0123456789abcdefghij", 10);
        let registry: TransactionRegistry<CryptoTransactionIdIssuer> =
            TransactionRegistry::default();
        let mut supervisor = DhtConcurrentSupervisor::new(
            socket.clone(),
            registry,
            socket.clone(),
            DhtDispatcher::from_responder(responder),
            Everybody,
            NonZeroUsize::new(setup.places).expect("a place"),
            NonZeroUsize::new(setup.refusals).expect("room for a refusal"),
        );
        *socket.stats.lock().unwrap() = Some(supervisor.inbound_stats());
        let places = Arc::clone(&supervisor.handler_permits);
        let (stop, stopped) = oneshot::channel();
        let task = runtime.spawn(async move {
            supervisor
                .run(async {
                    stopped.await.expect("the driver is there");
                })
                .await
        });
        let mut dht = Self {
            setup,
            runtime,
            socket,
            places,
            stop: Some(stop),
            task: Some(task),
            exit: None,
            asked: 0,
            glitches: 0,
            gone_for: None,
            was_told: false,
        };
        dht.settle();
        dht
    }

    /// Lets the loop go on until all of it waits. Time stands still, as this never waits.
    fn settle(&mut self) {
        for _ in 0..TURNS {
            self.runtime.block_on(tokio::task::yield_now());
        }
        if self.task.as_ref().is_some_and(JoinHandle::is_finished) {
            let task = self.task.take().unwrap();
            self.exit = Some(self.runtime.block_on(task));
        }
    }

    fn wake_the_receiver(&self) {
        let waker = self.socket.see().waker.take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// By the clock that the steps move. Outside of the runtime tokio gives the real time.
    fn now(&self) -> Instant {
        let _inside = self.runtime.enter();
        Instant::now()
    }

    fn state(&self) -> Value {
        let counted = self.socket.counted();
        let mut seen = self.socket.see();
        seen.settle_last(counted);
        let is_over = self.exit.is_some();
        let being_sent = |to: Peer| {
            seen.sends
                .iter()
                .filter(|send| !send.is_refusal && send.to == to)
                .count()
        };
        let refusals_being_sent: Vec<Peer> = seen
            .sends
            .iter()
            .filter(|send| send.is_refusal)
            .map(|send| send.to)
            .collect();
        let quiet = (!is_over && !seen.receives).then(|| {
            let since = seen.last_failure.expect("it waits after a failure");
            ticks(self.now() - since)
        });
        let refusals = if is_over {
            refusals_being_sent
        } else {
            assert_eq!(
                refusals_being_sent.first(),
                seen.refusals.front(),
                "the first refusal is being sent"
            );
            assert!(refusals_being_sent.len() <= 1, "one after the other");
            seen.refusals.iter().copied().collect()
        };
        let names = |peers: Vec<Peer>| peers.into_iter().map(Peer::name).collect::<Vec<_>>();
        json!({
            "socket": names(seen.waiting.iter().copied().collect()),
            "failing": seen.failing,
            "glitches": self.glitches,
            "gone": self.gone_for,
            "in_a_row": seen.in_a_row,
            "in_all": seen.in_all,
            "in_this_tick": seen.in_this_tick,
            "quiet": quiet,
            "replies": [["Good", being_sent(Peer::Good)], ["Bad", being_sent(Peer::Bad)]],
            "busy": self.setup.places - self.places.available_permits(),
            "refusals": names(refusals),
            "asked": self.asked,
            "admitted": counted.admitted,
            "sent": seen.replies_sent,
            "failed": counted.reply_transport_failed,
            "refused": counted.rejection_queued,
            "refusals_sent": counted.rejection_sent,
            "refusals_failed": counted.rejection_transport_failed,
            "dropped": counted.rejection_queue_full_dropped,
            "told": self.was_told,
            "over": match &self.exit {
                Some(Ok(DhtConcurrentSupervisorExit::Shutdown)) => Some("Stopped"),
                Some(Ok(DhtConcurrentSupervisorExit::Failed(_))) => Some("SocketGone"),
                Some(Err(_)) | None => None,
            },
        })
    }

    /// Does what the step says, or refuses it if there is nobody to do it. The model has no panic, so a
    /// step that ends in one is refused too.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        if self.exit.is_some() || self.setup.has_bug("refuses-everything") {
            return false;
        }
        let took = match action {
            "tick" => {
                self.socket.see().in_this_tick = 0;
                self.gone_for = self.gone_for.map(|ticks| ticks + 1);
                if !self.setup.has_bug("the-clock-stands-still") {
                    self.runtime.block_on(tokio::time::advance(TICK));
                }
                true
            }
            "query_arrives" => {
                if self.gone_for.is_some() || self.asked == self.setup.queries {
                    return false;
                }
                self.asked += 1;
                self.socket.see().waiting.push_back(Peer::parse(&args[0]));
                self.wake_the_receiver();
                true
            }
            "receive_fails" => {
                if self.gone_for.is_some() || self.glitches == self.setup.glitches {
                    return false;
                }
                self.glitches += 1;
                self.socket.see().failing += 1;
                self.wake_the_receiver();
                true
            }
            "socket_goes" => {
                if self.gone_for.is_some() {
                    return false;
                }
                self.gone_for = Some(0);
                self.socket.see().is_gone = true;
                self.wake_the_receiver();
                true
            }
            "reply_ends" => {
                let to = Peer::parse(&args[0]);
                if !self.end_send(|send| !send.is_refusal && send.to == to) {
                    return false;
                }
                match to {
                    Peer::Good => self.socket.see().replies_sent += 1,
                    Peer::Bad if self.setup.has_bug("stops-at-a-failed-reply") => {
                        self.stop.take().unwrap().send(()).unwrap();
                    }
                    Peer::Bad => {}
                }
                true
            }
            "refusal_ends" => {
                if !self.end_send(|send| send.is_refusal) {
                    return false;
                }
                self.socket.see().refusals.pop_front();
                true
            }
            "stop" => {
                self.was_told = true;
                self.stop.take().is_some_and(|stop| stop.send(()).is_ok())
            }
            _ => panic!("{action} is no step"),
        };
        self.settle();
        took && !matches!(self.exit, Some(Err(_)))
    }

    fn end_send(&self, which: impl Fn(&Sending) -> bool) -> bool {
        let mut seen = self.socket.see();
        let send = seen.sends.iter_mut().find(|send| which(send));
        send.is_some_and(|send| send.end.take().is_some_and(|end| end.send(()).is_ok()))
    }
}

fn ticks(time: Duration) -> u64 {
    assert_eq!(
        time.as_nanos() % TICK.as_nanos(),
        0,
        "only ticks move the clock"
    );
    u64::try_from(time.as_nanos() / TICK.as_nanos()).unwrap()
}

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_DHT_LOOP";

/// Answers `spock test`. Without it there is nothing to do here.
#[test]
fn drive() {
    let Some(replies) = std::env::var_os(REPLIES) else {
        println!("{REPLIES} is not set, run by spock test");
        return;
    };
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let setup = Setup::parse(&std::env::var(SETUP).expect("the model's constants"));
    let mut dht = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                dht = None;
                let dht = dht.insert(Dht::start(setup.clone()));
                json!({ "state": dht.state() })
            }
            "step" => {
                let dht = dht.as_mut().expect("a reset");
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = dht.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": dht.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}
