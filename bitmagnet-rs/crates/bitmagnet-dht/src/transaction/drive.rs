//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/dht_transactions.spock` with
//! a real [`TransactionRegistry`]. `drive-dht-transactions.sh` starts it.
//!
//! What is real: the registry, the queries that it gives out, and their waits. What is not: a step says
//! which ID comes up next, and there is no socket. The clock is tokio's, paused, and only a tick moves it.
//! A task that waits is a future here, and it runs only when a step lets it look.
//!
//! The state is what the registry answers, which IDs it has, and how each wait ended.

use std::collections::VecDeque;
use std::future::Future;
use std::io::{BufRead as _, Write as _};
use std::pin::Pin;
use std::task::Poll;

use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tokio::time::Instant;

use super::*;
use crate::NodeId;

const TICK: Duration = Duration::from_secs(1);
const IDS: [(&str, [u8; 2]); 2] = [("one", [0, 0]), ("two", [0, 1])];

#[derive(Clone, Debug, Default)]
struct Setup {
    queries: usize,
    messages: usize,
    timeout: u32,
    /// In ticks. An answer takes less than that.
    slowest: u32,
    /// So many IDs are there. All but two are taken all the time.
    ids: usize,
    bug: Option<String>,
}

impl Setup {
    fn parse(words: &str) -> Self {
        let mut setup = Self::default();
        for word in words.split_whitespace() {
            let (name, value) = word.split_once('=').expect("NAME=VALUE");
            let number = || value.parse::<usize>().expect("a number");
            match name {
                "queries" => setup.queries = number(),
                "messages" => setup.messages = number(),
                "timeout" => setup.timeout = u32::try_from(number()).unwrap(),
                "slowest" => setup.slowest = u32::try_from(number()).unwrap(),
                "ids" => setup.ids = number(),
                "bug" => setup.bug = Some(value.to_owned()),
                _ => panic!("{name} is no setting"),
            }
        }
        setup.slowest = setup.slowest.max(2 * setup.timeout);
        setup
    }

    fn has_bug(&self, name: &str) -> bool {
        self.bug.as_deref() == Some(name)
    }
}

/// Gives these IDs in turn.
#[derive(Clone)]
struct InTurn(Arc<Mutex<VecDeque<TransactionId>>>);

impl TransactionIdIssuer for InTurn {
    fn issue(&mut self) -> Result<TransactionId, TransactionIdSourceError> {
        let mut ids = self.0.lock().unwrap();
        let id = ids.pop_front().expect("there is always one");
        ids.push_back(id);
        Ok(id)
    }
}

fn address(node: &str) -> SocketAddr {
    match node {
        "ann" => "192.0.2.1:6881",
        "ben" => "192.0.2.2:6881",
        _ => panic!("{node} is no node"),
    }
    .parse()
    .unwrap()
}

fn id(name: &str) -> TransactionId {
    let (_, bytes) = IDS.into_iter().find(|(id, _)| *id == name).expect("an ID");
    bytes.into()
}

fn name_of(id: TransactionId) -> &'static str {
    let (name, _) = IDS
        .into_iter()
        .find(|(_, bytes)| TransactionId::from(*bytes) == id)
        .expect("one of the two IDs");
    name
}

fn arguments() -> MessageArgs {
    MessageArgs {
        id: NodeId::from_slice(&[b'l'; 20]).unwrap(),
        info_hash: None,
        target: None,
        token: ByteString::default(),
        port: None,
        implied_port: false,
        want: None,
        no_seed: 0,
        scrape: 0,
    }
}

/// A message that says which one it is, so that whoever gets it can be asked.
fn message(id: TransactionId, what: &str, number: usize) -> KrpcMessage {
    let empty = KrpcMessage {
        transaction_id: ByteString::new(id.as_bytes()),
        message_type: ByteString::default(),
        query: ByteString::default(),
        args: None,
        response: None,
        error: None,
        observed_addr: None,
        read_only: false,
        client_id: ByteString::default(),
    };
    match what {
        "Reply" => KrpcMessage {
            message_type: ByteString::new(b"r"),
            response: Some(MessageReturn {
                id: NodeId::from_slice(&[b'n'; 20]).unwrap(),
                nodes: None,
                nodes6: None,
                token: Some(ByteString::new(number.to_string())),
                values: None,
                interval: None,
                num: None,
                samples: None,
                seeders_bloom: None,
                peers_bloom: None,
            }),
            ..empty
        },
        "Error" => KrpcMessage {
            message_type: ByteString::new(b"e"),
            error: Some(KrpcError {
                code: 203,
                message: ByteString::new(number.to_string()),
            }),
            ..empty
        },
        "Question" => KrpcMessage {
            message_type: ByteString::new(b"q"),
            query: ByteString::new(b"ping"),
            args: Some(arguments()),
            ..empty
        },
        _ => panic!("{what} is no kind of message"),
    }
}

fn number_in(text: &ByteString) -> usize {
    std::str::from_utf8(text.as_bytes())
        .unwrap()
        .parse()
        .unwrap()
}

type Seen = Result<AcceptedResponse, NoAnswer>;
type Wait = Pin<Box<dyn Future<Output = (PendingTransaction, Seen)>>>;

struct Asked {
    to: String,
    id: TransactionId,
    /// Until it is sent, or given up.
    registered: Option<RegisteredQuery>,
    sent: Option<Instant>,
    /// From then on, until who waits has seen something.
    wait: Option<Wait>,
    /// It is up, and the query has not ended yet.
    is_up: Option<(PendingTransaction, Seen)>,
    end: Option<Value>,
    holds: Option<usize>,
    /// By what arrived, and not by what the registry said.
    first: Option<usize>,
    ends: usize,
}

struct Arrived {
    from: String,
    id: TransactionId,
    what: String,
    about: Option<usize>,
}

struct Dht {
    setup: Setup,
    runtime: Runtime,
    registry: TransactionRegistry<InTurn>,
    next_ids: InTurn,
    _others: Vec<RegisteredQuery>,

    queries: Vec<Asked>,
    messages: Vec<Arrived>,
    is_closed: bool,
    said: &'static str,
}

impl Dht {
    fn start(setup: Setup) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let other_ids = (0..=u16::MAX).map(|id| TransactionId::from(id.to_be_bytes()));
        let next_ids = InTurn(Arc::new(Mutex::new(
            other_ids
                .filter(|id| {
                    IDS.iter()
                        .all(|(_, bytes)| TransactionId::from(*bytes) != *id)
                })
                .collect(),
        )));
        let inside = runtime.enter();
        let last = u16::try_from(setup.ids - 1).expect("an ID has two bytes");
        let registry = TransactionRegistry::with_ids_to(next_ids.clone(), last);
        drop(inside);
        let others = (IDS.len()..setup.ids)
            .map(|_| {
                registry
                    .register(address("ben"), ByteString::new(b"ping"), arguments())
                    .expect("an ID is free")
            })
            .collect();
        Self {
            setup,
            runtime,
            registry,
            next_ids,
            _others: others,
            queries: Vec::new(),
            messages: Vec::new(),
            is_closed: false,
            said: "Nothing",
        }
    }

    /// By the paused clock. Outside of the runtime tokio gives the real time.
    fn now(&self) -> Instant {
        let _inside = self.runtime.enter();
        Instant::now()
    }

    /// Ticks since it was sent, for as long as that matters to anybody.
    fn age(&self, query: &Asked) -> Option<u64> {
        let passed = (self.now() - query.sent?).as_secs() / TICK.as_secs();
        Some(if query.end.is_some() {
            passed.min(u64::from(self.setup.slowest))
        } else {
            passed
        })
    }

    fn message(&self, number: usize) -> Value {
        let message = &self.messages[number - 1];
        json!({
            "number": number,
            "from": message.from,
            "id": name_of(message.id),
            "what": message.what,
            "about": message.about,
        })
    }

    fn is_free(&self, id: TransactionId) -> bool {
        !self.registry.is_pending(id) && !self.registry.is_resting(id)
    }

    /// The registry says only what an ID does. It does that for the last query that got it.
    fn slot(&self, id: TransactionId) -> Value {
        let query = self.queries.iter().rposition(|query| query.id == id);
        match (
            self.registry.is_pending(id),
            self.registry.is_resting(id),
            query,
        ) {
            (false, false, _) => json!("Free"),
            (true, false, Some(query)) => json!({ "Open": { "query": query } }),
            (false, true, Some(query)) => json!({ "Resting": { "query": query } }),
            other => panic!("{id} can't be all of this: {other:?}"),
        }
    }

    fn state(&self) -> Value {
        let _inside = self.runtime.enter();
        let table = IDS.map(|(name, bytes)| (name, self.slot(bytes.into())));
        let open = IDS.map(|(_, bytes)| usize::from(self.registry.is_pending(bytes.into())));
        let others = if self.is_closed {
            0
        } else {
            self.setup.ids - IDS.len()
        };
        let all = others + open.iter().sum::<usize>();
        assert_eq!(self.registry.pending_count(), all);
        let queries: Vec<_> = self
            .queries
            .iter()
            .map(|query| {
                json!({
                    "to": query.to,
                    "id": name_of(query.id),
                    "age": self.age(query),
                    "holds": query.holds.map(|number| self.message(number)),
                    "is_up": query.is_up.is_some(),
                    "end": query.end,
                    "first": query.first.map(|number| self.message(number)),
                    "ends": query.ends,
                })
            })
            .collect();
        json!({
            "queries": queries,
            "table": table,
            "arrived": self.messages.len(),
            "is_closed": self.is_closed,
            "said": self.said,
        })
    }

    fn end(&mut self, query: usize, how: Value) {
        let query = &mut self.queries[query];
        query.wait = None;
        query.is_up = None;
        query.holds = None;
        query.end = Some(how);
        query.ends += 1;
    }

    /// Lets who waits for this query run once.
    fn look(&mut self, number: usize) -> Option<(PendingTransaction, Seen)> {
        let wait = self.queries[number].wait.as_mut()?;
        let poll = std::future::poll_fn(|context| Poll::Ready(wait.as_mut().poll(context)));
        match self.runtime.block_on(poll) {
            Poll::Ready(seen) => Some(seen),
            Poll::Pending => None,
        }
    }

    /// That is what follows at once in the registry, with nothing between the two.
    fn end_by(&mut self, number: usize, (pending, seen): (PendingTransaction, Seen)) {
        let outcome = pending.end(seen);
        let answered = |source: SocketAddr, number: usize| {
            assert_eq!(source, address(&self.messages[number - 1].from));
            json!({ "Answered": { "with": self.message(number) } })
        };
        let how = match outcome {
            TransactionWaitOutcome::Response {
                source, response, ..
            } => answered(source, number_in(&response.token.unwrap())),
            TransactionWaitOutcome::RemoteError { source, error, .. } => {
                answered(source, number_in(&error.message))
            }
            TransactionWaitOutcome::Timeout => json!("TimedOut"),
            TransactionWaitOutcome::RegistryClosed => json!("Closed"),
            other => panic!("nothing here ends a query like this: {other:?}"),
        };
        self.end(number, how);
    }

    /// The source says an ID that isn't free, if there is one. So the registry has to look for this one.
    fn ask(&mut self, to: &str, id: Option<TransactionId>) {
        let ids = IDS.map(|(_, bytes)| TransactionId::from(bytes));
        let taken = ids.into_iter().find(|id| !self.is_free(*id));
        let first = taken.or(id).unwrap_or(ids[0]);
        *self.next_ids.0.lock().unwrap() = VecDeque::from([first]);
        let query = self
            .registry
            .register(address(to), ByteString::new(b"ping"), arguments());
        self.said = match query {
            Ok(query) => {
                self.queries.push(Asked {
                    to: to.to_owned(),
                    id: query.transaction_id(),
                    registered: Some(query),
                    wait: None,
                    is_up: None,
                    sent: None,
                    end: None,
                    holds: None,
                    first: None,
                    ends: 0,
                });
                "Begun"
            }
            Err(RegisterError::RegistryClosed) => "IsClosed",
            Err(RegisterError::TransactionIdSpaceFull) => "NoIdIsFree",
            Err(error) => panic!("{error}"),
        };
    }

    fn arrive(&mut self, from: &str, id: TransactionId, what: &str, about: Option<usize>) {
        self.messages.push(Arrived {
            from: from.to_owned(),
            id,
            what: what.to_owned(),
            about,
        });
        let number = self.messages.len();
        if what != "Question" && !self.is_closed {
            let mut open = self.queries.iter_mut();
            let is_its_answer =
                |query: &&mut Asked| query.to == from && query.id == id && query.end.is_none();
            if let Some(query) = open.find(is_its_answer) {
                query.first.get_or_insert(number);
            }
        }
        let holder = self.queries.iter().rposition(|query| query.id == id);
        let mut source = address(from);
        if let Some(query) = holder {
            if self
                .setup
                .has_bug("every-answer-seems-to-come-from-the-right-node")
            {
                source = address(&self.queries[query].to);
            }
        }
        self.said = match self.registry.deliver(source, message(id, what, number)) {
            DeliveryOutcome::Delivered => {
                self.queries[holder.expect("somebody has this ID")].holds = Some(number);
                "Taken"
            }
            DeliveryOutcome::Duplicate => "Second",
            DeliveryOutcome::Late => "Late",
            DeliveryOutcome::UnknownTransaction => "Unknown",
            DeliveryOutcome::InvalidMessageType => "NoAnswer",
            DeliveryOutcome::AddressMismatch { expected_source } => {
                let holder = holder.expect("somebody has this ID");
                assert_eq!(expected_source, address(&self.queries[holder].to));
                "WrongNode"
            }
            DeliveryOutcome::RegistryClosed => "IsClosed",
            other => panic!("nobody drops a wait here without the registry: {other:?}"),
        };
    }

    /// Does what the step says, or refuses it if there is nobody to do it.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        if self.setup.has_bug("refuses-everything") {
            return false;
        }
        // Whatever the registry does here, it does by the paused clock.
        let runtime = self.runtime.handle().clone();
        let _inside = runtime.enter();
        let word = |at: usize| args[at].as_str().expect("a name");
        let query = || usize::try_from(args[0].as_u64().expect("a number")).unwrap();
        match action {
            "ask" => {
                let id = id(word(1));
                if self.queries.len() == self.setup.queries || self.is_closed || !self.is_free(id) {
                    return false;
                }
                self.ask(word(0), Some(id));
                true
            }
            "asks_in_vain" => {
                let is_free = |(_, id): (&str, [u8; 2])| self.is_free(id.into());
                let is_in_vain = self.is_closed || !IDS.into_iter().any(is_free);
                if is_in_vain {
                    self.ask(word(0), None);
                }
                is_in_vain
            }
            "is_sent" => {
                let number = query();
                let Some(asked) = self.queries.get_mut(number) else {
                    return false;
                };
                let Some(registered) = asked.registered.take() else {
                    return false;
                };
                let timeout = TICK * self.setup.timeout;
                let mut pending = registered.mark_sent();
                pending.has_until(timeout);
                asked.wait = Some(Box::pin(async move {
                    let seen = pending.look(timeout).await;
                    (pending, seen)
                }));
                let has_nothing_to_see = asked.holds.is_none() && !self.is_closed;
                self.queries[number].sent = Some(self.now());
                // Its time runs from the first look on, and a real task takes that at once.
                !has_nothing_to_see || self.look(number).is_none()
            }
            "answer_arrives" => {
                let number = query();
                let Some(asked) = self.queries.get(number) else {
                    return false;
                };
                let can_answer = match self.age(asked) {
                    Some(age) => age < u64::from(self.setup.slowest),
                    None => asked.end.is_none(),
                };
                if self.messages.len() == self.setup.messages || !can_answer {
                    return false;
                }
                let (to, id) = (self.queries[number].to.clone(), self.queries[number].id);
                self.arrive(&to, id, word(1), Some(number));
                true
            }
            "stray_arrives" => {
                let (from, id) = (word(0), id(word(1)));
                let was_asked = |query: &Asked| query.to == from && query.id == id;
                if self.messages.len() == self.setup.messages || self.queries.iter().any(was_asked)
                {
                    return false;
                }
                self.arrive(from, id, "Reply", None);
                true
            }
            "time_is_seen_to_be_up" => {
                let number = query();
                let is_first = self
                    .queries
                    .get(number)
                    .is_some_and(|query| query.wait.is_some() && query.holds.is_none());
                if !is_first || self.is_closed {
                    return false;
                }
                let Some((pending, seen)) = self.look(number) else {
                    return false;
                };
                assert!(matches!(seen, Err(NoAnswer::TimeIsUp)));
                let asked = &mut self.queries[number];
                asked.wait = None;
                asked.is_up = Some((pending, seen));
                true
            }
            "looks" => {
                let number = query();
                let Some(asked) = self.queries.get_mut(number) else {
                    return false;
                };
                let is_up = asked.is_up.take();
                if is_up.is_none() && asked.holds.is_none() && !self.is_closed {
                    return false;
                }
                let Some(seen) = is_up.or_else(|| self.look(number)) else {
                    return false;
                };
                self.end_by(number, seen);
                true
            }
            "gives_up" => {
                let number = query();
                let Some(asked) = self.queries.get_mut(number) else {
                    return false;
                };
                if asked.end.is_some() {
                    return false;
                }
                if let Some(query) = asked.registered.take() {
                    let sent = query.send(|_| Err("it can't be sent"));
                    assert!(matches!(sent, Err(RegisterSendError::Send(_))));
                }
                self.end(number, json!("GivenUp"));
                true
            }
            "tick" => {
                let timeout = u64::from(self.setup.timeout);
                let slowest = u64::from(self.setup.slowest);
                let sent = self.queries.iter().filter_map(|query| {
                    let age = self.age(query)?;
                    Some((query.end.is_none(), age))
                });
                let sent: Vec<_> = sent.collect();
                let is_up = sent
                    .iter()
                    .any(|(is_open, age)| *is_open && *age >= timeout);
                if is_up || !sent.iter().any(|(is_open, age)| *is_open || *age < slowest) {
                    return false;
                }
                if !self.setup.has_bug("the-clock-stands-still") {
                    self.runtime.block_on(tokio::time::advance(TICK));
                }
                true
            }
            "close" => {
                self.registry.close();
                !std::mem::replace(&mut self.is_closed, true)
            }
            _ => panic!("{action} is no step"),
        }
    }
}

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_DHT_TRANSACTIONS";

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
