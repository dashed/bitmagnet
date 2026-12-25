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
use crate::Id20;

const TICK: Duration = Duration::from_secs(1);
const IDS: [(&str, [u8; 2]); 2] = [("one", [0, 1]), ("two", [0, 2])];

#[derive(Clone, Debug, Default)]
struct Setup {
    queries: usize,
    messages: usize,
    timeout: u32,
    /// So many other IDs are taken all the time.
    others: usize,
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
                "others" => setup.others = number(),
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
        id: Id20::from_slice(&[b'l'; 20]).unwrap(),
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
                id: Id20::from_slice(&[b'n'; 20]).unwrap(),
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

type Wait = Pin<Box<dyn Future<Output = TransactionWaitOutcome>>>;

struct Asked {
    to: String,
    id: TransactionId,
    /// Until it is sent, or given up.
    registered: Option<RegisteredQuery>,
    /// From then on, until it ends.
    wait: Option<Wait>,
    sent: Option<Instant>,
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
        let registry = TransactionRegistry::new(next_ids.clone());
        let others = (0..setup.others)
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

    /// In ticks.
    fn age(&self, query: &Asked) -> Option<u64> {
        let passed = |sent: Instant| (self.now() - sent).as_secs() / TICK.as_secs();
        query.sent.map(passed)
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

    /// The registry says only whether it has an ID. It is that of the last query that got it.
    fn holder(&self, id: TransactionId) -> Option<usize> {
        let last = self.queries.iter().rposition(|query| query.id == id);
        self.registry
            .is_pending(id)
            .then(|| last.expect("nobody else gets these IDs"))
    }

    fn state(&self) -> Value {
        let holders = IDS.map(|(name, bytes)| (name, self.holder(bytes.into())));
        let taken = holders
            .iter()
            .filter(|(_, holder)| holder.is_some())
            .count();
        let others = if self.is_closed { 0 } else { self.setup.others };
        assert_eq!(self.registry.pending_count(), taken + others);
        let queries: Vec<_> = self
            .queries
            .iter()
            .map(|query| {
                json!({
                    "to": query.to,
                    "id": name_of(query.id),
                    "age": self.age(query),
                    "holds": query.holds.map(|number| self.message(number)),
                    "end": query.end,
                    "first": query.first.map(|number| self.message(number)),
                    "ends": query.ends,
                })
            })
            .collect();
        json!({
            "queries": queries,
            "table": holders,
            "arrived": self.messages.len(),
            "is_closed": self.is_closed,
            "said": self.said,
        })
    }

    fn end(&mut self, query: usize, how: Value) {
        let query = &mut self.queries[query];
        query.wait = None;
        query.sent = None;
        query.holds = None;
        query.end = Some(how);
        query.ends += 1;
    }

    /// Lets who waits for this query run once.
    fn look(&mut self, number: usize) -> bool {
        let Some(wait) = &mut self.queries[number].wait else {
            return false;
        };
        let poll = std::future::poll_fn(|context| Poll::Ready(wait.as_mut().poll(context)));
        let Poll::Ready(outcome) = self.runtime.block_on(poll) else {
            return false;
        };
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
        true
    }

    /// Offers the registry all IDs that somebody has, and then this one if there is one.
    fn ask(&mut self, to: &str, id: Option<TransactionId>) {
        let ids = IDS.map(|(_, bytes)| TransactionId::from(bytes));
        let taken = ids.into_iter().filter(|id| self.registry.is_pending(*id));
        let mut in_turn: VecDeque<_> = taken.chain(id).collect();
        if in_turn.is_empty() {
            in_turn.extend(ids);
        }
        *self.next_ids.0.lock().unwrap() = in_turn;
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
                    sent: None,
                    end: None,
                    holds: None,
                    first: None,
                    ends: 0,
                });
                "Begun"
            }
            Err(RegisterError::RegistryClosed) => "IsClosed",
            Err(RegisterError::TransactionIdSpaceFull) if self.setup.others > 0 => "NoIdIsFree",
            Err(RegisterError::CollisionRetryExhausted) if self.setup.others == 0 => "NoIdIsFree",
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
        let holder = self.holder(id);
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
                if self.queries.len() == self.setup.queries
                    || self.is_closed
                    || self.registry.is_pending(id)
                {
                    return false;
                }
                self.ask(word(0), Some(id));
                true
            }
            "asks_in_vain" => {
                let is_free = |bytes: [u8; 2]| !self.registry.is_pending(bytes.into());
                if !self.is_closed && IDS.into_iter().any(|(_, bytes)| is_free(bytes)) {
                    return false;
                }
                self.ask(word(0), None);
                true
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
                asked.wait = Some(Box::pin(registered.mark_sent().wait(timeout)));
                let has_nothing_to_see = asked.holds.is_none() && !self.is_closed;
                self.queries[number].sent = Some(self.now());
                // Its time runs from the first look on, and a real task takes that at once.
                if has_nothing_to_see {
                    self.look(number);
                }
                true
            }
            "answer_arrives" => {
                let number = query();
                if self.messages.len() == self.setup.messages || number >= self.queries.len() {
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
            "looks" => query() < self.queries.len() && self.look(query()),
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
                let waiting = self.queries.iter().filter(|query| query.wait.is_some());
                let ages: Vec<_> = waiting.filter_map(|query| self.age(query)).collect();
                let is_up = |age: &u64| *age >= u64::from(self.setup.timeout);
                if ages.is_empty() || ages.iter().any(is_up) {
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
