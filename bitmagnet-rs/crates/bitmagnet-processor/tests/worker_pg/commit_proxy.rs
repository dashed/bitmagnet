//! Stands between a program and PostgreSQL, and decides how each of its commits ends.
//!
//! The program connects to it as to a server. The proxy reads what the program sends, and holds
//! the one message that makes something durable: the `COMMIT` of a transaction that wrote or
//! locked something, or the `Sync` after a write outside one. By then the server has run the statements. The test then
//! picks a [`Fate`]. A reply is lost only after the server has sent it, so whether the commit
//! happened is known each time, though the program can't tell.
//!
//! It knows PostgreSQL's protocol without TLS, and nothing of the program but the tables in
//! [`Commit::of`].

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

/// What a commit makes durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Commit {
    /// What the job writes about its torrents: it saves some, and deletes and
    /// blocks others.
    Persist,
    /// The job's own row.
    Settle,
    /// A write that this proxy doesn't know.
    Other,
}

impl Commit {
    /// `None` if the statements lock and write nothing.
    fn of(statements: &[String]) -> Option<Self> {
        let any = |part: &str| statements.iter().any(|sql| sql.contains(part));
        let writes = |sql: &String| {
            ["INSERT", "UPDATE", "DELETE"]
                .iter()
                .any(|verb| sql.trim_start().starts_with(verb))
        };
        // New jobs are inserted in the transaction that settles.
        if any("UPDATE queue_jobs") {
            Some(Self::Settle)
        } else if (statements.iter())
            .any(|sql| sql.contains("FROM public.torrents") && sql.contains("SKIP LOCKED"))
        {
            Some(Self::Persist)
        } else {
            statements.iter().any(writes).then_some(Self::Other)
        }
    }
}

/// How a commit ends. A lost connection looks the same to the program whether or not the server
/// committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Fate {
    Acknowledged,
    /// The connection breaks before the server gets the message, so it rolls back.
    RolledBack,
    /// The server commits, and the connection breaks before the reply arrives.
    ReplyLost,
    /// The server rolls back, and the program is told that it committed. No server does this. It
    /// makes a sound program behave like one that takes silence for success.
    FalselyAcknowledged,
}

/// A commit that waits for its fate. If it is dropped, it rolls back.
pub(super) struct Held {
    pub(super) commit: Commit,
    /// The statements that it commits.
    pub(super) statements: Vec<String>,
    decide: oneshot::Sender<(Fate, oneshot::Sender<()>)>,
}

impl Held {
    /// Returns once the server has committed or rolled back, and has let go of its locks.
    pub(super) async fn end(self, fate: Fate) {
        let (done, is_done) = oneshot::channel();
        assert!(
            self.decide.send((fate, done)).is_ok(),
            "the program gave up while its commit was held"
        );
        is_done.await.expect("the server's side of a commit");
    }
}

/// A `BEGIN`, or a statement of [`Rules::holds`], that waits until the test lets it go.
pub(super) struct Begin {
    pub(super) statement: String,
    go: oneshot::Sender<()>,
}

impl Begin {
    pub(super) fn go(self) {
        assert!(self.go.send(()).is_ok(), "the program gave up its BEGIN");
    }
}

/// What a proxy does with single statements.
#[derive(Clone, Copy, Default)]
pub(super) struct Rules {
    /// It holds each statement with one of these texts in it.
    pub(super) holds: &'static [&'static str],
    /// The server gets the second text in place of the first. So a sound program behaves like one
    /// with a mistake.
    pub(super) rewrites: &'static [(&'static str, &'static str)],
}

/// Where the proxy hands over what it holds.
#[derive(Clone)]
struct Hold {
    commits: mpsc::UnboundedSender<Held>,
    asked: Arc<Mutex<BTreeSet<String>>>,
    begins: Option<mpsc::UnboundedSender<Begin>>,
    rules: Rules,
}

#[derive(Default)]
struct Connections {
    cut: watch::Sender<()>,
    tasks: Vec<JoinHandle<()>>,
}

pub(super) struct CommitProxy {
    pub(super) address: SocketAddr,
    held: mpsc::UnboundedReceiver<Held>,
    begins: mpsc::UnboundedReceiver<Begin>,
    connections: Arc<Mutex<Connections>>,
    accepting: JoinHandle<()>,
    asked: Arc<Mutex<BTreeSet<String>>>,
}

impl CommitProxy {
    pub(super) async fn before(server: SocketAddr) -> Self {
        Self::start(server, false, Rules::default()).await
    }

    /// Holds each `BEGIN` too, so the test sees every transaction before it starts.
    pub(super) async fn before_transactions(server: SocketAddr) -> Self {
        Self::before_statements(server, Rules::default()).await
    }

    /// As [`Self::before_transactions`], and with a hand in what is between.
    pub(super) async fn before_statements(server: SocketAddr, rules: Rules) -> Self {
        Self::start(server, true, rules).await
    }

    async fn start(server: SocketAddr, holds_begins: bool, rules: Rules) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("listen for the program");
        let address = listener.local_addr().expect("the proxy's address");
        let (commits, held) = mpsc::unbounded_channel();
        let (sender, begins) = mpsc::unbounded_channel();
        let asked = Arc::default();
        let hold = Hold {
            commits,
            asked: Arc::clone(&asked),
            begins: holds_begins.then_some(sender),
            rules,
        };
        let connections = Arc::new(Mutex::new(Connections::default()));
        let accepted = Arc::clone(&connections);
        let accepting = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let hold = hold.clone();
                let mut all = accepted.lock().expect("connections");
                let cut = all.cut.subscribe();
                all.tasks.retain(|task| !task.is_finished());
                all.tasks.push(tokio::spawn(async move {
                    let server = TcpStream::connect(server).await.expect("reach PostgreSQL");
                    relay(Pipe::new(client), Pipe::new(server), &hold, cut).await;
                }));
            }
        });
        Self {
            address,
            held,
            begins,
            connections,
            accepting,
            asked,
        }
    }

    /// The text of each statement that the program has sent.
    pub(super) fn statements(&self) -> BTreeSet<String> {
        self.asked.lock().expect("the statements").clone()
    }

    /// The program's next commit.
    pub(super) async fn held(&mut self) -> Held {
        self.held.recv().await.expect("the proxy is running")
    }

    /// The program's next `BEGIN` or other statement that is held, if it has sent one.
    pub(super) fn begin(&mut self) -> Option<Begin> {
        self.begins.try_recv().ok()
    }

    /// Breaks every connection, as when the program is killed. Returns once the server has rolled
    /// back what was open on them.
    pub(super) async fn cut(&self) {
        let tasks = {
            let mut all = self.connections.lock().expect("connections");
            all.cut.send_replace(());
            std::mem::take(&mut all.tasks)
        };
        for task in tasks {
            task.await.expect("a proxied connection");
        }
    }
}

impl Drop for CommitProxy {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

struct Pipe {
    stream: TcpStream,
    read: Vec<u8>,
}

impl Pipe {
    fn new(stream: TcpStream) -> Self {
        // It passes on many small messages, which must not wait for one another.
        stream.set_nodelay(true).expect("TCP_NODELAY");
        Self {
            stream,
            read: Vec::new(),
        }
    }

    /// Reads what there is. `false` once the other side has closed. Safe to cancel.
    async fn fill(&mut self) -> bool {
        self.read.reserve(64 * 1024);
        matches!(self.stream.read_buf(&mut self.read).await, Ok(read) if read > 0)
    }

    async fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.stream.write_all(bytes).await
    }

    /// Takes one whole message, whose length is after the first `kind` bytes.
    fn take(&mut self, kind: usize) -> Option<Vec<u8>> {
        let length = self.read.get(kind..kind + 4)?;
        let length = u32::from_be_bytes(length.try_into().expect("four bytes"));
        let end = kind + usize::try_from(length).expect("a message's length");
        (self.read.len() >= end).then(|| self.read.drain(..end).collect())
    }

    /// Ends the session. The server closes its side when it has rolled back.
    async fn finish(&mut self) {
        let _ = self.stream.shutdown().await;
        while self.fill().await {
            self.read.clear();
        }
    }
}

/// Rust's driver writes `BEGIN`, and Go's writes `begin`. More statements can follow it.
fn begins_with(sql: &[u8], words: &str) -> bool {
    (sql.get(..words.len())).is_some_and(|start| start.eq_ignore_ascii_case(words.as_bytes()))
}

/// What the program has sent on one connection.
#[derive(Default)]
struct Session {
    prepared: HashMap<String, String>,
    bound: String,
    in_transaction: bool,
    statements: Vec<String>,
}

impl Session {
    /// Follows one message. Returns the commit that it asks for.
    fn follow(&mut self, message: &[u8]) -> Option<(Commit, Vec<String>)> {
        let mut texts = message[5..]
            .split(|byte| *byte == 0)
            .map(|text| String::from_utf8_lossy(text).into_owned());
        let mut text = || texts.next().unwrap_or_default();
        match message[0] {
            b'P' => {
                let name = text();
                self.prepared.insert(name, text());
                return None;
            }
            b'B' => {
                let _portal = text();
                self.bound = self.prepared.get(&text()).cloned().unwrap_or_default();
                return None;
            }
            b'E' => {
                self.statements.push(self.bound.clone());
                return None;
            }
            b'S' if !self.in_transaction => {}
            b'Q' => {
                let sql = text();
                let begins = begins_with(sql.as_bytes(), "BEGIN");
                let undoes_all = begins_with(sql.as_bytes(), "ROLLBACK")
                    && !begins_with(sql.as_bytes(), "ROLLBACK TO");
                if begins || undoes_all {
                    self.in_transaction = begins;
                    self.statements.clear();
                    return None;
                }
                if sql.eq_ignore_ascii_case("COMMIT") {
                    self.in_transaction = false;
                } else {
                    self.statements.push(sql);
                    if self.in_transaction {
                        return None;
                    }
                }
            }
            _ => return None,
        }
        let statements = std::mem::take(&mut self.statements);
        Commit::of(&statements).map(|commit| (commit, statements))
    }
}

/// The message, with other texts in the statement that it prepares.
fn rewritten(message: Vec<u8>, rewrites: &[(&str, &str)]) -> Vec<u8> {
    if message[0] != b'P' || rewrites.is_empty() {
        return message;
    }
    // Its name, the statement and the types of its parameters.
    let mut parts = message[5..].splitn(3, |byte| *byte == 0);
    let mut part = || parts.next().expect("a part of the message");
    let (name, sql, types) = (part(), String::from_utf8_lossy(part()), part());
    let sql = (rewrites.iter()).fold(sql.into_owned(), |sql, (from, to)| sql.replace(from, to));
    let body = [name, sql.as_bytes(), types].join(&0);
    let length = u32::try_from(body.len() + 4).expect("a short message");
    [&b"P"[..], &length.to_be_bytes(), &body].concat()
}

/// The text of a statement that the server is to prepare, or to run at once.
fn statement(message: &[u8]) -> Option<String> {
    let text = match message[0] {
        b'P' => 1,
        b'Q' => 0,
        _ => return None,
    };
    let sql = message[5..].split(|byte| *byte == 0).nth(text)?;
    Some(String::from_utf8_lossy(sql).into_owned())
}

/// Passes on what the two sides send, up to the end of the connection.
async fn relay(mut client: Pipe, mut server: Pipe, hold: &Hold, mut cut: watch::Receiver<()>) {
    let mut done = None;
    // An error is the end of the connection too.
    let _ = pass(&mut client, &mut server, hold, &mut cut, &mut done).await;
    server.finish().await;
    drop(client);
    if let Some(done) = done {
        let _ = done.send(());
    }
}

async fn pass(
    client: &mut Pipe,
    server: &mut Pipe,
    hold: &Hold,
    cut: &mut watch::Receiver<()>,
    last: &mut Option<oneshot::Sender<()>>,
) -> io::Result<()> {
    let mut session = Session::default();
    let mut started = false;
    loop {
        tokio::select! {
            _ = cut.changed() => return Ok(()),
            open = client.fill() => {
                if !open {
                    return Ok(());
                }
            }
            open = server.fill() => {
                if !open {
                    return Ok(());
                }
                client.write(&server.read).await?;
                server.read.clear();
            }
        }
        // Only the first message has no type.
        while let Some(message) = client.take(usize::from(started)) {
            let commit = if started {
                if let Some(sql) = statement(&message) {
                    hold.asked.lock().expect("the statements").insert(sql);
                }
                session.follow(&message)
            } else {
                None
            };
            let statement = match message[0] {
                _ if !started => None,
                b'Q' if begins_with(&message[5..], "BEGIN") => Some("BEGIN".to_owned()),
                // The server knows the statement by now, and hasn't run it.
                b'B' => {
                    let is_held = |text: &&str| session.bound.contains(*text);
                    (hold.rules.holds.iter().any(is_held)).then(|| session.bound.clone())
                }
                _ => None,
            };
            if let (Some(statement), Some(begins)) = (statement, &hold.begins) {
                let (go, goes) = oneshot::channel();
                let _ = begins.send(Begin { statement, go });
                tokio::select! {
                    _ = cut.changed() => return Ok(()),
                    Ok(()) = goes => {}
                    else => return Ok(()),
                }
            }
            let is_first = !std::mem::replace(&mut started, true);
            let Some((commit, statements)) = commit else {
                let message = match is_first {
                    true => message,
                    false => rewritten(message, hold.rules.rewrites),
                };
                server.write(&message).await?;
                continue;
            };
            let (decide, decided) = oneshot::channel();
            let held = Held {
                commit,
                statements,
                decide,
            };
            if hold.commits.send(held).is_err() {
                return Ok(());
            }
            let decided = tokio::select! {
                _ = cut.changed() => return Ok(()),
                decided = decided => decided,
            };
            let Ok((fate, done)) = decided else {
                return Ok(());
            };
            if matches!(fate, Fate::RolledBack | Fate::FalselyAcknowledged) {
                *last = Some(done);
                if fate == Fate::FalselyAcknowledged {
                    server.finish().await;
                    client.write(false_reply(message[0])).await?;
                }
                return Ok(());
            }
            server.write(&message).await?;
            let mut reply = Vec::new();
            loop {
                while let Some(message) = server.take(1) {
                    // A server that refuses would be another fate.
                    assert_ne!(message[0], b'E', "{}", String::from_utf8_lossy(&message));
                    reply.extend_from_slice(&message);
                }
                // "Ready for query", outside a transaction.
                if reply.ends_with(b"Z\0\0\0\x05I") {
                    break;
                }
                assert!(server.fill().await, "the server left during a commit");
            }
            // Told at the latest when the connection ends, also if the program has gone by now.
            *last = Some(done);
            if fate == Fate::ReplyLost {
                return Ok(());
            }
            client.write(&reply).await?;
            if let Some(done) = last.take() {
                let _ = done.send(());
            }
        }
    }
}

/// What the server says after a `COMMIT`, or after an insert that met a row.
const fn false_reply(message: u8) -> &'static [u8] {
    match message {
        b'Q' => b"C\0\0\0\x0bCOMMIT\0Z\0\0\0\x05I",
        _ => b"2\0\0\0\x04C\0\0\0\x0fINSERT 0 0\0\x33\0\0\0\x04Z\0\0\0\x05I",
    }
}
