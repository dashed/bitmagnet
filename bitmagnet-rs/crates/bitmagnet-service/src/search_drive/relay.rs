//! Stands between the service and PostgreSQL, on the network. It passes everything on, but holds
//! each statement of a search until the driver lets it go, or closes its connection.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

/// What a search asks PostgreSQL for, as the statement itself shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Kind {
    /// How many files each candidate has.
    Counts,
    /// The rows of some candidates.
    Rows,
    /// The facets of the candidates.
    Facets,
    /// The page of PostgreSQL's own search.
    Page,
    /// Another part of PostgreSQL's own search.
    Search,
}

/// What becomes of a statement that is held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Verdict {
    Pass,
    Cut,
}

struct Held {
    request: String,
    kind: Kind,
    release: oneshot::Sender<Verdict>,
}

#[derive(Default)]
struct Lines {
    held: BTreeMap<u64, Held>,
    /// Requests whose statements pass without the driver.
    open: BTreeSet<String>,
    seen: BTreeMap<(String, Kind), usize>,
    /// Replies that PostgreSQL still owes.
    owed: usize,
    /// Grows whenever something moves.
    moved: u64,
}

/// Finds the request that a statement belongs to, from its text and its values.
pub(super) type Marker = fn(&[u8]) -> Option<String>;

#[derive(Clone)]
pub(super) struct Relay {
    pub(super) address: SocketAddr,
    lines: Arc<Mutex<Lines>>,
}

impl Relay {
    pub(super) async fn start(server: SocketAddr, marker: Marker) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let relay = Self {
            address: listener.local_addr()?,
            lines: Arc::default(),
        };
        let lines = Arc::clone(&relay.lines);
        tokio::spawn(async move {
            for id in 0.. {
                let Ok((client, _)) = listener.accept().await else {
                    break;
                };
                let line = Line {
                    id,
                    marker,
                    lines: Arc::clone(&lines),
                    owed: 0,
                };
                tokio::spawn(line.run(client, server));
            }
        });
        Ok(relay)
    }

    fn lines(&self) -> MutexGuard<'_, Lines> {
        self.lines.lock().expect("no panic")
    }

    /// What the search `request` waits for, if a statement of it is held.
    pub(super) fn holds(&self, request: &str) -> Option<Kind> {
        let lines = self.lines();
        let kinds = lines.held.values().filter(|held| held.request == request);
        kinds.map(|held| held.kind).min()
    }

    /// Lets one statement of `request` go, or closes its connection.
    pub(super) fn release(&self, request: &str, verdict: Verdict) {
        let mut lines = self.lines();
        let id = lines
            .held
            .iter()
            .find_map(|(id, held)| (held.request == request).then_some(*id));
        if let Some(held) = id.and_then(|id| lines.held.remove(&id)) {
            // The search can have left meanwhile.
            let _ = held.release.send(verdict);
        }
    }

    /// From now on, or not any more, the statements of `request` pass.
    pub(super) fn open(&self, request: &str, open: bool) {
        let mut lines = self.lines();
        if open {
            lines.open.insert(request.to_owned());
        } else {
            lines.open.remove(request);
        }
    }

    /// How many statements of this kind `request` has sent.
    pub(super) fn seen(&self, request: &str, kind: Kind) -> usize {
        let key = (request.to_owned(), kind);
        self.lines().seen.get(&key).copied().unwrap_or_default()
    }

    pub(super) fn forget(&self, request: &str) {
        self.lines().seen.retain(|(seen, _), _| seen != request);
    }

    /// A number that stands still when nothing moves, unless PostgreSQL owes a reply.
    pub(super) fn moved(&self) -> Option<u64> {
        let lines = self.lines();
        (lines.owed == 0).then_some(lines.moved)
    }
}

/// One connection.
struct Line {
    id: u64,
    marker: Marker,
    lines: Arc<Mutex<Lines>>,
    owed: usize,
}

impl Line {
    fn lines(&self) -> MutexGuard<'_, Lines> {
        self.lines.lock().expect("no panic")
    }

    fn owe(&mut self, replies: usize) {
        self.owed += replies;
        let mut lines = self.lines();
        lines.owed += replies;
        lines.moved += 1;
    }

    fn paid(&mut self, replies: usize) {
        self.owed -= replies;
        let mut lines = self.lines();
        lines.owed -= replies;
        lines.moved += 1;
    }

    async fn run(mut self, client: TcpStream, server: SocketAddr) {
        // The greeting ends with the first "ready" of the server.
        self.owe(1);
        if let Ok(server) = TcpStream::connect(server).await {
            // An error closes both sides, and that is all that a peer sees of it.
            let _ = self.pass(client, server).await;
        }
        let owed = self.owed;
        self.paid(owed);
        self.lines().held.remove(&self.id);
    }

    async fn pass(&mut self, client: TcpStream, server: TcpStream) -> std::io::Result<()> {
        // Otherwise the kernel keeps the end of an answer back for up to 40 ms, and all is still.
        client.set_nodelay(true)?;
        server.set_nodelay(true)?;
        let (mut from_client, mut to_client) = client.into_split();
        let (mut from_server, mut to_server) = server.into_split();
        let (mut asked, mut told) = (Vec::new(), Vec::new());
        let mut greeted = false;
        // By name, as sqlx can ask for a type between a statement and its values.
        let mut statements = BTreeMap::new();
        let mut held: Option<oneshot::Receiver<Verdict>> = None;
        let mut passes = false;
        loop {
            while held.is_none() {
                let Some(length) = frame(&asked, greeted) else {
                    break;
                };
                let (tag, body) = (asked[0], &asked[5..length.max(5)]);
                if greeted && tag == b'P' {
                    let (name, text) = split(body);
                    statements.insert(name.to_vec(), text.to_vec());
                }
                if greeted && tag == b'B' && !passes {
                    let (_portal, body) = split(body);
                    let (name, values) = split(body);
                    let statement = statements.get(name).map_or(&[][..], Vec::as_slice);
                    held = self.hold(statement, values);
                    if held.is_some() {
                        break;
                    }
                }
                passes = false;
                if greeted && matches!(tag, b'S' | b'Q') {
                    self.owe(1);
                }
                greeted = true;
                to_server.write_all(&asked[..length]).await?;
                asked.drain(..length);
            }
            tokio::select! {
                read = from_client.read_buf(&mut asked) => {
                    if read? == 0 {
                        return Ok(());
                    }
                }
                read = from_server.read_buf(&mut told) => {
                    if read? == 0 {
                        return Ok(());
                    }
                    let mut ready = 0;
                    while let Some(length) = frame(&told, true) {
                        ready += usize::from(told[0] == b'Z');
                        to_client.write_all(&told[..length]).await?;
                        told.drain(..length);
                    }
                    self.paid(ready);
                }
                verdict = async { held.as_mut().expect("checked").await }, if held.is_some() => {
                    if verdict != Ok(Verdict::Pass) {
                        return Ok(());
                    }
                    held = None;
                    passes = true;
                }
            }
            self.lines().moved += 1;
        }
    }

    /// Holds a statement that belongs to a search, unless the driver let that search pass.
    fn hold(&self, statement: &[u8], values: &[u8]) -> Option<oneshot::Receiver<Verdict>> {
        let request = (self.marker)(statement).or_else(|| (self.marker)(values))?;
        let has = |text: &str| {
            let text = text.as_bytes();
            statement.windows(text.len()).any(|part| part == text)
        };
        // Only a search of PostgreSQL's own compares the text. The rest reads what the index named.
        let kind = if has("tsv @@") {
            Kind::Page
        } else if has("torrent_sources_json") {
            Kind::Rows
        } else if has("facet_value") {
            Kind::Facets
        } else if has("FROM torrent_file_summary") || has("octet_length(files_data)") {
            Kind::Counts
        } else {
            Kind::Search
        };
        let mut lines = self.lines();
        *lines.seen.entry((request.clone(), kind)).or_default() += 1;
        if lines.open.contains(&request) {
            return None;
        }
        let (release, held) = oneshot::channel();
        let entry = Held {
            request,
            kind,
            release,
        };
        lines.held.insert(self.id, entry);
        lines.moved += 1;
        Some(held)
    }
}

/// The text before the first zero byte, and what comes after it.
fn split(body: &[u8]) -> (&[u8], &[u8]) {
    let end = body.iter().position(|byte| *byte == 0);
    let end = end.unwrap_or(body.len());
    (&body[..end], body.get(end + 1..).unwrap_or_default())
}

/// The length of the first whole message. The first one of a client has no tag.
fn frame(bytes: &[u8], tagged: bool) -> Option<usize> {
    let tag = usize::from(tagged);
    let length = bytes.get(tag..tag + 4)?;
    let length = u32::from_be_bytes(length.try_into().expect("four bytes"));
    let end = tag + usize::try_from(length).expect("a message fits");
    (bytes.len() >= end).then_some(end)
}
