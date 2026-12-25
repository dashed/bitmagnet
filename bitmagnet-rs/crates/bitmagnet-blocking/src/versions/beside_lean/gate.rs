//! Between the code and PostgreSQL.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use sqlx::postgres::{PgConnectOptions, PgSslMode};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::task::JoinSet;

use super::super::{Hold, INPUT_VERSIONS_SQL};

/// Stops a statement of `hold_unchanged` before PostgreSQL sees it.
pub(super) struct Gate {
    /// Which statement has come to the gate.
    pub(super) stops: UnboundedReceiver<&'static str>,
    pub(super) opens: UnboundedSender<()>,
    /// How many rows the last locking statement has returned.
    pub(super) got: Arc<AtomicUsize>,
    _tasks: JoinSet<()>,
}

/// What Lean calls this statement.
fn name_of(sql: &str) -> Option<&'static str> {
    if sql == INPUT_VERSIONS_SQL {
        return Some("read");
    }
    [Hold::Save, Hold::Delete, Hold::DeleteOnceFree]
        .into_iter()
        .map(Hold::lock_sql)
        .find_map(|locks| {
            [
                (Some(locks.contents), "contents"),
                (locks.hints, "hint"),
                (Some(locks.torrents), "torrent"),
            ]
            .into_iter()
            .find_map(|(known, name)| (known == Some(sql)).then_some(name))
        })
}

/// A message of PostgreSQL's protocol, whole. The first one of a client has no type.
async fn message(from: &mut OwnedReadHalf, typed: bool) -> std::io::Result<Vec<u8>> {
    let head = if typed { 5 } else { 4 };
    let mut bytes = vec![0; head];
    from.read_exact(&mut bytes).await?;
    let length = u32::from_be_bytes(bytes[head - 4..].try_into().expect("four bytes"));
    let rest = usize::try_from(length).expect("64 bits") - 4;
    bytes.resize(head + rest, 0);
    from.read_exact(&mut bytes[head..]).await?;
    Ok(bytes)
}

/// The first `N` strings of a message. Each ends with a zero.
fn strings<const N: usize>(message: &[u8]) -> [String; N] {
    let mut strings = message[5..].split(|byte| *byte == 0);
    std::array::from_fn(|_| String::from_utf8_lossy(strings.next().expect("a string")).into_owned())
}

impl Gate {
    /// The options reach the server through the gate. It is for one connection.
    pub(super) async fn open(server: &PgConnectOptions) -> (Self, PgConnectOptions) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let port = listener.local_addr().expect("its address").port();
        let target = (server.get_host().to_owned(), server.get_port());
        let (stopped, stops) = unbounded_channel();
        let (opens, opened) = unbounded_channel();
        let got = Arc::new(AtomicUsize::new(0));
        let count = got.clone();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let (client, _) = listener.accept().await.expect("the pool connects");
            let server = TcpStream::connect(target).await.expect("the server");
            for stream in [&client, &server] {
                stream.set_nodelay(true).expect("no delay");
            }
            let (from_client, to_client) = client.into_split();
            let (from_server, to_server) = server.into_split();
            let locks = Arc::new(AtomicBool::new(false));
            // Either ends when the connection does.
            let _ = tokio::join!(
                Self::requests(from_client, to_server, stopped, opened, &count, &locks),
                Self::answers(from_server, to_client, &count, &locks),
            );
        });
        // It reads what goes through.
        let options = (server.clone().host("127.0.0.1").port(port)).ssl_mode(PgSslMode::Disable);
        let gate = Self {
            stops,
            opens,
            got,
            _tasks: tasks,
        };
        (gate, options)
    }

    async fn requests(
        mut client: OwnedReadHalf,
        mut server: OwnedWriteHalf,
        stopped: UnboundedSender<&'static str>,
        mut opened: UnboundedReceiver<()>,
        got: &AtomicUsize,
        locks: &AtomicBool,
    ) -> std::io::Result<()> {
        server
            .write_all(&message(&mut client, false).await?)
            .await?;
        let mut prepared = HashMap::new();
        loop {
            let message = message(&mut client, true).await?;
            match message[0] {
                b'P' => {
                    let [name, sql] = strings(&message);
                    prepared.insert(name, sql);
                }
                // PostgreSQL takes the snapshot for a query when it gets the parameters.
                b'B' => {
                    let [_, name] = strings(&message);
                    if let Some(name) = name_of(&prepared[&name]) {
                        if stopped.send(name).is_err() || opened.recv().await.is_none() {
                            return Ok(());
                        }
                        if name != "read" {
                            got.store(0, Ordering::SeqCst);
                            locks.store(true, Ordering::SeqCst);
                        }
                    }
                }
                _ => {}
            }
            server.write_all(&message).await?;
        }
    }

    async fn answers(
        mut server: OwnedReadHalf,
        mut client: OwnedWriteHalf,
        got: &AtomicUsize,
        locks: &AtomicBool,
    ) -> std::io::Result<()> {
        loop {
            let message = message(&mut server, true).await?;
            match message[0] {
                b'D' if locks.load(Ordering::SeqCst) => _ = got.fetch_add(1, Ordering::SeqCst),
                b'Z' => locks.store(false, Ordering::SeqCst),
                _ => {}
            }
            client.write_all(&message).await?;
        }
    }
}
