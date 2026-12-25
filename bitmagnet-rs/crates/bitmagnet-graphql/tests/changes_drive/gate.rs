//! Stands between a program and PostgreSQL. It can hold what the program sends before the server
//! gets it, and cut the connection. The program is not changed for it.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use anyhow::{ensure, Result};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// How often the gate let a statement go that it held, how often it closed the connection of one, and
/// how often it cut all connections.
#[derive(Debug, Clone, Copy, Default)]
struct Orders {
    passes: u64,
    drops: u64,
    cuts: u64,
}

pub(crate) struct Gate {
    pub(crate) address: SocketAddr,
    orders: watch::Sender<Orders>,
    texts: Mutex<&'static [&'static str]>,
    /// The text in the statement that is held.
    held: Mutex<Option<&'static str>>,
}

impl Gate {
    /// Nothing is held before [`Self::hold`] says what.
    pub(crate) async fn start(server: SocketAddr) -> Result<Arc<Self>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let gate = Arc::new(Self {
            address: listener.local_addr()?,
            orders: watch::Sender::default(),
            texts: Mutex::default(),
            held: Mutex::default(),
        });
        let accepting = Arc::clone(&gate);
        tokio::spawn(async move {
            while let Ok((program, _)) = listener.accept().await {
                let gate = Arc::clone(&accepting);
                tokio::spawn(async move { gate.connect(program, server).await });
            }
        });
        Ok(gate)
    }

    /// Holds each statement from now on that has one of `texts` in it. An empty text is in all.
    pub(crate) fn hold(&self, texts: &'static [&'static str]) {
        *self.texts.lock().expect("texts") = texts;
    }

    /// The text in the statement that is held now.
    pub(crate) fn held(&self) -> Option<&'static str> {
        *self.held.lock().expect("held")
    }

    /// Lets the statement go that is held.
    pub(crate) fn pass(&self) {
        *self.held.lock().expect("held") = None;
        self.orders.send_modify(|orders| orders.passes += 1);
    }

    /// Closes the connection with the statement that is held. The others stay.
    pub(crate) fn drop_held(&self) {
        *self.held.lock().expect("held") = None;
        self.orders.send_modify(|orders| orders.drops += 1);
    }

    /// Closes all connections. A new one can come at once. What the program sends over an old one
    /// after that no longer gets to the server.
    pub(crate) fn cut(&self) {
        *self.held.lock().expect("held") = None;
        self.orders.send_modify(|orders| orders.cuts += 1);
    }

    async fn connect(&self, program: TcpStream, server: SocketAddr) -> Result<()> {
        let server = TcpStream::connect(server).await?;
        program.set_nodelay(true)?;
        server.set_nodelay(true)?;
        let (from_program, mut to_program) = program.into_split();
        let (mut from_server, to_server) = server.into_split();
        let mut orders = self.orders.subscribe();
        let cuts = orders.borrow().cuts;
        tokio::select! {
            sent = self.statements(cuts, from_program, to_server) => sent,
            answered = tokio::io::copy(&mut from_server, &mut to_program) => {
                answered.map(|_| ()).map_err(Into::into)
            }
            _ = orders.wait_for(|orders| orders.cuts > cuts) => Ok(()),
        }
    }

    async fn statements(
        &self,
        cuts: u64,
        mut from: OwnedReadHalf,
        mut to: OwnedWriteHalf,
    ) -> Result<()> {
        let mut buffer = Vec::new();
        // The first message has no type.
        let mut kind = 0;
        loop {
            while let Some(length) = message_length(&buffer, kind) {
                let rest = buffer.split_off(length);
                let message = std::mem::replace(&mut buffer, rest);
                if kind == 1 && matches!(message[0], b'P' | b'Q') {
                    self.wait_for_leave(&message).await?;
                }
                // One connection can be closed before the others, and the program can use those then.
                if self.orders.borrow().cuts > cuts {
                    return Ok(());
                }
                kind = 1;
                to.write_all(&message).await?;
            }
            if from.read_buf(&mut buffer).await? == 0 {
                return Ok(());
            }
        }
    }

    async fn wait_for_leave(&self, message: &[u8]) -> Result<()> {
        let texts = *self.texts.lock().expect("texts");
        let is_in = |text: &&&'static str| {
            text.is_empty()
                || message
                    .windows(text.len())
                    .any(|part| part == text.as_bytes())
        };
        let Some(text) = texts.iter().find(is_in) else {
            return Ok(());
        };
        let mut orders = self.orders.subscribe();
        let before = *orders.borrow();
        *self.held.lock().expect("held") = Some(text);
        let now = *orders
            .wait_for(|now| now.passes > before.passes || now.drops > before.drops)
            .await?;
        ensure!(now.drops == before.drops, "this connection is to be closed");
        Ok(())
    }
}

/// The length of the first message, if all of it is here.
fn message_length(buffer: &[u8], kind: usize) -> Option<usize> {
    let length = buffer.get(kind..kind + 4)?;
    let length = kind + u32::from_be_bytes(length.try_into().expect("four bytes")) as usize;
    (buffer.len() >= length).then_some(length)
}
