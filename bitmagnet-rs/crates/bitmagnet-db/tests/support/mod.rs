//! What the tests with a live PostgreSQL share.

pub(crate) mod stock_pg;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use sqlx::postgres::PgConnectOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, Semaphore};

/// Stands between a client and PostgreSQL, and can hold the server's answers.
pub(crate) struct Proxy {
    /// One permit for each answer that may pass.
    answers: Semaphore,
    /// Told when an answer has to wait.
    pub(crate) holds: Notify,
    connections: AtomicUsize,
    /// As many of the first connections never hear anything again.
    silent: AtomicUsize,
    /// The connections on which PostgreSQL still has to answer.
    asked: Mutex<BTreeSet<usize>>,
}

impl Proxy {
    const OPEN: usize = 1 << 20;

    /// The proxy, and `options` changed to connect through it.
    pub(crate) async fn start(options: PgConnectOptions) -> (Arc<Self>, PgConnectOptions) {
        let server = (options.get_host().to_owned(), options.get_port());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listen");
        let port = listener.local_addr().expect("the proxy's address").port();
        let proxy = Arc::new(Self {
            answers: Semaphore::new(Self::OPEN),
            holds: Notify::new(),
            connections: AtomicUsize::new(0),
            silent: AtomicUsize::new(0),
            asked: Mutex::new(BTreeSet::new()),
        });
        let accepting = Arc::clone(&proxy);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(server.clone()).await.expect("connect");
                let number = accepting.connections.fetch_add(1, Ordering::SeqCst);
                let proxy = Arc::clone(&accepting);
                tokio::spawn(async move {
                    let (requests, client) = client.into_split();
                    let (server, to_server) = server.into_split();
                    // Whichever side leaves, the other one hears it.
                    tokio::select! {
                        () = proxy.ask(number, requests, to_server) => {}
                        () = proxy.answer(number, server, client) => {}
                    }
                    proxy.asked.lock().expect("asked").remove(&number);
                });
            }
        });
        (proxy, options.host("127.0.0.1").port(port))
    }

    async fn ask(&self, number: usize, mut client: OwnedReadHalf, mut server: OwnedWriteHalf) {
        let mut request = vec![0; 64 * 1024];
        while let Ok(length @ 1..) = client.read(&mut request).await {
            self.asked.lock().expect("asked").insert(number);
            if server.write_all(&request[..length]).await.is_err() {
                return;
            }
        }
    }

    async fn answer(&self, number: usize, mut server: OwnedReadHalf, mut client: OwnedWriteHalf) {
        let mut answer = vec![0; 64 * 1024];
        while let Ok(length @ 1..) = server.read(&mut answer).await {
            if self.answers.available_permits() == 0 {
                self.holds.notify_one();
            }
            self.answers.acquire().await.expect("open").forget();
            if number < self.silent.load(Ordering::SeqCst) {
                // The client hears nothing of it, and neither does it hear that the connection is over.
                std::future::pending::<()>().await;
            }
            self.asked.lock().expect("asked").remove(&number);
            if client.write_all(&answer[..length]).await.is_err() {
                return;
            }
        }
    }

    /// Let this many more answers pass, and hold the one after them.
    pub(crate) fn hold_after(&self, answers: usize) {
        self.answers.forget_permits(Self::OPEN);
        self.answers.add_permits(answers);
    }

    /// Whoever is connected now stays connected and never hears anything again. New connections work.
    #[allow(dead_code)] // Not every test needs it, and nor the next ones.
    pub(crate) fn silence(&self) {
        self.silent.store(self.connections(), Ordering::SeqCst);
    }

    /// As [`Self::silence`], and the same for new connections until the next [`Self::silence`].
    #[allow(dead_code)]
    pub(crate) fn silence_all(&self) {
        self.silent.store(usize::MAX, Ordering::SeqCst);
    }

    /// How many there have been.
    #[allow(dead_code)]
    pub(crate) fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    /// Whether an answer is under way that the client will hear.
    #[allow(dead_code)]
    pub(crate) fn is_busy(&self) -> bool {
        let silent = self.silent.load(Ordering::SeqCst);
        let asked = self.asked.lock().expect("asked");
        asked.range(silent..).next().is_some()
    }

    pub(crate) fn open(&self) {
        self.answers.add_permits(Self::OPEN / 2);
    }
}
