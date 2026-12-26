//! What the tests with a live PostgreSQL share.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use sqlx::postgres::PgConnectOptions;
use tokio::io::{copy, AsyncReadExt, AsyncWriteExt};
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
        });
        let accepting = Arc::clone(&proxy);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(server.clone()).await.expect("connect");
                let (mut requests, client) = client.into_split();
                let (server, mut to_server) = server.into_split();
                tokio::spawn(async move {
                    let _ = copy(&mut requests, &mut to_server).await;
                });
                let number = accepting.connections.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(Arc::clone(&accepting).answer(number, server, client));
            }
        });
        (proxy, options.host("127.0.0.1").port(port))
    }

    async fn answer(
        self: Arc<Self>,
        number: usize,
        mut server: tokio::net::tcp::OwnedReadHalf,
        mut client: tokio::net::tcp::OwnedWriteHalf,
    ) {
        let mut answer = vec![0; 64 * 1024];
        while let Ok(length @ 1..) = server.read(&mut answer).await {
            if self.answers.available_permits() == 0 {
                self.holds.notify_one();
            }
            self.answers.acquire().await.expect("open").forget();
            if number < self.silent.load(Ordering::SeqCst) {
                // Nobody closes it, and nobody hears anything on it.
                std::future::pending::<()>().await;
            }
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
    #[allow(dead_code)] // Only `connections_pg` needs it.
    pub(crate) fn silence(&self) {
        let connections = self.connections.load(Ordering::SeqCst);
        self.silent.store(connections, Ordering::SeqCst);
    }

    /// How many there have been.
    #[allow(dead_code)] // As above.
    pub(crate) fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    pub(crate) fn open(&self) {
        self.answers.add_permits(Self::OPEN / 2);
    }
}
