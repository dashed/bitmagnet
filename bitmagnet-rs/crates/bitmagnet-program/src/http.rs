//! The HTTP server of a program.

use std::io;
use std::time::Duration;

use axum::Router;
use bitmagnet_common::accept::Connections;
use hyper::server::conn::http1::Builder;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinError, JoinSet};

use crate::task::{BoxFuture, SaysThatItEnded};
use crate::Clients;

/// A client has this long for the head of a request, and a connection may stay idle for as long
/// between two requests. Then it is closed without a byte. hyper has one limit for both.
///
/// So no client can keep a connection by sending nothing, or its head byte by byte. A scraper finds
/// its idle connection closed and opens another. That goes wrong only if it asks at the moment of
/// the closing, so this is no interval that people choose for a scraper, such as 5 or 10 seconds.
const HEAD_WITHIN: Duration = Duration::from_secs(8);

/// How the server ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HttpEnd {
    /// Every client had its answer.
    Closed,
    /// The time was over, and the last clients were dropped.
    Cut,
    /// A handler has panicked, and the other clients were dropped. That is a bug in the program,
    /// which has to stop then.
    Broken,
    /// It was not over in time, so a handler may still run. [`serve`] never says this itself.
    StillThere,
}

impl HttpEnd {
    /// Whether a handler may still use what the program closes at its end.
    pub(crate) fn may_still_run(self) -> bool {
        match self {
            Self::StillThere => true,
            Self::Closed | Self::Cut | Self::Broken => false,
        }
    }
}

/// Serves until `told` comes with the end of the time that the last clients have. A handler that
/// panics ends it too, unless the clients are the program's work. No handler runs any more when this
/// returns.
pub(crate) async fn serve(
    connections: Connections,
    clients: Clients,
    router: Router,
    told: oneshot::Receiver<BoxFuture<()>>,
    says: SaysThatItEnded,
) -> HttpEnd {
    let mut open = JoinSet::new();
    let end = serve_into(&mut open, connections, clients, router, told).await;
    // Before the wait: a handler that nobody can interrupt must not hold up the stop.
    drop(says);
    // No handler may run when this server is over: what it uses is closed next.
    open.shutdown().await;
    end.unwrap_or(HttpEnd::Broken)
}

/// Fails if a handler panics that may not.
async fn serve_into(
    open: &mut JoinSet<()>,
    mut connections: Connections,
    clients: Clients,
    router: Router,
    mut told: oneshot::Receiver<BoxFuture<()>>,
) -> Result<HttpEnd, JoinError> {
    let (stop, _) = watch::channel(false);
    let until = loop {
        tokio::select! {
            biased;
            // It fails if the program is gone. Then there is no time left.
            until = &mut told => break until.unwrap_or_else(|_| Box::pin(std::future::ready(()))),
            Some(ended) = open.join_next() => clients.take(ended)?,
            (stream, _) = connections.next() => {
                open.spawn(serve_one(stream, router.clone(), stop.subscribe()));
            }
        }
    };
    drop(connections);
    stop.send_replace(true);
    let the_rest = async {
        while let Some(ended) = open.join_next().await {
            clients.take(ended)?;
        }
        Ok(HttpEnd::Closed)
    };
    tokio::select! {
        biased;
        end = the_rest => end,
        () = until => Ok(HttpEnd::Cut),
    }
}

impl Clients {
    /// A page about the program's work should never panic, so the program does not hide that. But
    /// where the requests are the work, one of them must not end the others.
    fn take(self, ended: Result<(), JoinError>) -> Result<(), JoinError> {
        match (self, ended) {
            (Self::AreTheWork { .. }, Err(panic)) => {
                tracing::error!(%panic, "a request got no answer, because its handler panicked");
                Ok(())
            }
            (_, ended) => ended,
        }
    }
}

async fn serve_one(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    router: Router,
    mut stop: watch::Receiver<bool>,
) {
    let connection = Builder::new()
        // Without a timer hyper has no limit at all, and says nothing.
        .timer(TokioTimer::new())
        .header_read_timeout(HEAD_WITHIN)
        .serve_connection(TokioIo::new(stream), TowerToHyperService::new(router));
    tokio::pin!(connection);
    let told = async {
        // It fails if the server is gone, and then this has to end too.
        let _ = stop.wait_for(|stop| *stop).await;
    };
    let result = tokio::select! {
        biased;
        result = connection.as_mut() => result,
        () = told => {
            connection.as_mut().graceful_shutdown();
            connection.await
        }
    };
    if let Err(error) = result.map_err(io::Error::other) {
        tracing::trace!(%error, "an HTTP connection ended with an error");
    }
}

/// The clock goes on only while everybody waits, and the connections are in memory. With sockets, all
/// would also seem to wait while the kernel has the data.
#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use axum::body::{to_bytes, Body};
    use axum::http::Uri;
    use axum::routing::get;
    use hyper::rt::{Read, ReadBufCursor, Write};
    use hyper_util::client::legacy::connect::{Connected, Connection};
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;
    use tokio::io::{duplex, AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::{sleep, timeout, Instant};

    use super::*;
    use crate::stop::{Reason, Stop, Times};

    const SECOND: Duration = Duration::from_secs(1);
    const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nhost: program\r\n\r\n";

    #[derive(Clone)]
    struct Server {
        router: Router,
        stop: watch::Sender<bool>,
    }

    impl Server {
        fn new() -> Self {
            let slow = || async {
                sleep(3 * HEAD_WITHIN).await;
                "well"
            };
            let router = Router::new()
                .route("/", get(|| async { "well" }))
                .route("/slow", get(slow));
            let (stop, _) = watch::channel(false);
            Self { router, stop }
        }

        fn connect(&self) -> DuplexStream {
            let (client, stream) = duplex(1 << 16);
            let stop = self.stop.subscribe();
            tokio::spawn(serve_one(stream, self.router.clone(), stop));
            client
        }
    }

    /// What comes until the server closes the connection, and how long that takes.
    async fn until_it_is_closed(
        client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    ) -> (String, Duration) {
        let began = Instant::now();
        let mut rest = String::new();
        timeout(4 * HEAD_WITHIN, client.read_to_string(&mut rest))
            .await
            .expect("the server closes it")
            .expect("without an error");
        (rest, began.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_does_not_end_its_head_is_let_go() {
        let server = Server::new();
        for begins in ["", "GET / HTTP/1.1\r\nhost: pro"] {
            let mut client = server.connect();
            client.write_all(begins.as_bytes()).await.unwrap();
            let (rest, took) = until_it_is_closed(&mut client).await;
            assert_eq!(rest, "", "after {begins:?}");
            assert_eq!(took, HEAD_WITHIN, "after {begins:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_head_that_comes_byte_by_byte_gets_no_more_time() {
        let server = Server::new();
        let mut client = server.connect();
        let began = Instant::now();
        while client.write_all(b"G").await.is_ok() {
            assert!(began.elapsed() < 100 * HEAD_WITHIN, "it is still open");
            sleep(SECOND).await;
        }
        assert!(began.elapsed() <= HEAD_WITHIN + SECOND);
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_may_take_longer_than_the_head() {
        let server = Server::new();
        let mut client = server.connect();
        let request = b"GET /slow HTTP/1.1\r\nhost: program\r\nconnection: close\r\n\r\n";
        client.write_all(request).await.unwrap();
        let (answer, took) = until_it_is_closed(&mut client).await;
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        assert!(answer.ends_with("\r\n\r\nwell"), "{answer}");
        assert_eq!(took, 3 * HEAD_WITHIN);
    }

    /// Each request starts the time again. An idle connection ends without an error.
    #[tokio::test(start_paused = true)]
    async fn an_idle_connection_is_kept_for_the_same_time() {
        let server = Server::new();
        let mut client = server.connect();
        for _ in 0..5 {
            client.write_all(REQUEST).await.unwrap();
            let mut answer = Vec::new();
            while !answer.ends_with(b"\r\n\r\nwell") {
                assert_ne!(client.read_buf(&mut answer).await.unwrap(), 0);
            }
            sleep(HEAD_WITHIN - SECOND).await;
        }
        let (rest, took) = until_it_is_closed(&mut client).await;
        assert_eq!(rest, "");
        assert_eq!(took, SECOND);
    }

    /// The client keeps its connections open for the next request, as Prometheus does. The interval of
    /// the limit itself is not in here: its request comes when the connection is being closed.
    #[tokio::test(start_paused = true)]
    async fn a_scraper_sees_no_error_at_any_usual_interval() {
        let server = Server::new();
        for (seconds, connections) in [(1, 1), (5, 1), (10, 5), (15, 5), (30, 5), (60, 5), (120, 5)]
        {
            let server = server.clone();
            let opened = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let opens = opened.clone();
            let connect = tower::service_fn(move |_: Uri| {
                opens.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let stream = InMemory(TokioIo::new(server.connect()));
                std::future::ready(Ok::<_, Infallible>(stream))
            });
            let scraper = Client::builder(TokioExecutor::new())
                .pool_timer(TokioTimer::new())
                .build::<_, Body>(connect);
            for _ in 0..5 {
                let answer = scraper.get(Uri::from_static("http://program/")).await;
                let answer = answer.unwrap_or_else(|error| panic!("every {seconds} s: {error:?}"));
                let text = to_bytes(Body::new(answer.into_body()), 100).await.unwrap();
                assert_eq!(text, "well");
                sleep(seconds * SECOND).await;
            }
            let opened = opened.load(std::sync::atomic::Ordering::Relaxed);
            assert_eq!(opened, connections, "every {seconds} s");
        }
    }

    /// The same limit on a real socket, by the real clock, and through the server that the frame
    /// starts.
    #[tokio::test]
    async fn a_silent_client_of_the_real_server_is_let_go() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (_tell, told) = oneshot::channel();
        let stop = Stop::new(Times::new(SECOND, crate::StopLimit::Whole(SECOND)));
        let says = SaysThatItEnded::new(&stop, Reason::HttpEnded);
        let connections = Connections::new("http", listener);
        let clients = Clients::AfterTheWork;
        tokio::spawn(serve(connections, clients, Router::new(), told, says));
        let mut client = TcpStream::connect(address).await.unwrap();
        let (rest, took) = until_it_is_closed(&mut client).await;
        assert_eq!(rest, "");
        // It is a little less if the server has taken the connection before this began to count.
        assert!(took > HEAD_WITHIN - SECOND, "{took:?}");
    }

    /// The client asks every connection what it is.
    struct InMemory(TokioIo<DuplexStream>);

    impl Connection for InMemory {
        fn connected(&self) -> Connected {
            Connected::new()
        }
    }

    impl Read for InMemory {
        fn poll_read(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: ReadBufCursor<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_read(context, buffer)
        }
    }

    impl Write for InMemory {
        fn poll_write(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(context, bytes)
        }

        fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(context)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(context)
        }
    }
}
