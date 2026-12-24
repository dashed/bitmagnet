//! Shared gRPC listener, health, and graceful-shutdown helpers.

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;

use futures::{Stream, TryStreamExt as _};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tonic::transport::server::Connected;

use crate::accept::Connections;

/// The transport and address on which a gRPC server should listen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Listen {
    /// Listen on a TCP socket.
    Tcp(SocketAddr),
    /// Listen on a Unix-domain socket path.
    Unix(PathBuf),
}

impl Listen {
    /// Parse a TCP address or Unix-domain socket path.
    ///
    /// A leading `unix:` prefix is optional for Unix-domain socket paths.
    #[must_use]
    pub fn parse(addr: &str) -> Listen {
        let candidate = addr.strip_prefix("unix:").unwrap_or(addr);
        candidate
            .parse::<SocketAddr>()
            .map_or_else(|_| Listen::Unix(PathBuf::from(candidate)), Listen::Tcp)
    }
}

/// Resolve when the process receives `SIGINT` (Ctrl-C) or, on Unix, `SIGTERM`.
pub async fn shutdown_signal() {
    wait_for_shutdown_signal().await;
    tracing::info!("shutdown signal received");
}

/// Resolve when the process receives `SIGINT` or, on Unix, `SIGTERM`, without
/// emitting the standard shutdown log line.
///
/// This is for loops that detect the signal in one task but deliberately log
/// only after reaching their own safe shutdown boundary.
pub async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "failed to install ctrl-c handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => tracing::error!(%error, "failed to install SIGTERM handler"),
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    wait_for_shutdown(ctrl_c, terminate).await;
}

async fn wait_for_shutdown<C, T>(ctrl_c: C, terminate: T)
where
    C: Future<Output = ()>,
    T: Future<Output = ()>,
{
    tokio::pin!(ctrl_c);
    tokio::pin!(terminate);
    tokio::select! {
        () = &mut ctrl_c => {}
        () = &mut terminate => {}
    }
}

/// Build a `grpc.health.v1` reporter and server.
///
/// The reporter starts every service at `NotServing`; flip each service to
/// `Serving` once it is ready.
#[must_use]
pub fn health() -> (
    tonic_health::server::HealthReporter,
    tonic_health::pb::health_server::HealthServer<tonic_health::server::HealthService>,
) {
    let reporter = tonic_health::server::HealthReporter::new();
    let service = tonic_health::pb::health_server::HealthServer::new(
        tonic_health::server::HealthService::from_health_reporter(reporter.clone()),
    );
    (reporter, service)
}

/// Serve an explicitly composed tonic router over TCP or a Unix-domain socket.
///
/// The server stops gracefully when `shutdown` resolves. Unix-domain socket
/// paths are removed before binding when they already exist.
///
/// A listener that fails is tried again every second, see [`Connections`].
/// tonic's own loop would try again at once and log nothing. The router's
/// settings for TCP (`tcp_nodelay`, `tcp_keepalive`) have no effect here.
/// `TCP_NODELAY` is on, as it is in tonic.
pub async fn serve_router(
    router: tonic::transport::server::Router,
    listen: Listen,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> crate::Result<()> {
    match listen {
        Listen::Tcp(addr) => {
            let listener = TcpListener::bind(addr).await?;
            tracing::info!(%addr, "serving gRPC over TCP");
            let connections = Connections::new("gRPC", listener).into_stream();
            let streams = connections.map_ok(|(stream, _peer)| without_delay(stream));
            serve_streams(router, streams, shutdown).await
        }
        #[cfg(unix)]
        Listen::Unix(path) => {
            if path.exists() {
                std::fs::remove_file(&path)?;
            }
            let listener = tokio::net::UnixListener::bind(&path)?;
            tracing::info!(path = %path.display(), "serving gRPC over unix socket");
            let streams = Connections::new("gRPC", listener).into_stream();
            serve_streams(router, streams, shutdown).await
        }
        #[cfg(not(unix))]
        Listen::Unix(path) => Err(crate::Error::Other(format!(
            "unix-socket listening ({}) is only supported on unix platforms",
            path.display()
        ))),
    }
}

async fn serve_streams<S>(
    router: tonic::transport::server::Router,
    streams: impl Stream<Item = Result<S, Infallible>>,
    shutdown: impl Future<Output = ()>,
) -> crate::Result<()>
where
    S: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
{
    router
        .serve_with_incoming_shutdown(streams, shutdown)
        .await
        .map_err(|error| crate::Error::Other(error.to_string()))
}

fn without_delay(stream: TcpStream) -> TcpStream {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::warn!(%error, "could not set TCP_NODELAY");
    }
    stream
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use tokio::time::Instant;

    fn router() -> tonic::transport::server::Router {
        let (_reporter, health) = health();
        tonic::transport::Server::builder().add_service(health)
    }

    #[test]
    fn listen_parse_distinguishes_tcp_and_unix_addresses() {
        assert_eq!(
            Listen::parse("127.0.0.1:50051"),
            Listen::Tcp(
                "127.0.0.1:50051"
                    .parse::<SocketAddr>()
                    .expect("valid IPv4 socket address")
            )
        );
        assert_eq!(
            Listen::parse("unix:/tmp/x.sock"),
            Listen::Unix(PathBuf::from("/tmp/x.sock"))
        );
        assert_eq!(
            Listen::parse("/tmp/y.sock"),
            Listen::Unix(PathBuf::from("/tmp/y.sock"))
        );
        assert_eq!(
            Listen::parse("[::1]:8080"),
            Listen::Tcp(
                "[::1]:8080"
                    .parse::<SocketAddr>()
                    .expect("valid IPv6 socket address")
            )
        );
    }

    #[tokio::test]
    async fn simulated_sigterm_resolves_shutdown_selector() {
        wait_for_shutdown(std::future::pending::<()>(), std::future::ready(())).await;
    }

    /// It has no file descriptor left, for ever.
    struct Exhausted;

    impl crate::accept::Listener for Exhausted {
        type Connection = tokio::io::DuplexStream;

        async fn accept(&self) -> std::io::Result<Self::Connection> {
            Err(std::io::Error::other("no descriptor left"))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_does_not_wait_for_a_listener_that_fails() {
        let start = Instant::now();
        let streams = Connections::new("test", Exhausted).into_stream();
        let stop = tokio::time::sleep(Duration::from_millis(1300));
        serve_streams(router(), streams, stop)
            .await
            .expect("the server stops");
        assert_eq!(start.elapsed(), Duration::from_millis(1300));
    }

    #[tokio::test]
    async fn a_connection_sends_without_delay() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let _client = TcpStream::connect(address).await.unwrap();
        let (stream, _) = Connections::new("test", listener).next().await;
        assert!(!stream.nodelay().unwrap(), "the system's own setting");
        assert!(without_delay(stream).nodelay().unwrap());
    }

    /// For a while the process has no file descriptor for a connection. The server
    /// warns once, and answers as soon as there is one again.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_grpc_server_outlasts_a_shortage_of_file_descriptors() {
        const NAME: &str = "serve::tests::a_grpc_server_outlasts_a_shortage_of_file_descriptors";
        let Some(log) = crate::shortage::with_few_descriptors(NAME, || async {
            let folder = tempfile::tempdir().unwrap();
            let path = folder.path().join("grpc.sock");
            answers_after_a_shortage(Listen::Unix(path.clone()), || {
                std::os::unix::net::UnixStream::connect(&path)
            })
            .await;
            let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = free.local_addr().unwrap();
            drop(free);
            answers_after_a_shortage(Listen::Tcp(address), || {
                std::net::TcpStream::connect(address)
            })
            .await;
        }) else {
            return;
        };
        let tries = log.matches("accept loop error").count();
        assert_eq!(tries, 0, "tonic tried again by itself");
        assert_eq!(log.matches("failed to accept").count(), 2);
    }

    #[cfg(target_os = "linux")]
    async fn answers_after_a_shortage<C: std::io::Read + std::io::Write + Send + 'static>(
        listen: Listen,
        connect: impl Fn() -> std::io::Result<C>,
    ) {
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(serve_router(router(), listen, async {
            let _ = stopped.await;
        }));
        let mut client = loop {
            // The server runs only while this waits, so it does not see the client yet.
            tokio::time::sleep(Duration::from_millis(1)).await;
            if let Ok(client) = connect() {
                break client;
            }
        };
        let hoard = crate::shortage::all_descriptors();
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(hoard);
        // The preface of HTTP/2 and empty settings. The server answers with its own settings.
        client
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
            .unwrap();
        let answer = tokio::task::spawn_blocking(move || {
            let mut frame = [0; 9];
            client.read_exact(&mut frame).map(|()| frame)
        });
        let frame = tokio::time::timeout(Duration::from_secs(10), answer)
            .await
            .expect("the server answers when it can again")
            .unwrap()
            .unwrap();
        assert_eq!(frame[3], 4, "settings: {frame:?}");
        stop.send(()).unwrap();
        server.await.unwrap().expect("the server stops");
    }
}
