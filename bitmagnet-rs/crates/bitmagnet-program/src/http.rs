//! The HTTP server of a program.

use std::io;

use axum::Router;
use bitmagnet_common::accept::Connections;
use hyper::server::conn::http1::Builder;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpStream;
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;

/// How the server ended after it was told to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HttpEnd {
    /// Every client had its answer.
    Closed,
    /// The time was over, and the last clients were dropped.
    Cut,
}

/// Serves until `told` says when the last client has to be done.
///
/// # Errors
///
/// If a handler panics. That is a bug in the program, which has to stop then.
pub(crate) async fn serve(
    connections: Connections,
    router: Router,
    told: oneshot::Receiver<Instant>,
) -> Result<HttpEnd, JoinError> {
    let mut open = JoinSet::new();
    let end = serve_into(&mut open, connections, router, told).await;
    // No handler may run when this server is over: what it uses is closed next.
    open.shutdown().await;
    end
}

async fn serve_into(
    open: &mut JoinSet<()>,
    mut connections: Connections,
    router: Router,
    mut told: oneshot::Receiver<Instant>,
) -> Result<HttpEnd, JoinError> {
    let (stop, _) = watch::channel(false);
    let until = loop {
        tokio::select! {
            biased;
            // It fails if the program is gone. Then there is no time left.
            until = &mut told => break until.unwrap_or_else(|_| Instant::now()),
            Some(ended) = open.join_next() => ended?,
            (stream, _) = connections.next() => {
                open.spawn(serve_one(stream, router.clone(), stop.subscribe()));
            }
        }
    };
    drop(connections);
    stop.send_replace(true);
    let the_rest = async {
        while let Some(ended) = open.join_next().await {
            ended?;
        }
        Ok(HttpEnd::Closed)
    };
    tokio::time::timeout_at(until, the_rest)
        .await
        .unwrap_or(Ok(HttpEnd::Cut))
}

async fn serve_one(stream: TcpStream, router: Router, mut stop: watch::Receiver<bool>) {
    let connection =
        Builder::new().serve_connection(TokioIo::new(stream), TowerToHyperService::new(router));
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
