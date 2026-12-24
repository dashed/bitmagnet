//! A path index that says what the driver wants, when the driver wants. The service asks it with
//! its real client, over the network.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};

use bitmagnet_proto::v1::{
    HealthCheckRequest, PathCandidatesRequest, PathCandidatesResponse, PathSearchHealth,
    SuggestRequest, SuggestResponse,
};
use bitmagnet_proto::{PathSearchService, PathSearchServiceServer};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};

type Reply<T> = Result<T, Status>;

/// A call that the index still works on.
struct Call {
    id: u64,
    request: String,
    /// Whoever asked is not there any more.
    given_up: bool,
    reply: oneshot::Sender<Reply<PathCandidatesResponse>>,
}

#[derive(Default)]
struct Calls {
    next: u64,
    open: Vec<Call>,
    health: Option<oneshot::Sender<Reply<PathSearchHealth>>>,
    seen: BTreeMap<String, usize>,
    moved: u64,
}

/// Finds the request that a call belongs to, from what it looks for.
pub(crate) type Marker = fn(&[u8]) -> Option<String>;

#[derive(Clone)]
pub(crate) struct Index {
    calls: Arc<Mutex<Calls>>,
    marker: Marker,
}

impl Index {
    pub(crate) async fn start(marker: Marker) -> std::io::Result<(Self, SocketAddr)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let index = Self {
            calls: Arc::default(),
            marker,
        };
        let service = PathSearchServiceServer::new(index.clone());
        let incoming =
            tonic::transport::server::TcpIncoming::from(listener).with_nodelay(Some(true));
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming),
        );
        Ok((index, address))
    }

    fn calls(&self) -> MutexGuard<'_, Calls> {
        self.calls.lock().expect("no panic")
    }

    /// Somebody waits for this answer.
    pub(crate) fn is_asked(&self, request: &str) -> bool {
        let calls = self.calls();
        let mut open = calls.open.iter();
        open.any(|call| call.request == request && !call.given_up)
    }

    /// The index works on an answer that nobody waits for.
    pub(crate) fn is_given_up(&self, request: &str) -> bool {
        let calls = self.calls();
        let mut open = calls.open.iter();
        open.any(|call| call.request == request && call.given_up)
    }

    /// Answers the calls of `request` that somebody waits for, or those that nobody waits for.
    pub(crate) fn reply(
        &self,
        request: &str,
        given_up: bool,
        reply: &Reply<PathCandidatesResponse>,
    ) {
        let mut calls = self.calls();
        let of = |call: &mut Call| call.request == request && call.given_up == given_up;
        for call in calls.open.extract_if(.., of) {
            let _ = call.reply.send(reply.clone());
        }
        calls.moved += 1;
    }

    /// Somebody waits for the answer to a health check.
    pub(crate) fn is_checked(&self) -> bool {
        let calls = self.calls();
        calls
            .health
            .as_ref()
            .is_some_and(|check| !check.is_closed())
    }

    pub(crate) fn reply_to_check(&self, reply: Reply<PathSearchHealth>) {
        let mut calls = self.calls();
        if let Some(check) = calls.health.take() {
            let _ = check.send(reply);
        }
        calls.moved += 1;
    }

    /// How often `request` asked.
    pub(crate) fn seen(&self, request: &str) -> usize {
        self.calls().seen.get(request).copied().unwrap_or_default()
    }

    pub(crate) fn forget(&self, request: &str) {
        self.calls().seen.remove(request);
    }

    pub(crate) fn moved(&self) -> u64 {
        self.calls().moved
    }
}

/// Notes that whoever asked has left, when the server drops the call.
struct Caller {
    index: Index,
    id: u64,
}

impl Drop for Caller {
    fn drop(&mut self) {
        let mut calls = self.index.calls();
        calls.moved += 1;
        let mut open = calls.open.iter_mut();
        if let Some(call) = open.find(|call| call.id == self.id) {
            call.given_up = true;
        }
    }
}

#[tonic::async_trait]
impl PathSearchService for Index {
    async fn path_candidates(
        &self,
        request: Request<PathCandidatesRequest>,
    ) -> Reply<Response<PathCandidatesResponse>> {
        let query = request.into_inner().query;
        let request = (self.marker)(query.as_bytes()).ok_or_else(|| {
            Status::invalid_argument(format!("not a search of the driver: {query}"))
        })?;
        // The work goes on when the caller leaves, as in a real index.
        let (reply, replied) = oneshot::channel();
        let (send, sent) = oneshot::channel();
        tokio::spawn(async move {
            if let Ok(reply) = replied.await {
                let _: Result<(), Reply<PathCandidatesResponse>> = send.send(reply);
            }
        });
        let _caller = {
            let mut calls = self.calls();
            let id = calls.next;
            calls.next += 1;
            calls.moved += 1;
            *calls.seen.entry(request.clone()).or_default() += 1;
            calls.open.push(Call {
                id,
                request,
                given_up: false,
                reply,
            });
            Caller {
                index: self.clone(),
                id,
            }
        };
        let reply = sent.await.map_err(|_| Status::aborted("the run is over"))?;
        reply.map(Response::new)
    }

    async fn suggest(&self, _request: Request<SuggestRequest>) -> Reply<Response<SuggestResponse>> {
        Err(Status::unimplemented("no search asks for it"))
    }

    async fn health_check(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Reply<Response<PathSearchHealth>> {
        let (reply, replied) = oneshot::channel();
        {
            let mut calls = self.calls();
            calls.health = Some(reply);
            calls.moved += 1;
        }
        let reply = replied
            .await
            .map_err(|_| Status::aborted("the run is over"))?;
        reply.map(Response::new)
    }
}
