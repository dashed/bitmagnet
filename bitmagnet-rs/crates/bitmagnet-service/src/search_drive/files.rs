//! An index of files that says what the driver wants, when the driver wants. The service asks it with
//! its real client, over the network. One search asks twice at once: for the files, and for how many
//! there are.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};

use bitmagnet_proto::v1::{
    CountFilesRequest, CountFilesResponse, FacetsRequest, FacetsResponse, FileFilters,
    FileHealthCheckRequest, FileHealthCheckResponse, FileHit, ReloadRequest, ReloadResponse,
    SearchFilesRequest, SearchFilesResponse,
};
use bitmagnet_proto::{FileSearchService, FileSearchServiceServer};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};

use super::index::Marker;

type Reply<T> = Result<T, Status>;

/// Somebody waits for this answer.
struct Call<T> {
    id: u64,
    request: String,
    reply: oneshot::Sender<Reply<T>>,
}

#[derive(Default)]
struct Calls {
    next: u64,
    searches: Vec<Call<SearchFilesResponse>>,
    counts: Vec<Call<CountFilesResponse>>,
    seen: BTreeMap<String, usize>,
    moved: u64,
}

#[derive(Clone)]
pub(super) struct FileIndex {
    calls: Arc<Mutex<Calls>>,
    marker: Marker,
}

impl FileIndex {
    pub(super) async fn start(marker: Marker) -> std::io::Result<(Self, SocketAddr)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let index = Self {
            calls: Arc::default(),
            marker,
        };
        let service = FileSearchServiceServer::new(index.clone());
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

    /// How many of the two answers `request` waits for.
    pub(super) fn waits_for(&self, request: &str) -> usize {
        let calls = self.calls();
        let searches = calls.searches.iter().filter(|call| call.request == request);
        let counts = calls.counts.iter().filter(|call| call.request == request);
        searches.count() + counts.count()
    }

    pub(super) fn reply(&self, request: &str, files: Vec<FileHit>) {
        let count = files.len().try_into().expect("a few");
        let mut calls = self.calls();
        calls.moved += 1;
        let found = SearchFilesResponse {
            files,
            ..SearchFilesResponse::default()
        };
        answer(&mut calls.searches, request, &Ok(found));
        let counted = CountFilesResponse {
            count,
            ..CountFilesResponse::default()
        };
        answer(&mut calls.counts, request, &Ok(counted));
    }

    /// One of the two calls fails, and the other one gets no answer.
    pub(super) fn fail(&self, request: &str, the_count: bool) {
        let broken = || Status::unavailable("broken");
        let mut calls = self.calls();
        calls.moved += 1;
        if the_count {
            answer(&mut calls.counts, request, &Err(broken()));
        } else {
            answer(&mut calls.searches, request, &Err(broken()));
        }
    }

    /// How often `request` asked for files.
    pub(super) fn seen(&self, request: &str) -> usize {
        self.calls().seen.get(request).copied().unwrap_or_default()
    }

    pub(super) fn forget(&self, request: &str) {
        self.calls().seen.remove(request);
    }

    pub(super) fn moved(&self) -> u64 {
        self.calls().moved
    }

    /// Whose call this is.
    fn request(&self, filters: Option<FileFilters>) -> Reply<String> {
        let text = filters.and_then(|filters| filters.path_query);
        let request = text
            .as_ref()
            .and_then(|text| (self.marker)(text.as_bytes()));
        request.ok_or_else(|| {
            Status::invalid_argument(format!("not a search of the driver: {text:?}"))
        })
    }

    /// Waits until the driver answers. The call is gone when whoever asked has left.
    async fn wait<T>(
        &self,
        request: String,
        list: fn(&mut Calls) -> &mut Vec<Call<T>>,
    ) -> Reply<Response<T>> {
        let (reply, replied) = oneshot::channel();
        let _open = {
            let mut calls = self.calls();
            let id = calls.next;
            calls.next += 1;
            calls.moved += 1;
            list(&mut calls).push(Call { id, request, reply });
            Open { index: self, id }
        };
        let reply = replied
            .await
            .map_err(|_| Status::aborted("the run is over"))?;
        reply.map(Response::new)
    }
}

fn answer<T: Clone>(calls: &mut Vec<Call<T>>, request: &str, reply: &Reply<T>) {
    for call in calls.extract_if(.., |call| call.request == request) {
        let _ = call.reply.send(reply.clone());
    }
}

struct Open<'a> {
    index: &'a FileIndex,
    id: u64,
}

impl Drop for Open<'_> {
    fn drop(&mut self) {
        let mut calls = self.index.calls();
        calls.moved += 1;
        calls.searches.retain(|call| call.id != self.id);
        calls.counts.retain(|call| call.id != self.id);
    }
}

#[tonic::async_trait]
impl FileSearchService for FileIndex {
    async fn search_files(
        &self,
        asked: Request<SearchFilesRequest>,
    ) -> Reply<Response<SearchFilesResponse>> {
        let request = self.request(asked.into_inner().filters)?;
        *self.calls().seen.entry(request.clone()).or_default() += 1;
        self.wait(request, |calls| &mut calls.searches).await
    }

    async fn count_files(
        &self,
        asked: Request<CountFilesRequest>,
    ) -> Reply<Response<CountFilesResponse>> {
        let request = self.request(asked.into_inner().filters)?;
        self.wait(request, |calls| &mut calls.counts).await
    }

    async fn facets(&self, _asked: Request<FacetsRequest>) -> Reply<Response<FacetsResponse>> {
        Err(Status::unimplemented("no search asks for it"))
    }

    async fn health_check(
        &self,
        _asked: Request<FileHealthCheckRequest>,
    ) -> Reply<Response<FileHealthCheckResponse>> {
        Err(Status::unimplemented("nobody asks for it"))
    }

    async fn reload(&self, _asked: Request<ReloadRequest>) -> Reply<Response<ReloadResponse>> {
        Err(Status::unimplemented("nobody asks for it"))
    }
}
