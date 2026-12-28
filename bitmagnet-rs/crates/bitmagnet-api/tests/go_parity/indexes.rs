//! The index of paths and the index of files, for two servers at once. They have what a test puts into
//! them, and answer by the rules of the real ones: the same files, order and limits.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bitmagnet_model::file_extension_from_path;
use bitmagnet_proto::v1::{
    path_search_health, CountFilesRequest, CountFilesResponse, FacetsRequest, FacetsResponse,
    FileFilters, FileHealthCheckRequest, FileHealthCheckResponse, FileHit, FileSortBy,
    HealthCheckRequest, PathCandidate, PathCandidatesRequest, PathCandidatesResponse,
    PathSearchHealth, ReloadRequest, ReloadResponse, SearchFilesRequest, SearchFilesResponse,
    SuggestRequest, SuggestResponse, Suggestion,
};
use bitmagnet_proto::{
    FileSearchService, FileSearchServiceServer, PathSearchService, PathSearchServiceServer,
};
use tokio::net::TcpListener;
use tonic::transport::server::TcpIncoming;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

type Reply<T> = Result<Response<T>, Status>;

/// A torrent as the indexes have it.
#[derive(Debug, Clone)]
pub(crate) struct Indexed {
    pub(crate) info_hash: [u8; 20],
    pub(crate) files: Vec<(String, u64)>,
    /// The name of a torrent that is a file. Only the index of paths has it.
    pub(crate) name: Option<String>,
    /// The index of paths names it for every text. It may name more than what matches.
    pub(crate) for_every_text: bool,
}

#[derive(Default)]
pub(crate) struct Contents {
    pub(crate) torrents: Vec<Indexed>,
    /// What the index of paths suggests by itself, if it can.
    pub(crate) suggestions: Option<Vec<String>>,
}

/// Interrupt just the search RPCs, independently of health checks.
pub(super) enum Failure {
    Paths,
    Both,
    PathsThenTimeout,
    /// Keep a candidates RPC open until the test tries to answer it.
    HoldPaths(tokio::sync::oneshot::Receiver<PathCandidatesResponse>),
}

#[derive(Default)]
struct Searches {
    failure: Option<Failure>,
    paths: u32,
    files: u32,
}

#[derive(Clone, Default)]
pub(crate) struct Indexes {
    contents: Arc<Mutex<Contents>>,
    calls: Arc<Mutex<Searches>>,
    behind: Arc<AtomicBool>,
    checked: Arc<tokio::sync::Notify>,
}

impl Indexes {
    pub(crate) async fn start() -> std::io::Result<(Self, SocketAddr)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let indexes = Self::default();
        let server = Server::builder()
            .add_service(PathSearchServiceServer::new(indexes.clone()))
            .add_service(FileSearchServiceServer::new(indexes.clone()));
        tokio::spawn(server.serve_with_incoming(TcpIncoming::from(listener)));
        Ok((indexes, address))
    }

    pub(crate) fn contain(&self, contents: Contents) {
        *self.contents() = contents;
    }

    fn calls(&self) -> MutexGuard<'_, Searches> {
        self.calls.lock().expect("no panic")
    }

    pub(super) fn answer_with(&self, failure: Option<Failure>) {
        *self.calls() = Searches {
            failure,
            ..Searches::default()
        };
    }

    /// Calls to find candidates and to search files, excluding the concurrent count.
    pub(super) fn searches(&self) -> (u32, u32) {
        let calls = self.calls();
        (calls.paths, calls.files)
    }

    /// Wait for a check. Either server may have asked, and the reply may still be on its way.
    pub(super) async fn report_behind(&self, behind: bool) {
        self.behind.store(behind, Ordering::Relaxed);
        self.checked.notified().await;
    }

    fn contents(&self) -> MutexGuard<'_, Contents> {
        self.contents.lock().expect("no panic")
    }

    /// All files that match, in order. The largest first if no order is asked for.
    pub(crate) fn files(&self, wanted: &FileFilters, order: &[FileSortBy]) -> Vec<FileHit> {
        let text = wanted.path_query.as_ref().map(|text| text.to_lowercase());
        let matches = |hit: &FileHit| {
            text.as_ref()
                .is_none_or(|text| hit.path.to_lowercase().contains(text))
                && (wanted.extensions.is_empty() || wanted.extensions.contains(&hit.extension))
                && wanted.size_min.is_none_or(|min| hit.size >= min)
                && wanted.size_max.is_none_or(|max| hit.size <= max)
        };
        let contents = self.contents();
        let files = contents.torrents.iter().flat_map(Indexed::hits);
        let mut files: Vec<_> = files.filter(matches).collect();
        let by_size = FileSortBy {
            field: "size".to_owned(),
            descending: true,
        };
        // The real one takes the first only.
        let order = order.first().unwrap_or(&by_size);
        files.sort_by(|one, other| {
            let first = match order.field.as_str() {
                "path" => one.path.cmp(&other.path),
                "size" => one.size.cmp(&other.size),
                field => panic!("nobody asks for files by {field}"),
            };
            let first = if order.descending {
                first.reverse()
            } else {
                first
            };
            let place = |hit: &FileHit| (hit.info_hash.clone(), hit.file_index);
            first.then_with(|| place(one).cmp(&place(other)))
        });
        files
    }

    /// Those that begin like this, if the index of paths can say it by itself.
    pub(crate) fn suggestions(&self, prefix: &str, limit: u32) -> Option<Vec<String>> {
        let prefix = prefix.to_lowercase();
        let contents = self.contents();
        let all = contents.suggestions.as_ref()?.iter();
        let some = all.filter(|path| path.to_lowercase().starts_with(&prefix));
        let limit = usize::try_from(limit).expect("a few");
        Some(some.take(limit).cloned().collect())
    }
}

impl Indexed {
    fn hits(&self) -> impl Iterator<Item = FileHit> + '_ {
        let info_hash: String = self
            .info_hash
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let files = self.files.iter().zip(0_u32..);
        files.map(move |((path, size), file_index)| FileHit {
            info_hash: info_hash.clone(),
            file_index,
            path: path.clone(),
            extension: file_extension_from_path(path).unwrap_or_default(),
            size: *size,
        })
    }

    fn may_match(&self, text: &str) -> bool {
        let paths = self.files.iter().map(|(path, _)| path);
        let mut paths = paths.chain(&self.name);
        self.for_every_text || paths.any(|path| path.to_lowercase().contains(text))
    }
}

#[tonic::async_trait]
impl PathSearchService for Indexes {
    async fn path_candidates(
        &self,
        asked: Request<PathCandidatesRequest>,
    ) -> Reply<PathCandidatesResponse> {
        let held = {
            let mut calls = self.calls();
            calls.paths += 1;
            match calls.failure.take() {
                None => None,
                Some(Failure::HoldPaths(reply)) => Some(reply),
                failure => {
                    // The file index still needs to know how to answer.
                    calls.failure = failure;
                    return Err(Status::unavailable("no path index"));
                }
            }
        };
        if let Some(reply) = held {
            return reply
                .await
                .map(Response::new)
                .map_err(|_| Status::unavailable("the test dropped the answer"));
        }
        let text = asked.into_inner().query.trim().to_lowercase();
        let contents = self.contents();
        // Not in the order of the database.
        let torrents = contents.torrents.iter().rev();
        let candidates = torrents
            .filter(|torrent| torrent.may_match(&text))
            .map(|torrent| PathCandidate {
                info_hash: torrent.info_hash.to_vec(),
                ..PathCandidate::default()
            });
        // More than were asked for, as the real one does it: the limit is what it gives at least.
        let candidates: Vec<_> = candidates.collect();
        Ok(Response::new(PathCandidatesResponse {
            candidate_total: candidates.len().try_into().expect("a few"),
            estimated: true,
            candidates,
        }))
    }

    async fn suggest(&self, asked: Request<SuggestRequest>) -> Reply<SuggestResponse> {
        let SuggestRequest { prefix, limit } = asked.into_inner();
        let suggestions = self.suggestions(&prefix, limit);
        let suggestions =
            suggestions.ok_or_else(|| Status::unavailable("suggest index not built"))?;
        let suggestions = suggestions
            .into_iter()
            .map(|value| Suggestion { value, score: 1 });
        Ok(Response::new(SuggestResponse {
            suggestions: suggestions.collect(),
        }))
    }

    async fn health_check(&self, _asked: Request<HealthCheckRequest>) -> Reply<PathSearchHealth> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("after 1970");
        let watermark = if self.behind.load(Ordering::Relaxed) {
            now.saturating_sub(Duration::from_secs(3600))
        } else {
            now
        };
        self.checked.notify_waiters();
        Ok(Response::new(PathSearchHealth {
            status: path_search_health::ServingStatus::Serving.into(),
            doc_count: 1,
            watermark_epoch: watermark.as_secs().try_into().expect("a time"),
            writable: true,
            ..PathSearchHealth::default()
        }))
    }
}

#[tonic::async_trait]
impl FileSearchService for Indexes {
    async fn search_files(&self, asked: Request<SearchFilesRequest>) -> Reply<SearchFilesResponse> {
        {
            let mut calls = self.calls();
            calls.files += 1;
            match calls.failure {
                Some(Failure::Both) => return Err(Status::unavailable("no file index")),
                Some(Failure::PathsThenTimeout) => {
                    return Err(Status::deadline_exceeded("too late"))
                }
                _ => {}
            }
        }
        let asked = asked.into_inner();
        let limit = asked.pagination.unwrap_or_default().limit;
        let limit = usize::try_from(limit).expect("a few");
        let mut files = self.files(&asked.filters.unwrap_or_default(), &asked.sort);
        let has_next = files.len() > limit;
        files.truncate(limit);
        Ok(Response::new(SearchFilesResponse {
            files,
            has_next,
            ..SearchFilesResponse::default()
        }))
    }

    async fn count_files(&self, asked: Request<CountFilesRequest>) -> Reply<CountFilesResponse> {
        let filters = asked.into_inner().filters.unwrap_or_default();
        let count = self.files(&filters, &[]).len();
        Ok(Response::new(CountFilesResponse {
            count: count.try_into().expect("a few"),
            estimated: false,
        }))
    }

    async fn facets(&self, _asked: Request<FacetsRequest>) -> Reply<FacetsResponse> {
        Err(Status::unimplemented("no search asks for it"))
    }

    async fn reload(&self, _asked: Request<ReloadRequest>) -> Reply<ReloadResponse> {
        Err(Status::unimplemented("nobody asks for it"))
    }

    async fn health_check(
        &self,
        _asked: Request<FileHealthCheckRequest>,
    ) -> Reply<FileHealthCheckResponse> {
        Err(Status::unimplemented("nobody asks for it"))
    }
}
