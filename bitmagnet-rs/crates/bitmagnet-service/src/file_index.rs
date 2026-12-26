//! The client of the index of files.

use std::future::Future;
use std::time::Duration;

use bitmagnet_model::InfoHash;
use bitmagnet_proto::v1::{
    CountFilesRequest, FacetsRequest, FileFilters, FileHit, FilePagination, FileSortBy,
    SearchFilesRequest,
};
use bitmagnet_proto::FileSearchServiceClient;
use bitmagnet_search_serve::{FileOrder, FileOrderBy, Filters};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Response, Status};

use crate::files::{ExtensionCount, FileQuery};
use crate::service::StartError;
use crate::torrents::{Error, Result};

/// The index gives no more files than this for one question, whatever it is asked.
const LARGEST_WINDOW: u32 = 500;

/// Where the index of files is, and how much one search may ask of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileIndexSettings {
    pub(crate) address: String,
    /// For one search with its count. Zero is no limit but that of the whole search.
    pub(crate) time_limit: Duration,
    /// How many files a search can show on all its pages. Zero is as many as the index gives.
    pub(crate) window: u32,
}

/// Asks the index of files.
pub(crate) struct FileIndex {
    client: FileSearchServiceClient<Channel>,
    time_limit: Option<Duration>,
    window: u32,
}

/// One page of files, before their torrents are read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Hits {
    pub(crate) files: Vec<Hit>,
    pub(crate) total_count: u64,
    pub(crate) total_count_is_estimate: bool,
    pub(crate) has_next_page: bool,
    /// More files match than all pages can show. If the total is an estimate, only the last page can
    /// tell.
    pub(crate) more_match: bool,
}

/// One file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Hit {
    pub(crate) info_hash: InfoHash,
    pub(crate) index: u32,
    pub(crate) path: String,
    pub(crate) extension: String,
    pub(crate) size: u64,
}

impl FileIndex {
    /// Connects with the first question.
    ///
    /// # Errors
    ///
    /// If the address is not one, or if the window is larger than what the index gives.
    pub(crate) fn connect(settings: FileIndexSettings) -> std::result::Result<Self, StartError> {
        let FileIndexSettings {
            address,
            time_limit,
            window,
        } = settings;
        let address = address.trim();
        let endpoint = if address.contains("://") {
            address.to_owned()
        } else {
            format!("http://{address}")
        };
        let endpoint = Endpoint::from_shared(endpoint).map_err(|error| {
            StartError(format!(
                "the index of files has no address {address:?}: {error}"
            ))
        })?;
        if window > LARGEST_WINDOW {
            return Err(StartError(format!(
                "a search for files can't show {window} files, only {LARGEST_WINDOW}"
            )));
        }
        Ok(Self {
            client: FileSearchServiceClient::new(endpoint.connect_lazy()),
            time_limit: (!time_limit.is_zero()).then_some(time_limit),
            window: if window == 0 { LARGEST_WINDOW } else { window },
        })
    }

    /// Whether the index can put files in this order. It would take the size for any other.
    pub(crate) const fn knows(by: FileOrderBy) -> bool {
        field(by).is_some()
    }

    /// One page of files. After the window there is no next page, and a page behind it is empty.
    ///
    /// The index gives the first files only, so a later page asks for all that come before it as well.
    pub(crate) async fn files(&self, query: &FileQuery) -> Result<Hits> {
        let (offset, limit) = (query.offset, query.limit.rows());
        let asked = offset.saturating_add(limit).min(self.window);
        let request = SearchFilesRequest {
            filters: Some(filters(&query.filters)),
            pagination: Some(FilePagination {
                limit: asked,
                cursor: String::new(),
            }),
            sort: query.order.iter().filter_map(sort).collect(),
            collapse_to_torrent: false,
            preview_limit: 0,
        };
        let count = async {
            if !query.total_count {
                return Ok(None);
            }
            let request = CountFilesRequest {
                filters: Some(filters(&query.filters)),
                collapse_to_torrent: false,
            };
            let mut client = self.client.clone();
            client.count_files(request).await.map(Some)
        };
        let mut client = self.client.clone();
        let both = async { tokio::try_join!(client.search_files(request), count) };
        let (found, count) = self.in_time(both).await?;
        let (found, count) = (found.into_inner(), count.map(Response::into_inner));

        let last = asked == self.window;
        let total_count = count.as_ref().map_or(0, |count| count.count);
        let total_count_is_estimate = count.is_some_and(|count| count.estimated);
        // An estimate can be too high, so it promises nothing.
        let too_many = !total_count_is_estimate && total_count > self.window.into();
        let page = found.files.into_iter().take(widen(asked));
        let page = page.skip(widen(offset)).take(widen(limit));
        Ok(Hits {
            files: page.map(Hit::try_from).collect::<Result<_>>()?,
            total_count,
            total_count_is_estimate,
            has_next_page: found.has_next && !last,
            more_match: found.has_next && last || too_many,
        })
    }

    /// How many files have each extension, the most frequent first.
    pub(crate) async fn extensions(&self, wanted: &Filters) -> Result<Vec<ExtensionCount>> {
        let request = FacetsRequest {
            filters: Some(filters(wanted)),
            facet_fields: vec![EXTENSION.to_owned()],
        };
        let mut client = self.client.clone();
        let found = self.in_time(client.facets(request)).await?.into_inner();
        let facets = found.facets.into_iter();
        let buckets = facets.filter(|facet| facet.field == EXTENSION);
        let buckets = buckets.flat_map(|facet| facet.buckets);
        Ok(buckets
            .map(|bucket| ExtensionCount {
                extension: bucket.value,
                files: bucket.count,
                bytes: bucket.total_size,
            })
            .collect())
    }

    async fn in_time<T>(
        &self,
        asked: impl Future<Output = std::result::Result<T, Status>>,
    ) -> Result<T> {
        let answer = match self.time_limit {
            Some(limit) => tokio::time::timeout(limit, asked)
                .await
                .map_err(|_| Error::TimedOut)?,
            None => asked.await,
        };
        answer.map_err(|status| match status.code() {
            Code::DeadlineExceeded => Error::TimedOut,
            _ => Error::Unavailable(format!("the index of files failed: {status}")),
        })
    }
}

const EXTENSION: &str = "extension";

const fn field(by: FileOrderBy) -> Option<&'static str> {
    match by {
        FileOrderBy::Size => Some("size"),
        FileOrderBy::Path => Some("path"),
        FileOrderBy::InfoHash => Some("info_hash"),
        FileOrderBy::Extension
        | FileOrderBy::Index
        | FileOrderBy::LastSeen
        | FileOrderBy::Seeders
        | FileOrderBy::PublishedAt
        | FileOrderBy::UpdatedAt => None,
    }
}

fn sort(order: &FileOrder) -> Option<FileSortBy> {
    Some(FileSortBy {
        field: field(order.by)?.to_owned(),
        descending: order.descending,
    })
}

fn filters(wanted: &Filters) -> FileFilters {
    FileFilters {
        extensions: wanted.extensions.clone(),
        content_types: Vec::new(),
        size_min: (wanted.min_size > 0).then_some(wanted.min_size),
        size_max: wanted.max_size,
        path_query: (!wanted.query.is_empty()).then(|| wanted.query.clone()),
        include_padding: false,
    }
}

fn widen(number: u32) -> usize {
    usize::try_from(number).unwrap_or(usize::MAX)
}

impl TryFrom<FileHit> for Hit {
    type Error = Error;

    fn try_from(hit: FileHit) -> Result<Self> {
        let info_hash = hit.info_hash.parse().map_err(|error| {
            let hash = &hit.info_hash;
            Error::Unavailable(format!(
                "the index of files named the torrent {hash:?}: {error}"
            ))
        })?;
        Ok(Self {
            info_hash,
            index: hit.file_index,
            path: hit.path,
            extension: hit.extension,
            size: hit.size,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use bitmagnet_proto::v1::{
        CountFilesResponse, FacetsResponse, FileFacet, FileFacetBucket, FileHealthCheckRequest,
        FileHealthCheckResponse, ReloadRequest, ReloadResponse, SearchFilesResponse,
    };
    use bitmagnet_proto::{FileSearchService, FileSearchServiceServer};
    use tonic::transport::server::TcpIncoming;
    use tonic::Request;

    use super::*;
    use crate::PageSize;

    /// An index with files of the sizes `files`, `files - 1` and so on, over the network.
    #[derive(Clone, Default)]
    struct Index {
        files: u32,
        estimated: bool,
        hash: Option<&'static str>,
        failure: Option<Code>,
        slow: bool,
        searches: Arc<Mutex<Vec<SearchFilesRequest>>>,
        counts: Arc<Mutex<Vec<CountFilesRequest>>>,
        facets: Arc<Mutex<Vec<FacetsRequest>>>,
    }

    type Reply<T> = std::result::Result<Response<T>, Status>;

    #[tonic::async_trait]
    impl FileSearchService for Index {
        async fn search_files(
            &self,
            request: Request<SearchFilesRequest>,
        ) -> Reply<SearchFilesResponse> {
            let request = request.into_inner();
            let limit = request.pagination.as_ref().expect("a page").limit;
            self.searches.lock().unwrap().push(request);
            if self.slow {
                std::future::pending::<()>().await;
            }
            if let Some(code) = self.failure {
                return Err(Status::new(code, "no"));
            }
            let files = (0..self.files.min(limit)).map(|number| FileHit {
                info_hash: self
                    .hash
                    .map_or_else(|| format!("{number:040x}"), str::to_owned),
                file_index: number,
                path: format!("{number}.mkv"),
                extension: "mkv".to_owned(),
                size: (self.files - number).into(),
            });
            Ok(Response::new(SearchFilesResponse {
                files: files.collect(),
                has_next: self.files > limit,
                ..SearchFilesResponse::default()
            }))
        }

        async fn count_files(
            &self,
            request: Request<CountFilesRequest>,
        ) -> Reply<CountFilesResponse> {
            self.counts.lock().unwrap().push(request.into_inner());
            Ok(Response::new(CountFilesResponse {
                count: self.files.into(),
                estimated: self.estimated,
            }))
        }

        async fn facets(&self, request: Request<FacetsRequest>) -> Reply<FacetsResponse> {
            self.facets.lock().unwrap().push(request.into_inner());
            let facet = |field: &str, value: &str| FileFacet {
                field: field.to_owned(),
                buckets: vec![FileFacetBucket {
                    value: value.to_owned(),
                    count: 7,
                    total_size: 700,
                }],
            };
            Ok(Response::new(FacetsResponse {
                facets: vec![facet("size", "large"), facet("extension", "mkv")],
            }))
        }

        async fn health_check(
            &self,
            _request: Request<FileHealthCheckRequest>,
        ) -> Reply<FileHealthCheckResponse> {
            Err(Status::unimplemented("nobody asks for it"))
        }

        async fn reload(&self, _request: Request<ReloadRequest>) -> Reply<ReloadResponse> {
            Err(Status::unimplemented("nobody asks for it"))
        }
    }

    impl Index {
        async fn with_window(&self, window: u32) -> FileIndex {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(FileSearchServiceServer::new(self.clone()))
                    .serve_with_incoming(TcpIncoming::from(listener)),
            );
            FileIndex::connect(FileIndexSettings {
                address,
                time_limit: Duration::from_secs(if self.slow { 1 } else { 30 }),
                window,
            })
            .expect("a valid address")
        }
    }

    fn page(limit: u32, offset: u32) -> FileQuery {
        FileQuery {
            limit: PageSize::new(limit).expect("small"),
            offset,
            total_count: true,
            ..FileQuery::default()
        }
    }

    fn sizes(hits: &Hits) -> Vec<u64> {
        hits.files.iter().map(|hit| hit.size).collect()
    }

    /// #132: Go offers a next page after 500 files, and then refuses it.
    #[tokio::test]
    async fn the_pages_end_with_the_window_and_say_that_more_match() {
        for (files, more_match) in [(6, false), (7, false), (8, true), (1_000, true)] {
            let index = Index {
                files,
                ..Index::default()
            };
            let client = index.with_window(7).await;
            let mut seen = Vec::new();
            for offset in [0, 3, 6, 9, u32::MAX] {
                let hits = client.files(&page(3, offset)).await.unwrap();
                let in_reach = files.min(7);
                assert_eq!(
                    hits.has_next_page,
                    offset.saturating_add(3) < in_reach,
                    "{files} files after {offset}"
                );
                assert_eq!(hits.more_match, more_match, "{files} files after {offset}");
                assert_eq!(hits.total_count, u64::from(files));
                seen.extend(sizes(&hits));
            }
            let all: Vec<u64> = (0..files.min(7))
                .map(|number| (files - number).into())
                .collect();
            assert_eq!(seen, all);
            let asked = index.searches.lock().unwrap();
            let most = asked.iter().map(|it| it.pagination.as_ref().unwrap().limit);
            assert_eq!(most.max(), Some(7));
        }
    }

    #[tokio::test]
    async fn an_estimate_does_not_say_that_more_files_match() {
        let index = Index {
            files: 8,
            estimated: true,
            ..Index::default()
        };
        let client = index.with_window(7).await;
        for (offset, more_match) in [(0, false), (3, false), (6, true)] {
            let hits = client.files(&page(3, offset)).await.unwrap();
            assert!(hits.total_count_is_estimate);
            assert_eq!(hits.more_match, more_match, "after {offset}");
        }
    }

    #[tokio::test]
    async fn the_index_gets_every_filter_and_the_order() {
        let index = Index {
            files: 2,
            estimated: true,
            ..Index::default()
        };
        let client = index.with_window(0).await;
        let wanted = Filters {
            query: "50%_raw".to_owned(),
            extensions: vec!["mkv".to_owned(), "mp4".to_owned()],
            min_size: 10,
            max_size: Some(20),
        };
        let descending = |by, descending| FileOrder { by, descending };
        let hits = client
            .files(&FileQuery {
                filters: wanted.clone(),
                order: vec![
                    descending(FileOrderBy::Size, true),
                    descending(FileOrderBy::Path, false),
                    descending(FileOrderBy::InfoHash, true),
                ],
                ..page(1, 1)
            })
            .await
            .unwrap();
        let second = Hit {
            info_hash: "0000000000000000000000000000000000000001".parse().unwrap(),
            index: 1,
            path: "1.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 1,
        };
        assert_eq!(hits.files, [second]);
        assert!(hits.total_count_is_estimate);

        let asked = index.searches.lock().unwrap().remove(0);
        let expected = FileFilters {
            extensions: vec!["mkv".to_owned(), "mp4".to_owned()],
            content_types: Vec::new(),
            size_min: Some(10),
            size_max: Some(20),
            path_query: Some("50%_raw".to_owned()),
            include_padding: false,
        };
        assert_eq!(asked.filters.as_ref(), Some(&expected));
        assert!(!asked.collapse_to_torrent);
        let order: Vec<_> = asked
            .sort
            .iter()
            .map(|sort| (sort.field.as_str(), sort.descending))
            .collect();
        assert_eq!(
            order,
            [("size", true), ("path", false), ("info_hash", true)]
        );
        let counted = index.counts.lock().unwrap().remove(0);
        assert_eq!(counted.filters.as_ref(), Some(&expected));
        assert!(!counted.collapse_to_torrent);

        let extensions = client.extensions(&wanted).await.unwrap();
        let mkv = ExtensionCount {
            extension: "mkv".to_owned(),
            files: 7,
            bytes: 700,
        };
        assert_eq!(extensions, [mkv]);
        let asked = index.facets.lock().unwrap().remove(0);
        assert_eq!(asked.filters, Some(expected));
        assert_eq!(asked.facet_fields, ["extension"]);
    }

    #[tokio::test]
    async fn it_counts_only_if_somebody_wants_to_know() {
        let index = Index {
            files: 2,
            ..Index::default()
        };
        let uncounted = FileQuery {
            total_count: false,
            ..page(1, 0)
        };
        let client = index.with_window(0).await;
        let hits = client.files(&uncounted).await.unwrap();
        assert_eq!((sizes(&hits), hits.total_count), (vec![2], 0));
        assert!(index.counts.lock().unwrap().is_empty());
        // No limit at all is not the same as a limit of zero bytes.
        let asked = index.searches.lock().unwrap().remove(0);
        assert_eq!(asked.filters, Some(FileFilters::default()));
        assert_eq!(filters(&Filters::default()).size_max, None);
        let only_empty = Filters {
            max_size: Some(0),
            ..Filters::default()
        };
        assert_eq!(filters(&only_empty).size_max, Some(0));
    }

    #[tokio::test]
    async fn a_failure_is_an_error_and_never_an_empty_page() {
        let slow = Index {
            slow: true,
            ..Index::default()
        };
        let failing = |code| Index {
            failure: Some(code),
            ..Index::default()
        };
        let wrong_hash = Index {
            files: 1,
            hash: Some("not a hash"),
            ..Index::default()
        };
        for (index, is_temporary, why) in [
            (slow, false, "time limit"),
            (failing(Code::DeadlineExceeded), false, "time limit"),
            (failing(Code::Internal), true, "failed"),
            (failing(Code::Unavailable), true, "failed"),
            (wrong_hash, true, "not a hash"),
        ] {
            let client = index.with_window(0).await;
            let error = client.files(&page(1, 0)).await.expect_err(why);
            assert!(error.to_string().contains(why), "{error}");
            assert_eq!(error.is_temporary(), is_temporary, "{error}");
        }
    }

    #[tokio::test]
    async fn settings_that_make_no_sense_do_not_start() {
        let with = |address: &str, window| FileIndexSettings {
            address: address.to_owned(),
            time_limit: Duration::ZERO,
            window,
        };
        for wrong in [
            with("", 0),
            with("  ", 0),
            with("a b:1", 0),
            with("a:1", 501),
        ] {
            let said = format!("{wrong:?}");
            assert!(FileIndex::connect(wrong).is_err(), "{said}");
        }
        for right in [with("a:1", 500), with(" https://a:1 ", 0)] {
            assert!(FileIndex::connect(right).is_ok());
        }
    }
}
