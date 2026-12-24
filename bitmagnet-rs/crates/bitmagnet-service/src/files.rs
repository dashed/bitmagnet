//! The searches for files, as the GraphQL server uses them.
//!
//! Its resolvers still choose the backend of these themselves, so this module shows more than a
//! transport should see. It goes away with that server. The JSON API gets an operation like
//! [`TorrentSearch`] for files.

use std::collections::{HashMap, HashSet};

use bitmagnet_model::InfoHash;
use bitmagnet_search_query::{Criteria, HydrateOptions, SearchOptions};
pub use bitmagnet_search_serve::{FileRow, FileRowSort, FileRowsResult, Filters, PathGroup};
use bitmagnet_search_serve::{QueryOptions, SearchRequest};
use tokio::time::{timeout_at, Instant};

use crate::backends::Backends;
pub use crate::file_search_client::FileSearchClientConfig;
use crate::file_search_client::{L2FileRowsResult, L2FileSearchBackend};
use crate::torrents::{Error, Result, TorrentSearch};

/// The largest page that the path index is asked for.
pub const MAX_PATH_SEARCH_LIMIT: u32 = 200;

/// Feature switches evaluated by the resolver layer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SearchFeatures {
    /// Enable the L2 file-search read surface.
    pub file_search_enabled: bool,
    /// Enable L2 file facet aggregation.
    pub file_search_facets_enabled: bool,
    /// Prefer the L3 prefix-index Suggest RPC before typeahead fallbacks.
    pub file_search_typeahead_rpc_enabled: bool,
}

/// Validated file-search request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileSearchRequest {
    /// Normalized text query.
    pub query: String,
    /// LIKE-escaped query for L2.
    pub query_like_pattern: String,
    /// Normalized extensions.
    pub extensions: Vec<String>,
    /// Minimum file size.
    pub min_size: u64,
    /// Maximum file size.
    pub max_size: u64,
    /// Optional single-torrent scope.
    pub info_hash: Option<InfoHash>,
    /// Requested ordering.
    pub sort: Vec<FileRowSort>,
    /// Clamped page size.
    pub limit: u32,
    /// Row offset.
    pub offset: u32,
    /// Skip the exact L2 count.
    pub skip_total_count: bool,
}

/// Validated file facet request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileFacetsRequest {
    /// Normalized query.
    pub query: String,
    /// LIKE-escaped query.
    pub query_like_pattern: String,
    /// Normalized extensions.
    pub extensions: Vec<String>,
    /// Minimum size.
    pub min_size: u64,
    /// Maximum size.
    pub max_size: u64,
    /// Known facet fields.
    pub fields: Vec<String>,
}

/// One L2 file facet bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileFacetBucket {
    /// Bucket value.
    pub value: String,
    /// Exact file count.
    pub count: u64,
    /// Summed file size.
    pub total_size: u64,
}

/// One L2 file facet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileFacet {
    /// Facet field.
    pub field: String,
    /// Buckets.
    pub buckets: Vec<FileFacetBucket>,
}

/// L2 file facet result.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileFacetsResult {
    /// Facets in backend order.
    pub facets: Vec<FileFacet>,
}

/// Validated L2 path-typeahead request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilePathTypeaheadRequest {
    /// Normalized prefix.
    pub prefix: String,
    /// LIKE-escaped prefix.
    pub prefix_like_pattern: String,
    /// Clamped limit.
    pub limit: u32,
}

/// The searches of the GraphQL server.
#[async_trait::async_trait]
pub trait SearchRuntime: TorrentSearch {
    /// Attempt collapsed-path composition.
    async fn collapse_paths(
        &self,
        _filters: Filters,
        _limit: u32,
        _offset: u32,
    ) -> Result<(Vec<PathGroup>, bool)> {
        Ok((Vec::new(), false))
    }

    /// Attempt routed exact-refined file rows.
    async fn search_file_rows(
        &self,
        _filters: Filters,
        _limit: u32,
        _offset: u32,
        _sort_by: Vec<FileRowSort>,
    ) -> Result<(FileRowsResult, bool)> {
        Ok((FileRowsResult::default(), false))
    }

    /// Attempt candidate-derived path typeahead.
    async fn path_typeahead(&self, _prefix: String, _limit: u32) -> Result<(Vec<String>, bool)> {
        Ok((Vec::new(), false))
    }

    /// Attempt the L3 prefix-index Suggest RPC.
    async fn suggest(&self, _prefix: String, _limit: u32) -> Result<(Vec<String>, bool)> {
        Ok((Vec::new(), false))
    }

    /// Execute the L2 file-search fallback.
    async fn file_search(&self, _request: FileSearchRequest) -> Result<FileRowsResult> {
        Err(Error::NotConfigured("L2 file search"))
    }

    /// Execute the L2 file-facet fallback.
    async fn file_search_facets(&self, _request: FileFacetsRequest) -> Result<FileFacetsResult> {
        Err(Error::NotConfigured("L2 file facets"))
    }

    /// Execute the L2 path-typeahead fallback.
    async fn file_path_typeahead(&self, _request: FilePathTypeaheadRequest) -> Result<Vec<String>> {
        Err(Error::NotConfigured("L2 path typeahead"))
    }

    /// Broad-gram eligibility gate.
    fn eligible(&self, _query: &str) -> bool {
        false
    }

    /// Cached L3 health gate.
    fn healthy(&self) -> bool {
        false
    }

    /// Path-typeahead route switch.
    fn typeahead_enabled(&self) -> bool {
        false
    }

    /// File-search text route switch.
    fn file_search_route_text_enabled(&self) -> bool {
        false
    }

    /// Collapse-path route switch.
    fn collapse_enabled(&self) -> bool {
        false
    }

    /// Resolver-owned feature switches.
    fn features(&self) -> SearchFeatures {
        SearchFeatures::default()
    }
}

/// Reads candidates for a request that has no other filter.
pub(crate) fn any_candidate() -> QueryOptions {
    let files = SearchRequest {
        options: SearchOptions {
            limit: None,
            ..SearchOptions::default()
        },
        hydrate: HydrateOptions {
            files_data: true,
            ..HydrateOptions::default()
        },
    };
    let mut agg = files.clone();
    agg.hydrate = HydrateOptions::default();
    QueryOptions {
        combined: files.clone(),
        refine: Some(files),
        agg,
        retain_refine_files: false,
    }
}

/// Asks the index of files, and reads the torrent of each file from PostgreSQL.
pub(crate) async fn search(
    files: &dyn L2FileSearchBackend,
    backends: &dyn Backends,
    request: &FileSearchRequest,
    until: Instant,
) -> Result<FileRowsResult> {
    let rows = async { hydrate(backends, files.search_files(request).await?, until).await };
    timeout_at(until, rows)
        .await
        .unwrap_or(Err(Error::TimedOut))
}

/// Reads the torrents of a page in one query, each once, and keeps the page's order and its
/// duplicates.
async fn hydrate(
    backends: &dyn Backends,
    page: L2FileRowsResult,
    until: Instant,
) -> Result<FileRowsResult> {
    let mut rows = Vec::with_capacity(page.hits.len());
    if !page.hits.is_empty() {
        let mut seen = HashSet::with_capacity(page.hits.len());
        let info_hashes = page
            .hits
            .iter()
            .filter_map(|hit| seen.insert(hit.info_hash).then_some(hit.info_hash))
            .collect();
        let options = SearchOptions {
            filter: Some(Criteria::TorrentContentInfoHashIn(info_hashes)),
            limit: None,
            ..SearchOptions::default()
        };
        let found = backends.postgresql(options, until).await?;

        // As in Go's map, the last of several rows for a torrent wins.
        let torrents: HashMap<InfoHash, _> = found
            .items
            .into_iter()
            .map(|item| (item.info_hash, item))
            .collect();
        for hit in page.hits {
            let Some(torrent) = torrents.get(&hit.info_hash) else {
                return Err(Error::Unavailable(format!(
                    "file search torrent content missing for info_hash {}",
                    hit.info_hash
                )));
            };
            rows.push(FileRow {
                info_hash: hit.info_hash,
                index: hit.index,
                path: hit.path,
                extension: hit.extension,
                size: hit.size,
                torrent_content: torrent.clone(),
            });
        }
    }

    Ok(FileRowsResult {
        rows,
        total_count: page.total_count,
        total_count_is_estimate: page.total_count_is_estimate,
        has_next_page: page.has_next_page,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use bitmagnet_model::BlobFile;
    use bitmagnet_search_query::{SearchResult, SearchResultItem};
    use bitmagnet_search_serve::PathAnswer;

    use super::*;
    use crate::backends::PathRequest;
    use crate::file_search_client::L2FileHit;
    use crate::times::SearchTimes;

    /// PostgreSQL with these torrents, which notes what it is asked.
    struct PostgreSql {
        torrents: Vec<SearchResultItem>,
        asked: Mutex<Vec<SearchOptions>>,
    }

    impl PostgreSql {
        fn new(torrents: Vec<SearchResultItem>) -> Self {
            Self {
                torrents,
                asked: Mutex::default(),
            }
        }

        async fn hydrate(&self, page: L2FileRowsResult) -> Result<FileRowsResult> {
            hydrate(self, page, SearchTimes::DEFAULT.deadline()).await
        }
    }

    #[async_trait]
    impl Backends for PostgreSql {
        fn asks_path_index(&self) -> bool {
            false
        }

        async fn path_index(&self, _request: PathRequest) -> Result<PathAnswer<SearchResult>> {
            Ok(PathAnswer::Unsuited)
        }

        async fn postgresql(
            &self,
            options: SearchOptions,
            _until: Instant,
        ) -> Result<SearchResult> {
            self.asked.lock().unwrap().push(options);
            Ok(SearchResult {
                items: self.torrents.clone(),
                ..SearchResult::default()
            })
        }
    }

    fn info_hash(digit: char) -> InfoHash {
        digit.to_string().repeat(40).parse().expect("valid hash")
    }

    fn hit(info_hash: InfoHash, index: u32, path: &str) -> L2FileHit {
        L2FileHit {
            info_hash,
            index,
            path: path.to_owned(),
            extension: "mkv".to_owned(),
            size: u64::from(index) * 100,
        }
    }

    #[tokio::test]
    async fn each_torrent_of_a_page_is_read_once_and_the_page_keeps_its_order() {
        let (first, second) = (info_hash('1'), info_hash('2'));
        let mut first_row = SearchResultItem::for_test(first, "first", 100);
        first_row.refine_files = vec![BlobFile {
            index: 9,
            path: "full/first.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 999,
        }];
        let postgresql = PostgreSql::new(vec![
            SearchResultItem::for_test(second, "old second", 200),
            first_row.clone(),
            SearchResultItem::for_test(second, "new second", 201),
        ]);

        let result = postgresql
            .hydrate(L2FileRowsResult {
                hits: vec![
                    hit(second, 2, "second-a.mkv"),
                    hit(first, 1, "first.mkv"),
                    hit(second, 3, "second-b.mkv"),
                ],
                total_count: 77,
                total_count_is_estimate: true,
                has_next_page: true,
            })
            .await
            .expect("hydrate rows");

        let expected = SearchOptions {
            filter: Some(Criteria::TorrentContentInfoHashIn(vec![second, first])),
            limit: None,
            ..SearchOptions::default()
        };
        assert_eq!(*postgresql.asked.lock().unwrap(), [expected]);
        assert_eq!(result.total_count, 77);
        assert!(result.total_count_is_estimate);
        assert!(result.has_next_page);
        let rows: Vec<_> = result
            .rows
            .iter()
            .map(|row| (row.path.as_str(), row.torrent_content.name.as_str()))
            .collect();
        assert_eq!(
            rows,
            [
                ("second-a.mkv", "new second"),
                ("first.mkv", "first"),
                ("second-b.mkv", "new second"),
            ]
        );
        assert_eq!(result.rows[1].torrent_content, first_row);
    }

    #[tokio::test]
    async fn an_empty_page_reads_nothing_and_a_lost_torrent_is_an_error() {
        let postgresql = PostgreSql::new(Vec::new());
        let empty = L2FileRowsResult {
            total_count: 4,
            ..L2FileRowsResult::default()
        };
        let result = postgresql.hydrate(empty).await.expect("empty page");
        assert!(result.rows.is_empty());
        assert_eq!(result.total_count, 4);
        assert!(postgresql.asked.lock().unwrap().is_empty());

        let hash = info_hash('a');
        let page = L2FileRowsResult {
            hits: vec![hit(hash, 1, "missing.mkv")],
            ..L2FileRowsResult::default()
        };
        let error = postgresql
            .hydrate(page)
            .await
            .expect_err("not in PostgreSQL");
        assert!(error.to_string().contains(&hash.to_string()));
    }
}
