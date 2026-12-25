//! What the index of files is asked, and what it answers.

use bitmagnet_model::InfoHash;
use bitmagnet_search_serve::FileRowSort;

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
