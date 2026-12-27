//! Shared exact-refine inputs and resolver-facing result rows.

/// Typed exact-refine inputs extracted from a resolver's search request.
///
/// The exact predicate derived from these inputs is implemented in
/// [`crate::refine`], mirroring Go's `pathsearch.Filters.predicate` in
/// `internal/search/pathsearch/refine.go`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filters {
    /// Raw path substring or free text; required for the L3 route.
    pub query: String,
    /// Allowed extensions after file-type expansion; empty accepts any extension.
    pub extensions: Vec<String>,
    /// Minimum file size in bytes; zero is unbounded.
    pub min_size: u64,
    /// The largest file, in bytes, if there is a limit. With 0 only empty files are left.
    pub max_size: Option<u64>,
}

/// One collapsed distinct path and the candidate torrents containing that path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathGroup {
    /// Exact matching path shared by the group.
    pub path: String,
    /// Torrents containing a matching file at this path.
    pub info_hashes: Vec<bitmagnet_model::InfoHash>,
}

/// One page of the paths that match, each with its torrents.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PathGroups {
    /// The page. The path of the best match comes first.
    pub groups: Vec<PathGroup>,
    /// There is another page.
    pub has_next_page: bool,
    /// The index named more torrents than were read, so more paths can match than all pages have.
    pub more_match: bool,
}

/// By what to order files, and which way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileOrder {
    /// What is compared.
    pub by: FileOrderBy,
    /// The largest, the newest or the last in the alphabet first.
    pub descending: bool,
}

/// What two files can be ordered by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileOrderBy {
    /// Bytes.
    Size,
    /// The whole path, byte by byte.
    Path,
    /// The end of the name, without the dot.
    Extension,
    /// The place in the torrent.
    Index,
    /// The torrent.
    InfoHash,
    /// When the DHT had the torrent last.
    LastSeen,
    /// How many have the whole torrent.
    Seeders,
    /// When the torrent was published.
    PublishedAt,
    /// When what is known about the torrent changed last.
    UpdatedAt,
}

/// One exact-refined matching file row.
#[derive(Debug, Clone)]
pub struct FileRow {
    /// Torrent info hash containing the file.
    pub info_hash: bitmagnet_model::InfoHash,
    /// Zero-based index of the file within the torrent.
    pub index: u32,
    /// File path relative to the torrent root.
    pub path: String,
    /// Lowercased file extension without a leading dot.
    pub extension: String,
    /// File size in bytes.
    pub size: u64,
    /// Hydrated torrent-content row associated with this file.
    pub torrent_content: crate::pg::SearchResultItem,
}

/// One page of the files that match.
#[derive(Debug, Clone, Default)]
pub struct FilePage {
    /// The page.
    pub rows: Vec<FileRow>,
    /// How many files match, as far as was counted.
    pub total_count: u64,
    /// More can match than [`Self::total_count`] says.
    pub total_count_is_estimate: bool,
    /// There is another page.
    pub has_next_page: bool,
    /// More files can match than all pages have.
    pub more_match: bool,
}
