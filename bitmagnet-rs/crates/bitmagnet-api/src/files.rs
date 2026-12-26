//! The searches for files, and for the paths that they have.

use bitmagnet_service::files::{
    self as service, FilePage, FileQuery, FileRow, Filters, PathGroups,
};
use bitmagnet_service::present::{magnet_uri, rfc3339_micros};
use bitmagnet_service::{Answer, Source};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::endpoint::{Body, Endpoint};
use crate::failure::Failure;
use crate::input::{page_of_rows, List, Text, Whole};
use crate::search::{Fallback, Part, SizeRange, Total};
use crate::Server;

pub(crate) struct SearchFiles;

impl Endpoint for SearchFiles {
    const PATH: &'static str = "/api/files/search";
    const SUMMARY: &'static str = "One page of the files that match, each with its torrent.";
    type Request = Body<FileSearchRequest>;
    type Answer = FileSearchAnswer;

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<FileSearchAnswer, Failure> {
        let query = request.try_into()?;
        Ok(server.search.files(query).await?.into())
    }
}

/// Which files to look for. Without anything it is the largest.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub(crate) struct FileSearchRequest {
    /// A part of the path, with its spaces. It does not matter whether a letter is a capital.
    query: Option<Text<256>>,
    /// Only files with one of these extensions, such as `mkv`.
    extension: Option<List<Text<32>>>,
    size: Option<SizeRange>,
    /// The first page is 1. The pages end after a few hundred files, see `moreMatch`.
    page: Option<Whole<1, 10_000>>,
    /// How many files a page has: 20 if this is left out.
    limit: Option<Whole<1, 100>>,
    /// The largest first if this is left out.
    order: Option<FileSearchOrder>,
}

/// What comes first. Files that are level always have the same order.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FileSearchOrder {
    by: FileSearchOrderBy,
    /// The largest, the newest or the last in the alphabet first, and not the other way round, as it
    /// is without this.
    descending: Option<bool>,
}

/// All but `size` and `path` belong to the file's torrent, and need a `query`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
enum FileSearchOrderBy {
    Size,
    Path,
    Seeders,
    PublishedAt,
    UpdatedAt,
    /// When the DHT showed the torrent the last time.
    DhtLastSeenAt,
}

impl TryFrom<FileSearchRequest> for FileQuery {
    type Error = Failure;

    fn try_from(request: FileSearchRequest) -> Result<Self, Failure> {
        use FileSearchOrderBy::{Path, Size};

        let order = request.order.unwrap_or(FileSearchOrder {
            by: Size,
            descending: Some(true),
        });
        if request.query.is_none() && !matches!(order.by, Size | Path) {
            let message = "without a query, files have an order only by `size` and `path`";
            return Err(Failure::invalid(message, Some("order.by".to_owned())));
        }
        let (min_size, max_size) = match request.size {
            Some(size) => size.ends("size")?,
            None => (None, None),
        };
        let extensions = request.extension.map_or_else(Vec::new, |List(all)| all);
        let extensions = extensions
            .into_iter()
            .map(extension)
            .collect::<Result<_, _>>()?;
        let (offset, limit) = page_of_rows(request.page, request.limit, 20);
        Ok(Self {
            filters: Filters {
                query: request.query.map_or_else(String::new, trimmed),
                extensions,
                min_size: min_size.unwrap_or(0),
                max_size,
            },
            order: vec![service::FileOrder {
                by: order.by.into(),
                descending: order.descending.unwrap_or(false),
            }],
            limit,
            offset,
            total_count: true,
        })
    }
}

/// Without the dot, which many people write.
fn extension(text: Text<32>) -> Result<String, Failure> {
    let text = trimmed(text).to_lowercase();
    let extension = text.strip_prefix('.').unwrap_or(&text);
    if extension.is_empty() {
        let message = "a dot alone is no extension";
        return Err(Failure::invalid(message, Some("extension".to_owned())));
    }
    Ok(extension.to_owned())
}

fn trimmed<const MAX: usize>(Text(text): Text<MAX>) -> String {
    text.trim().to_owned()
}

impl From<FileSearchOrderBy> for service::FileOrderBy {
    fn from(by: FileSearchOrderBy) -> Self {
        match by {
            FileSearchOrderBy::Size => Self::Size,
            FileSearchOrderBy::Path => Self::Path,
            FileSearchOrderBy::Seeders => Self::Seeders,
            FileSearchOrderBy::PublishedAt => Self::PublishedAt,
            FileSearchOrderBy::UpdatedAt => Self::UpdatedAt,
            FileSearchOrderBy::DhtLastSeenAt => Self::LastSeen,
        }
    }
}

/// One page, and what is known about the others.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FileSearchAnswer {
    /// An index may still name a file whose torrent is gone, and that is left out. So a page can have
    /// fewer files than `limit`, or none, and only `hasNextPage` says whether it is the last one.
    items: Vec<FoundFile>,
    total: Total,
    has_next_page: bool,
    /// Files match that no page shows. Only a search for less finds them. If `total` is an estimate,
    /// only the last page that can be shown says so.
    more_match: bool,
    /// What there was no time or no memory for. The rest of the answer is right.
    incomplete: Vec<Part>,
    /// Who found the files. If this changes from one page to the next, start again from the first page:
    /// a file can be on both, or on neither.
    backend: FileBackend,
    /// Why the index of files found them, although this search could have used the path index.
    #[serde(skip_serializing_if = "Option::is_none")]
    fallback: Option<Fallback>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct FoundFile {
    info_hash: String,
    /// The place in the torrent, from 0 on.
    index: u32,
    path: String,
    /// Without a dot, and empty if there is none.
    extension: String,
    /// Bytes.
    size: u64,
    torrent: FoundFileTorrent,
}

/// The torrent of a file. If the classifier took it for several things, this is one of them.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct FoundFileTorrent {
    name: String,
    title: String,
    seeders: Option<u32>,
    leechers: Option<u32>,
    dht_seen_count: i32,
    dht_last_seen_at: Option<String>,
    /// `null` for a time that has no year of four digits.
    published_at: Option<String>,
    /// `null` as for `publishedAt`.
    updated_at: Option<String>,
    magnet_uri: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum FileBackend {
    /// The index of all file paths. It names torrents, and only the files of the best of them are
    /// looked at.
    PathIndex,
    /// The index of files. It can be behind, and nobody knows how far: a new file can be missing.
    FileIndex,
}

impl From<Answer<FilePage>> for FileSearchAnswer {
    fn from(answer: Answer<FilePage>) -> Self {
        let Answer { result, source } = answer;
        let (backend, missing, fallback) = match source {
            Source::PathIndex { missing } => (FileBackend::PathIndex, missing, None),
            Source::Other { fallback } => (FileBackend::FileIndex, Default::default(), fallback),
        };
        Self {
            items: result.rows.into_iter().map(FoundFile::from).collect(),
            total: Total {
                count: result.total_count,
                is_estimate: result.total_count_is_estimate,
            },
            has_next_page: result.has_next_page,
            more_match: result.more_match,
            incomplete: missing.into_iter().map(Part::from).collect(),
            backend,
            fallback: fallback.map(Fallback::from),
        }
    }
}

impl From<FileRow> for FoundFile {
    fn from(file: FileRow) -> Self {
        let torrent = file.torrent_content;
        Self {
            info_hash: file.info_hash.to_string(),
            index: file.index,
            path: file.path,
            extension: file.extension,
            size: file.size,
            torrent: FoundFileTorrent {
                magnet_uri: magnet_uri(&torrent),
                seeders: torrent.torrent_content.seeders,
                leechers: torrent.torrent_content.leechers,
                dht_seen_count: torrent.dht_seen_count,
                dht_last_seen_at: torrent.dht_last_seen_at.and_then(rfc3339_micros),
                published_at: rfc3339_micros(torrent.published_at),
                updated_at: rfc3339_micros(torrent.torrent_content_updated_at),
                name: torrent.torrent.name,
                title: torrent.title,
            },
        }
    }
}

pub(crate) struct SearchPaths;

impl Endpoint for SearchPaths {
    const PATH: &'static str = "/api/files/paths/search";
    const SUMMARY: &'static str =
        "One page of the paths that match, each with the torrents that have it.";
    type Request = Body<PathSearchRequest>;
    type Answer = PathSearchAnswer;

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<PathSearchAnswer, Failure> {
        let (offset, limit) = page_of_rows(request.page, request.limit, 20);
        let query = trimmed(request.query);
        let paths = server.search.path_groups(query, limit, offset).await?;
        Ok(paths.into())
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PathSearchRequest {
    /// A part of the path, with its spaces. It does not matter whether a letter is a capital.
    query: Text<256>,
    /// The first page is 1.
    page: Option<Whole<1, 10_000>>,
    /// How many paths a page has: 20 if this is left out.
    limit: Option<Whole<1, 100>>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PathSearchAnswer {
    items: Vec<FoundPath>,
    has_next_page: bool,
    /// More torrents match than were looked at, so there can be more paths, and more torrents for these.
    more_match: bool,
    /// What there was no time or no memory for. The rest of the answer is right.
    incomplete: Vec<Part>,
}

/// A path that files of different torrents can have.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct FoundPath {
    path: String,
    info_hashes: Vec<String>,
}

impl From<Answer<PathGroups>> for PathSearchAnswer {
    fn from(answer: Answer<PathGroups>) -> Self {
        let paths = answer.result;
        let items = paths.groups.into_iter().map(|group| FoundPath {
            path: group.path,
            info_hashes: group.info_hashes.iter().map(ToString::to_string).collect(),
        });
        Self {
            items: items.collect(),
            has_next_page: paths.has_next_page,
            more_match: paths.more_match,
            incomplete: parts(answer.source),
        }
    }
}

fn parts(source: Source) -> Vec<Part> {
    match source {
        Source::PathIndex { missing } => missing.into_iter().map(Part::from).collect(),
        Source::Other { .. } => Vec::new(),
    }
}

pub(crate) struct SuggestPaths;

impl Endpoint for SuggestPaths {
    const PATH: &'static str = "/api/files/paths/suggest";
    const SUMMARY: &'static str = "How a path can go on that begins like this.";
    type Request = Body<PathSuggestionsRequest>;
    type Answer = PathSuggestionsAnswer;

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<PathSuggestionsAnswer, Failure> {
        let (_, limit) = page_of_rows::<25>(None, request.limit, 10);
        let prefix = trimmed(request.prefix);
        let found = server.search.suggest_paths(prefix, limit).await?;
        Ok(PathSuggestionsAnswer {
            suggestions: found.result,
            incomplete: parts(found.source),
        })
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PathSuggestionsRequest {
    /// What someone has typed. The index refuses one that is too short, usually one of less than three
    /// letters.
    prefix: Text<128>,
    /// How many suggestions at most: 10 if this is left out.
    limit: Option<Whole<1, 25>>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PathSuggestionsAnswer {
    suggestions: Vec<String>,
    /// What there was no time or no memory for. More suggestions are possible then.
    incomplete: Vec<Part>,
}
