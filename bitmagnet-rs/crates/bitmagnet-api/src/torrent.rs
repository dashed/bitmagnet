//! One torrent, and its files.

use bitmagnet_model as model;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::endpoint::{Body, Endpoint};
use crate::failure::{Code, Failure};
use crate::input::{ContentType, FileType, Hash, ValueOf, Whole};
use crate::Server;

pub(crate) struct GetTorrent;

impl Endpoint for GetTorrent {
    const PATH: &'static str = "/api/torrents/detail";
    const SUMMARY: &'static str = "All that is known about one torrent, but for its files.";
    type Request = Body<TorrentDetailRequest>;
    type Answer = TorrentDetailAnswer;

    async fn call(_: &Server, _: Self::Request) -> Result<TorrentDetailAnswer, Failure> {
        Err(Failure::new(Code::Unavailable, "Not there yet."))
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TorrentDetailRequest {
    info_hash: Hash,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TorrentDetailAnswer {
    /// `null` if there is no such torrent.
    torrent: Option<TorrentDetail>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TorrentDetail {
    info_hash: String,
    name: String,
    /// Bytes.
    size: u64,
    /// When this database got the torrent, to the microsecond. `null` as for `publishedAt`.
    created_at: Option<String>,
    /// `null` for a time that has no year of four digits.
    published_at: Option<String>,
    seeders: Option<u32>,
    leechers: Option<u32>,
    dht_seen_count: i32,
    dht_first_seen_at: Option<String>,
    dht_last_seen_at: Option<String>,
    files_status: FilesStatus,
    files_count: Option<u32>,
    /// Only for a torrent that is a file.
    file_type: Option<ValueOf<FileType>>,
    magnet_uri: String,
    sources: Vec<TorrentSource>,
    /// `null` if the classifier has not looked at the torrent yet.
    classified: Option<Classified>,
}

/// What the classifier took the torrent for. It can have taken it for two things, one after the
/// other, and then this is the one that was saved last. A search finds both.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct Classified {
    title: String,
    /// `null` is "unknown".
    content_type: Option<ValueOf<ContentType>>,
    languages: Vec<Language>,
    /// For example `S01-03, S05E01-02`.
    episodes: Option<String>,
    /// The film, the series or the like, if the classifier found one.
    content: Option<Content>,
}

/// What is known about the files of a torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum FilesStatus {
    /// Nothing.
    NoInfo,
    /// The torrent is a file.
    Single,
    /// All of them.
    Multi,
    /// Their number. There were too many to keep them all, so the list has only the first ones, or
    /// none.
    OverThreshold,
}

/// Where the torrent was found.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TorrentSource {
    key: String,
    name: String,
    seen_count: u32,
    first_seen_at: String,
    last_seen_at: String,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(rename = "LanguageName")]
struct Language {
    /// For example `en`.
    id: String,
    /// In English.
    name: String,
}

/// What a source such as TMDB says about a film or a series.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct Content {
    title: String,
    original_title: Option<String>,
    original_language: Option<Language>,
    /// For example `1999-03-31`.
    release_date: Option<String>,
    /// It can be known without the date.
    release_year: Option<u32>,
    overview: Option<String>,
    /// From 0 to 10.
    vote_average: Option<f32>,
    vote_count: Option<u32>,
    /// By source and key.
    attributes: Vec<ContentAttribute>,
    /// By type and name.
    collections: Vec<ContentCollection>,
    /// The page of the content at its own source first, then those at others.
    external_links: Vec<ExternalLink>,
}

/// For example the `poster_path` that `tmdb` has.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct ContentAttribute {
    source: String,
    key: String,
    value: String,
}

/// What the content belongs to, for example the `genre` with the name `Comedy`.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct ContentCollection {
    #[serde(rename = "type")]
    kind: String,
    name: String,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct ExternalLink {
    /// The source, for example `imdb`.
    key: String,
    /// Its name, for example `IMDb`.
    name: String,
    url: String,
}

pub(crate) struct ListTorrentFiles;

impl Endpoint for ListTorrentFiles {
    const PATH: &'static str = "/api/torrents/files";
    const SUMMARY: &'static str = "One page of the files of a torrent.";
    type Request = Body<TorrentFilesRequest>;
    type Answer = TorrentFilesAnswer;

    async fn call(_: &Server, _: Self::Request) -> Result<TorrentFilesAnswer, Failure> {
        Err(Failure::new(Code::Unavailable, "Not there yet."))
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TorrentFilesRequest {
    info_hash: Hash,
    /// The first page is 1.
    page: Option<Whole<1, 1_000_000>>,
    /// How many files a page has: 100 if this is left out.
    limit: Option<Whole<1, 1_000>>,
    /// As in the torrent if this is left out.
    order: Option<FileOrder>,
}

/// What comes first. Files that are level are in the order of the torrent.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FileOrder {
    by: FileOrderBy,
    /// The largest or the last in the alphabet first.
    descending: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
enum FileOrderBy {
    /// The place in the torrent.
    Index,
    Path,
    /// Those without one first.
    Extension,
    Size,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TorrentFilesAnswer {
    /// `null` if there is no such torrent.
    files: Option<TorrentFiles>,
}

/// One page, and what is known about the others.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TorrentFiles {
    status: FilesStatus,
    /// How many files the torrent has. `null` if nobody knows.
    total: Option<u32>,
    /// How many of them are in the list, on all pages together. If it is less than `total`, no page
    /// has the others.
    listed: u32,
    /// A torrent that is a file has itself here.
    items: Vec<TorrentFile>,
    has_next_page: bool,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TorrentFile {
    /// The place in the torrent, from 0 on.
    index: u32,
    path: String,
    file_type: Option<ValueOf<FileType>>,
    /// Bytes.
    size: u64,
}

impl From<model::FilesStatus> for FilesStatus {
    fn from(status: model::FilesStatus) -> Self {
        match status {
            model::FilesStatus::NoInfo => Self::NoInfo,
            model::FilesStatus::Single => Self::Single,
            model::FilesStatus::Multi => Self::Multi,
            model::FilesStatus::OverThreshold => Self::OverThreshold,
        }
    }
}
