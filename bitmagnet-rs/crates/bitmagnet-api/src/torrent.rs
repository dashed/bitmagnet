//! One torrent, and its files.

use bitmagnet_model as model;
use bitmagnet_service::catalog;
use bitmagnet_service::present::{language_name, rfc3339_micros};
use bitmagnet_service::query::TorrentSourceInfo;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::endpoint::{Body, Endpoint};
use crate::failure::Failure;
use crate::input::{ContentType, FileType, Hash, ValueOf, Whole};
use crate::Server;

pub(crate) struct GetTorrent;

impl Endpoint for GetTorrent {
    const PATH: &'static str = "/api/torrents/detail";
    const SUMMARY: &'static str = "All that is known about one torrent, but for its files.";
    type Request = Body<TorrentDetailRequest>;
    type Answer = TorrentDetailAnswer;

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<TorrentDetailAnswer, Failure> {
        let Hash(info_hash) = request.info_hash;
        let torrent = server.catalog.torrent(info_hash).await?;
        Ok(TorrentDetailAnswer {
            torrent: torrent.map(TorrentDetail::from),
        })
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
    dht_seen_count: u32,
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
    first_seen_at: Option<String>,
    last_seen_at: Option<String>,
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

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<TorrentFilesAnswer, Failure> {
        let Hash(info_hash) = request.info_hash;
        let files = server.catalog.files(info_hash).await?;
        Ok(TorrentFilesAnswer {
            files: files.map(|files| TorrentFiles::page(files, &request)),
        })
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

impl From<catalog::TorrentDetail> for TorrentDetail {
    fn from(torrent: catalog::TorrentDetail) -> Self {
        let dht = torrent.sources.iter().find(|source| source.key == "dht");
        Self {
            info_hash: torrent.info_hash.to_string(),
            size: torrent.size,
            created_at: rfc3339_micros(torrent.created_at),
            published_at: rfc3339_micros(torrent.published_at),
            seeders: torrent.seeders,
            leechers: torrent.leechers,
            dht_seen_count: dht.map_or(0, |dht| dht.seen_count),
            dht_first_seen_at: dht.and_then(|dht| rfc3339_micros(dht.first_seen_at)),
            dht_last_seen_at: dht.and_then(|dht| rfc3339_micros(dht.last_seen_at)),
            files_status: torrent.files_status.into(),
            files_count: torrent.files_count,
            file_type: torrent.file_type.map(ValueOf::from),
            magnet_uri: torrent.magnet_uri,
            sources: torrent.sources.into_iter().map(Into::into).collect(),
            classified: torrent.classified.map(Into::into),
            name: torrent.name,
        }
    }
}

impl From<TorrentSourceInfo> for TorrentSource {
    fn from(source: TorrentSourceInfo) -> Self {
        Self {
            seen_count: source.seen_count,
            first_seen_at: rfc3339_micros(source.first_seen_at),
            last_seen_at: rfc3339_micros(source.last_seen_at),
            key: source.key,
            name: source.name,
        }
    }
}

impl From<catalog::Classified> for Classified {
    fn from(classified: catalog::Classified) -> Self {
        let catalog::Classified {
            title,
            content_type,
            languages,
            episodes,
            content,
            links,
        } = classified;
        let languages = languages.into_iter();
        Self {
            title,
            content_type: content_type.map(ValueOf::from),
            languages: languages.map(|(id, name)| Language { id, name }).collect(),
            episodes,
            content: content.map(|content| Content::new(content, links)),
        }
    }
}

impl Content {
    fn new(content: model::Content, links: Vec<catalog::ExternalLink>) -> Self {
        let date = content.release_date;
        let language = |id: String| Language {
            name: language_name(&id).unwrap_or(&id).to_owned(),
            id,
        };
        let attributes = content.attributes.into_iter();
        let collections = content.collections.into_iter();
        Self {
            title: content.title,
            original_title: content.original_title,
            original_language: content.original_language.map(language),
            release_date: date
                .map(|date| format!("{:04}-{:02}-{:02}", date.year, date.month, date.day)),
            release_year: content.release_year,
            overview: content.overview,
            vote_average: content.vote_average,
            vote_count: content.vote_count,
            attributes: attributes
                .map(|attribute| ContentAttribute {
                    source: attribute.source,
                    key: attribute.key,
                    value: attribute.value,
                })
                .collect(),
            collections: collections
                .map(|collection| ContentCollection {
                    kind: collection.collection_type,
                    name: collection.name,
                })
                .collect(),
            external_links: links
                .into_iter()
                .map(|catalog::ExternalLink { key, name, url }| ExternalLink { key, name, url })
                .collect(),
        }
    }
}

impl TorrentFiles {
    fn page(stored: catalog::StoredFiles, request: &TorrentFilesRequest) -> Self {
        let Whole(page) = request.page.unwrap_or(Whole(1));
        let Whole(limit) = request.limit.unwrap_or(Whole(100));
        let small = |number: u64| usize::try_from(number).expect("a page is small enough");
        let order = request.order.map_or(
            catalog::FileOrder {
                by: catalog::FileOrderBy::Index,
                descending: false,
            },
            Into::into,
        );
        let page = stored.page(order, small((page - 1) * limit), small(limit));
        Self {
            status: page.status.into(),
            total: page.total,
            listed: u32::try_from(page.listed).expect("a list is small enough"),
            items: page.files.into_iter().map(Into::into).collect(),
            has_next_page: page.has_next,
        }
    }
}

impl From<FileOrder> for catalog::FileOrder {
    fn from(FileOrder { by, descending }: FileOrder) -> Self {
        Self {
            by: match by {
                FileOrderBy::Index => catalog::FileOrderBy::Index,
                FileOrderBy::Path => catalog::FileOrderBy::Path,
                FileOrderBy::Extension => catalog::FileOrderBy::Extension,
                FileOrderBy::Size => catalog::FileOrderBy::Size,
            },
            descending: descending.unwrap_or(false),
        }
    }
}

impl From<model::BlobFile> for TorrentFile {
    fn from(file: model::BlobFile) -> Self {
        Self {
            index: file.index,
            file_type: model::FileType::from_extension(&file.extension).map(ValueOf::from),
            size: file.size,
            path: file.path,
        }
    }
}
