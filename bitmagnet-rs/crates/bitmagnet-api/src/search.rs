//! Torrent search.

use bitmagnet_model::FilesStatus;
use bitmagnet_service::present::{by_label, file_extensions, magnet_uri, rfc3339_micros};
use bitmagnet_service::query::{
    Aggregations, Criteria, FacetRequest, OrderDirection, SearchResult, SearchResultItem,
    TorrentContentFacet, TorrentContentOrder, TorrentContentOrderField,
};
use bitmagnet_service::{Answer, Missing, Reason, Source, TorrentQuery};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::endpoint::{Body, Endpoint};
use crate::failure::Failure;
use crate::input::{
    page_of_rows, ContentType, FileType, Language, List, Text, TimeFrame, ValueOf, VideoResolution,
    VideoSource, Whole, LARGEST_NUMBER,
};
use crate::Server;

pub(crate) struct SearchTorrents;

impl Endpoint for SearchTorrents {
    const PATH: &'static str = "/api/torrents/search";
    const SUMMARY: &'static str = "One page of the torrents that match, with their number.";
    type Request = Body<TorrentSearchRequest>;
    type Answer = TorrentSearchAnswer;

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<TorrentSearchAnswer, Failure> {
        let query = request.try_into()?;
        Ok(server.search.torrents(query).await?.into())
    }
}

/// What to look for. Without anything it is the newest torrents.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub(crate) struct TorrentSearchRequest {
    /// Words of the name or of a file in the torrent. `"` keeps words together, `|` means "or" and
    /// `!` means "not". Without a word, for example `*`, it is as if there were no `query`.
    query: Option<Text<500>>,
    /// The first page is 1.
    page: Option<Whole<1, 10_000>>,
    /// How many torrents a page has: 20 if this is left out.
    limit: Option<Whole<1, 100>>,
    /// If this is left out, the best match comes first for a `query`, and otherwise the newest.
    order: Option<Order>,
    /// A torrent has to match all of them.
    filters: Filters,
    /// By what to count the torrents that match, on all pages together.
    #[schemars(length(max = 8), extend("uniqueItems" = true))]
    #[serde(deserialize_with = "facets")]
    facets: Vec<Facet>,
}

/// What comes first.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Order {
    by: OrderBy,
    /// The largest, the newest or the last in the alphabet first, and not the other way round, as it
    /// is without this. For `relevance` the best match is always first, and `false` is refused.
    descending: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
enum OrderBy {
    /// The best match first. This needs a `query`.
    Relevance,
    PublishedAt,
    UpdatedAt,
    Size,
    FilesCount,
    Seeders,
    Leechers,
    Name,
}

/// Several values of one filter mean "one of them", but a torrent has to have each tag and each
/// genre. `null` is "unknown".
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[schemars(rename = "TorrentFilters")]
struct Filters {
    content_type: Option<List<Option<ValueOf<ContentType>>>>,
    size: Option<SizeRange>,
    published_at: Option<TimeFrame>,
    torrent_source: Option<List<Text<100>>>,
    torrent_tag: Option<List<Text<100>>>,
    torrent_file_type: Option<List<ValueOf<FileType>>>,
    language: Option<List<ValueOf<Language>>>,
    /// Each with its source in front, for example `tmdb:28`.
    genre: Option<List<Text<100>>>,
    video_resolution: Option<List<Option<ValueOf<VideoResolution>>>>,
    video_source: Option<List<Option<ValueOf<VideoSource>>>>,
}

/// Bytes. At least one end is needed, and both belong to the range.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SizeRange {
    min: Option<Whole<0, LARGEST_NUMBER>>,
    max: Option<Whole<0, LARGEST_NUMBER>>,
}

/// The smallest and the largest size, if there is a limit.
type Ends = (Option<u64>, Option<u64>);

impl SizeRange {
    /// Both ends, if there is one at all and something is between them. `field` is where they are in the
    /// request.
    pub(crate) fn ends(self, field: &str) -> Result<Ends, Failure> {
        let min = self.min.map(|Whole(min)| min);
        let max = self.max.map(|Whole(max)| max);
        let message = if min.is_none() && max.is_none() {
            "neither `min` nor `max`"
        } else if min.zip(max).is_some_and(|(min, max)| min > max) {
            "`min` is larger than `max`"
        } else {
            return Ok((min, max));
        };
        Err(Failure::invalid(message, Some(field.to_owned())))
    }
}

/// By what the matching torrents can be counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(rename = "TorrentFacet")]
enum Facet {
    ContentType,
    TorrentSource,
    TorrentTag,
    TorrentFileType,
    Language,
    Genre,
    VideoResolution,
    VideoSource,
}

fn facets<'de, D: serde::Deserializer<'de>>(json: D) -> Result<Vec<Facet>, D::Error> {
    let facets = Vec::<Facet>::deserialize(json)?;
    for (index, facet) in facets.iter().enumerate() {
        if facets[..index].contains(facet) {
            return Err(serde::de::Error::custom("a facet is there twice"));
        }
    }
    Ok(facets)
}

impl TryFrom<TorrentSearchRequest> for TorrentQuery {
    type Error = Failure;

    fn try_from(request: TorrentSearchRequest) -> Result<Self, Failure> {
        let wrong =
            |field: &str, message: &str| Err(Failure::invalid(message, Some(field.to_owned())));
        let text = request.query.map(|Text(text)| text);
        let (by, descending) = match request.order {
            Some(Order { by, descending }) => {
                if by == OrderBy::Relevance && text.is_none() {
                    return wrong("order.by", "relevance needs a query");
                }
                if by == OrderBy::Relevance && descending == Some(false) {
                    return wrong("order.descending", "the best match is always first");
                }
                (by, descending.unwrap_or(by == OrderBy::Relevance))
            }
            None if text.is_some() => (OrderBy::Relevance, true),
            None => (OrderBy::PublishedAt, true),
        };

        let size = match request.filters.size {
            Some(size) => Some(size.ends("filters.size")?),
            None => None,
        };

        let (offset, limit) = page_of_rows(request.page, request.limit, 20);
        Ok(Self {
            text,
            order: vec![TorrentContentOrder {
                field: by.into(),
                direction: if descending {
                    OrderDirection::Descending
                } else {
                    OrderDirection::Ascending
                },
            }],
            facets: facet_requests(&request.filters, &request.facets),
            filter: criteria(size, request.filters.published_at),
            limit,
            offset,
            total_count: true,
            has_next_page: true,
            ..Self::default()
        })
    }
}

impl From<OrderBy> for TorrentContentOrderField {
    fn from(by: OrderBy) -> Self {
        match by {
            OrderBy::Relevance => Self::Relevance,
            OrderBy::PublishedAt => Self::PublishedAt,
            OrderBy::UpdatedAt => Self::UpdatedAt,
            OrderBy::Size => Self::Size,
            OrderBy::FilesCount => Self::FilesCount,
            OrderBy::Seeders => Self::Seeders,
            OrderBy::Leechers => Self::Leechers,
            OrderBy::Name => Self::Name,
        }
    }
}

fn criteria(size: Option<Ends>, published_at: Option<TimeFrame>) -> Option<Criteria> {
    let bytes = |bytes| i64::try_from(bytes).expect("the largest size is small enough");
    let size = size.map(|(min, max)| Criteria::SizeRange {
        min: min.map(bytes),
        max: max.map(bytes),
    });
    let published_at = published_at.map(|TimeFrame(words)| Criteria::PublishedAt(words));
    match (size, published_at) {
        (Some(size), Some(published_at)) => Some(Criteria::And(vec![size, published_at])),
        (one, other) => one.or(other),
    }
}

/// Every facet that is counted or has a filter.
fn facet_requests(filters: &Filters, counted: &[Facet]) -> Vec<FacetRequest> {
    let texts = |list: &Option<List<Text<100>>>| match list {
        Some(List(values)) => values.iter().map(|Text(value)| value.clone()).collect(),
        None => Vec::new(),
    };
    [
        (Facet::ContentType, with_unknown(&filters.content_type)),
        (Facet::TorrentSource, texts(&filters.torrent_source)),
        (Facet::TorrentTag, texts(&filters.torrent_tag)),
        (Facet::TorrentFileType, known(&filters.torrent_file_type)),
        (Facet::Language, known(&filters.language)),
        (Facet::Genre, texts(&filters.genre)),
        (
            Facet::VideoResolution,
            with_unknown(&filters.video_resolution),
        ),
        (Facet::VideoSource, with_unknown(&filters.video_source)),
    ]
    .into_iter()
    .map(|(facet, filter)| FacetRequest {
        facet: facet.into(),
        aggregate: counted.contains(&facet),
        logic: None,
        filter: filter.into_iter().collect(),
    })
    .filter(|request| request.aggregate || !request.filter.is_empty())
    .collect()
}

fn known<F>(list: &Option<List<ValueOf<F>>>) -> Vec<String> {
    let values = list.iter().flat_map(|List(values)| values);
    values.map(|value| value.0.to_owned()).collect()
}

fn with_unknown<F>(list: &Option<List<Option<ValueOf<F>>>>) -> Vec<String> {
    let values = list.iter().flat_map(|List(values)| values);
    values
        .map(|value| value.as_ref().map_or("null", |value| value.0).to_owned())
        .collect()
}

impl From<Facet> for TorrentContentFacet {
    fn from(facet: Facet) -> Self {
        match facet {
            Facet::ContentType => Self::ContentType,
            Facet::TorrentSource => Self::TorrentSource,
            Facet::TorrentTag => Self::TorrentTag,
            Facet::TorrentFileType => Self::FileType,
            Facet::Language => Self::Language,
            Facet::Genre => Self::ContentGenre,
            Facet::VideoResolution => Self::VideoResolution,
            Facet::VideoSource => Self::VideoSource,
        }
    }
}

/// One page, and what is known about the others.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TorrentSearchAnswer {
    items: Vec<TorrentItem>,
    total: Total,
    /// If `incomplete` has `time`, `false` does not mean that this is the end.
    has_next_page: bool,
    facets: FacetCounts,
    /// What there was no time or no memory for. The rest of the answer is right.
    incomplete: Vec<Part>,
    /// Who found the torrents. The two find other torrents, and in another order. If this changes from
    /// one page to the next, start again from the first page: a torrent can be on both, or on neither.
    backend: Backend,
    /// Why PostgreSQL found them, although this search could have used the path index. It knows
    /// the names of a torrent's files only up to a size limit, and matches whole words. So an
    /// empty page here does not mean that there is nothing.
    #[serde(skip_serializing_if = "Option::is_none")]
    fallback: Option<Fallback>,
}

/// How many match on all pages together, and on those that nobody shows.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Total {
    pub(crate) count: u64,
    /// Counting them all would have taken too long.
    pub(crate) is_estimate: bool,
}

/// A torrent, and what the classifier took it for.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TorrentItem {
    /// A torrent can be there several times, with another `id` for each content.
    id: String,
    info_hash: String,
    title: String,
    content_type: Option<ValueOf<ContentType>>,
    seeders: Option<u32>,
    leechers: Option<u32>,
    dht_seen_count: i32,
    dht_first_seen_at: Option<String>,
    dht_last_seen_at: Option<String>,
    /// `null` for a time that has no year of four digits.
    published_at: Option<String>,
    torrent: Torrent,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct Torrent {
    name: String,
    /// Bytes.
    size: u64,
    /// When this database got the torrent, to the microsecond. `null` as for `publishedAt`.
    created_at: Option<String>,
    single_file: bool,
    files_count: Option<u32>,
    file_extensions: Vec<String>,
    magnet_uri: String,
}

/// The facets that the request asked for. One that is missing could not be counted, and then
/// `incomplete` has `facets`.
#[derive(Debug, Default, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct FacetCounts {
    #[serde(skip_serializing_if = "Option::is_none")]
    content_type: Option<Vec<FacetCount>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    torrent_source: Option<Vec<FacetCount>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    torrent_tag: Option<Vec<FacetCount>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    torrent_file_type: Option<Vec<FacetCount>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<Vec<FacetCount>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    genre: Option<Vec<FacetCount>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    video_resolution: Option<Vec<FacetCount>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    video_source: Option<Vec<FacetCount>>,
}

/// How many of the matching torrents have one value.
#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct FacetCount {
    /// What to put into the filter. `null` is "unknown".
    value: Option<String>,
    /// What to show.
    label: String,
    count: u64,
    is_estimate: bool,
}

/// A part of the answer that something is missing from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[schemars(rename = "MissingPart")]
pub(crate) enum Part {
    /// Torrents that the time was too short to check.
    Time,
    /// Torrents that there was no memory left to check.
    Memory,
    /// Torrents with too many files to check.
    LargeTorrents,
    /// The numbers in `facets`.
    Facets,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum Backend {
    /// The index of all file paths.
    PathIndex,
    Postgresql,
}

/// Why the path index did not answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Fallback {
    /// It could not be reached when it was last checked.
    IndexUnavailable,
    /// It was too far behind the database when it was last checked.
    IndexBehind,
    /// It answered with an error.
    IndexFailed,
    /// It took too long.
    IndexTimedOut,
    /// PostgreSQL could not read the torrents that it named.
    CandidatesUnreadable,
}

impl From<Answer<SearchResult>> for TorrentSearchAnswer {
    fn from(answer: Answer<SearchResult>) -> Self {
        let Answer { result, source } = answer;
        let (backend, missing, fallback) = match source {
            Source::PathIndex { missing } => (Backend::PathIndex, missing, None),
            Source::Other { fallback } => (Backend::Postgresql, Default::default(), fallback),
        };
        Self {
            facets: FacetCounts::from(&result.aggregations),
            total: Total {
                count: result.total_count,
                is_estimate: result.total_count_is_estimate,
            },
            has_next_page: result.has_next_page,
            items: result.items.into_iter().map(TorrentItem::from).collect(),
            incomplete: missing.into_iter().map(Part::from).collect(),
            backend,
            fallback: fallback.map(Fallback::from),
        }
    }
}

impl From<SearchResultItem> for TorrentItem {
    fn from(item: SearchResultItem) -> Self {
        Self {
            info_hash: item.info_hash.to_string(),
            content_type: item.content_type.map(ValueOf::from),
            seeders: item.torrent_content.seeders,
            leechers: item.torrent_content.leechers,
            dht_seen_count: item.dht_seen_count,
            dht_first_seen_at: item.dht_first_seen_at.and_then(rfc3339_micros),
            dht_last_seen_at: item.dht_last_seen_at.and_then(rfc3339_micros),
            published_at: rfc3339_micros(item.published_at),
            torrent: Torrent {
                magnet_uri: magnet_uri(&item),
                size: item.torrent.size,
                created_at: rfc3339_micros(item.torrent_created_at),
                single_file: item.torrent.files_status == FilesStatus::Single,
                files_count: item.torrent.files_count,
                file_extensions: file_extensions(&item.torrent),
                name: item.torrent.name,
            },
            id: item.torrent_content.id,
            title: item.title,
        }
    }
}

impl From<&Aggregations> for FacetCounts {
    fn from(counts: &Aggregations) -> Self {
        let of = |facet: Facet| {
            let values = by_label(counts, facet.into())?.into_iter();
            Some(
                values
                    .map(|(value, item)| FacetCount {
                        value: value.map(str::to_owned),
                        label: item.label.clone(),
                        count: item.count,
                        is_estimate: item.is_estimate,
                    })
                    .collect(),
            )
        };
        Self {
            content_type: of(Facet::ContentType),
            torrent_source: of(Facet::TorrentSource),
            torrent_tag: of(Facet::TorrentTag),
            torrent_file_type: of(Facet::TorrentFileType),
            language: of(Facet::Language),
            genre: of(Facet::Genre),
            video_resolution: of(Facet::VideoResolution),
            video_source: of(Facet::VideoSource),
        }
    }
}

impl From<Missing> for Part {
    fn from(part: Missing) -> Self {
        match part {
            Missing::Time => Self::Time,
            Missing::Memory => Self::Memory,
            Missing::LargeTorrents => Self::LargeTorrents,
            Missing::Facets => Self::Facets,
        }
    }
}

impl From<Reason> for Fallback {
    fn from(reason: Reason) -> Self {
        match reason {
            Reason::IndexUnavailable => Self::IndexUnavailable,
            Reason::IndexBehind => Self::IndexBehind,
            Reason::IndexFailed => Self::IndexFailed,
            Reason::IndexTimedOut => Self::IndexTimedOut,
            Reason::CandidatesUnreadable => Self::CandidatesUnreadable,
        }
    }
}
