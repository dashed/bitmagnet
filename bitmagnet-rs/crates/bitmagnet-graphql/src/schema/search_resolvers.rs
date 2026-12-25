//! Resolver routing, input shaping, and result transformation.

use std::collections::{BTreeSet, HashSet};

use async_graphql::{Context, Error, MaybeUndefined, Result, ID};
use bitmagnet_model::{file_extension_from_path, ContentType as ModelContentType, UnixMicros};
use bitmagnet_service::files::{
    FileFacetsRequest, FilePathTypeaheadRequest, FileRowSort, FileRowsResult, FileSearchRequest,
    Filters, SearchRuntime,
};
use bitmagnet_service::present::{
    by_label, bytes_hex, episodes_label, file_extensions, magnet_uri, rfc3339_micros,
};
use bitmagnet_service::query::{
    AggregationItem, Aggregations, Criteria, FacetLogic, FacetRequest, OrderDirection,
    SearchResult, SearchResultItem, TorrentContentFacet, TorrentContentOrder,
    TorrentContentOrderField,
};
use bitmagnet_service::{PageSize, TorrentQuery};

use super::enums::{
    ContentType, FacetLogic as GraphqlFacetLogic, FileFacetField, FileType, FilesStatus, Language,
    TorrentContentOrderByField, Video3D, VideoCodec, VideoModifier, VideoResolution, VideoSource,
};
use super::inputs::{
    FileSearchFacetsInput, FileSearchInput, PathTypeaheadInput, TorrentContentCollapsePathsInput,
    TorrentContentFacetsInput, TorrentContentSearchQueryInput,
};
use super::objects::{
    Content, ContentAttribute, ContentCollection, ContentTypeAgg, Episodes, ExternalLink,
    FileFacetAgg, FileFacetBucketAgg, FileSearchFacetsResult, FileSearchItem, FileSearchResult,
    GenreAgg, LanguageAgg, LanguageInfo, MetadataSource, PathTypeaheadResult, ReleaseYearAgg,
    Season, Torrent, TorrentContent, TorrentContentAggregations, TorrentContentCollapsePathsResult,
    TorrentContentPathGroup, TorrentContentSearchResult, TorrentFile, TorrentFileTypeAgg,
    TorrentSourceAgg, TorrentSourceInfo, TorrentTagAgg, VideoResolutionAgg, VideoSourceAgg,
};
use super::scalars::{DateTime, Hash20, Hash32, Year};
use super::search_runtime::SearchRuntimeData;

const FILE_SEARCH_DEFAULT_LIMIT: u32 = 20;
const FILE_SEARCH_MAX_LIMIT: u32 = 100;
const TYPEAHEAD_DEFAULT_LIMIT: u32 = 10;
const TYPEAHEAD_MAX_LIMIT: u32 = 25;
const FILE_SEARCH_MAX_QUERY_CHARS: usize = 256;
const TYPEAHEAD_MAX_PREFIX_CHARS: usize = 128;
const TYPEAHEAD_MIN_PREFIX_CHARS: usize = 2;
const MAX_EXTENSIONS: usize = 64;
const MAX_EXTENSION_CHARS: usize = 32;
const ZERO_DATETIME: &str = "0001-01-01T00:00:00Z";

pub(super) async fn search(
    ctx: &Context<'_>,
    input: TorrentContentSearchQueryInput,
) -> Result<TorrentContentSearchResult> {
    let runtime = runtime(ctx)?;
    let include_files = ctx
        .look_ahead()
        .field("items")
        .field("torrent")
        .field("files")
        .exists();
    search_with_runtime(runtime.as_ref(), input, include_files).await
}

async fn search_with_runtime(
    runtime: &dyn SearchRuntime,
    input: TorrentContentSearchQueryInput,
    include_files: bool,
) -> Result<TorrentContentSearchResult> {
    let query = TorrentQuery {
        with_files: include_files,
        ..torrent_query(&input)?
    };
    let asks_for_next_page = query.has_next_page;
    let mut result = runtime.search(query).await.map_err(backend_error)?.result;
    if input.limit.value() == Some(&0) {
        // See `torrent_query`. The one torrent that it asked for is on the next page.
        result.has_next_page |= asks_for_next_page && !result.items.is_empty();
        result.items.clear();
    }
    map_search_result(result, include_files)
}

pub(super) async fn collapse_paths(
    ctx: &Context<'_>,
    input: TorrentContentCollapsePathsInput,
) -> Result<TorrentContentCollapsePathsResult> {
    let runtime = runtime(ctx)?;
    collapse_paths_with_runtime(runtime.as_ref(), input).await
}

async fn collapse_paths_with_runtime(
    runtime: &dyn SearchRuntime,
    input: TorrentContentCollapsePathsInput,
) -> Result<TorrentContentCollapsePathsResult> {
    if !runtime.collapse_enabled() || !runtime.healthy() {
        return Err(Error::new("path collapse unavailable"));
    }
    if !runtime.eligible(&input.query_string) {
        return Err(Error::new("path collapse query too short"));
    }

    let raw_limit = optional_nonnegative_u32(&input.limit, "limit")?.unwrap_or(0);
    let limit = if raw_limit == 0 {
        PageSize::default().rows()
    } else {
        raw_limit.min(PageSize::MOST)
    };
    let offset = optional_nonnegative_u32(&input.offset, "offset")?.unwrap_or(0);
    let (groups, served) = runtime
        .collapse_paths(
            Filters {
                query: input.query_string,
                ..Filters::default()
            },
            limit,
            offset,
        )
        .await
        .map_err(backend_error)?;
    if !served {
        return Err(Error::new("path collapse unavailable"));
    }

    Ok(TorrentContentCollapsePathsResult {
        groups: groups
            .into_iter()
            .map(|group| TorrentContentPathGroup {
                path: group.path,
                info_hashes: group
                    .info_hashes
                    .into_iter()
                    .map(|hash| Hash20(hash.to_string()))
                    .collect(),
            })
            .collect(),
    })
}

pub(super) async fn file_search(
    ctx: &Context<'_>,
    input: FileSearchInput,
) -> Result<FileSearchResult> {
    let runtime = runtime(ctx)?;
    file_search_with_runtime(runtime.as_ref(), input).await
}

async fn file_search_with_runtime(
    runtime: &dyn SearchRuntime,
    input: FileSearchInput,
) -> Result<FileSearchResult> {
    if !runtime.features().file_search_enabled {
        return Err(Error::new("file search is not enabled"));
    }

    let request = normalize_file_search_input(input)?;
    let has_torrent_sort = request
        .sort
        .iter()
        .any(|sort| is_torrent_file_sort(&sort.field));
    let should_route = !request.query.trim().is_empty()
        && request.info_hash.is_none()
        && runtime.file_search_route_text_enabled()
        && runtime.healthy()
        && runtime.eligible(&request.query);

    if should_route {
        let filters = Filters {
            query: request.query.clone(),
            extensions: request.extensions.clone(),
            min_size: request.min_size,
            max_size: request.max_size,
        };
        let (result, served) = runtime
            .search_file_rows(filters, request.limit, request.offset, request.sort.clone())
            .await
            .map_err(backend_error)?;
        if served {
            return map_file_rows_result(result);
        }
    }

    if has_torrent_sort {
        return Err(Error::new(
            "file search torrent-field sorts require the routed text-search path",
        ));
    }

    let result = runtime.file_search(request).await.map_err(backend_error)?;
    map_file_rows_result(result)
}

pub(super) async fn file_search_facets(
    ctx: &Context<'_>,
    input: FileSearchFacetsInput,
) -> Result<FileSearchFacetsResult> {
    let runtime = runtime(ctx)?;
    file_search_facets_with_runtime(runtime.as_ref(), input).await
}

async fn file_search_facets_with_runtime(
    runtime: &dyn SearchRuntime,
    input: FileSearchFacetsInput,
) -> Result<FileSearchFacetsResult> {
    let features = runtime.features();
    if !features.file_search_enabled || !features.file_search_facets_enabled {
        return Err(Error::new("file search facets are not enabled"));
    }

    let request = normalize_file_facets_input(input)?;
    let result = runtime
        .file_search_facets(request)
        .await
        .map_err(backend_error)?;
    Ok(FileSearchFacetsResult {
        facets: result
            .facets
            .into_iter()
            .filter_map(|facet| {
                (facet.field == "extension").then(|| FileFacetAgg {
                    field: FileFacetField::Extension,
                    buckets: facet
                        .buckets
                        .into_iter()
                        .map(|bucket| FileFacetBucketAgg {
                            value: bucket.value,
                            count: bounded_i64(bucket.count),
                            total_size: bounded_i64(bucket.total_size),
                            is_estimate: false,
                        })
                        .collect(),
                })
            })
            .collect(),
    })
}

pub(super) async fn path_typeahead(
    ctx: &Context<'_>,
    input: PathTypeaheadInput,
) -> Result<PathTypeaheadResult> {
    let runtime = runtime(ctx)?;
    path_typeahead_with_runtime(runtime.as_ref(), input).await
}

async fn path_typeahead_with_runtime(
    runtime: &dyn SearchRuntime,
    input: PathTypeaheadInput,
) -> Result<PathTypeaheadResult> {
    if !runtime.features().file_search_enabled {
        return Err(Error::new("file search is not enabled"));
    }

    let request = normalize_typeahead_input(input)?;
    if runtime.features().file_search_typeahead_rpc_enabled {
        if let Ok((suggestions, true)) =
            runtime.suggest(request.prefix.clone(), request.limit).await
        {
            return Ok(PathTypeaheadResult { suggestions });
        }
    }

    if runtime.typeahead_enabled() && runtime.healthy() {
        if !runtime.eligible(&request.prefix) {
            return Err(Error::new("typeahead prefix too short"));
        }
        let (suggestions, served) = runtime
            .path_typeahead(request.prefix.clone(), request.limit)
            .await
            .map_err(backend_error)?;
        if served {
            return Ok(PathTypeaheadResult { suggestions });
        }
    }

    let suggestions = runtime
        .file_path_typeahead(request)
        .await
        .map_err(backend_error)?;
    Ok(PathTypeaheadResult { suggestions })
}

fn runtime(ctx: &Context<'_>) -> Result<std::sync::Arc<dyn SearchRuntime>> {
    Ok(ctx.data::<SearchRuntimeData>()?.shared())
}

fn backend_error(error: bitmagnet_service::Error) -> Error {
    Error::new(error.to_string())
}

fn torrent_query(input: &TorrentContentSearchQueryInput) -> Result<TorrentQuery> {
    let has_query_string = input.query_string.is_value();
    let rows = optional_nonnegative_u32(&input.limit, "limit")?;
    let limit = match rows {
        // Only GraphQL can ask for no rows. It looks for one, and does not show it.
        //
        // Go gives as many rows as somebody asks for, unless the path index answers. Then it stops
        // at the same number without a word, and whoever goes on after that misses some.
        Some(rows) => PageSize::new(rows.max(1))
            .ok_or_else(|| Error::new(format!("limit {rows} is more than {}", PageSize::MOST)))?,
        None => PageSize::default(),
    };
    Ok(TorrentQuery {
        text: input.query_string.value().cloned(),
        order: resolved_order(input, has_query_string),
        facets: resolved_facets(input.facets.value())?,
        filter: resolved_filter(input)?,
        limit,
        offset: search_page_offset(input, rows)?,
        total_count: input.total_count.value().copied().unwrap_or(false),
        has_next_page: input.has_next_page.value().copied().unwrap_or(false),
        aggregation_budget: input.aggregation_budget.value().copied(),
        with_files: false,
    })
}

fn resolved_order(
    input: &TorrentContentSearchQueryInput,
    has_query_string: bool,
) -> Vec<TorrentContentOrder> {
    input
        .order_by
        .as_deref()
        .unwrap_or_default()
        .iter()
        .filter_map(|order| {
            if order.field == TorrentContentOrderByField::Relevance && !has_query_string {
                return None;
            }
            Some(TorrentContentOrder {
                field: match order.field {
                    TorrentContentOrderByField::Relevance => TorrentContentOrderField::Relevance,
                    TorrentContentOrderByField::PublishedAt => {
                        TorrentContentOrderField::PublishedAt
                    }
                    TorrentContentOrderByField::UpdatedAt => TorrentContentOrderField::UpdatedAt,
                    TorrentContentOrderByField::Size => TorrentContentOrderField::Size,
                    TorrentContentOrderByField::FilesCount => TorrentContentOrderField::FilesCount,
                    TorrentContentOrderByField::Seeders => TorrentContentOrderField::Seeders,
                    TorrentContentOrderByField::Leechers => TorrentContentOrderField::Leechers,
                    TorrentContentOrderByField::Name => TorrentContentOrderField::Name,
                    TorrentContentOrderByField::InfoHash => TorrentContentOrderField::InfoHash,
                },
                direction: if order.descending.value().copied().unwrap_or(false) {
                    OrderDirection::Descending
                } else {
                    OrderDirection::Ascending
                },
            })
        })
        .collect()
}

fn resolved_filter(input: &TorrentContentSearchQueryInput) -> Result<Option<Criteria>> {
    let mut criteria = Vec::new();
    if let Some(facets) = input.facets.value() {
        if let Some(size) = facets.size_range.value() {
            let min = size.min.value().copied();
            let max = size.max.value().copied();
            if min.is_some() || max.is_some() {
                criteria.push(Criteria::SizeRange { min, max });
            }
        }
        if let Some(value) = facets
            .published_at
            .value()
            .filter(|value| !value.is_empty())
        {
            criteria.push(Criteria::PublishedAt(value.clone()));
        }
    }
    if let Some(info_hashes) = &input.info_hashes {
        let parsed = info_hashes
            .iter()
            .map(parse_hash20)
            .collect::<Result<Vec<_>>>()?;
        criteria.push(Criteria::TorrentContentInfoHashIn(parsed));
    }
    Ok(match criteria.len() {
        0 => None,
        1 => criteria.pop(),
        _ => Some(Criteria::And(criteria)),
    })
}

fn resolved_facets(input: Option<&TorrentContentFacetsInput>) -> Result<Vec<FacetRequest>> {
    let Some(input) = input else {
        return Ok(Vec::new());
    };
    let mut facets = Vec::new();
    if let Some(value) = input.content_type.value() {
        facets.push(facet_request(
            TorrentContentFacet::ContentType,
            &value.aggregate,
            None,
            value.filter.as_ref().map(|values| {
                values
                    .iter()
                    .map(|value| match value {
                        Some(value) => content_type_str(*value).to_owned(),
                        None => "null".to_owned(),
                    })
                    .collect()
            }),
        ));
    }
    if let Some(value) = input.torrent_source.value() {
        facets.push(facet_request(
            TorrentContentFacet::TorrentSource,
            &value.aggregate,
            facet_logic(&value.logic),
            value.filter.clone(),
        ));
    }
    if let Some(value) = input.torrent_tag.value() {
        facets.push(facet_request(
            TorrentContentFacet::TorrentTag,
            &value.aggregate,
            facet_logic(&value.logic),
            value.filter.clone(),
        ));
    }
    if let Some(value) = input.torrent_file_type.value() {
        facets.push(facet_request(
            TorrentContentFacet::FileType,
            &value.aggregate,
            facet_logic(&value.logic),
            value.filter.as_ref().map(|values| {
                values
                    .iter()
                    .map(|value| file_type_str(*value).to_owned())
                    .collect()
            }),
        ));
    }
    if let Some(value) = input.language.value() {
        facets.push(facet_request(
            TorrentContentFacet::Language,
            &value.aggregate,
            None,
            value.filter.as_ref().map(|values| {
                values
                    .iter()
                    .map(|value| language_str(*value).to_owned())
                    .collect()
            }),
        ));
    }
    if let Some(value) = input.genre.value() {
        facets.push(facet_request(
            TorrentContentFacet::ContentGenre,
            &value.aggregate,
            facet_logic(&value.logic),
            value.filter.clone(),
        ));
    }
    if let Some(value) = input.release_year.value() {
        facets.push(facet_request(
            TorrentContentFacet::ReleaseYear,
            &value.aggregate,
            None,
            value.filter.as_ref().map(|values| {
                values
                    .iter()
                    .map(|value| match value {
                        Some(value) => value.0.clone(),
                        None => "null".to_owned(),
                    })
                    .collect()
            }),
        ));
    }
    if let Some(value) = input.video_resolution.value() {
        facets.push(facet_request(
            TorrentContentFacet::VideoResolution,
            &value.aggregate,
            None,
            value.filter.as_ref().map(|values| {
                values
                    .iter()
                    .map(|value| match value {
                        Some(value) => video_resolution_str(*value).to_owned(),
                        None => "null".to_owned(),
                    })
                    .collect()
            }),
        ));
    }
    if let Some(value) = input.video_source.value() {
        facets.push(facet_request(
            TorrentContentFacet::VideoSource,
            &value.aggregate,
            None,
            value.filter.as_ref().map(|values| {
                values
                    .iter()
                    .map(|value| match value {
                        Some(value) => video_source_str(*value).to_owned(),
                        None => "null".to_owned(),
                    })
                    .collect()
            }),
        ));
    }
    Ok(facets)
}

fn facet_request(
    facet: TorrentContentFacet,
    aggregate: &MaybeUndefined<bool>,
    logic: Option<FacetLogic>,
    filter: Option<Vec<String>>,
) -> FacetRequest {
    FacetRequest {
        facet,
        aggregate: aggregate.value().copied().unwrap_or(false),
        logic,
        filter: filter.unwrap_or_default().into_iter().collect(),
    }
}

fn facet_logic(logic: &MaybeUndefined<GraphqlFacetLogic>) -> Option<FacetLogic> {
    logic.value().map(|logic| match logic {
        GraphqlFacetLogic::And => FacetLogic::And,
        GraphqlFacetLogic::Or => FacetLogic::Or,
    })
}

fn search_page_offset(input: &TorrentContentSearchQueryInput, limit: Option<u32>) -> Result<u32> {
    let mut offset = 0_u32;
    if let Some(limit) = limit {
        if let Some(page) = optional_nonnegative_u32(&input.page, "page")?.filter(|page| *page > 0)
        {
            offset = page
                .checked_sub(1)
                .and_then(|page| page.checked_mul(limit))
                .ok_or_else(|| Error::new("page window exceeds supported range"))?;
        }
    }
    if let Some(explicit_offset) = optional_nonnegative_u32(&input.offset, "offset")? {
        offset = offset
            .checked_add(explicit_offset)
            .ok_or_else(|| Error::new("page window exceeds supported range"))?;
    }
    Ok(offset)
}

fn optional_nonnegative_u32(value: &MaybeUndefined<i32>, field: &str) -> Result<Option<u32>> {
    value
        .value()
        .map(|value| {
            u32::try_from(*value).map_err(|_| Error::new(format!("{field} must be non-negative")))
        })
        .transpose()
}

fn normalize_file_search_input(input: FileSearchInput) -> Result<FileSearchRequest> {
    let query = cap_chars(
        input
            .query
            .value()
            .map(String::as_str)
            .unwrap_or_default()
            .trim(),
        FILE_SEARCH_MAX_QUERY_CHARS,
    );
    let extensions = normalize_extensions(input.extensions.unwrap_or_default());
    let min_size = optional_nonnegative_u64(&input.min_size, "minSize")?.unwrap_or(0);
    let max_size = optional_nonnegative_u64(&input.max_size, "maxSize")?.unwrap_or(0);
    let info_hash = input.info_hash.value().map(parse_hash20).transpose()?;
    let sort = input
        .sort
        .unwrap_or_default()
        .into_iter()
        .map(|sort| FileRowSort {
            field: sort.field,
            descending: sort.descending.value().copied().unwrap_or(false),
        })
        .collect::<Vec<_>>();
    if query.is_empty() && sort.iter().any(|sort| is_torrent_file_sort(&sort.field)) {
        return Err(Error::new(
            "file search torrent-field sorts require a non-empty text query",
        ));
    }
    if query.is_empty()
        && extensions.is_empty()
        && min_size == 0
        && max_size == 0
        && info_hash.is_none()
    {
        return Err(Error::new(
            "file search requires a query, extension, size bound or info hash",
        ));
    }
    let limit = clamp_limit(
        optional_nonnegative_u32(&input.limit, "limit")?.unwrap_or(0),
        FILE_SEARCH_DEFAULT_LIMIT,
        FILE_SEARCH_MAX_LIMIT,
    );
    let offset = optional_nonnegative_u32(&input.offset, "offset")?.unwrap_or(0);
    Ok(FileSearchRequest {
        query_like_pattern: escape_like(&query),
        query,
        extensions,
        min_size,
        max_size,
        info_hash,
        sort,
        limit,
        offset,
        skip_total_count: input.total_count.value().is_some_and(|value| !value),
    })
}

fn normalize_file_facets_input(input: FileSearchFacetsInput) -> Result<FileFacetsRequest> {
    let query = cap_chars(
        input
            .query
            .value()
            .map(String::as_str)
            .unwrap_or_default()
            .trim(),
        FILE_SEARCH_MAX_QUERY_CHARS,
    );
    let fields = if input.facets.unwrap_or_default().is_empty() {
        Vec::new()
    } else {
        vec!["extension".to_owned()]
    };
    Ok(FileFacetsRequest {
        query_like_pattern: escape_like(&query),
        query,
        extensions: normalize_extensions(input.extensions.unwrap_or_default()),
        min_size: optional_nonnegative_u64(&input.min_size, "minSize")?.unwrap_or(0),
        max_size: optional_nonnegative_u64(&input.max_size, "maxSize")?.unwrap_or(0),
        fields,
    })
}

fn normalize_typeahead_input(input: PathTypeaheadInput) -> Result<FilePathTypeaheadRequest> {
    let prefix = input.prefix.trim();
    if prefix.chars().count() < TYPEAHEAD_MIN_PREFIX_CHARS {
        return Err(Error::new("typeahead prefix too short"));
    }
    let prefix = cap_chars(prefix, TYPEAHEAD_MAX_PREFIX_CHARS);
    let limit = clamp_limit(
        optional_nonnegative_u32(&input.limit, "limit")?.unwrap_or(0),
        TYPEAHEAD_DEFAULT_LIMIT,
        TYPEAHEAD_MAX_LIMIT,
    );
    Ok(FilePathTypeaheadRequest {
        prefix_like_pattern: escape_like(&prefix),
        prefix,
        limit,
    })
}

fn optional_nonnegative_u64(value: &MaybeUndefined<i64>, field: &str) -> Result<Option<u64>> {
    value
        .value()
        .map(|value| {
            u64::try_from(*value).map_err(|_| Error::new(format!("{field} must be non-negative")))
        })
        .transpose()
}

fn normalize_extensions(values: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    values
        .into_iter()
        .filter_map(|value| {
            let value = value.trim().to_lowercase();
            let value = cap_chars(
                value.strip_prefix('.').unwrap_or(&value),
                MAX_EXTENSION_CHARS,
            );
            (!value.is_empty() && seen.insert(value.clone())).then_some(value)
        })
        .take(MAX_EXTENSIONS)
        .collect()
}

fn cap_chars(value: &str, max: usize) -> String {
    value.chars().take(max).collect()
}

fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn clamp_limit(value: u32, default: u32, max: u32) -> u32 {
    if value == 0 {
        default
    } else {
        value.min(max)
    }
}

fn is_torrent_file_sort(field: &str) -> bool {
    let field = field.trim().to_lowercase();
    let field = match field.as_str() {
        "dhtlastseenat" => "dht_last_seen_at",
        value => value,
    };
    matches!(
        field,
        "last_seen" | "dht_last_seen_at" | "seeders" | "published_at" | "updated_at"
    )
}

fn map_file_rows_result(result: FileRowsResult) -> Result<FileSearchResult> {
    Ok(FileSearchResult {
        items: result
            .rows
            .into_iter()
            .map(|row| {
                Ok(FileSearchItem {
                    info_hash: Hash20(row.info_hash.to_string()),
                    index: i64::from(row.index),
                    path: row.path,
                    extension: row.extension,
                    size: bounded_i64(row.size),
                    torrent_content: map_search_item(row.torrent_content, false)?,
                })
            })
            .collect::<Result<Vec<_>>>()?,
        total_count: bounded_i64(result.total_count),
        total_count_is_estimate: result.total_count_is_estimate,
        has_next_page: result.has_next_page,
    })
}

fn map_search_result(
    result: SearchResult,
    include_files: bool,
) -> Result<TorrentContentSearchResult> {
    Ok(TorrentContentSearchResult {
        total_count: bounded_i64(result.total_count),
        total_count_is_estimate: result.total_count_is_estimate,
        has_next_page: Some(result.has_next_page),
        items: result
            .items
            .into_iter()
            .map(|item| map_search_item(item, include_files))
            .collect::<Result<Vec<_>>>()?,
        aggregations: map_aggregations(&result.aggregations)?,
    })
}

fn map_search_item(mut item: SearchResultItem, include_files: bool) -> Result<TorrentContent> {
    let info_hash = Hash20(item.info_hash.to_string());
    let languages = (!item.torrent_content.languages.is_empty()).then(|| {
        item.torrent_content
            .languages
            .iter()
            .map(|id| LanguageInfo {
                id: id.clone(),
                name: language_name(id).unwrap_or(id).to_owned(),
            })
            .collect()
    });
    let episodes = (!item.episodes.0.is_empty()).then(|| Episodes {
        label: episodes_label(&item.episodes),
        seasons: item
            .episodes
            .0
            .iter()
            .map(|(season, episodes)| Season {
                season: *season,
                episodes: (!episodes.is_empty()).then(|| episodes.clone()),
            })
            .collect(),
    });
    let content = item
        .content
        .as_ref()
        .map(|content| map_content(content, &item))
        .transpose()?;
    let torrent = map_torrent(&mut item, include_files)?;

    Ok(TorrentContent {
        id: ID(item.torrent_content.id.clone()),
        info_hash,
        torrent,
        content_type: item.content_type.map(map_model_content_type),
        content_source: item.torrent_content.content_source.clone(),
        content_id: item.torrent_content.content_id.clone(),
        content,
        title: item.title,
        languages,
        episodes,
        video_resolution: item
            .video_resolution
            .map(|resolution| parse_video_resolution(resolution.as_str()))
            .transpose()?,
        video_source: item
            .torrent_content
            .video_source
            .as_deref()
            .map(parse_video_source)
            .transpose()?,
        video_codec: item
            .video_codec
            .as_deref()
            .map(parse_video_codec)
            .transpose()?,
        video_3d: item
            .video_3d
            .map(|video| parse_video_3d(video.as_str()))
            .transpose()?,
        video_modifier: item
            .torrent_content_video_modifier
            .as_deref()
            .map(parse_video_modifier)
            .transpose()?,
        release_group: item.release_group,
        seeders: item.torrent_content.seeders.map(i64::from),
        leechers: item.torrent_content.leechers.map(i64::from),
        dht_seen_count: i64::from(item.dht_seen_count),
        dht_first_seen_at: item.dht_first_seen_at.map(timestamp).transpose()?,
        dht_last_seen_at: item.dht_last_seen_at.map(timestamp).transpose()?,
        published_at: timestamp(item.published_at)?,
        created_at: timestamp(item.torrent_content_created_at)?,
        updated_at: timestamp(item.torrent_content_updated_at)?,
    })
}

fn map_torrent(item: &mut SearchResultItem, include_files: bool) -> Result<Torrent> {
    if !include_files {
        item.refine_files.clear();
    }
    let sources = item
        .torrent_sources
        .iter()
        .map(|source| {
            Ok(TorrentSourceInfo {
                key: source.key.clone(),
                name: source.name.clone(),
                import_id: source.import_id.clone(),
                seeders: source.seeders.map(i64::from),
                leechers: source.leechers.map(i64::from),
                seen_count: i64::from(source.seen_count),
                first_seen_at: timestamp(source.first_seen_at)?,
                last_seen_at: timestamp(source.last_seen_at)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let seeders = item
        .torrent_sources
        .iter()
        .filter_map(|source| source.seeders)
        .max();
    let leechers = item
        .torrent_sources
        .iter()
        .filter_map(|source| source.leechers)
        .max();
    let file_info_hash = item.info_hash.to_string();
    let files = (include_files && !item.refine_files.is_empty()).then(|| {
        std::mem::take(&mut item.refine_files)
            .into_iter()
            .map(|file| {
                let extension = if file.extension.is_empty() {
                    file_extension_from_path(&file.path)
                } else {
                    Some(file.extension.to_lowercase())
                };
                TorrentFile {
                    info_hash: Hash20(file_info_hash.clone()),
                    index: i64::from(file.index),
                    path: file.path,
                    file_type: extension
                        .as_deref()
                        .and_then(parse_file_type_from_extension),
                    extension,
                    size: bounded_i64(file.size),
                    created_at: DateTime(ZERO_DATETIME.to_owned()),
                    updated_at: DateTime(ZERO_DATETIME.to_owned()),
                }
            })
            .collect()
    });
    let file_extensions = file_extensions(&item.torrent);
    let file_types = unique_file_types(&file_extensions);

    Ok(Torrent {
        info_hash: Hash20(item.info_hash.to_string()),
        info_hash_v2: item.info_hash_v2.map(|hash| Hash32(bytes_hex(&hash))),
        meta_version: item.torrent_meta_version.map(i64::from),
        name: item.torrent.name.clone(),
        size: bounded_i64(item.torrent.size),
        has_files_info: matches!(
            item.torrent.files_status,
            bitmagnet_model::FilesStatus::Single | bitmagnet_model::FilesStatus::Multi
        ) || files.is_some(),
        single_file: Some(item.torrent.files_status == bitmagnet_model::FilesStatus::Single),
        extension: item.torrent.extension.clone(),
        files_status: map_files_status(item.torrent.files_status),
        files_count: item.torrent.files_count.map(i64::from),
        file_type: item
            .torrent
            .extension
            .as_deref()
            .and_then(parse_file_type_from_extension),
        file_types: Some(file_types),
        file_extensions,
        files,
        sources,
        seeders: seeders.map(i64::from),
        leechers: leechers.map(i64::from),
        tag_names: item.torrent_tags.clone(),
        magnet_uri: magnet_uri(item),
        created_at: timestamp(item.torrent_created_at)?,
        updated_at: timestamp(item.torrent_updated_at)?,
    })
}

fn map_content(content: &bitmagnet_model::Content, item: &SearchResultItem) -> Result<Content> {
    let original_language = content.original_language.as_ref().map(|id| LanguageInfo {
        id: id.clone(),
        name: language_name(id).unwrap_or(id).to_owned(),
    });
    Ok(Content {
        content_type: map_model_content_type(content.content_type),
        source: content.source.clone(),
        id: content.id.clone(),
        title: content.title.clone(),
        release_date: None,
        release_year: content.release_year.map(|year| Year(year.to_string())),
        adult: None,
        original_language,
        original_title: content.original_title.clone(),
        overview: content.overview.clone(),
        runtime: content.runtime.map(i64::from),
        popularity: content.popularity.map(f64::from),
        vote_average: content.vote_average.map(f64::from),
        vote_count: content.vote_count.map(i64::from),
        attributes: Vec::<ContentAttribute>::new(),
        collections: Vec::<ContentCollection>::new(),
        metadata_source: MetadataSource {
            key: content.source.clone(),
            name: content.source.clone(),
        },
        external_links: Vec::<ExternalLink>::new(),
        created_at: timestamp(
            item.content_created_at
                .unwrap_or(item.torrent_content_created_at),
        )?,
        updated_at: timestamp(
            item.content_updated_at
                .unwrap_or(item.torrent_content_updated_at),
        )?,
    })
}

fn map_aggregations(aggregations: &Aggregations) -> Result<TorrentContentAggregations> {
    Ok(TorrentContentAggregations {
        content_type: map_agg(
            aggregations,
            TorrentContentFacet::ContentType,
            parse_content_type,
            |value, item| ContentTypeAgg {
                value,
                label: item.label.clone(),
                count: bounded_i32(item.count),
                is_estimate: item.is_estimate,
            },
        )?,
        torrent_source: map_agg(
            aggregations,
            TorrentContentFacet::TorrentSource,
            |value| Ok(value.to_owned()),
            |value, item| TorrentSourceAgg {
                value: value.expect("has no unknown"),
                label: item.label.clone(),
                count: bounded_i32(item.count),
                is_estimate: item.is_estimate,
            },
        )?,
        torrent_tag: map_agg(
            aggregations,
            TorrentContentFacet::TorrentTag,
            |value| Ok(value.to_owned()),
            |value, item| TorrentTagAgg {
                value: value.expect("has no unknown"),
                label: item.label.clone(),
                count: bounded_i32(item.count),
                is_estimate: item.is_estimate,
            },
        )?,
        torrent_file_type: map_agg(
            aggregations,
            TorrentContentFacet::FileType,
            parse_file_type,
            |value, item| TorrentFileTypeAgg {
                value: value.expect("file type has no unknown"),
                label: item.label.clone(),
                count: bounded_i32(item.count),
                is_estimate: item.is_estimate,
            },
        )?,
        language: map_agg(
            aggregations,
            TorrentContentFacet::Language,
            parse_language,
            |value, item| LanguageAgg {
                value: value.expect("language has no unknown"),
                label: item.label.clone(),
                count: bounded_i32(item.count),
                is_estimate: item.is_estimate,
            },
        )?,
        genre: map_agg(
            aggregations,
            TorrentContentFacet::ContentGenre,
            |value| Ok(value.to_owned()),
            |value, item| GenreAgg {
                value: value.expect("has no unknown"),
                label: item.label.clone(),
                count: bounded_i32(item.count),
                is_estimate: item.is_estimate,
            },
        )?,
        release_year: map_agg(
            aggregations,
            TorrentContentFacet::ReleaseYear,
            |value| Ok(Year(value.to_owned())),
            |value, item| ReleaseYearAgg {
                value,
                label: item.label.clone(),
                count: bounded_i32(item.count),
                is_estimate: item.is_estimate,
            },
        )?,
        video_resolution: map_agg(
            aggregations,
            TorrentContentFacet::VideoResolution,
            parse_video_resolution,
            |value, item| VideoResolutionAgg {
                value,
                label: item.label.clone(),
                count: bounded_i32(item.count),
                is_estimate: item.is_estimate,
            },
        )?,
        video_source: map_agg(
            aggregations,
            TorrentContentFacet::VideoSource,
            parse_video_source,
            |value, item| VideoSourceAgg {
                value,
                label: item.label.clone(),
                count: bounded_i32(item.count),
                is_estimate: item.is_estimate,
            },
        )?,
    })
}

fn map_agg<T, O>(
    counts: &Aggregations,
    facet: TorrentContentFacet,
    parse: impl Fn(&str) -> Result<T>,
    build: impl Fn(Option<T>, &AggregationItem) -> O,
) -> Result<Option<Vec<O>>> {
    by_label(counts, facet)
        .map(|values| {
            let values = values.into_iter();
            values
                .map(|(value, item)| Ok(build(value.map(&parse).transpose()?, item)))
                .collect()
        })
        .transpose()
}

fn timestamp(moment: UnixMicros) -> Result<DateTime> {
    rfc3339_micros(moment)
        .map(DateTime)
        .ok_or_else(|| Error::new(format!("timestamp {} is out of range", moment.0)))
}

fn parse_hash20(value: &Hash20) -> Result<bitmagnet_model::InfoHash> {
    value
        .0
        .parse()
        .map_err(|error| Error::new(format!("invalid Hash20: {error}")))
}

fn bounded_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn bounded_i32(value: u64) -> i32 {
    i32::try_from(value).unwrap_or(i32::MAX)
}

fn unique_file_types(extensions: &[String]) -> Vec<FileType> {
    let mut seen = BTreeSet::new();
    extensions
        .iter()
        .filter_map(|extension| parse_file_type_from_extension(extension))
        .filter(|file_type| seen.insert(file_type_str(*file_type)))
        .collect()
}

fn map_model_content_type(value: ModelContentType) -> ContentType {
    match value {
        ModelContentType::Movie => ContentType::Movie,
        ModelContentType::TvShow => ContentType::TvShow,
        ModelContentType::Music => ContentType::Music,
        ModelContentType::Ebook => ContentType::Ebook,
        ModelContentType::Comic => ContentType::Comic,
        ModelContentType::Audiobook => ContentType::Audiobook,
        ModelContentType::Game => ContentType::Game,
        ModelContentType::Software => ContentType::Software,
        ModelContentType::Xxx => ContentType::Xxx,
    }
}

fn map_files_status(value: bitmagnet_model::FilesStatus) -> FilesStatus {
    match value {
        bitmagnet_model::FilesStatus::NoInfo => FilesStatus::NoInfo,
        bitmagnet_model::FilesStatus::Single => FilesStatus::Single,
        bitmagnet_model::FilesStatus::Multi => FilesStatus::Multi,
        bitmagnet_model::FilesStatus::OverThreshold => FilesStatus::OverThreshold,
    }
}

fn parse_content_type(value: &str) -> Result<ContentType> {
    match value {
        "movie" => Ok(ContentType::Movie),
        "tv_show" => Ok(ContentType::TvShow),
        "music" => Ok(ContentType::Music),
        "ebook" => Ok(ContentType::Ebook),
        "comic" => Ok(ContentType::Comic),
        "audiobook" => Ok(ContentType::Audiobook),
        "game" => Ok(ContentType::Game),
        "software" => Ok(ContentType::Software),
        "xxx" => Ok(ContentType::Xxx),
        _ => Err(Error::new(format!(
            "invalid content type aggregation: {value}"
        ))),
    }
}

fn parse_file_type(value: &str) -> Result<FileType> {
    match value {
        "archive" => Ok(FileType::Archive),
        "audio" => Ok(FileType::Audio),
        "data" => Ok(FileType::Data),
        "document" => Ok(FileType::Document),
        "image" => Ok(FileType::Image),
        "software" => Ok(FileType::Software),
        "subtitles" => Ok(FileType::Subtitles),
        "video" => Ok(FileType::Video),
        _ => Err(Error::new(format!(
            "invalid file type aggregation: {value}"
        ))),
    }
}

fn parse_language(value: &str) -> Result<Language> {
    all_languages()
        .iter()
        .find_map(|(id, language, _)| (*id == value).then_some(*language))
        .ok_or_else(|| Error::new(format!("invalid language aggregation: {value}")))
}

fn parse_video_resolution(value: &str) -> Result<VideoResolution> {
    match value {
        "V360p" => Ok(VideoResolution::P360),
        "V480p" => Ok(VideoResolution::P480),
        "V540p" => Ok(VideoResolution::P540),
        "V576p" => Ok(VideoResolution::P576),
        "V720p" => Ok(VideoResolution::P720),
        "V1080p" => Ok(VideoResolution::P1080),
        "V1440p" => Ok(VideoResolution::P1440),
        "V2160p" => Ok(VideoResolution::P2160),
        "V4320p" => Ok(VideoResolution::P4320),
        _ => Err(Error::new(format!("invalid video resolution: {value}"))),
    }
}

fn parse_video_source(value: &str) -> Result<VideoSource> {
    match value {
        "CAM" => Ok(VideoSource::Cam),
        "TELESYNC" => Ok(VideoSource::Telesync),
        "TELECINE" => Ok(VideoSource::Telecine),
        "WORKPRINT" => Ok(VideoSource::Workprint),
        "DVD" => Ok(VideoSource::Dvd),
        "TV" => Ok(VideoSource::Tv),
        "WEBDL" => Ok(VideoSource::Webdl),
        "WEBRip" => Ok(VideoSource::Webrip),
        "BluRay" => Ok(VideoSource::Bluray),
        _ => Err(Error::new(format!("invalid video source: {value}"))),
    }
}

fn parse_video_codec(value: &str) -> Result<VideoCodec> {
    match value {
        "H264" => Ok(VideoCodec::H264),
        "x264" => Ok(VideoCodec::X264),
        "x265" => Ok(VideoCodec::X265),
        "XviD" => Ok(VideoCodec::Xvid),
        "DivX" => Ok(VideoCodec::Divx),
        "MPEG2" => Ok(VideoCodec::Mpeg2),
        "MPEG4" => Ok(VideoCodec::Mpeg4),
        _ => Err(Error::new(format!("invalid video codec: {value}"))),
    }
}

fn parse_video_3d(value: &str) -> Result<Video3D> {
    match value {
        "V3D" => Ok(Video3D::Standard),
        "V3DSBS" => Ok(Video3D::SideBySide),
        "V3DOU" => Ok(Video3D::OverUnder),
        _ => Err(Error::new(format!("invalid video 3D value: {value}"))),
    }
}

fn parse_video_modifier(value: &str) -> Result<VideoModifier> {
    match value {
        "REGIONAL" => Ok(VideoModifier::Regional),
        "SCREENER" => Ok(VideoModifier::Screener),
        "RAWHD" => Ok(VideoModifier::Rawhd),
        "BRDISK" => Ok(VideoModifier::Brdisk),
        "REMUX" => Ok(VideoModifier::Remux),
        _ => Err(Error::new(format!("invalid video modifier: {value}"))),
    }
}

pub(super) fn parse_file_type_from_extension(extension: &str) -> Option<FileType> {
    bitmagnet_model::FileType::from_extension(extension).map(|file_type| match file_type {
        bitmagnet_model::FileType::Archive => FileType::Archive,
        bitmagnet_model::FileType::Audio => FileType::Audio,
        bitmagnet_model::FileType::Data => FileType::Data,
        bitmagnet_model::FileType::Document => FileType::Document,
        bitmagnet_model::FileType::Image => FileType::Image,
        bitmagnet_model::FileType::Software => FileType::Software,
        bitmagnet_model::FileType::Subtitles => FileType::Subtitles,
        bitmagnet_model::FileType::Video => FileType::Video,
    })
}

fn content_type_str(value: ContentType) -> &'static str {
    match value {
        ContentType::Audiobook => "audiobook",
        ContentType::Comic => "comic",
        ContentType::Ebook => "ebook",
        ContentType::Game => "game",
        ContentType::Movie => "movie",
        ContentType::Music => "music",
        ContentType::Software => "software",
        ContentType::TvShow => "tv_show",
        ContentType::Xxx => "xxx",
    }
}

fn file_type_str(value: FileType) -> &'static str {
    match value {
        FileType::Archive => "archive",
        FileType::Audio => "audio",
        FileType::Data => "data",
        FileType::Document => "document",
        FileType::Image => "image",
        FileType::Software => "software",
        FileType::Subtitles => "subtitles",
        FileType::Video => "video",
    }
}

fn language_str(value: Language) -> &'static str {
    all_languages()
        .iter()
        .find_map(|(id, language, _)| (*language == value).then_some(*id))
        .expect("all GraphQL language variants are listed")
}

fn language_name(value: &str) -> Option<&'static str> {
    all_languages()
        .iter()
        .find_map(|(id, _, name)| (*id == value).then_some(*name))
}

fn video_resolution_str(value: VideoResolution) -> &'static str {
    match value {
        VideoResolution::P360 => "V360p",
        VideoResolution::P480 => "V480p",
        VideoResolution::P540 => "V540p",
        VideoResolution::P576 => "V576p",
        VideoResolution::P720 => "V720p",
        VideoResolution::P1080 => "V1080p",
        VideoResolution::P1440 => "V1440p",
        VideoResolution::P2160 => "V2160p",
        VideoResolution::P4320 => "V4320p",
    }
}

fn video_source_str(value: VideoSource) -> &'static str {
    match value {
        VideoSource::Cam => "CAM",
        VideoSource::Telesync => "TELESYNC",
        VideoSource::Telecine => "TELECINE",
        VideoSource::Workprint => "WORKPRINT",
        VideoSource::Dvd => "DVD",
        VideoSource::Tv => "TV",
        VideoSource::Webdl => "WEBDL",
        VideoSource::Webrip => "WEBRip",
        VideoSource::Bluray => "BluRay",
    }
}

fn all_languages() -> &'static [(&'static str, Language, &'static str)] {
    &[
        ("af", Language::Af, "Afrikaans"),
        ("ar", Language::Ar, "Arabic"),
        ("az", Language::Az, "Azerbaijani"),
        ("be", Language::Be, "Belarusian"),
        ("bg", Language::Bg, "Bulgarian"),
        ("bs", Language::Bs, "Bosnian"),
        ("ca", Language::Ca, "Catalan"),
        ("ce", Language::Ce, "Chechen"),
        ("co", Language::Co, "Corsican"),
        ("cs", Language::Cs, "Czech"),
        ("cy", Language::Cy, "Welsh"),
        ("da", Language::Da, "Danish"),
        ("de", Language::De, "German"),
        ("el", Language::El, "Greek"),
        ("en", Language::En, "English"),
        ("es", Language::Es, "Spanish"),
        ("et", Language::Et, "Estonian"),
        ("eu", Language::Eu, "Basque"),
        ("fa", Language::Fa, "Persian"),
        ("fi", Language::Fi, "Finnish"),
        ("fr", Language::Fr, "French"),
        ("he", Language::He, "Hebrew"),
        ("hi", Language::Hi, "Hindi"),
        ("hr", Language::Hr, "Croatian"),
        ("hu", Language::Hu, "Hungarian"),
        ("hy", Language::Hy, "Armenian"),
        ("id", Language::Id, "Indonesian"),
        ("is", Language::Is, "Icelandic"),
        ("it", Language::It, "Italian"),
        ("ja", Language::Ja, "Japanese"),
        ("ka", Language::Ka, "Georgian"),
        ("ko", Language::Ko, "Korean"),
        ("ku", Language::Ku, "Kurdish"),
        ("lt", Language::Lt, "Lithuanian"),
        ("lv", Language::Lv, "Latvian"),
        ("mi", Language::Mi, "Maori"),
        ("mk", Language::Mk, "Macedonian"),
        ("ml", Language::Ml, "Malayalam"),
        ("mn", Language::Mn, "Mongolian"),
        ("ms", Language::Ms, "Malay"),
        ("mt", Language::Mt, "Maltese"),
        ("nl", Language::Nl, "Dutch"),
        ("no", Language::No, "Norwegian"),
        ("pl", Language::Pl, "Polish"),
        ("pt", Language::Pt, "Portuguese"),
        ("ro", Language::Ro, "Romanian"),
        ("ru", Language::Ru, "Russian"),
        ("sa", Language::Sa, "Sanskrit"),
        ("sk", Language::Sk, "Slovak"),
        ("sl", Language::Sl, "Slovenian"),
        ("sm", Language::Sm, "Samoan"),
        ("so", Language::So, "Somali"),
        ("sr", Language::Sr, "Serbian"),
        ("sv", Language::Sv, "Swedish"),
        ("ta", Language::Ta, "Tamil"),
        ("th", Language::Th, "Thai"),
        ("tr", Language::Tr, "Turkish"),
        ("uk", Language::Uk, "Ukrainian"),
        ("vi", Language::Vi, "Vietnamese"),
        ("yi", Language::Yi, "Yiddish"),
        ("zh", Language::Zh, "Chinese"),
        ("zu", Language::Zu, "Zulu"),
    ]
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::Mutex;

    use bitmagnet_model::{Content as ModelContent, FilesStatus as ModelFilesStatus};
    use bitmagnet_service::files::{
        FileFacet, FileFacetBucket, FileFacetsResult, PathGroup, SearchFeatures,
    };
    use bitmagnet_service::present::{natural_cmp, query_escape};
    use bitmagnet_service::query::{
        AggregationGroup, TorrentSourceInfo as RuntimeTorrentSourceInfo,
    };
    use bitmagnet_service::{Source, TorrentAnswer, TorrentSearch};

    use super::*;
    use crate::schema::inputs::FileSearchSortInput;

    #[derive(Default)]
    struct MockRuntime {
        /// How many a search finds.
        torrents: u32,
        file_route_served: bool,
        collapse_served: bool,
        typeahead_served: bool,
        suggest_served: bool,
        eligible: bool,
        healthy: bool,
        typeahead_enabled: bool,
        file_route_enabled: bool,
        collapse_enabled: bool,
        features: SearchFeatures,
        file_result: FileRowsResult,
        collapse_groups: Vec<PathGroup>,
        typeahead_result: Vec<String>,
        suggest_result: Vec<String>,
        file_facets_result: FileFacetsResult,
        l2_typeahead_result: Vec<String>,
        file_route_calls: AtomicUsize,
        l2_file_calls: AtomicUsize,
        collapse_calls: AtomicUsize,
        typeahead_calls: AtomicUsize,
        suggest_calls: AtomicUsize,
        l2_typeahead_calls: AtomicUsize,
        captured_torrents: Mutex<Vec<TorrentQuery>>,
        captured_file: Mutex<Vec<FileSearchRequest>>,
        captured_collapse: Mutex<Vec<(Filters, u32, u32)>>,
    }

    #[async_trait::async_trait]
    impl TorrentSearch for MockRuntime {
        async fn search(&self, query: TorrentQuery) -> bitmagnet_service::Result<TorrentAnswer> {
            let end = query.offset + query.limit.rows();
            let result = SearchResult {
                items: (query.offset..end.min(self.torrents))
                    .map(|_| sample_item())
                    .collect(),
                has_next_page: query.has_next_page && self.torrents > end,
                ..SearchResult::default()
            };
            self.captured_torrents.lock().unwrap().push(query);
            Ok(TorrentAnswer {
                result,
                source: Source::PostgreSql { fallback: None },
            })
        }
    }

    #[async_trait::async_trait]
    impl SearchRuntime for MockRuntime {
        async fn collapse_paths(
            &self,
            filters: Filters,
            limit: u32,
            offset: u32,
        ) -> bitmagnet_service::Result<(Vec<PathGroup>, bool)> {
            self.collapse_calls.fetch_add(1, AtomicOrdering::Relaxed);
            self.captured_collapse
                .lock()
                .unwrap()
                .push((filters, limit, offset));
            Ok((self.collapse_groups.clone(), self.collapse_served))
        }

        async fn search_file_rows(
            &self,
            _filters: Filters,
            _limit: u32,
            _offset: u32,
            _sort_by: Vec<FileRowSort>,
        ) -> bitmagnet_service::Result<(FileRowsResult, bool)> {
            self.file_route_calls.fetch_add(1, AtomicOrdering::Relaxed);
            Ok((self.file_result.clone(), self.file_route_served))
        }

        async fn file_search(
            &self,
            request: FileSearchRequest,
        ) -> bitmagnet_service::Result<FileRowsResult> {
            self.l2_file_calls.fetch_add(1, AtomicOrdering::Relaxed);
            self.captured_file.lock().unwrap().push(request);
            Ok(self.file_result.clone())
        }

        async fn file_search_facets(
            &self,
            _request: FileFacetsRequest,
        ) -> bitmagnet_service::Result<FileFacetsResult> {
            Ok(self.file_facets_result.clone())
        }

        async fn path_typeahead(
            &self,
            _prefix: String,
            _limit: u32,
        ) -> bitmagnet_service::Result<(Vec<String>, bool)> {
            self.typeahead_calls.fetch_add(1, AtomicOrdering::Relaxed);
            Ok((self.typeahead_result.clone(), self.typeahead_served))
        }

        async fn suggest(
            &self,
            _prefix: String,
            _limit: u32,
        ) -> bitmagnet_service::Result<(Vec<String>, bool)> {
            self.suggest_calls.fetch_add(1, AtomicOrdering::Relaxed);
            Ok((self.suggest_result.clone(), self.suggest_served))
        }

        async fn file_path_typeahead(
            &self,
            _request: FilePathTypeaheadRequest,
        ) -> bitmagnet_service::Result<Vec<String>> {
            self.l2_typeahead_calls
                .fetch_add(1, AtomicOrdering::Relaxed);
            Ok(self.l2_typeahead_result.clone())
        }

        fn eligible(&self, _query: &str) -> bool {
            self.eligible
        }

        fn healthy(&self) -> bool {
            self.healthy
        }

        fn typeahead_enabled(&self) -> bool {
            self.typeahead_enabled
        }

        fn file_search_route_text_enabled(&self) -> bool {
            self.file_route_enabled
        }

        fn collapse_enabled(&self) -> bool {
            self.collapse_enabled
        }

        fn features(&self) -> SearchFeatures {
            self.features
        }
    }

    /// Reads an input as a request would give it.
    fn parse_input<T: async_graphql::InputType>(value: serde_json::Value) -> T {
        let value = async_graphql::Value::from_json(value).expect("a GraphQL value");
        T::parse(Some(value)).unwrap_or_else(|error| {
            panic!("{}", error.into_server_error(async_graphql::Pos::default()))
        })
    }

    #[test]
    fn a_size_filter_takes_more_than_two_gibibytes() {
        const TWO_GIB: i64 = 1 << 31;
        for size in [TWO_GIB - 1, TWO_GIB, 5_000_000_000_000, i64::MAX] {
            let input = parse_input::<TorrentContentSearchQueryInput>(serde_json::json!({
                "facets": { "sizeRange": { "min": size, "max": size } }
            }));
            assert_eq!(
                torrent_query(&input).unwrap().filter,
                Some(Criteria::SizeRange {
                    min: Some(size),
                    max: Some(size),
                })
            );

            let sizes = serde_json::json!({ "minSize": size, "maxSize": size });
            let files = normalize_file_search_input(parse_input(sizes.clone())).unwrap();
            let facets = normalize_file_facets_input(parse_input(sizes)).unwrap();
            let size = u64::try_from(size).unwrap();
            assert_eq!((files.min_size, files.max_size), (size, size));
            assert_eq!((facets.min_size, facets.max_size), (size, size));
        }
    }

    /// What a mapping could mix up has another value in each place.
    fn sample_item() -> SearchResultItem {
        let info_hash: bitmagnet_model::InfoHash =
            "0123456789abcdef0123456789abcdef01234567".parse().unwrap();
        let mut item = SearchResultItem::for_test(info_hash, "Movie Name", 4_999_999_999);
        item.content_type = Some(ModelContentType::Movie);
        item.published_at = UnixMicros::from_seconds(1_700_000_000);
        item.max_source_seeders = Some(11);
        item.max_source_leechers = Some(2);
        item.files_count = Some(3);
        item.video_resolution = Some(bitmagnet_search_query::VideoResolution::V1080p);
        item.video_codec = Some("x265".into());
        item.release_group = Some("GROUP".into());
        item.release_year = Some(2024);
        item.imdb_id = Some("tt0133093".into());
        item.tmdb_id = Some("603".into());
        item.info_hash_v1 = Some([0x11; 20]);
        item.info_hash_v2 = Some([0x22; 32]);
        item.torrent_content = bitmagnet_model::TorrentContent {
            id: "movie:tmdb:1".into(),
            info_hash,
            content_type: Some(ModelContentType::Movie),
            content_source: Some("tmdb".into()),
            content_id: Some("1".into()),
            languages: vec!["en".into()],
            video_resolution: Some("V1080p".into()),
            video_source: Some("BluRay".into()),
            video_codec: Some("x265".into()),
            release_group: Some("GROUP".into()),
            seeders: Some(9),
            leechers: Some(1),
            published_at: 1_700_000_000,
            size: 4_999_999_999,
            files_count: Some(3),
        };
        item.torrent_content_video_modifier = Some("REMUX".into());
        item.torrent_content_created_at = UnixMicros::from_seconds(1_600_000_000);
        item.torrent_content_updated_at = UnixMicros::from_seconds(1_700_000_001);
        item.torrent = bitmagnet_model::Torrent {
            info_hash,
            name: "Movie Name".into(),
            size: 5_000_000_000,
            private: false,
            files_status: ModelFilesStatus::Multi,
            extension: None,
            files_count: Some(1),
            files_data: None,
            file_extensions: vec!["mkv".into()],
        };
        item.refine_files = vec![bitmagnet_model::BlobFile {
            index: 0,
            path: "Movie.Name.MKV".into(),
            extension: String::new(),
            size: 5_000_000_000,
        }];
        item.torrent_created_at = UnixMicros::from_seconds(1_610_000_000);
        item.torrent_updated_at = UnixMicros::from_seconds(1_710_000_001);
        item.torrent_meta_version = Some(2);
        item.torrent_sources = vec![RuntimeTorrentSourceInfo {
            key: "dht".into(),
            name: "DHT".into(),
            import_id: None,
            seeders: Some(11),
            leechers: Some(2),
            published_at: Some(UnixMicros::from_seconds(1_590_000_000)),
            seen_count: 8,
            first_seen_at: UnixMicros::from_seconds(1_620_000_000),
            last_seen_at: UnixMicros::from_seconds(1_720_000_001),
        }];
        item.torrent_tags = vec!["trusted".into()];
        item.content = Some(ModelContent {
            content_type: ModelContentType::Movie,
            source: "tmdb".into(),
            id: "1".into(),
            title: "Movie".into(),
            release_year: Some(2024),
            original_language: Some("en".into()),
            original_title: None,
            overview: Some("Overview".into()),
            runtime: Some(120),
            popularity: Some(10.0),
            vote_average: Some(8.0),
            vote_count: Some(100),
            release_date: None,
            adult: None,
            created_at: Some(1_500_000_000),
            updated_at: Some(1_500_000_001),
            tsv: Default::default(),
            collections: Vec::new(),
            attributes: Vec::new(),
        });
        item.content_created_at = Some(UnixMicros(1_500_000_000_000_000));
        item.content_updated_at = Some(UnixMicros(1_500_000_001_250_000));
        item.title = "Movie (2024)".into();
        item.dht_seen_count = 7;
        item.dht_first_seen_at = Some(UnixMicros::from_seconds(1_630_000_000));
        item.dht_last_seen_at = Some(UnixMicros::from_seconds(1_730_000_001));
        item.query_string_rank = 0.75;
        item
    }

    #[test]
    fn content_timestamps_come_from_the_content_row() {
        let item = sample_item();
        let mapped = map_search_item(item, false).unwrap();
        let content = mapped.content.expect("sample content is present");

        assert_eq!(content.created_at.0, "2017-07-14T02:40:00Z");
        assert_eq!(content.updated_at.0, "2017-07-14T02:40:01.25Z");
    }

    fn aggregation_group(values: &[(&str, &str)]) -> AggregationGroup {
        AggregationGroup {
            label: "test".into(),
            logic: FacetLogic::Or,
            items: values
                .iter()
                .map(|(value, label)| {
                    (
                        (*value).to_owned(),
                        AggregationItem {
                            label: (*label).to_owned(),
                            count: 1,
                            is_estimate: false,
                        },
                    )
                })
                .collect(),
        }
    }

    #[test]
    fn natural_sort_orders_numeric_labels() {
        let mut values = ["Source 10", "Source 2", "Source 01", "Source 1"];
        values.sort_by(|left, right| natural_cmp(left, right));
        assert_eq!(values, ["Source 1", "Source 01", "Source 2", "Source 10"]);
    }

    #[test]
    fn query_escape_matches_go_form_encoding_shape() {
        assert_eq!(query_escape("a b/c+"), "a+b%2Fc%2B");
    }

    #[test]
    fn extension_normalization_is_bounded_and_stable() {
        assert_eq!(
            normalize_extensions(vec![" .MKV ".into(), "mkv".into(), "SRT".into()]),
            vec!["mkv", "srt"]
        );
    }

    #[test]
    fn an_input_becomes_the_query_that_it_says() {
        let input = parse_input::<TorrentContentSearchQueryInput>(serde_json::json!({
            "queryString": "matrix",
            "orderBy": [{ "field": "relevance", "descending": true }],
            "limit": 200,
            "page": 2,
            "offset": 3,
            "totalCount": true,
            "hasNextPage": true,
            "aggregationBudget": 123.0,
            "infoHashes": ["0123456789abcdef0123456789abcdef01234567"],
            "facets": {
                "publishedAt": "P1Y",
                "sizeRange": { "min": 10, "max": 20 },
                "torrentFileType": { "aggregate": true, "filter": ["video"], "logic": "or" }
            }
        }));
        let info_hash = "0123456789abcdef0123456789abcdef01234567".parse().unwrap();
        assert_eq!(
            torrent_query(&input).unwrap(),
            TorrentQuery {
                text: Some("matrix".into()),
                order: vec![TorrentContentOrder {
                    field: TorrentContentOrderField::Relevance,
                    direction: OrderDirection::Descending,
                }],
                facets: vec![FacetRequest {
                    facet: TorrentContentFacet::FileType,
                    aggregate: true,
                    logic: Some(FacetLogic::Or),
                    filter: ["video".into()].into(),
                }],
                filter: Some(Criteria::And(vec![
                    Criteria::SizeRange {
                        min: Some(10),
                        max: Some(20),
                    },
                    Criteria::PublishedAt("P1Y".into()),
                    Criteria::TorrentContentInfoHashIn(vec![info_hash]),
                ])),
                limit: PageSize::new(200).unwrap(),
                offset: 203,
                total_count: true,
                has_next_page: true,
                aggregation_budget: Some(123.0),
                with_files: false,
            }
        );
    }

    #[test]
    fn a_page_that_no_backend_can_fill_is_refused() {
        let input = parse_input(serde_json::json!({ "limit": 201 }));
        let error = torrent_query(&input).unwrap_err();
        assert_eq!(error.message, "limit 201 is more than 200");
    }

    /// Every small page, also of no rows, which only GraphQL allows.
    #[tokio::test]
    async fn a_page_has_the_rows_that_someone_asks_for() {
        for (torrents, limit) in (0..4).flat_map(|all| (0..4).map(move |limit| (all, limit))) {
            let runtime = MockRuntime {
                torrents,
                ..MockRuntime::default()
            };
            for (page, offset) in (0..4).flat_map(|page| (0..3).map(move |skip| (page, skip))) {
                for has_next_page in [false, true] {
                    let input = parse_input(serde_json::json!({
                        "limit": limit,
                        "page": page,
                        "offset": offset,
                        "hasNextPage": has_next_page,
                    }));
                    let case = format!(
                        "{torrents} torrents: limit {limit}, page {page}, offset {offset}, {has_next_page}"
                    );
                    let answer = search_with_runtime(&runtime, input, false).await.unwrap();
                    let start = page.max(1) * limit - limit + offset;
                    let left = torrents.saturating_sub(start);
                    assert_eq!(answer.items.len(), left.min(limit) as usize, "{case}");
                    let is_next = has_next_page && left > limit;
                    assert_eq!(answer.has_next_page, Some(is_next), "{case}");
                }
            }
        }
    }

    #[test]
    fn omitted_limit_defaults_and_does_not_activate_page_arithmetic() {
        let input = parse_input(serde_json::json!({ "page": 9, "offset": 4 }));
        let expected = TorrentQuery {
            offset: 4,
            ..TorrentQuery::default()
        };
        assert_eq!(torrent_query(&input).unwrap(), expected);
    }

    #[tokio::test]
    async fn a_search_reads_files_only_for_someone_who_selects_them() {
        let runtime = MockRuntime::default();
        for include_files in [false, true] {
            let input = parse_input(serde_json::json!({}));
            search_with_runtime(&runtime, input, include_files)
                .await
                .unwrap();
        }
        let asked = runtime.captured_torrents.lock().unwrap();
        assert_eq!(
            asked
                .iter()
                .map(|query| query.with_files)
                .collect::<Vec<_>>(),
            [false, true]
        );
    }

    #[test]
    fn expanded_item_maps_canonical_id_hybrid_magnet_and_refined_files() {
        let mapped = map_search_item(sample_item(), true).unwrap();
        assert_eq!(mapped.id.as_str(), "movie:tmdb:1");
        assert_eq!(mapped.torrent.size, 5_000_000_000);
        assert_eq!(mapped.torrent.info_hash_v2.as_ref().unwrap().0.len(), 64);
        assert!(mapped.torrent.magnet_uri.contains("xt=urn:btih:"));
        assert!(mapped.torrent.magnet_uri.contains("xt=urn:btmh:1220"));
        let files = mapped.torrent.files.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].extension.as_deref(), Some("mkv"));
        assert_eq!(files[0].size, 5_000_000_000);
        assert_eq!(mapped.languages.unwrap()[0].name, "English");
    }

    /// Go does the same: `gqlmodel.TorrentContent` has the content's own seeders, and
    /// `gqlmodel.Torrent` the most that one of its sources reports.
    #[test]
    fn an_item_and_its_torrent_have_their_own_numbers_and_times() {
        let at = |seconds| timestamp(UnixMicros::from_seconds(seconds)).unwrap().0;
        let item = map_search_item(sample_item(), false).unwrap();
        assert_eq!((item.seeders, item.leechers), (Some(9), Some(1)));
        assert_eq!(item.dht_seen_count, 7);
        assert_eq!(item.dht_first_seen_at.unwrap().0, at(1_630_000_000));
        assert_eq!(item.dht_last_seen_at.unwrap().0, at(1_730_000_001));
        assert_eq!(item.published_at.0, at(1_700_000_000));
        assert_eq!(item.created_at.0, at(1_600_000_000));
        assert_eq!(item.updated_at.0, at(1_700_000_001));

        let torrent = item.torrent;
        assert_eq!((torrent.seeders, torrent.leechers), (Some(11), Some(2)));
        assert_eq!(
            (torrent.size, torrent.files_count),
            (5_000_000_000, Some(1))
        );
        assert_eq!(torrent.created_at.0, at(1_610_000_000));
        assert_eq!(torrent.updated_at.0, at(1_710_000_001));
        let source = &torrent.sources[0];
        assert_eq!(source.seen_count, 8);
        assert_eq!(source.first_seen_at.0, at(1_620_000_000));
        assert_eq!(source.last_seen_at.0, at(1_720_000_001));
    }

    #[test]
    fn a_torrent_that_is_a_file_has_the_extension_of_its_name() {
        let mut item = sample_item();
        item.torrent.files_status = ModelFilesStatus::Single;
        item.torrent.name = "A film.MKV".into();
        item.torrent.file_extensions.clear();
        let torrent = map_search_item(item, false).unwrap().torrent;
        assert_eq!(torrent.file_extensions, ["mkv"]);
        assert!(torrent.file_types.unwrap() == [FileType::Video]);
    }

    #[test]
    fn unselected_files_are_dropped_before_graphql_object_mapping() {
        let mapped = map_search_item(sample_item(), false).unwrap();
        assert!(mapped.torrent.files.is_none());
    }

    #[test]
    fn all_nine_facets_map_with_natural_order_and_null_last() {
        let mut aggregations = Aggregations::new();
        aggregations.insert(
            TorrentContentFacet::ContentType.key().into(),
            aggregation_group(&[("movie", "Movie")]),
        );
        aggregations.insert(
            TorrentContentFacet::TorrentSource.key().into(),
            aggregation_group(&[("s10", "Source 10"), ("s2", "Source 2")]),
        );
        aggregations.insert(
            TorrentContentFacet::TorrentTag.key().into(),
            // Someone can call a tag "null". It is no unknown value.
            aggregation_group(&[("trusted", "trusted"), ("null", "null")]),
        );
        aggregations.insert(
            TorrentContentFacet::FileType.key().into(),
            aggregation_group(&[("video", "Video")]),
        );
        aggregations.insert(
            TorrentContentFacet::Language.key().into(),
            aggregation_group(&[("en", "English")]),
        );
        aggregations.insert(
            TorrentContentFacet::ContentGenre.key().into(),
            aggregation_group(&[("action", "Action")]),
        );
        aggregations.insert(
            TorrentContentFacet::ReleaseYear.key().into(),
            aggregation_group(&[("2024", "2024"), ("null", "Unknown")]),
        );
        aggregations.insert(
            TorrentContentFacet::VideoResolution.key().into(),
            aggregation_group(&[("V1080p", "1080p"), ("null", "Unknown")]),
        );
        aggregations.insert(
            TorrentContentFacet::VideoSource.key().into(),
            aggregation_group(&[("BluRay", "BluRay"), ("null", "Unknown")]),
        );

        let mapped = map_aggregations(&aggregations).unwrap();
        assert!(mapped.content_type.is_some());
        let tags = mapped.torrent_tag.unwrap();
        let tags: Vec<_> = tags.iter().map(|tag| tag.value.as_str()).collect();
        assert_eq!(tags, ["null", "trusted"]);
        assert!(mapped.torrent_file_type.is_some());
        assert!(mapped.language.is_some());
        assert!(mapped.genre.is_some());
        assert_eq!(mapped.torrent_source.unwrap()[0].value, "s2");
        assert!(mapped.release_year.unwrap().last().unwrap().value.is_none());
        assert!(mapped
            .video_resolution
            .unwrap()
            .last()
            .unwrap()
            .value
            .is_none());
        assert!(mapped.video_source.unwrap().last().unwrap().value.is_none());
    }

    #[tokio::test]
    async fn file_search_routes_text_then_falls_back_to_l2() {
        let runtime = MockRuntime {
            eligible: true,
            healthy: true,
            file_route_enabled: true,
            features: SearchFeatures {
                file_search_enabled: true,
                ..SearchFeatures::default()
            },
            ..MockRuntime::default()
        };
        let input = FileSearchInput {
            extensions: Some(vec![".MKV".into()]),
            info_hash: MaybeUndefined::Undefined,
            limit: MaybeUndefined::Value(500),
            max_size: MaybeUndefined::Undefined,
            min_size: MaybeUndefined::Undefined,
            offset: MaybeUndefined::Undefined,
            query: MaybeUndefined::Value(" movie% ".into()),
            sort: None,
            total_count: MaybeUndefined::Value(false),
        };
        file_search_with_runtime(&runtime, input).await.unwrap();
        assert_eq!(runtime.file_route_calls.load(AtomicOrdering::Relaxed), 1);
        assert_eq!(runtime.l2_file_calls.load(AtomicOrdering::Relaxed), 1);
        let request = runtime.captured_file.lock().unwrap();
        assert_eq!(request[0].query, "movie%");
        assert_eq!(request[0].query_like_pattern, "movie\\%");
        assert_eq!(request[0].extensions, vec!["mkv"]);
        assert_eq!(request[0].limit, FILE_SEARCH_MAX_LIMIT);
        assert!(request[0].skip_total_count);
    }

    #[tokio::test]
    async fn routed_only_file_sort_never_leaks_to_l2() {
        let runtime = MockRuntime {
            eligible: true,
            healthy: true,
            file_route_enabled: true,
            features: SearchFeatures {
                file_search_enabled: true,
                ..SearchFeatures::default()
            },
            ..MockRuntime::default()
        };
        let input = FileSearchInput {
            extensions: None,
            info_hash: MaybeUndefined::Undefined,
            limit: MaybeUndefined::Undefined,
            max_size: MaybeUndefined::Undefined,
            min_size: MaybeUndefined::Undefined,
            offset: MaybeUndefined::Undefined,
            query: MaybeUndefined::Value("movie".into()),
            sort: Some(vec![FileSearchSortInput {
                descending: MaybeUndefined::Value(true),
                field: "seeders".into(),
            }]),
            total_count: MaybeUndefined::Undefined,
        };
        let error = file_search_with_runtime(&runtime, input)
            .await
            .err()
            .expect("routed-only sort should reject L2 fallback");
        assert!(error.message.contains("routed text-search path"));
        assert_eq!(runtime.l2_file_calls.load(AtomicOrdering::Relaxed), 0);
    }

    #[tokio::test]
    async fn collapse_clamps_limit_and_has_no_pg_fallback() {
        let runtime = MockRuntime {
            eligible: true,
            healthy: true,
            collapse_enabled: true,
            collapse_served: false,
            ..MockRuntime::default()
        };
        let error = collapse_paths_with_runtime(
            &runtime,
            TorrentContentCollapsePathsInput {
                limit: MaybeUndefined::Value(10_000),
                offset: MaybeUndefined::Value(4),
                query_string: "movie".into(),
            },
        )
        .await
        .err()
        .expect("unserved collapse should be unavailable");
        assert!(error.message.contains("unavailable"));
        let calls = runtime.captured_collapse.lock().unwrap();
        assert_eq!(calls[0].1, PageSize::MOST);
        assert_eq!(calls[0].2, 4);
        assert!(runtime.captured_torrents.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn typeahead_falls_through_suggest_and_composer_to_l2() {
        let runtime = MockRuntime {
            eligible: true,
            healthy: true,
            typeahead_enabled: true,
            features: SearchFeatures {
                file_search_enabled: true,
                file_search_typeahead_rpc_enabled: true,
                ..SearchFeatures::default()
            },
            l2_typeahead_result: vec!["Movies/".into()],
            ..MockRuntime::default()
        };
        let result = path_typeahead_with_runtime(
            &runtime,
            PathTypeaheadInput {
                limit: MaybeUndefined::Value(999),
                prefix: " Movies ".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(result.suggestions, vec!["Movies/"]);
        assert_eq!(runtime.suggest_calls.load(AtomicOrdering::Relaxed), 1);
        assert_eq!(runtime.typeahead_calls.load(AtomicOrdering::Relaxed), 1);
        assert_eq!(runtime.l2_typeahead_calls.load(AtomicOrdering::Relaxed), 1);
    }

    #[test]
    fn file_facet_mapping_skips_unknown_fields() {
        let runtime = MockRuntime {
            features: SearchFeatures {
                file_search_enabled: true,
                file_search_facets_enabled: true,
                ..SearchFeatures::default()
            },
            file_facets_result: FileFacetsResult {
                facets: vec![
                    FileFacet {
                        field: "future".into(),
                        buckets: Vec::new(),
                    },
                    FileFacet {
                        field: "extension".into(),
                        buckets: vec![FileFacetBucket {
                            value: "mkv".into(),
                            count: 2,
                            total_size: 10,
                        }],
                    },
                ],
            },
            ..MockRuntime::default()
        };
        let result =
            tokio::runtime::Runtime::new()
                .unwrap()
                .block_on(file_search_facets_with_runtime(
                    &runtime,
                    FileSearchFacetsInput {
                        extensions: None,
                        facets: None,
                        max_size: MaybeUndefined::Undefined,
                        min_size: MaybeUndefined::Undefined,
                        query: MaybeUndefined::Undefined,
                    },
                ));
        assert_eq!(result.unwrap().facets.len(), 1);
    }
}
