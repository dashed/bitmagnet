//! Torrent search: which backend answers, and with what request.

use std::collections::BTreeSet;

use bitmagnet_search_query::file_type_extensions;
use tokio::time::{timeout_at, Instant};

use crate::search::{
    Criteria, Error, FacetRequest, Filters, HydrateOptions, Missing, OrderDirection, PathAnswer,
    QueryOptions, Reason, Result, SearchBuildConfig, SearchOptions, SearchRequest, SearchResult,
    SearchRuntime, TorrentContentFacet, TorrentContentOrder, TorrentContentOrderField,
};

/// The page size of a request that names none.
pub const DEFAULT_PAGE_SIZE: u32 = 10;
/// The budget of a request that names none, in PostgreSQL's cost units.
pub const DEFAULT_AGGREGATION_BUDGET: f64 = 5_000.0;
/// The largest page that the path index is asked for.
pub const MAX_PATH_SEARCH_LIMIT: u32 = 200;

/// One torrent search.
#[derive(Debug, Clone, PartialEq)]
pub struct TorrentQuery {
    /// What someone typed, if anything.
    pub text: Option<String>,
    /// By what to order. Relevance needs a `text`.
    pub order: Vec<TorrentContentOrder>,
    /// Which facets to count, and which of their values to keep.
    pub facets: Vec<FacetRequest>,
    /// What else to keep.
    pub filter: Option<Criteria>,
    /// Rows of a page.
    pub limit: u32,
    /// Rows before the page.
    pub offset: u32,
    /// Count all rows.
    pub total_count: bool,
    /// Say whether there is another page.
    pub has_next_page: bool,
    /// How much a count may cost before it is an estimate.
    pub aggregation_budget: f64,
}

/// What each backend is asked for one [`TorrentQuery`].
#[derive(Debug, Clone, PartialEq)]
pub struct SearchPlan {
    /// The path index can answer this query. It has only relevance order, and needs a text.
    pub suits_path_index: bool,
    /// What the path index looks for.
    pub filters: Filters,
    /// PostgreSQL's own search.
    pub pg: SearchRequest,
    /// How PostgreSQL reads the path index's candidates.
    pub composer: QueryOptions,
    /// Rows of a page from the path index.
    pub path_limit: u32,
    /// Rows before the page.
    pub offset: u32,
}

impl TorrentQuery {
    /// Shapes the request of each backend.
    #[must_use]
    pub fn plan(self, build: SearchBuildConfig) -> SearchPlan {
        let only_relevance = |order: &[TorrentContentOrder]| {
            order
                .iter()
                .all(|order| order.field == TorrentContentOrderField::Relevance)
        };
        let suits_path_index = self.text.is_some() && only_relevance(&self.order);

        let mut pg_order = self.order.clone();
        if build.popularity_sort_default
            && self.text.is_some()
            && pg_order.len() == 1
            && only_relevance(&pg_order)
        {
            pg_order = vec![TorrentContentOrder {
                field: TorrentContentOrderField::Seeders,
                direction: OrderDirection::Descending,
            }];
        }

        let filters = Filters {
            query: self.text.clone().unwrap_or_default(),
            extensions: path_extensions(&self.facets),
            min_size: 0,
            max_size: 0,
        };
        let pg = SearchRequest {
            options: SearchOptions {
                query: self.text,
                filter: self.filter.clone(),
                order: pg_order,
                facets: self.facets.clone(),
                limit: Some(self.limit),
                offset: self.offset,
                total_count: self.total_count,
                has_next_page: self.has_next_page,
                aggregation_budget: self.aggregation_budget,
            },
            build,
            hydrate: HydrateOptions {
                torrent: true,
                content: true,
                files_data: false,
            },
        };
        SearchPlan {
            suits_path_index,
            filters,
            pg,
            composer: composer_query_options(self.filter, self.order, self.facets, build),
            path_limit: self.limit.min(MAX_PATH_SEARCH_LIMIT),
            offset: self.offset,
        }
    }
}

/// The backend that answered a torrent search, and what its answer can lack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// The path index, and PostgreSQL for the torrents that it named.
    PathIndex {
        /// What there was no time or no memory for.
        missing: BTreeSet<Missing>,
    },
    /// PostgreSQL alone.
    PostgreSql {
        /// Why the path index did not answer, if this search could have used it. PostgreSQL finds
        /// less: it knows the names of a torrent's files only up to a size limit, and matches
        /// whole words. So an empty page here does not mean that there is nothing.
        fallback: Option<Reason>,
    },
}

/// The answer to one torrent search.
#[derive(Debug, Clone, PartialEq)]
pub struct TorrentAnswer {
    /// The page, the count and the facets.
    pub result: SearchResult,
    /// Where they come from.
    pub source: Source,
}

/// Answers one torrent search, within the runtime's time limit. With `keep_files`, an item from
/// the path index has the files that were read for it.
///
/// The path index answers if it can. Otherwise PostgreSQL searches in the time that is left, and
/// the answer says why. When the index found torrents and there was no turn or no time to read one
/// of them, the search ends with an error: a second search would only add to the load.
///
/// # Errors
///
/// What the backend that ran reports, and [`Error::TimedOut`] at the limit.
pub async fn search_torrents(
    runtime: &dyn SearchRuntime,
    query: TorrentQuery,
    keep_files: bool,
) -> Result<TorrentAnswer> {
    let until = runtime.times().deadline();
    let mut plan = query.plan(runtime.search_build_config());
    plan.composer.retain_refine_files = keep_files;

    timeout_at(until, route(runtime, plan, until))
        .await
        .unwrap_or(Err(Error::TimedOut))
}

async fn route(
    runtime: &dyn SearchRuntime,
    plan: SearchPlan,
    until: Instant,
) -> Result<TorrentAnswer> {
    let mut fallback = None;
    if runtime.typeahead_enabled() && plan.suits_path_index {
        let answer = runtime
            .torrent_content(
                plan.filters,
                plan.composer,
                plan.path_limit,
                plan.offset,
                Vec::new(),
            )
            .await?;
        fallback = match answer {
            PathAnswer::Served { result, missing } => {
                return Ok(TorrentAnswer {
                    result,
                    source: Source::PathIndex { missing },
                });
            }
            PathAnswer::Unsuited => None,
            PathAnswer::Declined(reason) => Some(reason),
        };
    }

    Ok(TorrentAnswer {
        result: runtime.pg_torrent_content(plan.pg, until).await?,
        source: Source::PostgreSql { fallback },
    })
}

/// The extensions of the file types that the query keeps.
fn path_extensions(facets: &[FacetRequest]) -> Vec<String> {
    facets
        .iter()
        .filter(|facet| facet.facet == TorrentContentFacet::FileType)
        .flat_map(|facet| &facet.filter)
        .filter_map(|file_type| file_type.parse().ok())
        .flat_map(file_type_extensions)
        .map(|extension| (*extension).to_owned())
        .collect()
}

fn composer_query_options(
    filter: Option<Criteria>,
    order: Vec<TorrentContentOrder>,
    facets: Vec<FacetRequest>,
    build: SearchBuildConfig,
) -> QueryOptions {
    let base = SearchOptions {
        query: None,
        filter,
        order,
        facets: facets.clone(),
        limit: None,
        offset: 0,
        total_count: false,
        has_next_page: false,
        aggregation_budget: DEFAULT_AGGREGATION_BUDGET,
    };
    let refine_facets = facets
        .iter()
        .cloned()
        .map(|mut facet| {
            facet.aggregate = false;
            facet
        })
        .collect();

    let combined = SearchRequest {
        options: base.clone(),
        build,
        hydrate: HydrateOptions {
            torrent: true,
            content: true,
            files_data: true,
        },
    };
    let mut refine_options = base.clone();
    refine_options.facets = refine_facets;
    let refine = SearchRequest {
        options: refine_options,
        build,
        hydrate: combined.hydrate,
    };
    let mut agg_options = base;
    agg_options.order = Vec::new();
    let agg = SearchRequest {
        options: agg_options,
        build,
        hydrate: HydrateOptions::default(),
    };
    QueryOptions {
        combined,
        refine: Some(refine),
        agg,
        retain_refine_files: false,
    }
}

/// Reads candidates for a request that has no other filter.
#[must_use]
pub fn refine_only_query_options(build: SearchBuildConfig) -> QueryOptions {
    let request = SearchRequest {
        options: SearchOptions {
            limit: None,
            ..SearchOptions::default()
        },
        build,
        hydrate: HydrateOptions {
            torrent: true,
            content: true,
            files_data: true,
        },
    };
    QueryOptions {
        combined: request.clone(),
        refine: Some(request),
        agg: SearchRequest {
            options: SearchOptions {
                limit: None,
                ..SearchOptions::default()
            },
            build,
            hydrate: HydrateOptions::default(),
        },
        retain_refine_files: false,
    }
}
