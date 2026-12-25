//! Torrent search: which backend answers, and with what request.

use std::collections::BTreeSet;

use async_trait::async_trait;
use bitmagnet_search_query::{
    file_type_extensions, Criteria, FacetRequest, HydrateOptions, OrderDirection,
    SearchBuildConfig, SearchOptions, SearchResult, TorrentContentFacet, TorrentContentOrder,
    TorrentContentOrderField,
};
use bitmagnet_search_serve::{Filters, Missing, PathAnswer, QueryOptions, Reason, SearchRequest};
use tokio::time::{timeout_at, Instant};

use crate::backends::{Backends, PathRequest};
use crate::times::SearchTimes;

/// Finds torrents.
#[async_trait]
pub trait TorrentSearch: Send + Sync {
    /// Answers one search, within the time limit that the server was started with.
    ///
    /// The path index answers if it can. Otherwise PostgreSQL searches in the time that is left,
    /// and the answer says why. When the index found torrents and there was no turn or no time to
    /// read one of them, the search ends with an error: a second search would only add to the load.
    ///
    /// # Errors
    ///
    /// What the backend that ran reports, and [`Error::TimedOut`] at the limit. No answer is empty
    /// because something failed.
    async fn search(&self, query: TorrentQuery) -> Result<TorrentAnswer>;
}

/// Why a search has no answer.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// This server was started without what it takes.
    #[error("{0} is not configured")]
    NotConfigured(&'static str),
    /// No backend can answer such a query.
    #[error("{0}")]
    Refused(String),
    /// A backend failed.
    #[error("{0}")]
    Unavailable(String),
    /// Others need the memory at the moment. This one was not tried.
    #[error("too many large requests at once")]
    Busy,
    /// The time was over, and there is nothing to show for it. The same search needs as long again,
    /// so only one that asks for less can help.
    #[error("the search reached its time limit")]
    TimedOut,
    /// A row that belongs to a result is missing, and will be the next time too.
    #[error("the database is damaged")]
    Damaged,
}

impl Error {
    /// The same search can work later.
    #[must_use]
    pub const fn is_temporary(&self) -> bool {
        match self {
            Self::Busy | Self::Unavailable(_) => true,
            Self::NotConfigured(_) | Self::Refused(_) | Self::TimedOut | Self::Damaged => false,
        }
    }
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        use sqlx::Error::{ColumnDecode, ColumnNotFound, Decode, TypeNotFound};

        match error {
            // PostgreSQL did answer, and the next time it will say the same.
            ColumnDecode { .. } | ColumnNotFound(_) | Decode(_) | TypeNotFound { .. } => {
                tracing::error!(%error, "a row of the database can't be read");
                Self::Damaged
            }
            error => Self::Unavailable(format!("PostgreSQL failed: {error}")),
        }
    }
}

/// The answer of a search, or why there is none.
pub type Result<T> = std::result::Result<T, Error>;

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
    pub limit: PageSize,
    /// Rows before the page.
    pub offset: u32,
    /// Count all rows.
    pub total_count: bool,
    /// Say whether there is another page.
    pub has_next_page: bool,
    /// Another budget for counting than the server's setting. Only the GraphQL server passes one on,
    /// until it goes (#44).
    pub aggregation_budget: Option<f64>,
    /// Give an item of the path index the files that were read for it.
    pub with_files: bool,
}

/// How many rows a page has, from 1 on. Both backends give as many, so the next page starts where this
/// ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageSize(u32);

impl PageSize {
    /// The most rows of a page.
    pub const MOST: u32 = 200;

    /// Nothing if it is 0, or more than [`Self::MOST`].
    #[must_use]
    pub const fn new(rows: u32) -> Option<Self> {
        if 1 <= rows && rows <= Self::MOST {
            Some(Self(rows))
        } else {
            None
        }
    }

    /// How many rows.
    #[must_use]
    pub const fn rows(self) -> u32 {
        self.0
    }
}

impl Default for PageSize {
    fn default() -> Self {
        Self(10)
    }
}

impl Default for TorrentQuery {
    /// The first ten torrents, without a count.
    fn default() -> Self {
        Self {
            text: None,
            order: Vec::new(),
            facets: Vec::new(),
            filter: None,
            limit: PageSize::default(),
            offset: 0,
            total_count: false,
            has_next_page: false,
            aggregation_budget: None,
            with_files: false,
        }
    }
}

/// What the settings say about every search.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Rules {
    pub(crate) times: SearchTimes,
    /// Which columns PostgreSQL's search uses, and its order by default.
    pub(crate) build: SearchBuildConfig,
    /// How much a count may cost before it is an estimate, in PostgreSQL's cost units.
    pub(crate) aggregation_budget: f64,
}

impl Default for Rules {
    fn default() -> Self {
        Self {
            times: SearchTimes::DEFAULT,
            build: SearchBuildConfig::default(),
            aggregation_budget: 5_000.0,
        }
    }
}

/// What each backend is asked for one [`TorrentQuery`].
#[derive(Debug, Clone)]
struct SearchPlan {
    /// Nothing, if the path index can't answer this query: it has only relevance order, and needs a
    /// text.
    path_index: Option<PathRequest>,
    /// PostgreSQL's own search.
    postgresql: SearchOptions,
}

impl TorrentQuery {
    /// Shapes the request of each backend.
    fn plan(self, rules: Rules) -> SearchPlan {
        let only_relevance = |order: &[TorrentContentOrder]| {
            order
                .iter()
                .all(|order| order.field == TorrentContentOrderField::Relevance)
        };
        let path_index = match &self.text {
            Some(text) if only_relevance(&self.order) => Some(PathRequest {
                filters: Filters {
                    query: text.clone(),
                    extensions: path_extensions(&self.facets),
                    min_size: 0,
                    max_size: 0,
                },
                candidates: self.candidates(),
                limit: self.limit.rows(),
                offset: self.offset,
            }),
            _ => None,
        };

        let mut order = self.order;
        if rules.build.popularity_sort_default
            && self.text.is_some()
            && order.len() == 1
            && only_relevance(&order)
        {
            order = vec![TorrentContentOrder {
                field: TorrentContentOrderField::Seeders,
                direction: OrderDirection::Descending,
            }];
        }
        SearchPlan {
            path_index,
            postgresql: SearchOptions {
                query: self.text,
                filter: self.filter,
                order,
                facets: self.facets,
                limit: Some(self.limit.rows()),
                offset: self.offset,
                total_count: self.total_count,
                has_next_page: self.has_next_page,
                aggregation_budget: self.aggregation_budget.unwrap_or(rules.aggregation_budget),
            },
        }
    }

    /// How PostgreSQL reads the path index's candidates.
    fn candidates(&self) -> QueryOptions {
        let combined = SearchRequest {
            options: SearchOptions {
                filter: self.filter.clone(),
                order: self.order.clone(),
                facets: self.facets.clone(),
                limit: None,
                ..SearchOptions::default()
            },
            hydrate: HydrateOptions {
                files_data: true,
                ..HydrateOptions::default()
            },
        };
        let mut refine = combined.clone();
        for facet in &mut refine.options.facets {
            facet.aggregate = false;
        }
        let mut agg = combined.clone();
        agg.options.order.clear();
        agg.hydrate = HydrateOptions::default();
        QueryOptions {
            combined,
            refine: Some(refine),
            agg,
            retain_refine_files: self.with_files,
        }
    }
}

/// The backend that answered a torrent search, and what its answer can lack.
///
/// The two find other torrents, and in another order. If the backend changes from one page to the
/// next, a torrent can be on both or on neither, so a client has to start again from the first page.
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

/// See [`TorrentSearch::search`].
pub(crate) async fn search(
    backends: &dyn Backends,
    rules: Rules,
    query: TorrentQuery,
) -> Result<TorrentAnswer> {
    let until = rules.times.deadline();
    timeout_at(until, route(backends, query.plan(rules), until))
        .await
        .unwrap_or(Err(Error::TimedOut))
}

async fn route(backends: &dyn Backends, plan: SearchPlan, until: Instant) -> Result<TorrentAnswer> {
    let mut fallback = None;
    if let Some(request) = plan.path_index.filter(|_| backends.asks_path_index()) {
        fallback = match backends.path_index(request).await? {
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
        result: backends.postgresql(plan.postgresql, until).await?,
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

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// Backends that note what they are asked.
    struct Asked {
        /// What the path index answers. It is not there without one.
        index: Option<fn() -> Result<PathAnswer<SearchResult>>>,
        paths: Mutex<Vec<PathRequest>>,
        postgresql: Mutex<Vec<SearchOptions>>,
    }

    impl Asked {
        fn new(index: Option<fn() -> Result<PathAnswer<SearchResult>>>) -> Self {
            Self {
                index,
                paths: Mutex::default(),
                postgresql: Mutex::default(),
            }
        }

        async fn search(&self, query: TorrentQuery) -> Result<TorrentAnswer> {
            search(self, Rules::default(), query).await
        }

        /// How often each backend was asked.
        fn calls(&self) -> (usize, usize) {
            (
                self.paths.lock().unwrap().len(),
                self.postgresql.lock().unwrap().len(),
            )
        }
    }

    #[async_trait]
    impl Backends for Asked {
        fn asks_path_index(&self) -> bool {
            self.index.is_some()
        }

        async fn path_index(&self, request: PathRequest) -> Result<PathAnswer<SearchResult>> {
            self.paths.lock().unwrap().push(request);
            self.index.expect("asked only if it is there")()
        }

        async fn postgresql(
            &self,
            options: SearchOptions,
            _until: Instant,
        ) -> Result<SearchResult> {
            self.postgresql.lock().unwrap().push(options);
            Ok(SearchResult::default())
        }
    }

    fn served() -> Result<PathAnswer<SearchResult>> {
        Ok(PathAnswer::Served {
            result: SearchResult::default(),
            missing: [Missing::Facets].into(),
        })
    }

    fn by(field: TorrentContentOrderField) -> Vec<TorrentContentOrder> {
        vec![TorrentContentOrder {
            field,
            direction: OrderDirection::Descending,
        }]
    }

    fn matrix() -> TorrentQuery {
        TorrentQuery {
            text: Some("matrix".to_owned()),
            order: by(TorrentContentOrderField::Relevance),
            ..TorrentQuery::default()
        }
    }

    #[tokio::test]
    async fn postgresql_stands_in_and_says_so() {
        let failed = Asked::new(Some(|| Ok(PathAnswer::Declined(Reason::IndexFailed))));
        let answer = failed.search(matrix()).await.unwrap();
        assert_eq!(failed.calls(), (1, 1));
        let fallback = Some(Reason::IndexFailed);
        assert_eq!(answer.source, Source::PostgreSql { fallback });

        for index in [None, Some((|| Ok(PathAnswer::Unsuited)) as fn() -> _)] {
            let answer = Asked::new(index).search(matrix()).await.unwrap();
            assert_eq!(answer.source, Source::PostgreSql { fallback: None });
        }
    }

    #[tokio::test]
    async fn an_error_starts_no_second_search() {
        let busy = Asked::new(Some(|| Err(Error::Busy)));
        assert!(matches!(busy.search(matrix()).await, Err(Error::Busy)));
        assert_eq!(busy.calls(), (1, 0));
    }

    #[tokio::test]
    async fn the_path_index_answers_only_by_relevance_and_for_a_text() {
        let index = Asked::new(Some(served));
        let answer = index.search(matrix()).await.unwrap();
        let missing = [Missing::Facets].into();
        assert_eq!(answer.source, Source::PathIndex { missing });
        let unordered = TorrentQuery {
            order: Vec::new(),
            ..matrix()
        };
        index.search(unordered).await.unwrap();
        assert_eq!(index.calls(), (2, 0));

        let by_seeders = TorrentQuery {
            order: by(TorrentContentOrderField::Seeders),
            ..matrix()
        };
        index.search(by_seeders).await.unwrap();
        index.search(TorrentQuery::default()).await.unwrap();
        assert_eq!(index.calls(), (2, 2));
    }

    #[tokio::test]
    async fn files_are_kept_only_if_the_query_wants_them() {
        for with_files in [false, true] {
            let index = Asked::new(Some(served));
            let query = TorrentQuery {
                with_files,
                ..matrix()
            };
            index.search(query).await.unwrap();
            let asked = index.paths.lock().unwrap();
            assert_eq!(asked[0].candidates.retain_refine_files, with_files);
        }
    }

    #[test]
    fn each_backend_gets_the_query_in_its_own_form() {
        let query = TorrentQuery {
            facets: vec![FacetRequest {
                facet: TorrentContentFacet::FileType,
                aggregate: true,
                logic: None,
                filter: ["video".to_owned()].into(),
            }],
            filter: Some(Criteria::PublishedAt("P1Y".to_owned())),
            limit: PageSize::new(PageSize::MOST).unwrap(),
            offset: 1_003,
            total_count: true,
            has_next_page: true,
            aggregation_budget: Some(123.0),
            ..matrix()
        };
        let plan = query.clone().plan(Rules {
            build: SearchBuildConfig {
                file_extensions_jsonb: true,
                popularity_sort_default: true,
            },
            ..Rules::default()
        });

        assert_eq!(
            plan.postgresql,
            SearchOptions {
                query: query.text.clone(),
                filter: query.filter.clone(),
                order: by(TorrentContentOrderField::Seeders),
                facets: query.facets.clone(),
                limit: Some(200),
                offset: 1_003,
                total_count: true,
                has_next_page: true,
                aggregation_budget: 123.0,
            }
        );

        let index = plan.path_index.expect("a text by relevance");
        assert_eq!((index.limit, index.offset), (200, 1_003));
        assert_eq!(index.filters.query, "matrix");
        assert!(index.filters.extensions.contains(&"mkv".to_owned()));

        // PostgreSQL gets the candidates from the index, so it has nothing to look for and no page.
        // It counts facets once, over what is left after the files were read.
        let candidates = SearchOptions {
            filter: query.filter,
            order: query.order,
            facets: query.facets,
            limit: None,
            ..SearchOptions::default()
        };
        let QueryOptions {
            combined,
            refine,
            agg,
            retain_refine_files: _,
        } = index.candidates;
        assert_eq!(combined.options, candidates);
        assert!(combined.hydrate.files_data);
        let refine = refine.expect("has its own");
        assert!(refine.hydrate.files_data);
        assert!(!refine.options.facets[0].aggregate);
        assert_eq!(refine.options.order, candidates.order);
        assert!(!agg.hydrate.files_data);
        assert!(agg.options.facets[0].aggregate);
        assert!(agg.options.order.is_empty());
    }

    #[test]
    fn a_page_is_never_empty_nor_larger_than_both_backends_allow() {
        assert_eq!(PageSize::new(0), None);
        assert_eq!(PageSize::new(1).map(PageSize::rows), Some(1));
        assert_eq!(PageSize::new(200).map(PageSize::rows), Some(200));
        assert_eq!(PageSize::new(201), None);
    }

    #[test]
    fn the_server_says_how_much_a_count_may_cost() {
        let rules = Rules {
            aggregation_budget: 7.0,
            ..Rules::default()
        };
        assert_eq!(matrix().plan(rules).postgresql.aggregation_budget, 7.0);
    }

    #[test]
    fn seeders_replace_relevance_only_where_that_is_the_default() {
        let order = |popularity_sort_default, query: TorrentQuery| {
            let build = SearchBuildConfig {
                popularity_sort_default,
                ..SearchBuildConfig::default()
            };
            let rules = Rules {
                build,
                ..Rules::default()
            };
            query.plan(rules).postgresql.order
        };
        let relevance = by(TorrentContentOrderField::Relevance);
        assert_eq!(order(false, matrix()), relevance);
        assert_eq!(order(true, matrix()), by(TorrentContentOrderField::Seeders));
        let twice = [relevance.clone(), relevance].concat();
        let query = TorrentQuery {
            order: twice.clone(),
            ..matrix()
        };
        assert_eq!(order(true, query), twice);
    }
}
