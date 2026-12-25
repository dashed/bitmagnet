//! Phase-2 GraphQL search orchestration.
//!
//! This path is deliberately separate from the frozen Torznab builder. It
//! lowers [`SearchOptions`](crate::SearchOptions) to a lean membership query,
//! hydrates the selected identities in a second query, and then executes the
//! independently budgeted total-count and facet queries.

use crate::facets::{build_base_query, fetch_aggregations, fetch_total_count, BASE_SELECT};
use crate::order::{total_order, OrderDirection, TorrentContentOrder, TorrentContentOrderField};
use crate::query::{
    self, rank_column, Bind, BuildState, CriteriaCtx, HydrateOptions, Result, SearchQuery,
    SearchQueryError,
};
use crate::result::{SearchResult, SearchResultItem};
use crate::{SearchBuildConfig, SearchOptions};
use bitmagnet_db::{Racer, Reader, Statement};
use chrono::{DateTime, Utc};
use tokio::time::Instant;

/// Build the GraphQL torrent-content membership query without executing it.
///
/// The select is intentionally lean: torrent-content identity and the scalar
/// order aliases only. Hydration joins/subqueries and the files blob remain in
/// the id-keyed follow-up query run by [`SearchQuery::fetch_with`]. Every page
/// limit and offset is rendered as a validated integer literal, matching GORM
/// and avoiding PostgreSQL's parameterized-LIMIT plan instability.
pub fn build_search_query(
    options: &SearchOptions,
    config: &SearchBuildConfig,
) -> Result<SearchQuery> {
    Ok(Page::new(options, config, Utc::now())?.query())
}

/// Execute the complete Phase-2 PostgreSQL search contract.
///
/// Relative-time criteria share one `now` across membership, total-count, and
/// facet queries. `has_next_page` uses Go's `limit + 1` over-fetch and removes
/// the sentinel row before returning the hydrated page.
///
/// `rows` finds the page, and may take two statements for it. `reader` is for the
/// numbers, and has the time limit of all of them.
pub async fn search(
    rows: &Racer,
    reader: Reader<'_>,
    options: &SearchOptions,
    config: &SearchBuildConfig,
    hydrate: HydrateOptions,
) -> Result<SearchResult> {
    let now = Utc::now();
    let page = Page::new(options, config, now)?;

    // Go runs items, total count, and aggregations concurrently. Keep that
    // execution shape here: each branch owns an independent pooled connection,
    // while facet database fan-out has its own lower request-local cap.
    let items = async {
        // Go skips doItems for an explicit zero limit unless it needs the
        // one-row next-page probe. Count and aggregation queries still run.
        if options.limit == Some(0) && !options.has_next_page {
            Ok(Vec::new())
        } else {
            page.fetch(rows, reader.limit(), hydrate).await
        }
    };

    let total_count = async {
        if options.total_count {
            fetch_total_count(reader, options, config, now).await
        } else {
            Ok((0, false))
        }
    };

    let (mut items, (total_count, total_count_is_estimate), aggregations) = futures::try_join!(
        items,
        total_count,
        fetch_aggregations(reader, options, config, now),
    )?;

    let has_next_page = options.limit.is_some_and(|limit| {
        options.has_next_page && items.len() > usize::try_from(limit).unwrap_or(usize::MAX)
    });
    if has_next_page {
        // A true next-page result proves `limit` fits in `usize`: `items.len()`
        // already exceeded it on this platform.
        items.truncate(options.limit.unwrap_or_default() as usize);
    }

    Ok(SearchResult {
        total_count,
        total_count_is_estimate,
        has_next_page,
        items,
        aggregations,
    })
}

/// Execute the L3 composer's bounded candidate hydration as one SQL statement.
///
/// This deliberately rejects ordinary search controls. Candidate text has
/// already been evaluated by L3, pagination happens after exact refine, and
/// refined-set aggregation has its own executor. Keeping those preconditions
/// fail-closed prevents this optimized path from silently skipping requested
/// count, page, or facet work.
pub async fn search_candidates(
    reader: Reader<'_>,
    options: &SearchOptions,
    config: &SearchBuildConfig,
    hydrate: HydrateOptions,
) -> Result<SearchResult> {
    validate_candidate_options(options)?;
    let candidates = Page::new(options, config, Utc::now())?.query();
    let items = candidates.fetch_candidates_with(reader, hydrate).await?;
    Ok(SearchResult {
        total_count: 0,
        total_count_is_estimate: false,
        has_next_page: false,
        items,
        aggregations: Default::default(),
    })
}

fn validate_candidate_options(options: &SearchOptions) -> Result<()> {
    let has_query = options
        .query
        .as_ref()
        .is_some_and(|query| !query.is_empty());
    if has_query
        || options.limit.is_some()
        || options.offset != 0
        || options.total_count
        || options.has_next_page
        || options.facets.iter().any(|facet| facet.aggregate)
    {
        return Err(SearchQueryError::InvalidParams(
            "candidate hydration requires no text, page, count, or aggregate facets".to_owned(),
        ));
    }
    Ok(())
}

/// One page of the hits of a search.
///
/// PostgreSQL has two ways to it, and nobody can say beforehand which is faster. It can follow an
/// index that has the order, and stop when the page is full: fast if there are many hits. Or it can
/// collect all hits and sort them: fast if there are few. It guesses how many there are, and where
/// they are. That guess is often wrong: it has numbers only for the most common words, and none for
/// two of them together.
///
/// Both statements are made of the same hits and the same order, so both have the same page.
struct Page {
    /// All of them, in no order, with what the page sorts by as `_order_0` and so on.
    hits: SearchQuery,
    order: String,
    /// Which rows of that order.
    window: String,
    /// Whether PostgreSQL can follow an index to the page. Otherwise it has only the other way.
    can_follow: bool,
}

impl Page {
    fn new(
        options: &SearchOptions,
        config: &SearchBuildConfig,
        now: DateTime<Utc>,
    ) -> Result<Self> {
        let orders = effective_orders(options, config);
        let require_torrents_for_order = orders
            .iter()
            .any(|order| order.field == TorrentContentOrderField::Name);
        let ctx = CriteriaCtx::new(config, now);
        let mut state = BuildState::default();
        let base = build_base_query(
            options,
            &ctx,
            None,
            None,
            require_torrents_for_order,
            &mut state,
        )?;
        let tsquery_placeholder = state
            .binds()
            .iter()
            .position(|bind| matches!(bind, Bind::Tsquery(_)))
            .map(|index| format!("${}", index + 1));

        let columns = total_order(&orders, tsquery_placeholder.as_deref());

        let mut select = "SELECT torrent_contents.info_hash".to_owned();
        for (index, column) in columns.iter().enumerate() {
            select.push_str(&format!(
                ",\n       {} AS _order_{index}",
                column.expression
            ));
        }
        let hits = base.replacen(BASE_SELECT, &format!("{select}\nFROM torrent_contents"), 1);

        let directions = columns
            .iter()
            .enumerate()
            .map(|(index, column)| format!("_order_{index} {}", column.direction_sql()));
        let order = format!("\nORDER BY {}", directions.collect::<Vec<_>>().join(", "));
        let mut window = String::new();
        if let Some(limit) = options.limit {
            let over_fetch = u64::from(options.has_next_page);
            window.push_str(&format!("\nLIMIT {}", u64::from(limit) + over_fetch));
        }
        if options.offset > 0 {
            window.push_str(&format!("\nOFFSET {}", options.offset));
        }

        Ok(Self {
            hits: SearchQuery::new(hits, state.binds().to_vec()),
            order,
            window,
            // There is one for each order but this. Without an order, the newest come first.
            can_follow: orders
                .first()
                .is_none_or(|order| order.field != TorrentContentOrderField::Relevance),
        })
    }

    /// The page, which PostgreSQL finds as it likes.
    fn query(&self) -> SearchQuery {
        let sql = format!("{}{}{}", self.hits.sql(), self.order, self.window);
        SearchQuery::new(sql, self.hits.binds().to_vec())
    }

    async fn fetch(
        &self,
        racer: &Racer,
        until: Instant,
        hydrate: HydrateOptions,
    ) -> Result<Vec<SearchResultItem>> {
        let (rows, snapshot) = match self.statements()? {
            (any_way, Some(all_hits)) => racer.fetch_all(until, any_way, all_hits).await?,
            (only, None) => {
                let snapshot = racer.snapshot(until).await?;
                snapshot.fetch_all(only.query).await?
            }
        };
        query::hydrate(&rows, self.hits.words().is_some(), snapshot, hydrate).await
    }

    /// One statement that PostgreSQL runs as it likes, and one that collects all hits first, if that
    /// can be another way.
    fn statements(&self) -> Result<(Statement<'_>, Option<Statement<'_>>)> {
        let Self {
            hits,
            order,
            window,
            can_follow,
        } = self;
        let words = hits.words();
        let rank = words.as_deref().map(rank_column);
        let rows = hits.rows_sql(rank.as_deref())?;
        let any_way = Statement {
            query: hits.bound(format!("{rows}{order}{window}")),
            without: &[],
        };
        // All reads share one place for a second statement. So a read has none if it can't help.
        if !(can_follow && self.has_conditions()) {
            return Ok((any_way, None));
        }
        // PostgreSQL plans a query with an `OFFSET` by itself. It knows nothing there of the order
        // and the window outside, so it looks for the fastest way to all hits. Of each it takes only
        // the id and what it sorts by: to rank them all as well would take most of the time.
        let ids = hits
            .sql()
            .replacen("torrent_contents.info_hash", "torrent_contents.id", 1);
        let every_row = SearchQuery::new(BASE_SELECT, Vec::new());
        let rows = every_row.rows_sql(rank.as_deref())?;
        let all_hits = format!(
            "WITH page AS (\nSELECT * FROM (\n{ids}\nOFFSET 0) AS hits{order}{window}\n)\n\
             {rows}\nINNER JOIN page USING (id){order}"
        );
        let all_hits = Statement {
            query: hits.bound(all_hits),
            without: match words {
                // There is always an index for them, and the whole table takes longer.
                Some(_) => &["enable_seqscan"],
                None => &[],
            },
        };
        Ok((any_way, Some(all_hits)))
    }

    /// Without one, all torrents are hits, and to collect them all is never faster.
    fn has_conditions(&self) -> bool {
        self.hits.sql().contains("\nWHERE ")
    }
}

/// Reproduce `maps.InsertMap`: first insertion fixes position and a duplicate
/// field replaces only its direction. gqlmodel also drops relevance when no
/// query string exists before populating that map.
fn effective_orders(
    options: &SearchOptions,
    config: &SearchBuildConfig,
) -> Vec<TorrentContentOrder> {
    let has_query = options
        .query
        .as_deref()
        .is_some_and(|query| !query.is_empty());
    let mut orders: Vec<TorrentContentOrder> = Vec::with_capacity(options.order.len());

    for order in options.order.iter().copied() {
        if order.field == TorrentContentOrderField::Relevance && !has_query {
            continue;
        }
        if let Some(existing) = orders
            .iter_mut()
            .find(|existing| existing.field == order.field)
        {
            existing.direction = order.direction;
        } else {
            orders.push(order);
        }
    }

    if config.popularity_sort_default
        && has_query
        && orders.len() == 1
        && orders[0].field == TorrentContentOrderField::Relevance
    {
        return vec![TorrentContentOrder {
            field: TorrentContentOrderField::Seeders,
            direction: OrderDirection::Descending,
        }];
    }

    orders
}

#[cfg(test)]
mod both_ways;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::criteria::Criteria;
    use crate::FacetRequest;

    fn order(field: TorrentContentOrderField, direction: OrderDirection) -> TorrentContentOrder {
        TorrentContentOrder { field, direction }
    }

    #[test]
    fn fields_of_an_order_follow_each_other_and_the_id_is_last() {
        let options = SearchOptions::new()
            .with_query("matrix")
            .with_order([
                order(
                    TorrentContentOrderField::UpdatedAt,
                    OrderDirection::Ascending,
                ),
                order(
                    TorrentContentOrderField::FilesCount,
                    OrderDirection::Descending,
                ),
                order(TorrentContentOrderField::Name, OrderDirection::Ascending),
                order(
                    TorrentContentOrderField::InfoHash,
                    OrderDirection::Descending,
                ),
            ])
            .with_limit(None)
            .with_offset(7);
        let query = build_search_query(&options, &SearchBuildConfig::default()).unwrap();

        assert!(query.sql().starts_with(
            "SELECT torrent_contents.info_hash,\n       torrent_contents.updated_at AS _order_0,\n       torrent_contents.info_hash AS _order_1,\n       COALESCE(torrent_contents.files_count, 0) AS _order_2,\n       torrent_contents.info_hash AS _order_3,\n       torrents.name AS _order_4,\n       torrent_contents.info_hash AS _order_5,\n       torrent_contents.id AS _order_6\nFROM torrent_contents\nINNER JOIN torrents"
        ));
        assert!(query.sql().contains(
            "ORDER BY _order_0 ASC, _order_1 ASC, _order_2 DESC, _order_3 DESC, _order_4 ASC, _order_5 DESC, _order_6 DESC"
        ));
        assert!(!query.sql().contains("\nLIMIT "));
        assert!(query.sql().ends_with("\nOFFSET 7"));
    }

    /// Two torrents can be equal in all that a client can sort by, and a page may end between them.
    #[test]
    fn every_order_ends_with_the_id_in_its_direction() {
        use TorrentContentOrderField::*;

        let ends_with_the_id = |options: &SearchOptions, direction: &str| {
            let query = build_search_query(options, &SearchBuildConfig::default()).unwrap();
            let last = query.sql().matches(" AS _order_").count() - 1;
            let id = format!("torrent_contents.id AS _order_{last}\n");
            let order = format!(", _order_{last} {direction}\nLIMIT 10");
            assert!(query.sql().contains(&id), "{}", query.sql());
            assert!(query.sql().ends_with(&order), "{}", query.sql());
        };

        ends_with_the_id(&SearchOptions::new(), "DESC");
        for field in [
            Relevance,
            PublishedAt,
            UpdatedAt,
            Size,
            FilesCount,
            Seeders,
            Leechers,
            Name,
            InfoHash,
        ] {
            for (direction, sql) in [
                (OrderDirection::Ascending, "ASC"),
                (OrderDirection::Descending, "DESC"),
            ] {
                let options = SearchOptions::new()
                    .with_query("matrix")
                    .with_order([order(field, direction)]);
                ends_with_the_id(&options, sql);
            }
        }
    }

    #[test]
    fn find2_rewrites_only_lone_relevance_with_query() {
        let relevance = order(
            TorrentContentOrderField::Relevance,
            OrderDirection::Ascending,
        );
        let options = SearchOptions::new()
            .with_query("matrix")
            .with_order([relevance]);
        let enabled = SearchBuildConfig {
            popularity_sort_default: true,
            ..SearchBuildConfig::default()
        };
        let query = build_search_query(&options, &enabled).unwrap();
        assert!(query
            .sql()
            .contains("coalesce(torrent_contents.seeders, -1) AS _order_0"));
        assert!(query
            .sql()
            .contains("torrent_contents.info_hash AS _order_1"));
        assert!(query
            .sql()
            .contains("ORDER BY _order_0 DESC, _order_1 DESC, _order_2 DESC"));
        assert!(!query.sql().contains("ts_rank_cd("));

        let disabled = build_search_query(&options, &SearchBuildConfig::default()).unwrap();
        assert!(disabled
            .sql()
            .contains("ts_rank_cd(torrent_contents.tsv, $1::tsquery) AS _order_0"));
        assert!(disabled
            .sql()
            .ends_with("ORDER BY _order_0 ASC, _order_1 ASC\nLIMIT 10"));

        let multi = options.clone().with_order([
            relevance,
            order(TorrentContentOrderField::Size, OrderDirection::Descending),
        ]);
        assert!(build_search_query(&multi, &enabled)
            .unwrap()
            .sql()
            .contains("ts_rank_cd("));
    }

    #[test]
    fn paging_is_literal_and_overfetches_exactly_one() {
        let options = SearchOptions::new()
            .with_limit(Some(u32::MAX))
            .with_offset(9)
            .with_has_next_page(true);
        let query = build_search_query(&options, &SearchBuildConfig::default()).unwrap();
        assert!(query.sql().contains("\nLIMIT 4294967296\nOFFSET 9"));
        assert!(query.binds().is_empty());

        let no_limit = options.with_limit(None);
        let query = build_search_query(&no_limit, &SearchBuildConfig::default()).unwrap();
        assert!(!query.sql().contains("\nLIMIT "));
    }

    #[test]
    fn order_dedup_matches_insert_map_and_relevance_without_query_is_dropped() {
        let options = SearchOptions::new().with_order([
            order(TorrentContentOrderField::Size, OrderDirection::Ascending),
            order(
                TorrentContentOrderField::Relevance,
                OrderDirection::Descending,
            ),
            order(TorrentContentOrderField::Size, OrderDirection::Descending),
        ]);
        let query = build_search_query(&options, &SearchBuildConfig::default()).unwrap();
        assert!(query.sql().contains("torrent_contents.size AS _order_0"));
        assert!(query
            .sql()
            .contains("torrent_contents.info_hash AS _order_1"));
        assert!(query
            .sql()
            .contains("ORDER BY _order_0 DESC, _order_1 DESC, _order_2 DESC"));
        assert!(!query.sql().contains("ts_rank_cd("));
    }

    #[test]
    fn membership_keeps_filter_joins_but_not_hydration_projection() {
        let options = SearchOptions::new()
            .with_filter(Criteria::TorrentTag(vec!["trusted".to_owned()]))
            .with_order([order(
                TorrentContentOrderField::Seeders,
                OrderDirection::Descending,
            )]);
        let query = build_search_query(&options, &SearchBuildConfig::default()).unwrap();
        assert!(query.sql().contains("INNER JOIN torrents"));
        assert!(query.sql().contains("EXISTS (SELECT 1 FROM torrent_tags"));
        assert!(!query.sql().contains("files_data"));
        assert!(!query.sql().contains("LEFT JOIN content"));
        assert!(query.sql().contains("\nLIMIT 10"));
    }

    #[test]
    fn candidate_executor_rejects_ordinary_search_controls() {
        let valid = SearchOptions {
            limit: None,
            ..SearchOptions::new()
        };
        assert!(validate_candidate_options(&valid).is_ok());

        let mut invalid = valid.clone();
        invalid.query = Some("matrix".to_owned());
        assert!(validate_candidate_options(&invalid).is_err());

        let mut invalid = valid.clone();
        invalid.limit = Some(10);
        assert!(validate_candidate_options(&invalid).is_err());

        let mut invalid = valid.clone();
        invalid.offset = 1;
        assert!(validate_candidate_options(&invalid).is_err());

        let mut invalid = valid.clone();
        invalid.total_count = true;
        assert!(validate_candidate_options(&invalid).is_err());

        let mut invalid = valid.clone();
        invalid.has_next_page = true;
        assert!(validate_candidate_options(&invalid).is_err());

        let mut invalid = valid;
        invalid.facets.push(FacetRequest {
            facet: crate::TorrentContentFacet::ContentType,
            aggregate: true,
            logic: None,
            filter: Default::default(),
        });
        assert!(validate_candidate_options(&invalid).is_err());
    }
}
