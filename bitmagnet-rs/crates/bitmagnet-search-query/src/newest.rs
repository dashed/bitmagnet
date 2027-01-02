//! A search that ranks only its newest hits, so that a word in a million torrents doesn't take minutes.
//!
//! To rank a hit, PostgreSQL has to read it, so what counts is how it finds the newest ones. It can read
//! all hits and sort them, which is right for a rare word. Or it can follow the dates and stop at the
//! last hit that it needs, which is right for a frequent one. PostgreSQL guesses how frequent hits are.
//! With several words, or with a filter that goes badly with the word, it can be wrong by a factor of a
//! thousand, and then its choice takes minutes. So it doesn't get to choose: see [`Racer`].

#[cfg(test)]
mod tests;

use std::num::NonZeroU32;

use bitmagnet_db::{Racer, Snapshot, Statement};
use sqlx::postgres::PgRow;
use sqlx::Row as _;
use tokio::time::Instant;

use crate::early_stop::SearchRankingMode;
use crate::order::{total_order, TorrentContentOrder, TorrentContentOrderField};
use crate::params::TorznabSearchParams;
use crate::query::{
    build_query, build_query_by, hydrate, rank_column, HydrateOptions, Result, SearchQuery, Way,
};
use crate::result::SearchResultItem;

/// What [`search_newest`] finds.
#[derive(Debug)]
pub enum NewestPage {
    Items {
        items: Vec<SearchResultItem>,
        /// There are more hits than are ranked, so the older ones are on no page. Not said if `items` is
        /// empty.
        left_out: bool,
    },
    /// The page begins behind the last hit that is ranked, and there are more. An empty page would say
    /// that there are none.
    Behind,
}

/// A page of the best among the newest `ranked` hits. Of hits with one date, those with the last ids are
/// the newest, so all pages of a search are from the same hits, as long as nothing changes.
///
/// If there are no more hits than that, it is the page of [`build_query`]. The same holds for a search
/// that ranks nothing: one without words, or in another order. That one has no second statement.
///
/// # Errors
///
/// As [`crate::SearchQuery::fetch`]. If there is no connection by `until`, this returns
/// [`crate::SearchQueryError::Db`]. A statement that takes too long returns
/// [`crate::SearchQueryError::TimedOut`].
pub async fn search_newest(
    params: &TorznabSearchParams,
    ranked: NonZeroU32,
    racer: &Racer,
    until: Instant,
) -> Result<NewestPage> {
    let Some([all_hits, by_date]) = Newest::both(params, ranked)? else {
        let snapshot = racer.snapshot(until).await?;
        return Ok(NewestPage::Items {
            items: build_query(params)?.fetch(snapshot).await?,
            left_out: false,
        });
    };
    let (rows, snapshot) = racer
        .fetch_all(until, all_hits.statement(), by_date.statement())
        .await?;
    all_hits.page(&rows, snapshot).await
}

/// One of the statements for the best among the newest hits.
struct Newest {
    hits: SearchQuery,
    way: Way,
    sql: String,
    ranked: u32,
    /// The page has places that are ranked. Otherwise the statement only counts.
    is_ranked: bool,
}

impl Newest {
    /// None if the search ranks nothing.
    fn both(params: &TorznabSearchParams, ranked: NonZeroU32) -> Result<Option<[Self; 2]>> {
        if !SearchRankingMode::from_torznab_order(params.order, ranked).allows_newest_cutoff() {
            return Ok(None);
        }
        let Some(order) = params
            .order
            .filter(|order| order.field == TorrentContentOrderField::Relevance)
        else {
            return Ok(None);
        };
        let new = |way| Self::new(params, order, ranked.get(), way);
        let both = [new(Way::AllHits)?, new(Way::ByDate)?];
        let [Some(all_hits), Some(by_date)] = both else {
            return Ok(None);
        };
        Ok(Some([all_hits, by_date]))
    }

    fn new(
        params: &TorznabSearchParams,
        order: TorrentContentOrder,
        ranked: u32,
        way: Way,
    ) -> Result<Option<Self>> {
        // One more, which says whether there are more. The filters are a part of this: a hit that they
        // leave out must not take the place of another one.
        let newest = TorznabSearchParams {
            order: Some(TorrentContentOrder::published_at_desc()),
            limit: ranked.saturating_add(1),
            offset: None,
            ..params.clone()
        };
        let hits = build_query_by(&newest, way)?;
        let Some(words) = hits.words() else {
            return Ok(None);
        };
        let offset = params.offset.unwrap_or_default();
        let is_ranked = offset < u64::from(ranked);
        let sql = if is_ranked {
            let order: Vec<String> = total_order(&[order], Some(&words))
                .iter()
                .map(|column| format!("{} {}", column.expression, column.direction_sql()))
                .collect();
            format!(
                "WITH hits AS MATERIALIZED (
{hits}
), newest AS (
SELECT * FROM hits ORDER BY published_at DESC, id DESC LIMIT {ranked}
)
SELECT id, info_hash, size, content_type, published_at, files_count, video_resolution, video_3d,
       video_codec, release_group, episodes,
       {rank},
       (SELECT count(*) FROM hits) AS hits
FROM newest AS torrent_contents
ORDER BY {order}
LIMIT {limit}
OFFSET {offset}",
                hits = hits.rows_sql(Some("torrent_contents.tsv AS tsv"))?,
                rank = rank_column(&words),
                order = order.join(", "),
                limit = params.limit,
            )
        } else {
            format!("SELECT count(*) AS hits FROM ({}) AS hits", hits.sql())
        };
        Ok(Some(Self {
            hits,
            way,
            sql,
            ranked,
            is_ranked,
        }))
    }

    fn statement(&self) -> Statement<'_> {
        Statement {
            query: self.hits.bound(self.sql.clone()),
            without: match self.way {
                Way::ByDate => &["enable_seqscan"],
                Way::Any | Way::AllHits => &[],
            },
        }
    }

    /// What the rows say, whichever statement they are from.
    async fn page(&self, rows: &[PgRow], snapshot: Snapshot) -> Result<NewestPage> {
        // Without a row, there are no more hits than the offset, or the limit is 0.
        let hits: i64 = rows.first().map_or(Ok(0), |row| row.try_get("hits"))?;
        let left_out = hits > i64::from(self.ranked);
        if self.is_ranked {
            let items = hydrate(rows, true, snapshot, HydrateOptions::default()).await?;
            return Ok(NewestPage::Items { items, left_out });
        }
        snapshot.end().await?;
        Ok(if left_out {
            NewestPage::Behind
        } else {
            NewestPage::Items {
                items: Vec::new(),
                left_out,
            }
        })
    }
}
