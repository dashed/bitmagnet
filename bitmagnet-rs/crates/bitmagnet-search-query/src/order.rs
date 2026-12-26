//! Result ordering for the Torznab and Phase-2 GraphQL search surfaces.
//!
//! Torznab only ever picks two orderings (see `internal/torznab/adapter/
//! search_options.go`): when a free-text query is present it orders by
//! `relevance` (unless the profile sets `DisableOrderByRelevance`, then
//! `published_at`); with no query it inherits the default browse order
//! (`published_at DESC`, single column) from
//! `search.TorrentContentDefaultOption`. Direction is always descending on the
//! served path. GraphQL may select any of the nine fields ported from
//! `internal/database/search/order_torrent_content_enum.go` and
//! `order_torrent_content.go`; their SQL lowering is Lane S S4.
//!
//! [`total_order`] says what each variant sorts by. The columns are those of
//! `internal/database/search/order_torrent_content.go`, and then the row's id,
//! so that no two rows are equal. See `CONTRACT.md` §Ordering.

use serde::{Deserialize, Serialize};

/// Sort direction (Go `search.OrderDirection`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum OrderDirection {
    Ascending,
    #[default]
    Descending,
}

impl OrderDirection {
    /// True for descending (Go `direction == OrderDirectionDescending`).
    pub const fn is_desc(self) -> bool {
        matches!(self, Self::Descending)
    }
}

/// The full `search.TorrentContentOrderBy` field set.
///
/// Ported from `internal/database/search/order_torrent_content_enum.go` and
/// `order_torrent_content.go` `TorrentContentOrderBy.Clauses`. A second column
/// has the direction of the first. The Phase-1 [`crate::build_query`] accepts
/// only relevance and published-at today.
///
/// Whatever the fields, the last column of a search is the row's id. Without an
/// order, a search sorts by `published_at DESC` and the id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentContentOrderField {
    /// `query_string_rank` (`ts_rank_cd(...)`).
    Relevance,
    /// `torrent_contents.published_at`, then `torrent_contents.info_hash` in
    /// the same direction.
    PublishedAt,
    /// `torrent_contents.updated_at`, then `torrent_contents.info_hash` in the
    /// same direction.
    UpdatedAt,
    /// `torrent_contents.size`, then `torrent_contents.info_hash` in the same
    /// direction.
    Size,
    /// `COALESCE(torrent_contents.files_count, 0)`, then
    /// `torrent_contents.info_hash` in the same direction.
    FilesCount,
    /// `coalesce(torrent_contents.seeders, -1)`, then
    /// `torrent_contents.info_hash` in the same direction.
    Seeders,
    /// `coalesce(torrent_contents.leechers, -1)`, then
    /// `torrent_contents.info_hash` in the same direction.
    Leechers,
    /// `torrents.name`; requires the `torrents` join.
    Name,
    /// `torrent_contents.info_hash`. A torrent can have several rows.
    InfoHash,
}

/// A resolved ordering choice: a field plus a direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentContentOrder {
    pub field: TorrentContentOrderField,
    #[serde(default)]
    pub direction: OrderDirection,
}

impl TorrentContentOrder {
    /// `relevance` descending — the Torznab default when a query is present and
    /// the profile has relevance ordering enabled.
    pub const fn relevance_desc() -> Self {
        Self {
            field: TorrentContentOrderField::Relevance,
            direction: OrderDirection::Descending,
        }
    }

    /// `published_at` descending — the Torznab order when a query is present but
    /// the profile sets `DisableOrderByRelevance`.
    pub const fn published_at_desc() -> Self {
        Self {
            field: TorrentContentOrderField::PublishedAt,
            direction: OrderDirection::Descending,
        }
    }
}

/// A column that a search sorts by.
pub(crate) struct OrderColumn {
    pub(crate) expression: String,
    pub(crate) direction: OrderDirection,
}

impl OrderColumn {
    pub(crate) const fn direction_sql(&self) -> &'static str {
        match self.direction {
            OrderDirection::Ascending => "ASC",
            OrderDirection::Descending => "DESC",
        }
    }
}

pub(crate) const PUBLISHED_AT: &str = "torrent_contents.published_at";

/// All that a search with these `orders` sorts by, most important first.
///
/// The last column is the row's id. PostgreSQL gives equal rows in any order,
/// another one after an update, so a page of rows that can be equal repeats
/// some of the page before and leaves out others.
///
/// A search without `orders` gets the newest first, and so the same promise. Go
/// does not sort it, so that PostgreSQL can stop at the first rows that match.
pub(crate) fn total_order(
    orders: &[TorrentContentOrder],
    tsquery: Option<&str>,
) -> Vec<OrderColumn> {
    let mut columns: Vec<OrderColumn> = orders
        .iter()
        .flat_map(|order| order_columns(*order, tsquery))
        .collect();
    if columns.is_empty() {
        columns.push(OrderColumn {
            expression: PUBLISHED_AT.to_owned(),
            direction: OrderDirection::Descending,
        });
    }
    let direction = columns[columns.len() - 1].direction;
    columns.push(OrderColumn {
        expression: "torrent_contents.id".to_owned(),
        direction,
    });
    columns
}

fn order_columns(order: TorrentContentOrder, tsquery: Option<&str>) -> Vec<OrderColumn> {
    let direction = order.direction;
    let primary = match order.field {
        TorrentContentOrderField::Relevance => tsquery.map_or_else(
            // A cast keeps PostgreSQL from interpreting bare `0` as an invalid
            // positional ORDER BY reference.
            || "0::bigint".to_owned(),
            |placeholder| format!("ts_rank_cd(torrent_contents.tsv, {placeholder}::tsquery)"),
        ),
        TorrentContentOrderField::PublishedAt => PUBLISHED_AT.to_owned(),
        TorrentContentOrderField::UpdatedAt => "torrent_contents.updated_at".to_owned(),
        TorrentContentOrderField::Size => "torrent_contents.size".to_owned(),
        TorrentContentOrderField::FilesCount => {
            "COALESCE(torrent_contents.files_count, 0)".to_owned()
        }
        TorrentContentOrderField::Seeders => "coalesce(torrent_contents.seeders, -1)".to_owned(),
        TorrentContentOrderField::Leechers => "coalesce(torrent_contents.leechers, -1)".to_owned(),
        TorrentContentOrderField::Name => "torrents.name".to_owned(),
        TorrentContentOrderField::InfoHash => "torrent_contents.info_hash".to_owned(),
    };
    let mut columns = vec![OrderColumn {
        expression: primary,
        direction,
    }];
    if matches!(
        order.field,
        TorrentContentOrderField::PublishedAt
            | TorrentContentOrderField::UpdatedAt
            | TorrentContentOrderField::Size
            | TorrentContentOrderField::FilesCount
            | TorrentContentOrderField::Seeders
            | TorrentContentOrderField::Leechers
    ) {
        columns.push(OrderColumn {
            expression: "torrent_contents.info_hash".to_owned(),
            direction,
        });
    }
    columns
}
