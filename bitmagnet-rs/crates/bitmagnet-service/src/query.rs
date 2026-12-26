//! The parameters of a search and the contents of its answer.

pub use bitmagnet_search_query::{
    check_time_frame, AggregationGroup, AggregationItem, Aggregations, Criteria, Episodes,
    FacetLogic, FacetRequest, OrderDirection, SearchResult, SearchResultItem, TorrentContentFacet,
    TorrentContentOrder, TorrentContentOrderField, TorrentSourceInfo,
};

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
