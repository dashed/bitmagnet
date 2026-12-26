//! What the path index can be asked, and how it is when there is none.

use bitmagnet_proto::v1::SortBy;

use crate::answer::PathAnswer;
use crate::filters::{FileOrder, FilePage, Filters, PathGroups};
use crate::pg::{QueryOptions, SearchResult};

/// The searches that the path index can answer, together with PostgreSQL.
///
/// Each says itself whether it can: [`PathAnswer`] has an answer, or a reason why another backend has
/// to give one. An error is no such reason: [`Error::Busy`](crate::Error::Busy) and
/// [`Error::TimedOut`](crate::Error::TimedOut) say that there is no room for a second search either.
#[async_trait::async_trait]
pub trait SearchServe: Send + Sync {
    /// One page of the torrents that match.
    async fn torrent_content(
        &self,
        filters: Filters,
        options: QueryOptions,
        limit: u32,
        offset: u32,
        sorts: Vec<SortBy>,
    ) -> crate::Result<PathAnswer<SearchResult>>;

    /// One page of the paths that match, each with its torrents.
    async fn path_groups(
        &self,
        filters: Filters,
        options: QueryOptions,
        limit: u32,
        offset: u32,
    ) -> crate::Result<PathAnswer<PathGroups>>;

    /// One page of the files that match. The first `order` counts most, and without any the largest
    /// file comes first.
    async fn files(
        &self,
        filters: Filters,
        options: QueryOptions,
        limit: u32,
        offset: u32,
        order: Vec<FileOrder>,
    ) -> crate::Result<PathAnswer<FilePage>>;

    /// What can come next in a path that starts like this, from the files of torrents.
    async fn path_typeahead(
        &self,
        prefix: String,
        options: QueryOptions,
        limit: u32,
    ) -> crate::Result<PathAnswer<Vec<String>>>;

    /// As [`Self::path_typeahead`], but from the index's own list of prefixes.
    async fn suggest(&self, prefix: String, limit: u32) -> crate::Result<PathAnswer<Vec<String>>>;

    /// Reports whether the UI path-typeahead route is enabled.
    fn typeahead_enabled(&self) -> bool;

    /// Reports whether file-search text should route through L3 and L1 refine.
    fn file_search_route_text_enabled(&self) -> bool;

    /// Reports whether `collapse:path` should route through L3 and L1 refine.
    fn collapse_enabled(&self) -> bool;
}

/// There is no path index, so another backend answers everything.
#[derive(Debug, Clone, Copy, Default)]
pub struct Disabled;

#[async_trait::async_trait]
impl SearchServe for Disabled {
    async fn torrent_content(
        &self,
        _filters: Filters,
        _options: QueryOptions,
        _limit: u32,
        _offset: u32,
        _sorts: Vec<SortBy>,
    ) -> crate::Result<PathAnswer<SearchResult>> {
        Ok(PathAnswer::Unsuited)
    }

    async fn path_groups(
        &self,
        _filters: Filters,
        _options: QueryOptions,
        _limit: u32,
        _offset: u32,
    ) -> crate::Result<PathAnswer<PathGroups>> {
        Ok(PathAnswer::Unsuited)
    }

    async fn files(
        &self,
        _filters: Filters,
        _options: QueryOptions,
        _limit: u32,
        _offset: u32,
        _order: Vec<FileOrder>,
    ) -> crate::Result<PathAnswer<FilePage>> {
        Ok(PathAnswer::Unsuited)
    }

    async fn path_typeahead(
        &self,
        _prefix: String,
        _options: QueryOptions,
        _limit: u32,
    ) -> crate::Result<PathAnswer<Vec<String>>> {
        Ok(PathAnswer::Unsuited)
    }

    async fn suggest(
        &self,
        _prefix: String,
        _limit: u32,
    ) -> crate::Result<PathAnswer<Vec<String>>> {
        Ok(PathAnswer::Unsuited)
    }

    fn typeahead_enabled(&self) -> bool {
        false
    }

    fn file_search_route_text_enabled(&self) -> bool {
        false
    }

    fn collapse_enabled(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn disabled_declines_every_route_and_gate() {
        let disabled = Disabled;

        let torrents = disabled
            .torrent_content(
                Filters::default(),
                QueryOptions::default(),
                10,
                0,
                Vec::new(),
            )
            .await
            .unwrap();
        assert_eq!(torrents, PathAnswer::Unsuited);

        let (filters, options) = (Filters::default(), QueryOptions::default());
        let paths = disabled.path_groups(filters.clone(), options.clone(), 10, 0);
        assert_eq!(paths.await.unwrap(), PathAnswer::Unsuited);
        let files = disabled.files(filters, options.clone(), 10, 0, Vec::new());
        assert!(matches!(files.await.unwrap(), PathAnswer::Unsuited));
        let typeahead = disabled.path_typeahead("abc".to_owned(), options, 10);
        assert_eq!(typeahead.await.unwrap(), PathAnswer::Unsuited);
        let suggestions = disabled.suggest("abc".to_owned(), 10);
        assert_eq!(suggestions.await.unwrap(), PathAnswer::Unsuited);

        assert!(!disabled.typeahead_enabled());
        assert!(!disabled.file_search_route_text_enabled());
        assert!(!disabled.collapse_enabled());
    }
}
