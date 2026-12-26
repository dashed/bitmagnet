//! The two backends of a search. No transport can reach one of them by itself.

use std::sync::Arc;

use async_trait::async_trait;
use bitmagnet_db::{PgPool, Racer};
use bitmagnet_search_query::{
    search, HydrateOptions, Reader, SearchBuildConfig, SearchOptions, SearchQueryError,
    SearchResult,
};
use bitmagnet_search_serve::{Filters, PathAnswer, QueryOptions, SearchServe};
use tokio::time::Instant;

use crate::torrents::{Error, Result};

/// What the path index is asked for one page of torrents.
#[derive(Debug, Clone)]
pub(crate) struct PathRequest {
    /// What it looks for.
    pub(crate) filters: Filters,
    /// How PostgreSQL reads the candidates.
    pub(crate) candidates: QueryOptions,
    /// Rows of the page.
    pub(crate) limit: u32,
    /// Rows before the page.
    pub(crate) offset: u32,
}

/// What a search asks its backends. Tests and the driver put something else in their place.
#[async_trait]
pub(crate) trait Backends: Send + Sync {
    /// Torrent searches may ask the path index.
    fn asks_path_index(&self) -> bool;

    /// The path index's page, read from PostgreSQL. The index has a time limit of its own.
    async fn path_index(&self, request: PathRequest) -> Result<PathAnswer<SearchResult>>;

    /// PostgreSQL's own search, which ends at `until` at the latest.
    async fn postgresql(&self, options: SearchOptions, until: Instant) -> Result<SearchResult>;
}

/// The real ones.
pub(crate) struct Connections {
    pub(crate) pool: PgPool,
    /// Only for [`Backends::postgresql`].
    pub(crate) pages: Racer,
    pub(crate) build: SearchBuildConfig,
    pub(crate) paths: Arc<dyn SearchServe>,
}

#[async_trait]
impl Backends for Connections {
    fn asks_path_index(&self) -> bool {
        self.paths.typeahead_enabled()
    }

    async fn path_index(&self, request: PathRequest) -> Result<PathAnswer<SearchResult>> {
        let PathRequest {
            filters,
            candidates,
            limit,
            offset,
        } = request;
        Ok(self
            .paths
            .torrent_content(filters, candidates, limit, offset, Vec::new())
            .await?)
    }

    async fn postgresql(&self, options: SearchOptions, until: Instant) -> Result<SearchResult> {
        let reader = Reader::until(&self.pool, until);
        let hydrate = HydrateOptions::default();
        Ok(search(&self.pages, reader, &options, &self.build, hydrate).await?)
    }
}

impl From<SearchQueryError> for Error {
    fn from(error: SearchQueryError) -> Self {
        match error {
            SearchQueryError::TimedOut => Self::TimedOut,
            SearchQueryError::Incomplete => Self::Damaged,
            SearchQueryError::InvalidParams(_) => {
                Self::Refused(format!("Lane-S search failed: {error}"))
            }
            SearchQueryError::Db(error) => error.into(),
        }
    }
}

impl From<bitmagnet_search_serve::Error> for Error {
    fn from(error: bitmagnet_search_serve::Error) -> Self {
        match error {
            bitmagnet_search_serve::Error::Busy => Self::Busy,
            bitmagnet_search_serve::Error::TimedOut => Self::TimedOut,
            error => Self::Unavailable(error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use bitmagnet_search_serve::Error as Index;

    use super::*;

    #[test]
    fn a_search_without_a_connection_can_be_tried_again() {
        use bitmagnet_db::BoundedError;

        for error in [
            Error::from(SearchQueryError::from(BoundedError::NoConnection)),
            Error::from(Index::from(SearchQueryError::from(
                BoundedError::NoConnection,
            ))),
        ] {
            assert!(matches!(error, Error::Unavailable(_)), "{error:?}");
            assert!(error.is_temporary());
        }
    }

    #[test]
    fn an_error_says_whether_to_try_again() {
        let boom = || "boom".to_owned();
        for (error, expected, is_temporary) in [
            (Index::Busy.into(), "too many large requests at once", true),
            (Index::Other(boom()).into(), "boom", true),
            (
                Index::TimedOut.into(),
                "the search reached its time limit",
                false,
            ),
            (
                SearchQueryError::TimedOut.into(),
                "the search reached its time limit",
                false,
            ),
            (
                SearchQueryError::Incomplete.into(),
                "the database is damaged",
                false,
            ),
            (
                SearchQueryError::InvalidParams(boom()).into(),
                "Lane-S search failed: invalid search params: boom",
                false,
            ),
            (
                SearchQueryError::Db(sqlx::Error::PoolClosed).into(),
                "PostgreSQL failed: attempted to acquire a connection on a closed pool",
                true,
            ),
            (
                SearchQueryError::Db(sqlx::Error::ColumnNotFound(boom())).into(),
                "the database is damaged",
                false,
            ),
        ] {
            let error: Error = error;
            assert_eq!(error.to_string(), expected);
            assert_eq!(error.is_temporary(), is_temporary, "{error}");
        }
    }
}
