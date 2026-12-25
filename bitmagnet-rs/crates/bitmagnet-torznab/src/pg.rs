//! PostgreSQL composition for the Torznab adapter.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use bitmagnet_db::{PgPool, Reader};
use bitmagnet_search_query::{SearchQueryError, SearchResultItem, TorznabSearchParams};
use tokio::time::Instant;

use crate::config::Config;
use crate::service::{router, SearchClient};

struct PgSearchClient {
    pool: PgPool,
    time_limit: Duration,
}

#[async_trait]
impl SearchClient for PgSearchClient {
    async fn search(
        &self,
        params: TorznabSearchParams,
    ) -> Result<Vec<SearchResultItem>, SearchQueryError> {
        let query = bitmagnet_search_query::build_query(&params)?;
        let snapshot = Reader::until(&self.pool, Instant::now() + self.time_limit)
            .snapshot()
            .await?;
        query.fetch(snapshot).await
    }
}

/// Builds the production Torznab router over a caller-owned PostgreSQL pool.
///
/// A search that takes longer than `time_limit`, with the wait for a connection, is answered with an
/// error, and its query ends in PostgreSQL too.
///
/// Construction starts no task and performs no query. The caller remains
/// responsible for exact schema admission and for closing the pool after the
/// HTTP server stops.
pub fn pg_router(config: Config, pool: PgPool, time_limit: Duration) -> Router {
    router(config, Arc::new(PgSearchClient { pool, time_limit }))
}
