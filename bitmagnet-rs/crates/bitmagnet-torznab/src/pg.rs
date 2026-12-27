//! PostgreSQL composition for the Torznab adapter.

use std::num::NonZeroU32;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use bitmagnet_common::metrics::{register_computed_counters, register_int_counter};
use bitmagnet_db::{PgPool, Racer, SecondEnds};
use bitmagnet_search_query::{search_newest, NewestPage, SearchQueryError, TorznabSearchParams};
use prometheus::IntCounter;
use tokio::time::Instant;
use tracing::info;

use crate::config::Config;
use crate::service::{router, SearchClient};

/// What one search may take of the database.
#[derive(Debug, Clone, Copy)]
pub struct SearchLimits {
    /// Until the answer, with the wait for a connection. After it the answer is an error, and the query
    /// ends in PostgreSQL too.
    pub time: Duration,
    /// A search for words lists the best among so many of the newest hits, and leaves out older ones.
    pub ranked: NonZeroU32,
    /// If PostgreSQL has not found those hits after this time, it looks for them in another way too, and
    /// the first answer counts.
    pub second_after: Duration,
}

impl SearchLimits {
    pub const RANKED: NonZeroU32 = NonZeroU32::new(10_000).expect("not zero");
    const SECOND_AFTER: Duration = Duration::from_millis(500);

    pub const fn within(time: Duration) -> Self {
        Self {
            time,
            ranked: Self::RANKED,
            second_after: Self::SECOND_AFTER,
        }
    }
}

static LEFT_OUT: LazyLock<IntCounter> = LazyLock::new(|| {
    register_int_counter(
        "torznab_searches_with_hits_left_out_total",
        "Torznab searches with more hits than are ranked, so that the older ones were left out.",
    )
});

static SECOND: SecondEnds = SecondEnds::new();

static SHOW_SECOND: LazyLock<()> = LazyLock::new(|| {
    register_computed_counters(
        "torznab_slow_searches_total",
        "Torznab searches whose first statement took long, by what became of the second one.",
        ["second"],
        || SECOND.each(),
    );
});

struct PgSearchClient {
    racer: Racer,
    limits: SearchLimits,
}

#[async_trait]
impl SearchClient for PgSearchClient {
    async fn search(&self, params: TorznabSearchParams) -> Result<NewestPage, SearchQueryError> {
        let SearchLimits { time, ranked, .. } = self.limits;
        let page = search_newest(&params, ranked, &self.racer, Instant::now() + time).await?;
        if !matches!(
            page,
            NewestPage::Items {
                left_out: false,
                ..
            }
        ) {
            LEFT_OUT.inc();
            // Without the words, which are nobody else's business.
            info!(
                ranked,
                offset = params.offset.unwrap_or_default(),
                limit = params.limit,
                "a search has more hits than are ranked, and leaves out the older ones"
            );
        }
        Ok(page)
    }
}

/// Builds the production Torznab router over a caller-owned PostgreSQL pool.
///
/// Construction starts no task and performs no query. The caller remains
/// responsible for exact schema admission and for closing the pool after the
/// HTTP server stops.
pub fn pg_router(config: Config, pool: PgPool, limits: SearchLimits) -> Router {
    // Or the metric would be missing until the first one.
    LazyLock::force(&LEFT_OUT);
    LazyLock::force(&SHOW_SECOND);
    let racer = Racer::new(pool, limits.second_after, |end| SECOND.count(end));
    router(config, Arc::new(PgSearchClient { racer, limits }))
}
