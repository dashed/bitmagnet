//! Live-PostgreSQL differential parity for the Torznab search-query builder.
//!
//! Generate and leave the deterministic database rows in place with the Go
//! integration generator first, then run this ignored test against that same
//! database:
//!
//! ```text
//! POSTGRES_DSN=postgres://... go test -tags integration \
//!   ./internal/parity -run TestGenerateSearchQueryParityFixtures
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test \
//!   -p bitmagnet-search-query --test parity_pg -- --ignored
//! ```

use anyhow::Result;
use bitmagnet_diff::{
    driver::Driver,
    fixture::load_file,
    runner::{run, Options},
};
use bitmagnet_search_query::{Reader, TorznabSearchParams};
use serde_json::Value;
use sqlx::PgPool;
use tokio::runtime::Handle;
use tokio::time::{Duration, Instant};

struct SearchQueryDriver {
    pool: PgPool,
    handle: Handle,
}

impl Driver for SearchQueryDriver {
    fn subsystem(&self) -> &str {
        "searchquery"
    }

    fn run(&self, input: &Value) -> Result<Value> {
        let params: TorznabSearchParams = serde_json::from_value(input.clone())?;
        let query = bitmagnet_search_query::build_query(&params)?;
        let items = self.handle.block_on(async {
            let until = Instant::now() + Duration::from_secs(60);
            let snapshot = Reader::until(&self.pool, until).snapshot().await?;
            query.fetch(snapshot).await
        })?;

        Ok(Value::Array(
            items
                .into_iter()
                .map(|item| {
                    serde_json::json!({
                        "info_hash": item.info_hash.to_string(),
                        "info_hash_v1": item.info_hash_v1.map(|bytes| hex_lower(&bytes)),
                        "info_hash_v2": item.info_hash_v2.map(|bytes| hex_lower(&bytes)),
                        "published_at": item.published_at.seconds(),
                        "seeders": item.max_source_seeders,
                        "leechers": item.max_source_leechers,
                        "release_year": item.release_year,
                        "imdb_id": item.imdb_id,
                        "tmdb_id": item.tmdb_id,
                    })
                })
                .collect(),
        ))
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[test]
#[ignore = "requires Go-seeded live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
fn search_query_parity_via_live_postgres() {
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("BITMAGNET_POSTGRES_DSN");

    let fixtures = load_file(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../testdata/parity/searchquery/torznab_search.jsonl"
    ))
    .expect("load search-query parity corpus");

    let has_non_null_field = |field: &str| {
        fixtures.iter().any(|fixture| {
            fixture.expected.as_array().is_some_and(|rows| {
                rows.iter()
                    .any(|row| row.get(field).is_some_and(|value| !value.is_null()))
            })
        })
    };
    for field in [
        "seeders",
        "leechers",
        "release_year",
        "imdb_id",
        "tmdb_id",
        "info_hash_v1",
        "info_hash_v2",
    ] {
        assert!(
            has_non_null_field(field),
            "search-query parity corpus lacks a non-null {field} value"
        );
    }

    // Driver::run is synchronous. Keep its Handle::block_on calls on this
    // plain test thread, outside an entered Tokio runtime, to avoid nesting.
    let runtime = tokio::runtime::Runtime::new().expect("create Tokio runtime");
    let pool = runtime
        .block_on(PgPool::connect(&dsn))
        .expect("connect to fixture PostgreSQL");
    let driver = SearchQueryDriver {
        pool,
        handle: runtime.handle().clone(),
    };

    let report = run(&fixtures, &driver, Options::default());
    assert!(report.ran >= 15, "corpus too small: {report}");
    assert!(report.ok(), "search-query parity diverged:\n{report}");
}
