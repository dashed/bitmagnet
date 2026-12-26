//! PostgreSQL plans each search for its own words.
//!
//! A word can be in three torrents or in a million, and what is fast for one of them is slow for the
//! other. For a prepared statement that comes again, PostgreSQL soon takes one plan for all values.
//!
//! ```text
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-search-query \
//!   --test plans_pg -- --ignored
//! ```

use bitmagnet_db::Racer;
use bitmagnet_search_query::{
    build_query, search, search_newest, HydrateOptions, Reader, SearchBuildConfig, SearchOptions,
    TorrentContentOrder, TorznabSearchParams,
};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tokio::time::{Duration, Instant};

/// PostgreSQL looks at the plan for all values after the fifth time.
const TIMES: usize = 12;

const REMOVE: &str = "DELETE FROM torrents WHERE name = 'plans_pg nebula'";
/// For a word in so many torrents the plan for all values looks cheaper, as PostgreSQL guesses that a
/// word is in one of 200.
const INSERT: &str = "WITH added AS (
    INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at)
    SELECT substring(sha256(n::text::bytea) FOR 20), 'plans_pg nebula', 1, false, 'single', now(), now()
    FROM generate_series(1, 300) n RETURNING info_hash
)
INSERT INTO torrent_contents
    (info_hash, languages, size, tsv, published_at, created_at, updated_at)
SELECT info_hash, '[]', 1, 'nebula', now(), now(), now() FROM added";

fn reader(pool: &PgPool) -> Reader<'_> {
    Reader::until(pool, limit())
}

fn limit() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

/// The connection, and its statements about words that have a plan for all values.
async fn planned_for_all(pool: &PgPool) -> (i32, Vec<String>) {
    sqlx::query_as(
        "SELECT pg_backend_pid(), ARRAY(SELECT statement FROM pg_prepared_statements \
         WHERE generic_plans > 0 AND statement LIKE '%::tsquery%')",
    )
    // Or it would soon find itself.
    .persistent(false)
    .fetch_one(pool)
    .await
    .expect("ask for the plans")
}

#[test]
#[ignore = "requires disposable PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
fn a_search_is_planned_for_its_words() {
    const KEPT: &str = "SELECT id FROM torrent_contents WHERE tsv @@ $1::tsquery";
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("BITMAGNET_POSTGRES_DSN");
    let runtime = tokio::runtime::Runtime::new().expect("create Tokio runtime");
    runtime.block_on(async {
        // Plans belong to a connection, so there is only one.
        let one = PgPoolOptions::new().max_connections(1);
        let pool = one.connect(&dsn).await.expect("connect");
        for sql in [REMOVE, INSERT, "ANALYZE torrent_contents"] {
            sqlx::query(sql).execute(&pool).await.expect(sql);
        }
        let (connection, _) = planned_for_all(&pool).await;

        let params = TorznabSearchParams::new(10).with_query("nebula");
        let torznab = build_query(&params).expect("build the query");
        let mut best = params.clone();
        best.order = Some(TorrentContentOrder::relevance_desc());
        let mut options = SearchOptions::new().with_limit(10).with_total_count(true);
        options.query = Some("nebula".to_owned());
        let config = SearchBuildConfig::default();
        // With one connection there is no second statement.
        let racer = Racer::new(pool.clone(), Duration::from_secs(1), |_| {});
        for _ in 0..TIMES {
            let snapshot = reader(&pool).snapshot().await.expect("a snapshot");
            torznab.fetch(snapshot).await.expect("search");
            // The page, and behind the hits that are ranked, their number.
            for offset in [0, 100] {
                best.offset = Some(offset);
                let ranked = 100.try_into().expect("not zero");
                search_newest(&best, ranked, &racer, limit())
                    .await
                    .expect("search");
            }
            let hydrate = HydrateOptions::default();
            search(&racer, reader(&pool), &options, &config, hydrate)
                .await
                .expect("search");
        }
        let after_searches = planned_for_all(&pool).await;

        // A statement that is kept gets such a plan here, so the check can see one.
        for _ in 0..TIMES {
            let kept = sqlx::query(KEPT).bind("nebula").fetch_all(&pool).await;
            kept.expect("search");
        }
        let kept = vec![KEPT.to_owned()];
        let after_kept = planned_for_all(&pool).await;
        sqlx::query(REMOVE).execute(&pool).await.expect(REMOVE);
        assert_eq!(after_searches, (connection, Vec::new()));
        assert_eq!(after_kept, (connection, kept));
    });
}
