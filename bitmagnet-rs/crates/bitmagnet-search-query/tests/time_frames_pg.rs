//! A torrent is published in the last period or in this one, to the microsecond that PostgreSQL
//! keeps.
//!
//! ```text
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-search-query \
//!   --test time_frames_pg -- --ignored
//! ```

use bitmagnet_search_query::{
    search, Criteria, HydrateOptions, InfoHash, Racer, Reader, SearchBuildConfig, SearchOptions,
};
use sqlx::PgPool;
use tokio::time::{Duration, Instant};

/// The microseconds from the start of a period to the torrents of the test.
const TORRENTS: [i32; 3] = [-1, 0, 1];

fn info_hash(torrent: usize) -> InfoHash {
    let mut bytes = [0xf7; 20];
    bytes[19] = torrent as u8;
    InfoHash::from_slice(&bytes).expect("20 bytes")
}

async fn remove(pool: &PgPool) {
    for torrent in 0..TORRENTS.len() {
        sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
            .bind(info_hash(torrent).as_bytes().as_slice())
            .execute(pool)
            .await
            .expect("remove a torrent");
    }
}

async fn publish(pool: &PgPool, period: &str) {
    for (torrent, after) in TORRENTS.into_iter().enumerate() {
        let hash = info_hash(torrent);
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
             updated_at) VALUES ($1, 'a', 1, false, 'single', now(), now())",
        )
        .bind(hash.as_bytes().as_slice())
        .execute(pool)
        .await
        .expect("insert a torrent");
        sqlx::query(
            "INSERT INTO torrent_contents (info_hash, languages, size, tsv, published_at, \
             created_at, updated_at) VALUES ($1, '[]', 1, '', \
             date_trunc($2, now(), 'UTC') + $3 * interval '1 microsecond', now(), now())",
        )
        .bind(hash.as_bytes().as_slice())
        .bind(period)
        .bind(after)
        .execute(pool)
        .await
        .expect("insert its content");
    }
}

/// Which of [`TORRENTS`] a search for a time frame finds.
async fn found(pool: &PgPool, time_frame: &str) -> Vec<i32> {
    let ours = Criteria::torrent_content_info_hash_in((0..TORRENTS.len()).map(info_hash));
    let time = Criteria::PublishedAt(time_frame.to_owned());
    let result = search(
        &Racer::new(pool.clone(), Duration::ZERO, |_| {}),
        Reader::until(pool, Instant::now() + Duration::from_secs(60)),
        &SearchOptions::new().with_filter(Criteria::And(vec![ours, time])),
        &SearchBuildConfig::default(),
        HydrateOptions::default(),
    )
    .await
    .expect("search");
    let is_found = |torrent: usize| {
        let hash = info_hash(torrent);
        result.items.iter().any(|item| item.info_hash == hash)
    };
    let found = (0..TORRENTS.len()).filter(|torrent| is_found(*torrent));
    found.map(|torrent| TORRENTS[torrent]).collect()
}

async fn today(pool: &PgPool) -> String {
    sqlx::query_scalar("SELECT (now() AT TIME ZONE 'UTC')::date::text")
        .fetch_one(pool)
        .await
        .expect("ask for the date")
}

#[test]
#[ignore = "requires disposable PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
fn periods_meet_in_postgresql() {
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("BITMAGNET_POSTGRES_DSN");
    let runtime = tokio::runtime::Runtime::new().expect("create Tokio runtime");
    runtime.block_on(async {
        let pool = PgPool::connect(&dsn).await.expect("connect");
        for (period, last, this) in [
            ("day", "yesterday", "today"),
            ("week", "last week", "this week"),
            ("month", "last month", "this month"),
            ("year", "last year", "this year"),
        ] {
            let both = loop {
                let day = today(&pool).await;
                remove(&pool).await;
                publish(&pool, period).await;
                let both = (found(&pool, last).await, found(&pool, this).await);
                remove(&pool).await;
                // Otherwise a period may have ended in between.
                if today(&pool).await == day {
                    break both;
                }
            };
            assert_eq!(both, (vec![-1], vec![0, 1]), "{last}, {this}");
        }
    });
}
