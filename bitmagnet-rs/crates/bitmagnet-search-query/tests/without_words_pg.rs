//! A text without a word asks for nothing. A search with it finds what it finds without it, as in
//! Go, although PostgreSQL finds nothing for an empty `tsquery`.
//!
//! ```text
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-search-query \
//!   --test without_words_pg -- --ignored
//! ```

use std::collections::BTreeSet;

use bitmagnet_search_query::{
    build_query, search, Criteria, FacetRequest, HydrateOptions, InfoHash, Racer, Reader,
    SearchBuildConfig, SearchOptions, SearchResultItem, TorrentContentFacet, TorrentContentOrder,
    TorznabSearchParams,
};
use sqlx::PgPool;
use tokio::time::{Duration, Instant};

/// `\u{fffd}` is what a server makes of bytes that are no text, such as `%ff` in a URL.
const WITHOUT_WORDS: [&str; 13] = [
    " ", "*", "\"", "\"\"", "-", "!", "()", "|", ".", "&", "??", "\0", "\u{fffd}",
];

/// Newest first.
const NAMES: [&str; 3] = ["nebula one", "nebula two", "galaxy"];

/// One of these tests takes seconds.
fn reader(pool: &PgPool) -> Reader<'_> {
    Reader::until(pool, Instant::now() + Duration::from_secs(60))
}

fn info_hash(torrent: usize) -> InfoHash {
    let mut bytes = [0xf6; 20];
    bytes[19] = torrent as u8;
    InfoHash::from_slice(&bytes).expect("20 bytes")
}

fn ours() -> Criteria {
    Criteria::torrent_content_info_hash_in((0..NAMES.len()).map(info_hash))
}

async fn remove(pool: &PgPool) {
    for torrent in 0..NAMES.len() {
        sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
            .bind(info_hash(torrent).as_bytes().as_slice())
            .execute(pool)
            .await
            .expect("remove a torrent");
    }
}

async fn insert(pool: &PgPool) {
    for (torrent, name) in NAMES.into_iter().enumerate() {
        let hash = info_hash(torrent);
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
             updated_at) VALUES ($1, $2, 1, false, 'single', now(), now())",
        )
        .bind(hash.as_bytes().as_slice())
        .bind(name)
        .execute(pool)
        .await
        .expect("insert a torrent");
        sqlx::query(
            "INSERT INTO torrent_contents (info_hash, content_type, languages, size, tsv, \
             published_at, created_at, updated_at) VALUES ($1, 'movie', '[]', 1, \
             to_tsvector('simple', $2), now() - $3 * interval '1 day', now(), now())",
        )
        .bind(hash.as_bytes().as_slice())
        .bind(name)
        .bind(torrent as i32)
        .execute(pool)
        .await
        .expect("insert its content");
    }
}

/// Which of [`NAMES`] were found, in their order.
fn torrents(items: &[SearchResultItem]) -> Vec<usize> {
    let torrent = |item: &SearchResultItem| usize::from(item.info_hash.as_bytes()[19]);
    items.iter().map(torrent).collect()
}

/// A page of two with everything that a client can ask for: the torrents, how many there are,
/// whether there are more, and how many of them are films.
async fn page(
    pool: &PgPool,
    text: Option<&str>,
    order: Option<TorrentContentOrder>,
) -> (Vec<usize>, u64, bool, u64) {
    let mut options = SearchOptions::new()
        .with_filter(ours())
        .with_order(order)
        .with_facets([FacetRequest {
            facet: TorrentContentFacet::ContentType,
            aggregate: true,
            logic: None,
            filter: BTreeSet::new(),
        }])
        .with_limit(2)
        .with_total_count(true)
        .with_has_next_page(true);
    options.query = text.map(str::to_owned);
    let config = SearchBuildConfig::default();
    let racer = Racer::new(pool.clone(), Duration::ZERO, |_| {});
    let hydrate = HydrateOptions::default();
    let found = search(&racer, reader(pool), &options, &config, hydrate)
        .await
        .expect("search");
    let films = &found.aggregations[TorrentContentFacet::ContentType.key()].items;
    (
        torrents(&found.items),
        found.total_count,
        found.has_next_page,
        films.get("movie").map_or(0, |films| films.count),
    )
}

/// The same for Torznab, which asks only for the torrents.
async fn torznab(pool: &PgPool, text: &str, order: TorrentContentOrder) -> Vec<usize> {
    let params = TorznabSearchParams::new(10)
        .with_query(text)
        .with_filter(ours())
        .with_order(order);
    let query = build_query(&params).expect("build the query");
    let snapshot = reader(pool).snapshot().await;
    let items = query.fetch(snapshot.expect("a snapshot")).await;
    torrents(&items.expect("search"))
}

#[test]
#[ignore = "requires disposable PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
fn a_text_without_a_word_finds_everything() {
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("BITMAGNET_POSTGRES_DSN");
    let runtime = tokio::runtime::Runtime::new().expect("create Tokio runtime");
    runtime.block_on(async {
        let pool = PgPool::connect(&dsn).await.expect("connect");
        remove(&pool).await;
        insert(&pool).await;

        let relevance = TorrentContentOrder::relevance_desc();
        let date = TorrentContentOrder::published_at_desc();
        let everything = (vec![0, 1], 3, true, 3);
        let mut wrong = Vec::new();
        assert_eq!(page(&pool, None, None).await, everything);
        for text in WITHOUT_WORDS {
            if page(&pool, Some(text), None).await != everything {
                wrong.push(format!("{text:?}"));
            }
            // All are equally relevant, so the last key of every order decides: the id.
            if page(&pool, Some(text), Some(relevance)).await != (vec![2, 1], 3, true, 3) {
                wrong.push(format!("{text:?} by relevance"));
            }
            if torznab(&pool, text, relevance).await != [2, 1, 0] {
                wrong.push(format!("{text:?} from Torznab"));
            }
            if torznab(&pool, text, date).await != [0, 1, 2] {
                wrong.push(format!("{text:?} from Torznab, by date"));
            }
        }
        // One word is enough to ask for something.
        for (text, found) in [("* nebula", vec![0, 1]), ("!nebula", vec![2])] {
            if torznab(&pool, text, date).await != found {
                wrong.push(format!("{text:?} from Torznab"));
            }
        }
        remove(&pool).await;
        assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    });
}
