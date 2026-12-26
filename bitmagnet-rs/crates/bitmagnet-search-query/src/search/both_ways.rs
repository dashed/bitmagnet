//! Each page of a search has the same rows on both ways to it, and it is up to PostgreSQL which one is
//! faster.
//!
//! The rows are found and sorted here as well, without PostgreSQL. So it would also be seen if both
//! ways were wrong together.
//!
//! ```text
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-search-query \
//!   --lib both_ways -- --ignored
//! ```

use std::cmp::Ordering;
use std::collections::HashMap;
use std::time::Duration;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_model::{ContentType, InfoHash};
use sqlx::postgres::PgPoolOptions;
use sqlx::{AssertSqlSafe, PgPool, Row as _};
use tokio::runtime::Runtime;

use super::*;
use crate::{Criteria, FacetRequest, TorrentContentFacet};
use TorrentContentOrderField::*;

const WORDS: [&str; 2] = ["bothwaysone", "bothwaystwo"];
/// These torrents, and no others.
const NAMES: [&str; 2] = ["both_ways a", "both_ways b"];
const SHARP: &str = "V1080p";

/// A row of a torrent. Its values are few, so that many rows are equal in what they are sorted by.
#[derive(Debug, Clone, PartialEq)]
struct Row {
    /// Which of [`NAMES`].
    name: usize,
    published_at: i32,
    updated_at: i32,
    size: i64,
    files_count: Option<i32>,
    seeders: Option<i32>,
    leechers: Option<i32>,
    /// How often it has each of [`WORDS`].
    words: [i32; 2],
    is_film: bool,
    is_sharp: bool,
    /// There is a second row for the same torrent, of another type.
    has_twin: bool,
}

#[derive(Debug, Clone, PartialEq)]
struct Case {
    rows: Vec<Row>,
    /// So many of [`WORDS`] a hit must have.
    words: usize,
    only_films: bool,
    /// As a facet, and not as a filter.
    only_sharp: bool,
    order: Vec<(TorrentContentOrderField, OrderDirection)>,
    limit: u32,
    has_next_page: bool,
}

fn row(g: &mut Source) -> Row {
    let few = gens::int(0..=2i32);
    let or_nothing = |number: i32| (number > 0).then(|| number - 1);
    Row {
        name: g.draw(&gens::int(0..=1usize)),
        published_at: g.draw(&few),
        updated_at: g.draw(&few),
        size: g.draw(&few).into(),
        files_count: or_nothing(g.draw(&few)),
        seeders: or_nothing(g.draw(&few)),
        leechers: or_nothing(g.draw(&few)),
        words: [g.draw(&few), g.draw(&few)],
        is_film: g.draw(&gens::int(0..=2u32)) > 0,
        is_sharp: g.draw(&gens::int(0..=2u32)) > 0,
        has_twin: g.draw(&gens::int(0..=3u32)) == 0,
    }
}

fn case(g: &mut Source) -> Case {
    let field = gens::pick_from(vec![
        PublishedAt,
        UpdatedAt,
        Size,
        FilesCount,
        Seeders,
        Leechers,
        Name,
        InfoHash,
        // Only this one needs words to mean anything, and only as the first one it changes what is run.
        Relevance,
        Relevance,
        Relevance,
    ]);
    let direction = gens::pick_from(vec![OrderDirection::Descending, OrderDirection::Ascending]);
    let rows = g.draw(&gens::int(0..=14usize));
    Case {
        rows: (0..rows).map(|_| row(g)).collect(),
        words: g.draw(&gens::int(0..=2usize)),
        only_films: g.draw(&gens::bool()),
        only_sharp: g.draw(&gens::bool()),
        order: g.draw(&gens::vec((field, direction)).len(0..=2)),
        limit: g.draw(&gens::int(1..=4u32)),
        has_next_page: g.draw(&gens::bool()),
    }
}

/// A row as the search knows it, with the values that it is sorted by.
#[derive(Debug, Clone)]
struct Stored {
    row: Row,
    info_hash: InfoHash,
    is_twin: bool,
    /// For all words of the search, as PostgreSQL ranks this row by itself.
    rank: f32,
}

impl Stored {
    fn compare(&self, other: &Self, field: TorrentContentOrderField) -> Ordering {
        let hash = self.info_hash.as_bytes().cmp(other.info_hash.as_bytes());
        let (a, b) = (&self.row, &other.row);
        match field {
            Relevance => self.rank.total_cmp(&other.rank),
            PublishedAt => a.published_at.cmp(&b.published_at).then(hash),
            UpdatedAt => a.updated_at.cmp(&b.updated_at).then(hash),
            Size => a.size.cmp(&b.size).then(hash),
            FilesCount => (a.files_count.unwrap_or(0))
                .cmp(&b.files_count.unwrap_or(0))
                .then(hash),
            Seeders => (a.seeders.unwrap_or(-1))
                .cmp(&b.seeders.unwrap_or(-1))
                .then(hash),
            Leechers => (a.leechers.unwrap_or(-1))
                .cmp(&b.leechers.unwrap_or(-1))
                .then(hash),
            Name => a.name.cmp(&b.name),
            InfoHash => hash,
        }
    }

    /// A row's id begins with the hash, and then has its type: `movie`, `music` or `tv_show`.
    fn compare_id(&self, other: &Self) -> Ordering {
        (self.info_hash.as_bytes(), self.content_type())
            .cmp(&(other.info_hash.as_bytes(), other.content_type()))
    }

    fn content_type(&self) -> &'static str {
        match (self.is_twin, self.row.is_film) {
            (true, _) => "tv_show",
            (false, true) => "movie",
            (false, false) => "music",
        }
    }
}

/// `movie` and so on, with the hash. No two rows have the same.
fn name_of(info_hash: &InfoHash, content_type: Option<ContentType>) -> String {
    let content_type = content_type.map_or("nothing", |kind| kind.as_str());
    format!("{content_type} {info_hash}")
}

impl Case {
    fn options(&self, offset: u32) -> SearchOptions {
        let ours = Criteria::torrent_content_info_hash_in((0..self.rows.len()).map(info_hash));
        let mut filter = vec![ours];
        if self.only_films {
            filter.push(Criteria::ContentTypeIn(vec![ContentType::Movie]));
        }
        let sharp = self.only_sharp.then(|| FacetRequest {
            facet: TorrentContentFacet::VideoResolution,
            aggregate: false,
            logic: None,
            filter: [SHARP.to_owned()].into(),
        });
        let order = self.order.iter();
        let mut options = SearchOptions::new()
            .with_filter(Criteria::And(filter))
            .with_facets(sharp)
            .with_order(order.map(|&(field, direction)| TorrentContentOrder { field, direction }))
            .with_limit(self.limit)
            .with_offset(offset)
            .with_has_next_page(self.has_next_page);
        options.query = (self.words > 0).then(|| WORDS[..self.words].join(" "));
        options
    }

    async fn store(&self, pool: &PgPool) -> Vec<Stored> {
        remove(pool).await;
        let mut stored = Vec::new();
        for (number, row) in self.rows.iter().enumerate() {
            let info_hash = info_hash(number);
            sqlx::query(
                "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at,
                                       updated_at)
                 VALUES ($1, $2, 1, false, 'single', now(), now())",
            )
            .bind(info_hash.as_bytes().as_slice())
            .bind(NAMES[row.name])
            .execute(pool)
            .await
            .expect("insert a torrent");
            let words = WORDS.iter().zip(row.words);
            let text: Vec<&str> = words
                .flat_map(|(word, times)| std::iter::repeat_n(*word, times as usize))
                .collect();
            for is_twin in [false, true] {
                if is_twin && !row.has_twin {
                    continue;
                }
                let mut row = Stored {
                    row: row.clone(),
                    info_hash,
                    is_twin,
                    rank: 0.0,
                };
                let inserted = sqlx::query(
                    "INSERT INTO torrent_contents
                         (info_hash, content_type, languages, size, tsv, published_at, updated_at,
                          files_count, seeders, leechers, video_resolution, created_at)
                     VALUES ($1, $2, '[]', $3, to_tsvector('simple', $4),
                             '2024-01-01Z'::timestamptz + $5 * interval '1 day',
                             '2024-01-01Z'::timestamptz + $6 * interval '1 day',
                             $7, $8, $9, $10, now())
                     RETURNING ts_rank_cd(tsv, plainto_tsquery('simple', $11))",
                )
                .bind(info_hash.as_bytes().as_slice())
                .bind(row.content_type())
                .bind(row.row.size)
                .bind(text.join(" "))
                .bind(row.row.published_at)
                .bind(row.row.updated_at)
                .bind(row.row.files_count)
                .bind(row.row.seeders)
                .bind(row.row.leechers)
                .bind(row.row.is_sharp.then_some(SHARP))
                .bind(WORDS[..self.words].join(" "))
                .fetch_one(pool)
                .await
                .expect("insert its content");
                row.rank = inserted.get(0);
                stored.push(row);
            }
        }
        stored
    }

    /// The hits in their order, as this file understands the question.
    fn hits(&self, stored: Vec<Stored>) -> Vec<Stored> {
        let mut hits: Vec<Stored> = (stored.into_iter())
            .filter(|hit| hit.row.words[..self.words].iter().all(|times| *times > 0))
            .filter(|hit| !self.only_films || hit.content_type() == "movie")
            .filter(|hit| !self.only_sharp || hit.row.is_sharp)
            .collect();
        // A field that comes twice counts at its first place, in the last direction.
        let mut order: Vec<(TorrentContentOrderField, OrderDirection)> = Vec::new();
        for (field, direction) in self.order.iter().copied() {
            if field == Relevance && self.words == 0 {
                continue;
            }
            match order.iter_mut().find(|(known, _)| *known == field) {
                Some(known) => known.1 = direction,
                None => order.push((field, direction)),
            }
        }
        if order.is_empty() {
            // The newest first, and then only the id.
            hits.sort_by(|a, b| {
                let newer = b.row.published_at.cmp(&a.row.published_at);
                newer.then_with(|| b.compare_id(a))
            });
            return hits;
        }
        let last = order[order.len() - 1].1;
        hits.sort_by(|a, b| {
            let fields = order.iter().map(|&(field, direction)| match direction {
                OrderDirection::Ascending => a.compare(b, field),
                OrderDirection::Descending => b.compare(a, field),
            });
            let by_id = match last {
                OrderDirection::Ascending => a.compare_id(b),
                OrderDirection::Descending => b.compare_id(a),
            };
            fields.fold(Ordering::Equal, Ordering::then).then(by_id)
        });
        hits
    }
}

fn info_hash(torrent: usize) -> InfoHash {
    let mut bytes = [0xb0; 20];
    // Not in the order in which they were stored.
    bytes[0] = (torrent * 7 % 16) as u8;
    bytes[19] = torrent as u8;
    InfoHash::from_slice(&bytes).expect("20 bytes")
}

async fn remove(pool: &PgPool) {
    sqlx::query("DELETE FROM torrents WHERE name = ANY($1)")
        .bind(NAMES.as_slice())
        .execute(pool)
        .await
        .expect("remove the torrents");
}

/// How a page is found.
#[derive(Debug, Clone, Copy)]
enum By {
    /// The first statement, as PostgreSQL likes.
    AnyWay,
    /// The first statement, and PostgreSQL has to follow an index that has the order.
    Order,
    /// The second statement.
    AllHits,
    /// The search as a server runs it. Both statements start at once.
    Search,
}

/// Racers whose second statement starts at once, and never.
struct Racers {
    pool: PgPool,
    at_once: Racer,
    never: Racer,
}

/// Longer than any of this takes.
const LONG: Duration = Duration::from_secs(60);

impl Racers {
    /// The page, and whether there is another one. Nothing if there is no such way to it.
    async fn page(&self, by: By, options: &SearchOptions) -> Option<(Vec<SearchResultItem>, bool)> {
        let config = SearchBuildConfig::default();
        let until = Instant::now() + LONG;
        if let By::Search = by {
            let numbers = Reader::until(&self.pool, until);
            let hydrate = HydrateOptions::default();
            let found = search(&self.at_once, numbers, options, &config, hydrate);
            let found = found.await.expect("search");
            return Some((found.items, found.has_next_page));
        }
        let page = Page::new(options, &config, Utc::now()).expect("a page");
        let (any_way, all_hits) = page.statements().expect("statements");
        let (never, _) = page.statements().expect("statements");
        let only = match by {
            By::AllHits => all_hits?,
            By::Order => Statement {
                without: &["enable_sort", "enable_seqscan", "enable_bitmapscan"],
                ..any_way
            },
            By::AnyWay | By::Search => any_way,
        };
        let found = self.never.fetch_all(until, only, never).await;
        let (rows, snapshot) = found.expect("search");
        let has_words = page.hits.words().is_some();
        let items = query::hydrate(&rows, has_words, snapshot, HydrateOptions::default());
        let mut items = items.await.expect("hydrate");
        let limit = options.limit.expect("a limit") as usize;
        let has_next_page = items.len() > limit;
        items.truncate(limit);
        Some((items, has_next_page))
    }
}

async fn check(pool: &PgPool, racers: &Racers, case: &Case) -> std::result::Result<Seen, Refusal> {
    let hits = case.hits(case.store(pool).await);
    let names: Vec<String> = (hits.iter())
        .map(|hit| format!("{} {}", hit.content_type(), hit.info_hash))
        .collect();
    let limit = case.limit as usize;
    let mut seen = Seen::nothing();
    for offset in (0..=hits.len() + 1).step_by(limit) {
        for by in [By::AnyWay, By::Order, By::AllHits, By::Search] {
            let options = case.options(offset as u32);
            let Some((items, has_next_page)) = racers.page(by, &options).await else {
                continue;
            };
            seen.mark(matches!(by, By::AllHits), "a second way");
            let place = format!("{by:?}: {limit} from {offset}");
            let items: Vec<String> = (items.iter())
                .map(|item| name_of(&item.info_hash, item.content_type))
                .collect();
            let wanted = &names[offset.min(names.len())..(offset + limit).min(names.len())];
            if items != wanted {
                let what = if items.iter().any(|item| !names.contains(item)) {
                    "has a row that is no hit"
                } else if items.len() != wanted.len() {
                    "has too few or too many rows"
                } else {
                    "has other hits, or in another order"
                };
                return Err(Refusal::new(
                    what,
                    format!("{place}: {items:?}, not {wanted:?}"),
                ));
            }
            if has_next_page != (case.has_next_page && names.len() > offset + limit) {
                let what = "is wrong about whether there is a next page";
                return Err(Refusal::new(what, place));
            }
        }
        let (Some(last), Some(next)) = (
            hits.get((offset + limit).wrapping_sub(1)),
            hits.get(offset + limit),
        ) else {
            continue;
        };
        // What a page would show if its order stopped at what the client asked for.
        let first = case.order.first().map_or(PublishedAt, |(field, _)| *field);
        let same = |field| match field {
            InfoHash => last.info_hash == next.info_hash,
            _ => without_hash(last, field) == without_hash(next, field),
        };
        seen.mark(same(first), "a page that ends between equal rows");
        seen.mark(
            last.info_hash == next.info_hash,
            "a page that ends between two rows of one torrent",
        );
    }
    seen.mark(hits.len() > limit, "more than one page");
    seen.mark(hits.is_empty(), "no hit");
    seen.mark(case.words == 1 && !hits.is_empty(), "one word");
    seen.mark(case.words == 2 && !hits.is_empty(), "two words");
    seen.mark(case.words == 0 && !hits.is_empty(), "no words");
    let relevance = case.order.first().map(|(field, _)| *field) == Some(Relevance);
    let ranks: HashMap<u32, ()> = hits.iter().map(|hit| (hit.rank.to_bits(), ())).collect();
    seen.mark(relevance && ranks.len() > 1, "several ranks");
    seen.mark(
        case.only_sharp && hits.len() < case.rows.len() && !hits.is_empty(),
        "a facet that leaves some out",
    );
    Ok(seen)
}

/// What a client sorts by, as a number.
fn without_hash(hit: &Stored, field: TorrentContentOrderField) -> i64 {
    let row = &hit.row;
    match field {
        PublishedAt => row.published_at.into(),
        UpdatedAt => row.updated_at.into(),
        Size => row.size,
        FilesCount => row.files_count.unwrap_or(0).into(),
        Seeders => row.seeders.unwrap_or(-1).into(),
        Leechers => row.leechers.unwrap_or(-1).into(),
        Name => row.name as i64,
        Relevance | InfoHash => hit.rank.to_bits().into(),
    }
}

const REACHED: &[(&str, u64)] = &[
    ("a page that ends between equal rows", 100),
    ("a page that ends between two rows of one torrent", 20),
    ("more than one page", 100),
    ("no hit", 10),
    ("one word", 50),
    ("two words", 30),
    ("no words", 50),
    ("several ranks", 10),
    ("a second way", 150),
    ("a facet that leaves some out", 50),
];

fn connect(runtime: &Runtime) -> PgPool {
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("BITMAGNET_POSTGRES_DSN");
    let pool = PgPoolOptions::new().max_connections(4);
    runtime.block_on(pool.connect(&dsn)).expect("connect")
}

#[test]
#[ignore = "requires disposable PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
fn both_ways_have_the_same_page() {
    let runtime = Runtime::new().expect("a runtime");
    let pool = connect(&runtime);
    let racer = |second_after| Racer::new(pool.clone(), second_after, |_| {});
    let racers = Racers {
        pool: pool.clone(),
        at_once: racer(Duration::ZERO),
        never: racer(LONG * 60),
    };
    let config = Config::default()
        .name("both_ways_pg")
        .seed(20_261_225)
        .tests(300)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let report = run(&config, case, |case: Case| {
        runtime.block_on(check(&pool, &racers, &case))
    });
    runtime.block_on(remove(&pool));
    assert_seen(&report, REACHED.iter().copied());
}

/// How PostgreSQL would run a statement, if it could choose between an index that has the order and
/// sorting. It never sorts then.
async fn plan(pool: &PgPool, statement: &str, page: &Page) -> String {
    let mut transaction = pool.begin().await.expect("begin");
    for setting in ["enable_sort", "enable_seqscan", "enable_bitmapscan"] {
        let off = AssertSqlSafe(format!("SET LOCAL {setting} = off"));
        sqlx::query(off)
            .execute(&mut *transaction)
            .await
            .expect(setting);
    }
    let explain = page.hits.bound(format!("EXPLAIN (COSTS off) {statement}"));
    let lines = explain.fetch_all(&mut *transaction).await.expect("explain");
    transaction.rollback().await.expect("rollback");
    let lines: Vec<String> = lines.iter().map(|line| line.get(0)).collect();
    lines.join("\n")
}

/// Or the second statement would be as slow as the first one, and nothing but a clock would show it.
/// And where no index has the order, both would be the same.
#[test]
#[ignore = "requires disposable PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
fn only_the_first_way_follows_the_order() {
    use sqlx::Execute as _;
    let runtime = Runtime::new().expect("a runtime");
    let pool = connect(&runtime);
    for (field, index) in [
        (PublishedAt, "torrent_contents_published_at_idx"),
        (UpdatedAt, "torrent_contents_updated_at_idx"),
        (Size, "torrent_contents_size_idx"),
        (FilesCount, "torrent_contents_coalesce_idx"),
        (Seeders, "torrent_contents_seeders_coalesce_idx"),
        (Leechers, "torrent_contents_leechers_coalesce_idx"),
        (InfoHash, "torrent_contents_info_hash_content_type"),
        (Name, "torrents_name_idx"),
        (Relevance, ""),
    ] {
        let direction = OrderDirection::Ascending;
        let options = SearchOptions::new()
            .with_query(WORDS[0])
            .with_order([TorrentContentOrder { field, direction }]);
        let page = Page::new(&options, &SearchBuildConfig::default(), Utc::now()).expect("a page");
        let (any_way, all_hits) = page.statements().expect("statements");
        let any_way = runtime.block_on(plan(&pool, any_way.query.sql().as_str(), &page));
        let Some(all_hits) = all_hits else {
            // It sorts by all of the order, and not by the rest of it.
            let sorts = any_way.contains(" Sort") && !any_way.contains("Incremental Sort");
            assert!(index.is_empty() && sorts, "{field:?}:\n{any_way}");
            continue;
        };
        assert!(any_way.contains(index), "{field:?}:\n{any_way}");
        let all_hits = runtime.block_on(plan(&pool, all_hits.query.sql().as_str(), &page));
        assert!(!index.is_empty(), "{field:?} has a second way:\n{all_hits}");
        assert!(!all_hits.contains(index), "{field:?}:\n{all_hits}");
    }
}

#[test]
fn a_page_has_a_second_way_if_that_can_help() {
    let sharp = |filter: &[&str]| FacetRequest {
        facet: TorrentContentFacet::VideoResolution,
        aggregate: true,
        logic: None,
        filter: filter.iter().map(|value| (*value).to_owned()).collect(),
    };
    let films = Criteria::ContentTypeIn(vec![ContentType::Movie]);
    let by = |field| TorrentContentOrder {
        field,
        direction: OrderDirection::Descending,
    };
    let nebula = || SearchOptions::new().with_query("nebula");
    for (options, without) in [
        (SearchOptions::new(), None),
        // An asterisk is no word, and a facet that only counts leaves nothing out.
        (SearchOptions::new().with_query("*"), None),
        (SearchOptions::new().with_facets([sharp(&[])]), None),
        (nebula(), Some(&["enable_seqscan"][..])),
        (
            nebula().with_order([by(Size), by(Relevance)]),
            Some(&["enable_seqscan"][..]),
        ),
        // Whoever wants the best ones has to look at all hits.
        (nebula().with_order([by(Relevance), by(Size)]), None),
        (SearchOptions::new().with_filter(films), Some(&[][..])),
        (
            SearchOptions::new().with_facets([sharp(&[SHARP])]),
            Some(&[][..]),
        ),
    ] {
        let page = Page::new(&options, &SearchBuildConfig::default(), Utc::now()).expect("a page");
        let (first, second) = page.statements().expect("statements");
        assert_eq!(first.without, [""; 0]);
        assert_eq!(second.map(|second| second.without), without, "{options:?}");
    }
}
