//! A search for words ranks only its newest hits. Up to that number of hits it finds what a search
//! that ranks all of them finds, and with more hits, what that one finds among the newest. That holds
//! for each of the two statements, and it is up to PostgreSQL which one answers first.
//!
//! The search that ranks all is `build_query`, which Go's answers are compared with.
//!
//! ```text
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-search-query \
//!   --lib newest::tests -- --ignored
//! ```

use std::collections::HashSet;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_db::{Racer, Reader};
use bitmagnet_model::ContentType;
use sqlx::postgres::PgPoolOptions;
use sqlx::{AssertSqlSafe, PgPool};
use tokio::runtime::Runtime;
use tokio::time::{Duration, Instant};

use super::{Newest, NewestPage};
use crate::{
    build_query, search_newest, Criteria, SearchResultItem, TorrentContentOrder,
    TorznabSearchParams,
};

/// So many hits Torznab ranks.
const RANKED: u32 = 10_000;
const WORD: &str = "newestpg";
/// More than there are rows.
const ALL: u32 = 20_000;

/// What decides about a hit: its day, and how much its word weighs.
#[derive(Debug, Clone, PartialEq)]
struct Hit {
    day: i32,
    weight: String,
}

#[derive(Debug, Clone, PartialEq)]
struct Case {
    ranked: u32,
    /// How many hits there are. They take their days and weights from here in turn.
    count: u32,
    hits: Vec<Hit>,
    /// The same for torrents that the search does not find. They have another word, or if only films
    /// are asked for, another type.
    other_count: u32,
    others: Vec<Hit>,
    films_only: bool,
    /// A torrent has two rows, a film and a series. Both are hits.
    in_pairs: bool,
    /// Otherwise the newest come first, and all are listed.
    by_relevance: bool,
    limit: u32,
    /// For a page that is not one of the row.
    offset: u32,
}

/// As large as in the server, or small, which has more to it in less time.
fn case(g: &mut Source, as_in_the_server: bool) -> Case {
    let hits = || {
        let weight = gens::pick_from(vec!["", "C", "B", "A"]);
        let hit = (gens::int(0..=2i32), weight).map(|(day, weight)| Hit {
            day,
            weight: weight.to_owned(),
        });
        gens::vec(hit).len(1..=9)
    };
    let ranked = if as_in_the_server {
        RANKED
    } else {
        g.draw(&gens::int(1..=6u32))
    };
    let count = if as_in_the_server {
        ranked - 1 + g.draw(&gens::int(0..=2u32))
    } else {
        (ranked + g.draw(&gens::int(0..=6u32))).saturating_sub(2)
    };
    Case {
        ranked,
        count,
        hits: g.draw(&hits()),
        other_count: g.draw(&gens::int(0..=9u32)),
        others: g.draw(&hits()),
        films_only: g.draw(&gens::bool()),
        in_pairs: g.draw(&gens::int(0..=3u32)) == 0,
        by_relevance: g.draw(&gens::int(0..=9u32)) > 0,
        limit: if as_in_the_server {
            100
        } else {
            g.draw(&gens::int(1..=4u32))
        },
        offset: g.draw(&gens::int(0..=12u32)),
    }
}

impl Case {
    fn params(&self, limit: u32, offset: u32) -> TorznabSearchParams {
        let mut params = TorznabSearchParams::new(limit).with_query(WORD);
        params.offset = Some(offset.into());
        params.order = Some(if self.by_relevance {
            TorrentContentOrder::relevance_desc()
        } else {
            TorrentContentOrder::published_at_desc()
        });
        if self.films_only {
            params.filter = Some(Criteria::ContentTypeIn(vec![
                ContentType::Movie,
                ContentType::TvShow,
            ]));
        }
        params
    }

    /// All in one page, because that says best what is wrong. Then each page of the search, in small
    /// cases, and in large ones those around the last hit that is ranked.
    fn pages(&self) -> Vec<(u32, u32)> {
        let end = self.count.max(self.ranked) + 2 * self.limit;
        let of_the_row: Vec<u32> = (0..end).step_by(self.limit as usize).collect();
        let near = of_the_row.len().saturating_sub(5);
        let mut pages = vec![(ALL, 0)];
        pages.extend(
            of_the_row[near..]
                .iter()
                .map(|offset| (self.limit, *offset)),
        );
        pages.extend([
            (self.limit, 0),
            (self.limit, self.offset),
            (self.limit, self.ranked - 1),
            (self.limit, self.ranked),
        ]);
        pages
    }

    async fn store(&self, pool: &PgPool) {
        remove(pool).await;
        let (other_word, other_type) = if self.films_only {
            (WORD, "music")
        } else {
            ("another", "movie")
        };
        let sets = [
            (self.count, &self.hits, WORD, "movie", self.in_pairs),
            (
                self.other_count,
                &self.others,
                other_word,
                other_type,
                false,
            ),
        ];
        for (count, hits, word, content_type, in_pairs) in sets {
            let days: Vec<i32> = hits.iter().map(|hit| hit.day).collect();
            let weights: Vec<&str> = hits.iter().map(|hit| hit.weight.as_str()).collect();
            sqlx::query(
                "WITH rows AS (
                     SELECT n, substring(sha256(($1 || n / $2)::bytea) FOR 20) AS info_hash
                     FROM generate_series(0, $3 - 1) n
                 ), added AS (
                     INSERT INTO torrents (info_hash, name, size, private, files_status,
                                           created_at, updated_at)
                     SELECT DISTINCT info_hash, 'newest_pg', 1, false, CAST('single' AS \"FilesStatus\"),
                            now(), now()
                     FROM rows
                 )
                 INSERT INTO torrent_contents (info_hash, content_type, languages, size, tsv,
                                               published_at, created_at, updated_at)
                 SELECT info_hash, CASE n % $2 WHEN 0 THEN $4 ELSE 'tv_show' END, '[]', n,
                        ($5 || ':1' || ($6::text[])[1 + n % cardinality($6)])::tsvector,
                        '2024-01-01Z'::timestamptz
                            + ($7::int[])[1 + n % cardinality($7)] * interval '1 day',
                        now(), now()
                 FROM rows",
            )
            .bind(format!("{word} {content_type} "))
            .bind(if in_pairs { 2 } else { 1 })
            .bind(i32::try_from(count).expect("a small number"))
            .bind(content_type)
            .bind(word)
            .bind(weights)
            .bind(days)
            .execute(pool)
            .await
            .expect("insert the torrents");
        }
        // Otherwise PostgreSQL still thinks of the last case.
        for table in ["torrents", "torrent_contents"] {
            let analyze = sqlx::query(AssertSqlSafe(format!("ANALYZE {table}")));
            analyze.execute(pool).await.expect("analyze");
        }
    }
}

async fn remove(pool: &PgPool) {
    sqlx::query("DELETE FROM torrents WHERE name = 'newest_pg'")
        .execute(pool)
        .await
        .expect("remove the torrents");
}

/// The page of a search that ranks all.
async fn uncut(pool: &PgPool, params: &TorznabSearchParams) -> Vec<SearchResultItem> {
    let query = build_query(params).expect("build the query");
    query.fetch(snapshot(pool).await).await.expect("search")
}

async fn snapshot(pool: &PgPool) -> bitmagnet_db::Snapshot {
    let reader = Reader::until(pool, limit());
    reader.snapshot().await.expect("a snapshot")
}

fn limit() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

/// Who answers.
#[derive(Debug, Clone, Copy)]
enum By {
    AllHits,
    Date,
    /// Whichever is faster. Both start at once.
    Either,
}

/// Racers whose second statement starts at once, and never.
struct Racers {
    at_once: Racer,
    never: Racer,
}

impl Racers {
    async fn search(&self, by: By, params: &TorznabSearchParams, ranked: u32) -> NewestPage {
        let ranked = ranked.try_into().expect("not zero");
        let both = Newest::both(params, ranked).expect("build the statements");
        let Some(([all_hits, by_date], by)) = both.zip(match by {
            By::AllHits => Some(0),
            By::Date => Some(1),
            By::Either => None,
        }) else {
            let page = search_newest(params, ranked, &self.at_once, limit());
            return page.await.expect("search");
        };
        let newest = [all_hits, by_date].into_iter().nth(by).expect("two");
        let found = (self.never).fetch_all(limit(), newest.statement(), newest.statement());
        let (rows, snapshot) = found.await.expect("search");
        newest.page(&rows, snapshot).await.expect("search")
    }
}

async fn check(pool: &PgPool, racers: &Racers, case: &Case) -> Result<Seen, Refusal> {
    case.store(pool).await;
    let hits = uncut(pool, &case.params(ALL, 0)).await;
    assert_eq!(hits.len(), case.count as usize, "the hits of {case:?}");
    let mut by_date = case.params(ALL, 0);
    by_date.order = Some(TorrentContentOrder::published_at_desc());
    let by_date = uncut(pool, &by_date).await;

    let ranked = case.ranked as usize;
    let some_are_left_out = case.by_relevance && hits.len() > ranked;
    // A row has its number as its size.
    let newest: HashSet<u64> = by_date.iter().take(ranked).map(|item| item.size).collect();
    let listed: Vec<&SearchResultItem> = (hits.iter())
        .filter(|item| !some_are_left_out || newest.contains(&item.size))
        .collect();
    let mut seen = describe(case, &by_date, some_are_left_out);

    let ways = [By::AllHits, By::Date, By::Either];
    for ((limit, offset), by) in
        (case.pages().into_iter()).flat_map(|page| ways.map(|by| (page, by)))
    {
        let params = case.params(limit, offset);
        let page = racers.search(by, &params, case.ranked).await;
        let (start, end) = (offset as usize, (offset + limit) as usize);
        let place = format!("{by:?}: {limit} from {offset}");
        if some_are_left_out && start >= ranked {
            if !matches!(page, NewestPage::Behind) {
                let what = "is behind the ranked, and no error";
                return Err(Refusal::new(what, format!("{place}: {page:?}")));
            }
            seen.mark(true, "a page behind the ranked");
            continue;
        }
        let NewestPage::Items { items, left_out } = page else {
            return Err(Refusal::new("is an error", place));
        };
        let wanted = &listed[start.min(listed.len())..end.min(listed.len())];
        if !items.iter().eq(wanted.iter().copied()) {
            let of_other_hits = items.iter().any(|item| !listed.contains(&item));
            let what = if of_other_hits {
                "has a hit that does not count"
            } else if items.len() < wanted.len() {
                "has too few hits"
            } else {
                "has other hits, or in another order"
            };
            let sizes = |items: &[&SearchResultItem]| -> Vec<u64> {
                items.iter().take(20).map(|item| item.size).collect()
            };
            let got = sizes(&items.iter().collect::<Vec<_>>());
            let shown = format!("{place}: {got:?}, not {:?}", sizes(wanted));
            return Err(Refusal::new(what, shown));
        }
        if left_out != some_are_left_out {
            let what = format!("says of hits left out: {left_out}");
            return Err(Refusal::new(what, place));
        }
        seen.mark(some_are_left_out && end > ranked, "a page that ends early");
    }
    Ok(seen)
}

/// What the pages of a case show, once all of them are right.
fn describe(case: &Case, by_date: &[SearchResultItem], some_are_left_out: bool) -> Seen {
    let mut seen = Seen::nothing();
    let ranked = case.ranked as usize;
    if case.ranked == RANKED {
        seen.mark(case.count < case.ranked, "9,999 hits");
        seen.mark(case.count == case.ranked, "10,000 hits");
        seen.mark(case.count > case.ranked, "10,001 hits");
    }
    seen.mark(case.count == case.ranked, "as many as are ranked");
    seen.mark(case.count == case.ranked + 1, "one more");
    seen.mark(!some_are_left_out, "nothing left out");
    seen.mark(!case.by_relevance, "by date");
    if some_are_left_out {
        let (last, next) = (&by_date[ranked - 1], &by_date[ranked]);
        seen.mark(
            last.published_at == next.published_at,
            "equally new at the border",
        );
        let newest_other = (case.others.iter().take(case.other_count as usize))
            .map(|other| other.day)
            .max();
        let last_day = case.hits[last.size as usize % case.hits.len()].day;
        seen.mark(
            case.films_only && newest_other > Some(last_day),
            "a newer one of another type",
        );
    }
    seen
}

const REACHED_IN_LARGE: &[(&str, u64)] = &[
    ("9,999 hits", 1),
    ("10,000 hits", 1),
    ("10,001 hits", 1),
    ("a page behind the ranked", 1),
    ("a page that ends early", 1),
];

const REACHED: &[(&str, u64)] = &[
    ("as many as are ranked", 20),
    ("one more", 20),
    ("nothing left out", 50),
    ("by date", 10),
    ("equally new at the border", 50),
    ("a newer one of another type", 20),
    ("a page behind the ranked", 50),
    ("a page that ends early", 50),
];

#[test]
#[ignore = "requires disposable PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
fn only_the_hits_behind_the_newest_are_left_out() {
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("BITMAGNET_POSTGRES_DSN");
    let runtime = Runtime::new().expect("a runtime");
    let pool = PgPoolOptions::new().max_connections(3);
    let pool = runtime.block_on(pool.connect(&dsn)).expect("connect");
    let racer = |second_after| Racer::new(pool.clone(), second_after, |_| {});
    let racers = Racers {
        at_once: racer(Duration::ZERO),
        never: racer(Duration::from_secs(3_600)),
    };
    let config = |tests| {
        Config::default()
            .seed(20_261_225)
            .tests(tests)
            .timeout(Duration::from_secs(300))
            .no_regressions()
    };
    for (config, as_in_the_server, reached) in [
        (config(400).name("newest_pg"), false, REACHED),
        (config(12).name("newest_pg_large"), true, REACHED_IN_LARGE),
    ] {
        let case = |g: &mut Source| case(g, as_in_the_server);
        let report = run(&config, case, |case: Case| {
            runtime.block_on(check(&pool, &racers, &case))
        });
        runtime.block_on(remove(&pool));
        assert_seen(&report, reached.iter().copied());
    }
}
