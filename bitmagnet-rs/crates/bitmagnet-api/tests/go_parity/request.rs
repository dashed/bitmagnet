//! Generated searches, as the JSON API and as Go's GraphQL server take them.

use bitmagnet_campaign::prelude::Source;
use bitmagnet_fts::app_query_to_tsquery;
use serde_json::{json, Map, Value};

use crate::database::{
    some_of, Database, CONTENT_TYPES, GENRE_KEYS, LANGUAGES, RESOLUTIONS, SIZES, SOURCE_KEYS, TAGS,
    VIDEO_SOURCES, WORDS,
};

/// The facets that both know, with their name in the filters.
pub(crate) const FACETS: &[&str] = &[
    "contentType",
    "torrentSource",
    "torrentTag",
    "torrentFileType",
    "language",
    "genre",
    "videoResolution",
    "videoSource",
];

/// Each order: its name here, in Go, and what is equal for torrents that are level.
const ORDERS: &[(&str, &str, &str)] = &[
    (
        "relevance",
        "relevance",
        "ts_rank_cd(c.tsv, $1::text::tsquery)",
    ),
    (
        "publishedAt",
        "published_at",
        "(c.published_at, c.info_hash)",
    ),
    ("updatedAt", "updated_at", "(c.updated_at, c.info_hash)"),
    ("size", "size", "(c.size, c.info_hash)"),
    (
        "filesCount",
        "files_count",
        "(coalesce(c.files_count, 0), c.info_hash)",
    ),
    (
        "seeders",
        "seeders",
        "(coalesce(c.seeders, -1), c.info_hash)",
    ),
    (
        "leechers",
        "leechers",
        "(coalesce(c.leechers, -1), c.info_hash)",
    ),
    ("name", "name", "t.name"),
];

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Search {
    pub(crate) query: Option<String>,
    pub(crate) page: u32,
    pub(crate) limit: u32,
    /// Which of [`ORDERS`], and whether it is descending.
    pub(crate) order: Option<(usize, bool)>,
    /// For each of [`FACETS`]. `None` in a filter is `null`.
    pub(crate) filters: Vec<Vec<Option<&'static str>>>,
    pub(crate) size: Option<(Option<u64>, Option<u64>)>,
    pub(crate) published_at: Option<&'static str>,
    pub(crate) facets: Vec<&'static str>,
}

impl Default for Search {
    /// Asks for nothing, as the app does at first.
    fn default() -> Self {
        Self {
            query: None,
            page: 1,
            limit: 20,
            order: None,
            filters: vec![Vec::new(); FACETS.len()],
            size: None,
            published_at: None,
            facets: Vec::new(),
        }
    }
}

/// What a search can ask for beside its text: one of [`FACETS`], by its place there, and these.
const SIZE: usize = FACETS.len();
const PUBLISHED_AT: usize = SIZE + 1;

/// What a search asks for alone. The type of a file, a genre and a time fit few of the torrents, so
/// they are here twice.
#[rustfmt::skip]
const ALONE: &[usize] = &[0, 1, 2, 3, 3, 4, 5, 5, 6, 7, SIZE, PUBLISHED_AT, PUBLISHED_AT];

/// Most searches aim at a torrent that is there, or they would find little. More than half of them ask
/// for one thing alone. If that leaves a torrent out, nothing else can have done it.
pub(crate) fn search(g: &mut Source, database: &Database) -> Search {
    let alone = g.bool_with(0.6).then(|| *g.pick(ALONE));
    let wants = |g: &mut Source, one: usize| match alone {
        Some(alone) => alone == one,
        None => g.bool_with(0.2),
    };
    let mut aims = database.aims();
    if let Some(facet) = alone.filter(|alone| *alone < FACETS.len()) {
        aims.retain(|aim| !aim.values[facet].is_empty());
    }
    let aim = (!aims.is_empty() && g.bool_with(0.9)).then(|| g.pick(&aims));
    let query = (alone.is_none() && g.bool_with(0.6)).then(|| match aim {
        Some(aim) if g.bool_with(0.8) => query_of(g, &aim.words),
        _ => query(g),
    });
    let order = g.bool_with(0.8).then(|| match g.index(ORDERS.len()) {
        0 if query.is_none() => (1, true),
        0 => (0, true),
        other => (other, g.bool()),
    });
    let known: [(&[&'static str], bool); 8] = [
        (CONTENT_TYPES, true),
        (SOURCE_KEYS, false),
        (TAGS, false),
        (&["video", "subtitles", "audio", "document"], false),
        (LANGUAGES, false),
        (GENRE_KEYS, false),
        (RESOLUTIONS, true),
        (VIDEO_SOURCES, true),
    ];
    let filters = known
        .into_iter()
        .enumerate()
        .map(|(facet, (values, has_unknown))| {
            if !wants(g, facet) {
                return Vec::new();
            }
            if let Some(aim) = aim {
                let its = &aim.values[facet];
                if its.is_empty() {
                    return Vec::new();
                }
                let mut filter = vec![*g.pick(its)];
                // A torrent needs all the tags and genres, but only one of the others.
                let other = match FACETS[facet] {
                    "torrentTag" | "genre" => *g.pick(its),
                    _ => Some(*g.pick(values)),
                };
                if g.bool_with(0.3) && !filter.contains(&other) {
                    filter.push(other);
                }
                return filter;
            }
            let mut filter: Vec<_> = some_of(g, values).into_iter().map(Some).collect();
            if has_unknown && g.bool_with(0.3) {
                filter.push(None);
            }
            filter
        })
        .collect();
    let facets = if g.bool() {
        FACETS.to_vec()
    } else {
        some_of(g, FACETS)
    };
    Search {
        query,
        page: *g.pick(&[1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 3, 10_000]),
        limit: *g.pick(&[1, 2, 3, 5, 20, 100]),
        order,
        filters,
        size: wants(g, SIZE).then(|| {
            let one = aim.map_or_else(|| *g.pick(SIZES), |aim| aim.size);
            let other = *g.pick(SIZES);
            match g.int(0..=2_u32) {
                0 => (Some(one), None),
                1 => (None, Some(one)),
                _ => (Some(one.min(other)), Some(one.max(other))),
            }
        }),
        published_at: wants(g, PUBLISHED_AT).then(|| {
            *g.pick(&[
                "2024-01-01",
                "2024-01-31",
                "2024-01-01 to 2024-01-31",
                "2024-01-31 to 2024-02-01",
                " 1969-12-31 to 1970-01-01 ",
                "7d",
                "3w",
                "2M",
                "5y",
                "1000h",
                "last month",
                "this year",
                "last year",
                "2024-01-31T23:59:59Z",
                "2024-01-01 00:00:00 to 2024-01-31 23:59:59",
            ])
        }),
        facets,
    }
}

fn query(g: &mut Source) -> String {
    if g.bool_with(0.1) {
        let odd = [
            "a\"\"|b",
            "\"",
            "!",
            "|",
            "()",
            "a|",
            "|a",
            "!a",
            "a !b",
            "(a",
            "a)",
            "*",
            "a*",
            "a.b",
            ":",
            "'",
            "\\",
            "a & b",
            "a\u{301}",
            "\"a b\" | c",
            "<->",
            "\u{200b}",
            "%",
            "ＡＢ",
        ];
        return (*g.pick(&odd)).to_owned();
    }
    let words: Vec<_> = WORDS.iter().map(|word| (*word).to_owned()).collect();
    query_of(g, &words)
}

fn query_of(g: &mut Source, from: &[String]) -> String {
    let words = g.int(1..=2_usize);
    let words: Vec<_> = (0..words)
        .map(|_| {
            let word = g.pick(from).as_str();
            match g.int(0..=7_u32) {
                0 => format!("!{word}"),
                1 => format!("\"{word}\""),
                2 => word.to_uppercase(),
                3 => format!(
                    "{}*",
                    &word[..word.chars().next().map_or(0, char::len_utf8)]
                ),
                _ => word.to_owned(),
            }
        })
        .collect();
    words.join(*g.pick(&[" ", " ", " | ", "."]))
}

impl Search {
    /// Every filter less, one after the other.
    pub(crate) fn smaller(&self) -> impl Iterator<Item = Self> + '_ {
        let mut all = vec![self.clone(); 6];
        all[0].query = None;
        all[1].order = None;
        all[2].facets.clear();
        all[3].size = None;
        all[4].published_at = None;
        all[5].page = 1;
        if self.order.is_some_and(|(order, _)| order == 0) {
            all[0].order = None;
        }
        for at in 0..self.filters.len() {
            let mut smaller = self.clone();
            smaller.filters[at].clear();
            all.push(smaller);
        }
        for at in 0..self.facets.len() {
            let mut smaller = self.clone();
            smaller.facets.remove(at);
            all.push(smaller);
        }
        all.into_iter().filter(move |it| it != self)
    }

    /// What both servers use. The app sends the same to Go if the user chose nothing.
    fn effective_order(&self) -> (usize, bool) {
        let first = usize::from(self.query.is_none());
        self.order.unwrap_or((first, true))
    }

    /// An SQL expression that is the same for torrents whose order is open, and what `$1` is.
    pub(crate) fn level(&self) -> (&'static str, String) {
        let (_, _, level) = ORDERS[self.effective_order().0];
        (
            level,
            app_query_to_tsquery(self.query.as_deref().unwrap_or_default()),
        )
    }

    pub(crate) fn order_name(&self) -> &'static str {
        ORDERS[self.effective_order().0].0
    }

    pub(crate) fn has_filter(&self, facet: &str) -> bool {
        let filters = FACETS.iter().zip(&self.filters);
        let mut filters = filters.filter(|(_, filter)| !filter.is_empty());
        filters.any(|(name, _)| *name == facet)
    }

    /// Nothing else can leave a torrent out.
    pub(crate) fn has_only(&self, facet: &str) -> bool {
        let others = FACETS
            .iter()
            .any(|name| *name != facet && self.has_filter(name));
        let others = others || self.query.is_some() || self.has_size() || self.has_time();
        self.has_filter(facet) && !others
    }

    pub(crate) fn has_size(&self) -> bool {
        self.size.is_some()
    }

    pub(crate) fn has_time(&self) -> bool {
        self.published_at.is_some()
    }

    fn size_range(&self) -> Option<Value> {
        let (min, max) = self.size?;
        let ends = [("min", min), ("max", max)].into_iter();
        let ends = ends.filter_map(|(end, bytes)| Some((end.to_owned(), json!(bytes?))));
        Some(Value::Object(ends.collect()))
    }

    /// The body for the JSON API.
    pub(crate) fn json(&self, page: u32, limit: u32) -> Value {
        let mut filters = Map::new();
        for (facet, filter) in FACETS.iter().zip(&self.filters) {
            if !filter.is_empty() {
                filters.insert((*facet).to_owned(), json!(filter));
            }
        }
        if let Some(size) = self.size_range() {
            filters.insert("size".to_owned(), size);
        }
        if let Some(words) = self.published_at {
            filters.insert("publishedAt".to_owned(), json!(words));
        }
        let mut body = json!({
            "page": page,
            "limit": limit,
            "filters": filters,
            "facets": self.facets,
        });
        if let Some(query) = &self.query {
            body["query"] = json!(query);
        }
        if let Some((order, descending)) = self.order {
            body["order"] = json!({ "by": ORDERS[order].0, "descending": descending });
        }
        body
    }

    /// The input for Go, as the app sends it.
    pub(crate) fn graphql(&self, page: u32, limit: u32) -> Value {
        let mut facets = Map::new();
        for (facet, filter) in FACETS.iter().zip(&self.filters) {
            let mut input = Map::new();
            if self.facets.contains(facet) {
                input.insert("aggregate".to_owned(), json!(true));
            }
            if !filter.is_empty() {
                input.insert("filter".to_owned(), json!(filter));
            }
            if !input.is_empty() {
                facets.insert((*facet).to_owned(), Value::Object(input));
            }
        }
        if let Some(size) = self.size_range() {
            facets.insert("sizeRange".to_owned(), size);
        }
        if let Some(words) = self.published_at {
            facets.insert("publishedAt".to_owned(), json!(words));
        }
        let (order, descending) = self.effective_order();
        json!({
            "queryString": self.query,
            "page": page,
            "limit": limit,
            "orderBy": [{ "field": ORDERS[order].1, "descending": descending }],
            "facets": facets,
            "totalCount": true,
            "hasNextPage": true,
        })
    }
}
