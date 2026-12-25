//! Generated databases for what is known about one torrent: its films, files, sources and tags.

use std::collections::{BTreeMap, BTreeSet};

use bitmagnet_model::{serialize_files, BlobFile};
use ephyra::prelude::*;
use serde_json::{json, Value};
use sqlx::{PgPool, PgTransaction};

use crate::database::{some_of, SIZES, TIMES};

/// Names of torrents, films and folders. A few have what a link has to escape, or what a language
/// orders in another way than its letters' numbers do.
#[rustfmt::skip]
const NAMES: &[&str] = &[
    "Matrix", "matrix", "a b", "a&b=c #1 100%?", "千と千尋の神隠し", "Сталкер", "e\u{301}", "é", "Z", "_", "+",
    "\"quoted\" \\ back", "🎬", "S01E02", "\u{200b}", "\tx",
];
/// What a file can end in: an extension of each kind, several, none, and what is none.
#[rustfmt::skip]
const ENDINGS: &[&str] = &[
    ".mkv", ".MKV", ".srt", ".mp3", ".epub", ".tar.gz", ".odd", "", ".", ".é", ". mkv", ".mp4 ",
];
/// Often the same, since the order of files that are level is worth a look.
#[rustfmt::skip]
const FILE_SIZES: &[u64] = &[0, 1, 1, 1000, 1000, 1000, 2_147_483_648, 9_007_199_254_740_991];
const LANGUAGES: &[&str] = &["en", "fr", "ja", "de", "el"];
/// As the classifier writes them, each with its label in Go.
const EPISODES: &[&str] = &[
    "{}",
    r#"{"1":{}}"#,
    r#"{"1":{},"2":{},"4":{}}"#,
    r#"{"10":{"1":{}},"2":{"3":{},"4":{},"7":{}}}"#,
];
/// The sources of torrents. One has no name of its own.
const SOURCES: &[(&str, &str)] = &[("dht", "DHT"), ("a", "Tracker & Co."), ("b", "")];
/// Those of films. Nobody knows a page at the last one.
#[rustfmt::skip]
const METADATA: &[(&str, &str)] = &[
    ("imdb", "IMDb"), ("tmdb", "TMDB"), ("tvdb", "The TVDB"), ("other", "Other"),
];
const FILM_IDS: &[&str] = &["603", "tt0133093", "a/b?c"];
const KEYS: &[&str] = &["id", "poster_path", "backdrop_path", "é"];
const COLLECTIONS: &[(&str, &str, &str)] = &[
    ("genre", "9", "Action"),
    ("genre", "10", "Comedy"),
    ("genre", "11", "Comedy"),
    ("franchise", "1", "Zorro"),
];
/// More than are suggested at once. Some begin like others.
#[rustfmt::skip]
const TAGS: &[&str] = &[
    "a", "a1", "a10", "a9", "ab", "a-b", "b", "movie", "movie-hd", "movies", "seen", "seen-it", "x", "x1", "x2", "x3",
];

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Library {
    pub(crate) films: Vec<Film>,
    pub(crate) torrents: Vec<Kept>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Film {
    kind: &'static str,
    source: &'static str,
    id: &'static str,
    title: &'static str,
    original_title: Option<&'static str>,
    language: Option<&'static str>,
    released: Released,
    overview: Option<&'static str>,
    vote: Option<(f64, i64)>,
    attributes: BTreeMap<(&'static str, &'static str), &'static str>,
    collections: BTreeSet<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Released {
    Unknown,
    In(i32),
    On(i32, &'static str),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Kept {
    pub(crate) name: String,
    pub(crate) size: u64,
    /// Which of the two kinds of info hash it has beside its own.
    v1: bool,
    v2: bool,
    created_at: &'static str,
    pub(crate) files: Files,
    sources: BTreeMap<usize, Origin>,
    tags: BTreeSet<&'static str>,
    /// What the classifier took it for, one after the other. Nothing if it has not looked yet.
    pub(crate) taken: Vec<Taken>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Files {
    pub(crate) status: &'static str,
    pub(crate) count: Option<u32>,
    /// Those that are stored, each with its size, in the order of the torrent.
    pub(crate) stored: Vec<(String, u64)>,
}

#[derive(Debug, Clone, PartialEq)]
struct Origin {
    seeders: Option<i32>,
    leechers: Option<i32>,
    published_at: Option<&'static str>,
    first_seen_at: &'static str,
    seen: i32,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Taken {
    /// A film, or only a type.
    kind: Result<usize, Option<&'static str>>,
    languages: BTreeSet<&'static str>,
    episodes: &'static str,
    seeders: Option<i32>,
    published_at: &'static str,
}

/// One page of files.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Page {
    pub(crate) page: u64,
    pub(crate) limit: u64,
    pub(crate) order: Option<(&'static str, bool)>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Suggest {
    pub(crate) prefix: Option<&'static str>,
    pub(crate) exclude: Vec<&'static str>,
}

pub(crate) fn library(g: &mut Source) -> Library {
    let mut films: Vec<Film> = Vec::new();
    for _ in 0..g.int(0..=2_u32) {
        let film = film(g);
        let key = |film: &Film| (film.kind, film.source, film.id);
        if films.iter().all(|other| key(other) != key(&film)) {
            films.push(film);
        }
    }
    let torrents = (0..g.int(1..=4_u32)).map(|_| kept(g, films.len()));
    let torrents = torrents.collect();
    Library { films, torrents }
}

fn film(g: &mut Source) -> Film {
    let attributes = (0..g.int(0..=4_u32)).map(|_| {
        let (source, _) = *g.pick(METADATA);
        (
            (source, *g.pick(KEYS)),
            *g.pick(&["603", "/a b.jpg", "tt1", "é"]),
        )
    });
    let attributes = attributes.collect();
    let collections = (0..g.int(0..=3_u32)).map(|_| g.index(COLLECTIONS.len()));
    let collections = collections.collect();
    Film {
        kind: g.pick(&["movie", "tv_show", "xxx"]),
        source: g.pick(METADATA).0,
        id: g.pick(FILM_IDS),
        title: g.pick(NAMES),
        original_title: g.bool().then(|| *g.pick(NAMES)),
        language: g.bool().then(|| *g.pick(LANGUAGES)),
        released: match g.int(0..=3_u32) {
            0 => Released::Unknown,
            1 => Released::In(1999),
            2 => Released::On(1999, "1999-03-31"),
            _ => Released::On(2024, "2024-02-29"),
        },
        overview: g.bool().then(|| *g.pick(NAMES)),
        vote: g
            .bool()
            .then(|| *g.pick(&[(0.0, 0), (7.1, 1), (8.217, 25_000), (10.0, 3_000_000)])),
        attributes,
        collections,
    }
}

fn kept(g: &mut Source, films: usize) -> Kept {
    let ending = *g.pick(ENDINGS);
    let name = format!("{}{ending}", g.pick(NAMES));
    let many = [0, 1, 1, 2, 5, 12];
    let tags = (0..*g.pick(&many)).map(|_| *g.pick(TAGS)).collect();
    let mut taken: Vec<Taken> = Vec::new();
    for _ in 0..*g.pick(&[0, 1, 1, 1, 2]) {
        let kind = if films > 0 && g.bool_with(0.8) {
            Ok(g.index(films))
        } else {
            Err(g
                .bool()
                .then(|| *g.pick(&["movie", "tv_show", "music", "ebook"])))
        };
        if taken.iter().all(|other| other.kind != kind) {
            taken.push(Taken {
                kind,
                languages: some_of(g, LANGUAGES).into_iter().collect(),
                episodes: g.pick(EPISODES),
                seeders: g.bool().then(|| *g.pick(&[0, 7, i32::MAX])),
                published_at: g.pick(TIMES),
            });
        }
    }
    let sources = some_of(g, &[0, 0, 1, 2]).into_iter().map(|source| {
        let origin = Origin {
            seeders: g.bool().then(|| *g.pick(&[0, 1, 5, i32::MAX])),
            leechers: g.bool().then(|| *g.pick(&[0, 1, 5, i32::MAX])),
            published_at: g.bool().then(|| *g.pick(TIMES)),
            first_seen_at: g.pick(TIMES),
            seen: g.int(1..=3),
        };
        (source, origin)
    });
    let sources = sources.collect();
    Kept {
        name,
        size: *g.pick(SIZES),
        v1: g.bool(),
        v2: g.bool(),
        created_at: g.pick(TIMES),
        files: files(g),
        sources,
        tags,
        taken,
    }
}

pub(crate) fn files(g: &mut Source) -> Files {
    let mut stored: Vec<(String, u64)> = Vec::new();
    for _ in 0..*g.pick(&[1, 2, 3, 5, 9]) {
        let folder = *g.pick(&["", "", "a/", "A/", "a.b/", "é/"]);
        let path = format!("{folder}{}{}", g.pick(NAMES), g.pick(ENDINGS));
        if stored.iter().all(|(other, _)| *other != path) {
            stored.push((path, *g.pick(FILE_SIZES)));
        }
    }
    let number = u32::try_from(stored.len()).expect("a few");
    match g.int(0..=7_u32) {
        0 => Files {
            status: "no_info",
            count: None,
            stored: Vec::new(),
        },
        1 => Files {
            status: "single",
            count: None,
            stored: Vec::new(),
        },
        2 => Files {
            status: "over_threshold",
            count: Some(number + 1000),
            stored: Vec::new(),
        },
        3 => Files {
            status: "over_threshold",
            count: Some(number + 1000),
            stored,
        },
        // As some were saved that are above the crawler's limit.
        4 => Files {
            status: "multi",
            count: Some(number + 1000),
            stored: Vec::new(),
        },
        _ => Files {
            status: "multi",
            count: Some(number),
            stored,
        },
    }
}

pub(crate) fn page(g: &mut Source) -> Page {
    Page {
        page: *g.pick(&[1, 1, 2, 2, 3, 1_000_000]),
        limit: *g.pick(&[1, 2, 3, 5, 1000]),
        order: g.bool_with(0.8).then(|| {
            let by = *g.pick(&["index", "path", "extension", "size"]);
            (by, g.bool())
        }),
    }
}

pub(crate) fn suggest(g: &mut Source) -> Suggest {
    let odd = ["%", "_", "\\", "A", "é", "mov_e"];
    Suggest {
        prefix: match g.int(0..=5_u32) {
            0 => None,
            1 => Some(*g.pick(&odd)),
            2 => Some(*g.pick(TAGS)),
            _ => Some(*g.pick(&["a", "x", "m", "movie", "seen"])),
        },
        exclude: some_of(g, TAGS),
    }
}

/// Info hashes are the number of a torrent, twenty times.
pub(crate) fn hash(at: usize) -> String {
    format!("{:02x}", at + 1).repeat(20)
}

impl Library {
    /// The same with a part less.
    pub(crate) fn smaller(&self) -> Vec<Self> {
        let less = |change: &dyn Fn(&mut Self)| {
            let mut smaller = self.clone();
            change(&mut smaller);
            smaller
        };
        let mut all = Vec::new();
        for at in 1..self.torrents.len() {
            all.push(less(&|it| drop(it.torrents.remove(at))));
        }
        for (at, torrent) in self.torrents.iter().enumerate() {
            all.push(less(&|it| it.torrents[at].name = "a".to_owned()));
            all.push(less(&|it| it.torrents[at].size = 0));
            all.push(less(&|it| it.torrents[at].v1 = false));
            all.push(less(&|it| it.torrents[at].v2 = false));
            all.push(less(&|it| it.torrents[at].created_at = TIMES[0]));
            all.push(less(&|it| it.torrents[at].sources.clear()));
            all.push(less(&|it| it.torrents[at].tags.clear()));
            for file in 0..torrent.files.stored.len() {
                all.push(less(&|it| drop(it.torrents[at].files.stored.remove(file))));
            }
            for taken in 0..torrent.taken.len() {
                all.push(less(&|it| drop(it.torrents[at].taken.remove(taken))));
                all.push(less(&|it| {
                    let taken = &mut it.torrents[at].taken[taken];
                    taken.kind = Err(None);
                    taken.languages.clear();
                    taken.episodes = "{}";
                    taken.seeders = None;
                }));
            }
        }
        for at in 0..self.films.len() {
            all.push(less(&|it| it.films[at].attributes.clear()));
            all.push(less(&|it| it.films[at].collections.clear()));
            all.push(less(&|it| {
                let film = &mut it.films[at];
                film.original_title = None;
                film.language = None;
                film.released = Released::Unknown;
                film.overview = None;
                film.vote = None;
            }));
        }
        all.retain(|it| it != self);
        all
    }

    /// The `id` that the row has which was saved last, if the torrent has one.
    pub(crate) fn last_id(&self, at: usize) -> Option<String> {
        let taken = self.torrents[at].taken.last()?;
        let unknown = "?";
        let (kind, source, id) = match taken.kind {
            Ok(film) => {
                let film = &self.films[film];
                (film.kind, film.source, film.id)
            }
            Err(kind) => (kind.unwrap_or(unknown), unknown, unknown),
        };
        Some(format!("{}:{kind}:{source}:{id}", hash(at)))
    }

    /// Whether the torrent's last content has all that a film can have.
    pub(crate) fn has_a_full_film(&self, at: usize) -> bool {
        let Some(Taken { kind: Ok(film), .. }) = self.torrents[at].taken.last() else {
            return false;
        };
        let film = &self.films[*film];
        let has_link = film.attributes.keys().any(|(_, key)| *key == "id");
        has_link && !film.collections.is_empty() && film.vote.is_some()
    }

    /// Replaces the database. The files are rows, as Go kept them at first.
    pub(crate) async fn write(&self, pool: &PgPool, now: &str) -> sqlx::Result<()> {
        let mut to = pool.begin().await?;
        for table in [
            "torrents",
            "content",
            "content_collections",
            "torrent_sources",
            "metadata_sources",
        ] {
            run(&mut to, &format!("DELETE FROM {table}"), json!({})).await?;
        }
        for (key, name) in SOURCES {
            let row = json!({ "key": key, "name": name });
            insert(&mut to, "torrent_sources", row, now).await?;
        }
        for (key, name) in METADATA {
            let row = json!({ "key": key, "name": name });
            insert(&mut to, "metadata_sources", row, now).await?;
        }
        for (kind, id, name) in COLLECTIONS {
            let row = json!({ "type": kind, "source": "tmdb", "id": id, "name": name });
            insert(&mut to, "content_collections", row, now).await?;
        }
        for film in &self.films {
            film.write(&mut to, now).await?;
        }
        for (at, torrent) in self.torrents.iter().enumerate() {
            torrent.write(self, at, &mut to, now).await?;
        }
        to.commit().await
    }

    /// Keeps the files of every torrent as one list, as the crawler does today.
    pub(crate) async fn store_as_lists(&self, pool: &PgPool) -> sqlx::Result<()> {
        let mut to = pool.begin().await?;
        for (at, torrent) in self.torrents.iter().enumerate() {
            let files = torrent.files.stored.iter().zip(0_u32..);
            let files: Vec<_> = files
                .map(|((path, size), index)| BlobFile {
                    index,
                    path: path.clone(),
                    // The crawler leaves it out.
                    extension: String::new(),
                    size: *size,
                })
                .collect();
            let list = (!files.is_empty()).then(|| serialize_files(&files).expect("a list"));
            sqlx::query("UPDATE torrents SET files_data = $2 WHERE encode(info_hash, 'hex') = $1")
                .bind(hash(at))
                .bind(list)
                .execute(&mut *to)
                .await?;
        }
        run(&mut to, "DELETE FROM torrent_files", json!({})).await?;
        to.commit().await
    }

    /// Gives every torrent that has none the row that Go's classifier makes if it knows nothing.
    pub(crate) async fn classify_the_others(&self, pool: &PgPool) -> sqlx::Result<()> {
        sqlx::raw_sql(
            "INSERT INTO torrent_contents (info_hash, seeders, leechers, size, files_count, tsv, \
             published_at, created_at, updated_at) \
             SELECT t.info_hash, max(s.seeders), max(s.leechers), t.size, t.files_count, '', \
             least(t.created_at, min(CASE WHEN s.published_at > '2000-01-01 00:00:00+00' \
             THEN s.published_at ELSE s.created_at END)), now(), now() \
             FROM torrents t LEFT JOIN torrents_torrent_sources s USING (info_hash) \
             WHERE NOT EXISTS (SELECT FROM torrent_contents c WHERE c.info_hash = t.info_hash) \
             GROUP BY t.info_hash",
        )
        .execute(pool)
        .await?;
        Ok(())
    }
}

impl Film {
    fn key(&self, prefix: &str) -> Value {
        json!({
            format!("{prefix}type"): self.kind,
            format!("{prefix}source"): self.source,
            format!("{prefix}id"): self.id,
        })
    }

    async fn write(&self, to: &mut PgTransaction<'_>, now: &str) -> sqlx::Result<()> {
        let (date, year) = match self.released {
            Released::Unknown => (None, None),
            Released::In(year) => (None, Some(year)),
            Released::On(year, date) => (Some(date), Some(year)),
        };
        let row = json!({
            "title": self.title,
            "original_title": self.original_title,
            "original_language": self.language,
            "release_date": date,
            "release_year": year,
            "overview": self.overview,
            "vote_average": self.vote.map(|(average, _)| average),
            "vote_count": self.vote.map(|(_, count)| count),
        });
        insert(to, "content", with(row, self.key("")), now).await?;
        for ((source, key), value) in &self.attributes {
            let row = json!({ "source": source, "key": key, "value": value });
            insert(
                to,
                "content_attributes",
                with(row, self.key("content_")),
                now,
            )
            .await?;
        }
        for at in &self.collections {
            let (kind, id, _) = COLLECTIONS[*at];
            let row = json!({
                "content_collection_type": kind,
                "content_collection_source": "tmdb",
                "content_collection_id": id,
            });
            let row = with(row, self.key("content_"));
            // The only table without times.
            let link = "INSERT INTO content_collections_content SELECT * \
                        FROM jsonb_populate_record(NULL::content_collections_content, $1)";
            run(to, link, row).await?;
        }
        Ok(())
    }
}

impl Kept {
    async fn write(
        &self,
        library: &Library,
        at: usize,
        to: &mut PgTransaction<'_>,
        now: &str,
    ) -> sqlx::Result<()> {
        let info_hash = json!({ "info_hash": format!("\\x{}", hash(at)) });
        let own = |row: Value| with(row, info_hash.clone());
        let row = json!({
            "name": self.name,
            "size": self.size,
            "private": false,
            "info_hash_v1": self.v1.then(|| format!("\\x{}", "ab".repeat(20))),
            "info_hash_v2": self.v2.then(|| format!("\\x{}", "cd".repeat(32))),
            "files_status": self.files.status,
            "files_count": self.files.count,
            "created_at": self.created_at,
        });
        insert(to, "torrents", own(row), now).await?;
        for ((path, size), index) in self.files.stored.iter().zip(0_u32..) {
            let row = json!({ "index": index, "path": path, "size": size });
            insert(to, "torrent_files", own(row), now).await?;
        }
        for tag in &self.tags {
            insert(to, "torrent_tags", own(json!({ "name": tag })), now).await?;
        }
        for (source, origin) in &self.sources {
            let row = json!({
                "source": SOURCES[*source].0,
                "seeders": origin.seeders,
                "leechers": origin.leechers,
                "published_at": origin.published_at,
                "created_at": origin.first_seen_at,
                "seen_count": origin.seen,
            });
            insert(to, "torrents_torrent_sources", own(row), now).await?;
        }
        for (number, taken) in self.taken.iter().enumerate() {
            let content = match taken.kind {
                Ok(film) => library.films[film].key("content_"),
                Err(kind) => json!({ "content_type": kind }),
            };
            let row = json!({
                "languages": taken.languages,
                "episodes": serde_json::from_str::<Value>(taken.episodes).expect("JSON"),
                "seeders": taken.seeders,
                "leechers": taken.seeders.map(|number| number / 2),
                "size": self.size,
                "files_count": self.files.count,
                "tsv": "",
                "published_at": taken.published_at,
                "updated_at": format!("'2024-05-0{} 00:00:00+00'", number + 1),
            });
            insert(to, "torrent_contents", own(with(row, content)), now).await?;
        }
        Ok(())
    }
}

/// Both objects as one.
fn with(mut one: Value, other: Value) -> Value {
    let fields = one.as_object_mut().expect("an object");
    fields.extend(other.as_object().expect("an object").clone());
    one
}

/// Writes one row. What a time column gets is SQL from a list in these files.
async fn insert(
    to: &mut PgTransaction<'_>,
    table: &str,
    mut row: Value,
    now: &str,
) -> sqlx::Result<()> {
    let fields = row.as_object_mut().expect("an object");
    let mut times = BTreeMap::from([
        ("created_at", "now()".to_owned()),
        ("updated_at", "now()".to_owned()),
    ]);
    if matches!(table, "torrents_torrent_sources" | "torrent_contents") {
        times.insert("published_at", "NULL".to_owned());
    }
    for (column, time) in &mut times {
        if let Some(Value::String(given)) = fields.remove(*column) {
            *time = given;
        }
        *time = time.replace("now()", now);
    }
    let columns: Vec<_> = fields.keys().map(|name| format!("\"{name}\"")).collect();
    let columns = columns.join(", ");
    let sql = format!(
        "INSERT INTO {table} ({columns}, {}) \
         SELECT {columns}, {} FROM jsonb_populate_record(NULL::{table}, $1)",
        times.keys().copied().collect::<Vec<_>>().join(", "),
        times.values().cloned().collect::<Vec<_>>().join(", "),
    );
    run(to, &sql, row).await
}

async fn run(to: &mut PgTransaction<'_>, sql: &str, row: Value) -> sqlx::Result<()> {
    let query = sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()));
    let query = if sql.contains("$1") {
        query.bind(row)
    } else {
        query
    };
    query.execute(&mut **to).await?;
    Ok(())
}
