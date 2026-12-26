//! Generated databases: a few torrents with files, sources, tags and contents.

use std::collections::{BTreeMap, BTreeSet};

use bitmagnet_campaign::prelude::*;
use bitmagnet_fts::{Tsvector, TsvectorWeight};
use sqlx::PgPool;

/// The words that names and files are made of. Many torrents have one in common, so searches find
/// several with the same rank.
#[rustfmt::skip]
pub(crate) const WORDS: &[&str] = &[
    "ubuntu", "ubuntu", "Matrix", "matrix", "Amélie", "Straße", "1080p", "S01E02", "Сталкер",
    "千と千尋", "Don't", "a", "b", "x264-GROUP", "naïve",
];

/// Each source with its name. The order of the names is not that of the keys, nor that of the
/// letters: `9` comes before `10`.
const SOURCES: &[(&str, &str)] = &[
    ("dht", "DHT"),
    ("a", "Tracker 10"),
    ("b", "Tracker 9"),
    ("null", "null"),
];
pub(crate) const SOURCE_KEYS: &[&str] = &["dht", "a", "b", "null", "gone"];
pub(crate) const TAGS: &[&str] = &["a9", "a10", "null", "seen-it", "x"];
/// Each genre with its name. Two have the same one.
const GENRES: &[(&str, &str)] = &[("28", "Action"), ("35", "Comedy"), ("36", "Comedy")];
pub(crate) const GENRE_KEYS: &[&str] = &["tmdb:28", "tmdb:35", "tmdb:36", "28", "imdb:28"];
pub(crate) const CONTENT_TYPES: &[&str] = &["movie", "tv_show", "ebook"];
pub(crate) const LANGUAGES: &[&str] = &["en", "fr", "ja"];
pub(crate) const RESOLUTIONS: &[&str] = &["V720p", "V1080p", "V2160p"];
pub(crate) const VIDEO_SOURCES: &[&str] = &["BluRay", "WEBDL", "CAM"];

/// Around the limits of 32 bits, and up to what JavaScript can keep.
#[rustfmt::skip]
pub(crate) const SIZES: &[u64] = &[
    0, 1, 1000, 1000, 2_147_483_647, 2_147_483_648, 3_221_225_472, 9_007_199_254_740_991,
];

/// When something was. `now()` is the time that [`Database::write`] gets. The days are far from the
/// ends of a week, a month and a year on most days that a test can run on, and both servers are asked
/// at the same time.
#[rustfmt::skip]
pub(crate) const TIMES: &[&str] = &[
    "'2024-01-01 00:00:00+00'", "'2024-01-01 00:00:00+00'", "'2024-01-31 23:59:59+00'",
    "'2024-01-31 23:59:59.5+00'", "'2024-02-01 00:00:00.123456+00'", "'1969-12-31 23:59:59.75+00'",
    "'1999-01-01 00:00:00+00'", "now() - interval '3 days'", "now() - interval '40 days'",
    "now() - interval '400 days'",
];

/// For each facet a value of [`Torrent::with_one_value_each`], and one that the torrent lacks.
#[rustfmt::skip]
pub(crate) const ONE_OF_TWO: [(&str, [&str; 2]); 8] = [
    ("contentType", ["movie", "ebook"]),
    ("torrentSource", ["a", "b"]),
    ("torrentTag", ["x", "a9"]),
    ("torrentFileType", ["video", "subtitles"]),
    ("language", ["en", "fr"]),
    ("genre", ["tmdb:28", "tmdb:35"]),
    ("videoResolution", ["V720p", "V1080p"]),
    ("videoSource", ["BluRay", "CAM"]),
];

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Database {
    /// The genres of each film that a torrent can have.
    pub(crate) films: Vec<BTreeSet<usize>>,
    pub(crate) torrents: Vec<Torrent>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Torrent {
    pub(crate) name: String,
    size: u64,
    files: Files,
    sources: BTreeMap<usize, Origin>,
    tags: BTreeSet<&'static str>,
    pub(crate) contents: Vec<Content>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Files {
    Unknown,
    /// The torrent is a file.
    Single,
    Several(Vec<String>),
    TooMany(u32),
}

#[derive(Debug, Clone, PartialEq)]
struct Origin {
    seeders: Option<u32>,
    leechers: Option<u32>,
    published_at: Option<&'static str>,
    seen: u32,
}

/// What the classifier took the torrent for.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Content {
    /// A film, or only a type.
    kind: Result<usize, Option<&'static str>>,
    languages: BTreeSet<&'static str>,
    resolution: Option<&'static str>,
    source: Option<&'static str>,
    seeders: Option<u32>,
    leechers: Option<u32>,
    published_at: &'static str,
    updated_at: &'static str,
}

impl Torrent {
    /// It has nothing but a name and files. The sources, tags and contents can be added.
    pub(crate) fn plain(name: &str, files: Files) -> Self {
        Self {
            name: name.to_owned(),
            size: 0,
            files,
            sources: BTreeMap::new(),
            tags: BTreeSet::new(),
            contents: vec![Content {
                kind: Err(None),
                languages: BTreeSet::new(),
                resolution: None,
                source: None,
                seeders: Some(0),
                leechers: None,
                published_at: TIMES[0],
                updated_at: TIMES[0],
            }],
        }
    }

    /// It has one value for each facet of [`ONE_OF_TWO`].
    pub(crate) fn with_one_value_each() -> Self {
        let mut torrent = Self::plain("a.mkv", Files::Single).with_sources(&[1]);
        torrent.tags.insert("x");
        let content = &mut torrent.contents[0];
        content.kind = Ok(0);
        content.languages.insert("en");
        content.resolution = Some("V720p");
        content.source = Some("BluRay");
        torrent
    }

    pub(crate) fn with_type(mut self, content_type: &'static str) -> Self {
        self.contents[0].kind = Err(Some(content_type));
        self
    }

    pub(crate) fn with_sources(mut self, sources: &[usize]) -> Self {
        let row = Origin {
            seeders: Some(7),
            leechers: None,
            published_at: None,
            seen: 1,
        };
        self.sources = sources.iter().map(|at| (*at, row.clone())).collect();
        self
    }
}

/// What a search has to ask for to find one torrent with one of its contents.
pub(crate) struct Aim {
    /// The torrent's values for each of `FACETS`, in that order. `None` is "unknown".
    pub(crate) values: [Vec<Option<&'static str>>; 8],
    pub(crate) words: Vec<String>,
    pub(crate) size: u64,
}

impl Database {
    /// One for each torrent and content.
    pub(crate) fn aims(&self) -> Vec<Aim> {
        let of = |torrent: &Torrent| {
            let aims = torrent
                .contents
                .iter()
                .map(|content| self.aim(torrent, content));
            aims.collect::<Vec<_>>()
        };
        self.torrents.iter().flat_map(of).collect()
    }

    fn aim(&self, torrent: &Torrent, content: &Content) -> Aim {
        let known = |values: &BTreeSet<&'static str>| values.iter().copied().map(Some).collect();
        let sources = torrent.sources.keys().map(|at| Some(SOURCES[*at].0));
        let files: &[String] = match &torrent.files {
            Files::Single => std::slice::from_ref(&torrent.name),
            Files::Several(files) => files,
            Files::Unknown | Files::TooMany(_) => &[],
        };
        let types = files.iter().filter_map(|file| {
            let (_, extension) = file.rsplit_once('.')?;
            match extension.to_lowercase().as_str() {
                "mkv" => Some("video"),
                "srt" => Some("subtitles"),
                "mp3" => Some("audio"),
                "epub" => Some("document"),
                _ => None,
            }
        });
        let (content_type, genres) = match content.kind {
            Ok(film) => (Some("movie"), self.films[film].clone()),
            Err(content_type) => (content_type, BTreeSet::new()),
        };
        let words = torrent.name.split([' ', '.', '_']);
        Aim {
            values: [
                vec![content_type],
                sources.collect(),
                known(&torrent.tags),
                known(&types.collect()),
                known(&content.languages),
                genres.into_iter().map(|at| Some(GENRE_KEYS[at])).collect(),
                vec![content.resolution],
                vec![content.source],
            ],
            words: words.map(str::to_owned).collect(),
            size: torrent.size,
        }
    }
}

impl Database {
    /// Always the same, whenever and wherever. No two values of a facet have the same name, because
    /// neither server says which of them comes first.
    pub(crate) fn fixed() -> Self {
        let extra = (0..12).map(|at: usize| {
            let name = WORDS[at + 1];
            let (name, files) = match at % 4 {
                0 => (format!("{name} {at}"), Files::Unknown),
                1 => (format!("{name}.{at}.mkv"), Files::Single),
                2 => {
                    let files = vec![format!("{name}/{at}.mkv"), format!("{name}/{at}.srt")];
                    (format!("{name}_{at}"), Files::Several(files))
                }
                _ => (format!("ubuntu {name}"), Files::TooMany(1000)),
            };
            let kind = match at % 5 {
                0 => Ok(1),
                1 => Err(Some("tv_show")),
                2 => Err(None),
                3 => Err(Some("ebook")),
                _ => Err(Some("movie")),
            };
            let mut torrent = Torrent::plain(&name, files).with_sources(&[0, 1, 2][..at % 4]);
            torrent.size = SIZES[at % SIZES.len()];
            torrent.tags = TAGS[..at % 3].iter().copied().collect();
            for (source, row) in &mut torrent.sources {
                row.seeders = (source % 2 == 0).then_some(at as u32);
                row.leechers = at.is_multiple_of(2).then_some(3);
                row.published_at = Some(TIMES[at % 7]);
                row.seen = at as u32;
            }
            let content = &mut torrent.contents[0];
            content.kind = kind;
            content.languages = LANGUAGES[..at % 3].iter().copied().collect();
            content.resolution = at.is_multiple_of(2).then_some(RESOLUTIONS[at % 3]);
            content.source = at.is_multiple_of(3).then_some(VIDEO_SOURCES[at / 3 % 3]);
            content.seeders = (!at.is_multiple_of(4)).then_some(at as u32 / 2);
            content.leechers = (!at.is_multiple_of(3)).then_some(at as u32);
            content.published_at = TIMES[at % 7];
            torrent
        });
        Self {
            films: vec![[0].into(), [0, 1].into()],
            torrents: std::iter::once(Torrent::with_one_value_each())
                .chain(extra)
                .collect(),
        }
    }
}

pub(crate) fn database(g: &mut Source) -> Database {
    let films = *g.pick(&[0, 1, 1, 2, 2, 2]);
    let films: Vec<_> = (0..films)
        .map(|_| {
            let mut genres: BTreeSet<_> = some_of(g, &[0, 1, 2]).into_iter().collect();
            if g.bool_with(0.7) {
                genres.insert(g.index(GENRES.len()));
            }
            genres
        })
        .collect();
    let torrents = *g.pick(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 8, 9, 9, 10, 10]);
    let torrents = (0..torrents).map(|_| torrent(g, films.len())).collect();
    Database { films, torrents }
}

/// Few of `values`, each once.
pub(crate) fn some_of<T: Copy + PartialEq>(g: &mut Source, values: &[T]) -> Vec<T> {
    let mut some = Vec::new();
    for _ in 0..g.int(0..=2_u32) {
        let value = *g.pick(values);
        if !some.contains(&value) {
            some.push(value);
        }
    }
    some
}

fn maybe<T: Copy>(g: &mut Source, values: &[T]) -> Option<T> {
    g.bool_with(0.7).then(|| *g.pick(values))
}

fn words(g: &mut Source) -> String {
    let words = g.int(1..=3_usize);
    let words: Vec<_> = (0..words).map(|_| *g.pick(WORDS)).collect();
    words.join(*g.pick(&[" ", ".", "_"]))
}

fn torrent(g: &mut Source, films: usize) -> Torrent {
    let extension = |g: &mut Source| *g.pick(&["mkv", "MKV", "srt", "mp3", "epub", "odd"]);
    let mut name = words(g);
    let files = match g.int(0..=4_u32) {
        0 => Files::Unknown,
        1 => {
            name = format!("{name}.{}", extension(g));
            Files::Single
        }
        2 => Files::TooMany(g.int(1000..=1001)),
        _ => {
            let files = g.int(1..=3_usize);
            Files::Several(
                (0..files)
                    .map(|index| format!("{index}/{}.{}", words(g), extension(g)))
                    .collect(),
            )
        }
    };
    let sources = some_of(g, &[0, 0, 1, 2, 3]);
    Torrent {
        name,
        size: *g.pick(SIZES),
        files,
        sources: sources
            .into_iter()
            .map(|source| {
                let peers = [0, 1, 1, 2_147_483_647];
                let row = Origin {
                    seeders: maybe(g, &peers),
                    leechers: maybe(g, &peers),
                    published_at: maybe(g, TIMES),
                    seen: g.int(1..=3),
                };
                (source, row)
            })
            .collect(),
        tags: some_of(g, TAGS).into_iter().collect(),
        contents: contents(g, films),
    }
}

fn contents(g: &mut Source, films: usize) -> Vec<Content> {
    let contents = *g.pick(&[1, 1, 1, 2]);
    let mut kinds = Vec::new();
    for _ in 0..contents {
        let kind = if films > 0 && g.bool_with(0.6) {
            Ok(g.index(films))
        } else {
            Err(maybe(g, CONTENT_TYPES))
        };
        if !kinds.contains(&kind) {
            kinds.push(kind);
        }
    }
    kinds
        .into_iter()
        .map(|kind| Content {
            kind,
            languages: some_of(g, LANGUAGES).into_iter().collect(),
            resolution: maybe(g, RESOLUTIONS),
            source: maybe(g, VIDEO_SOURCES),
            seeders: maybe(g, &[0, 0, 1, 5]),
            leechers: maybe(g, &[0, 0, 1, 5]),
            published_at: g.pick(TIMES),
            updated_at: g.pick(TIMES),
        })
        .collect()
}

impl Database {
    /// The same with a part less.
    pub(crate) fn smaller(&self) -> impl Iterator<Item = Self> + '_ {
        let less = |change: &dyn Fn(&mut Self)| {
            let mut smaller = self.clone();
            change(&mut smaller);
            smaller
        };
        let mut all = Vec::new();
        for at in 0..self.torrents.len() {
            all.push(less(&|it| drop(it.torrents.remove(at))));
        }
        for (at, torrent) in self.torrents.iter().enumerate() {
            all.push(less(&|it| it.torrents[at].sources.clear()));
            all.push(less(&|it| it.torrents[at].tags.clear()));
            all.push(less(&|it| it.torrents[at].files = Files::Unknown));
            all.push(less(&|it| it.torrents[at].size = 0));
            all.push(less(&|it| it.torrents[at].name = "a".to_owned()));
            if torrent.contents.len() > 1 {
                all.push(less(&|it| drop(it.torrents[at].contents.remove(0))));
            }
            for content in 0..torrent.contents.len() {
                all.push(less(&|it| {
                    let content = &mut it.torrents[at].contents[content];
                    content.languages.clear();
                    content.resolution = None;
                    content.source = None;
                }));
                all.push(less(&|it| {
                    let content = &mut it.torrents[at].contents[content];
                    content.seeders = None;
                    content.leechers = None;
                    content.published_at = TIMES[0];
                    content.updated_at = TIMES[0];
                }));
            }
        }
        all.into_iter().filter(move |it| it != self)
    }

    /// Replaces everything that a search can see. `now` is a time in SQL.
    pub(crate) async fn write(&self, pool: &PgPool, now: &str) -> sqlx::Result<()> {
        let mut to = pool.begin().await?;
        for table in [
            "torrents",
            "content",
            "content_collections",
            "torrent_sources",
            "metadata_sources",
        ] {
            let sql = format!("DELETE FROM {table}");
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&mut *to)
                .await?;
        }
        sqlx::raw_sql(
            "INSERT INTO metadata_sources (key, name, created_at, updated_at) \
             VALUES ('tmdb', 'TMDB', now(), now())",
        )
        .execute(&mut *to)
        .await?;
        for (key, name) in SOURCES {
            sqlx::query(
                "INSERT INTO torrent_sources (key, name, created_at, updated_at) \
                 VALUES ($1, $2, now(), now())",
            )
            .bind(key)
            .bind(name)
            .execute(&mut *to)
            .await?;
        }
        for (id, name) in GENRES {
            sqlx::query(
                "INSERT INTO content_collections (type, source, id, name, created_at, updated_at) \
                 VALUES ('genre', 'tmdb', $1, $2, now(), now())",
            )
            .bind(id)
            .bind(name)
            .execute(&mut *to)
            .await?;
        }
        for (film, genres) in self.films.iter().enumerate() {
            sqlx::query(
                "INSERT INTO content (type, source, id, title, created_at, updated_at) \
                 VALUES ('movie', 'tmdb', $1, $2, now(), now())",
            )
            .bind(film.to_string())
            .bind(format!("Film {film}"))
            .execute(&mut *to)
            .await?;
            for genre in genres {
                sqlx::query(
                    "INSERT INTO content_collections_content (content_type, content_source, \
                     content_id, content_collection_type, content_collection_source, \
                     content_collection_id) \
                     VALUES ('movie', 'tmdb', $1, 'genre', 'tmdb', $2)",
                )
                .bind(film.to_string())
                .bind(GENRES[*genre].0)
                .execute(&mut *to)
                .await?;
            }
        }
        for (torrent, number) in self.torrents.iter().zip(1_u8..) {
            torrent.write(&[number; 20], now, &mut to).await?;
        }
        to.commit().await
    }
}

impl Torrent {
    async fn write(
        &self,
        hash: &[u8],
        now: &str,
        to: &mut sqlx::PgTransaction<'_>,
    ) -> sqlx::Result<()> {
        let at = |time: &str| time.replace("now()", now);
        let extension = |path: &str| {
            let (_, extension) = path.rsplit_once('.')?;
            Some(extension.to_lowercase())
        };
        let (status, count, paths) = match &self.files {
            Files::Unknown => ("no_info", None, &[][..]),
            Files::Single => ("single", None, &[][..]),
            Files::Several(paths) => ("multi", Some(paths.len() as i32), &paths[..]),
            Files::TooMany(count) => ("over_threshold", Some(*count as i32), &[][..]),
        };
        let extensions: BTreeSet<_> = paths.iter().filter_map(|path| extension(path)).collect();
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, files_status, files_count, \
             file_extensions, created_at, updated_at) \
             VALUES ($1, $2, $3, false, $4::text::\"FilesStatus\", $5, $6, now(), now())",
        )
        .bind(hash)
        .bind(&self.name)
        .bind(self.size as i64)
        .bind(status)
        .bind(count)
        .bind(serde_json::json!(extensions))
        .execute(&mut **to)
        .await?;
        for (path, index) in paths.iter().zip(0_i32..) {
            sqlx::query(
                "INSERT INTO torrent_files (info_hash, index, path, size, created_at, updated_at) \
                 VALUES ($1, $2, $3, 1, now(), now())",
            )
            .bind(hash)
            .bind(index)
            .bind(path)
            .execute(&mut **to)
            .await?;
        }
        for tag in &self.tags {
            sqlx::query(
                "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
                 VALUES ($1, $2, now(), now())",
            )
            .bind(hash)
            .bind(tag)
            .execute(&mut **to)
            .await?;
        }
        for (source, row) in &self.sources {
            // The times are from a list in this file.
            let sql = format!(
                "INSERT INTO torrents_torrent_sources (source, info_hash, seeders, leechers, \
                 seen_count, published_at, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, {}, '2024-03-01 00:00:00.25+00', \
                 '2024-03-02 00:00:00+00')",
                at(row.published_at.unwrap_or("NULL")),
            );
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(SOURCES[*source].0)
                .bind(hash)
                .bind(row.seeders.map(|number| number as i32))
                .bind(row.leechers.map(|number| number as i32))
                .bind(row.seen as i32)
                .execute(&mut **to)
                .await?;
        }

        let mut text = Tsvector::new();
        text.add_text(&self.name, TsvectorWeight::A);
        for path in paths {
            text.add_text(path, TsvectorWeight::D);
        }
        let text = text.to_string();
        for content in &self.contents {
            let (kind, film) = match content.kind {
                Ok(film) => (Some("movie"), Some(film.to_string())),
                Err(kind) => (kind, None),
            };
            let sql = format!(
                "INSERT INTO torrent_contents (info_hash, content_type, content_source, \
                 content_id, languages, video_resolution, video_source, seeders, leechers, size, \
                 files_count, tsv, published_at, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::text::tsvector, \
                 {}, now(), {})",
                at(content.published_at),
                at(content.updated_at),
            );
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(hash)
                .bind(kind)
                .bind(film.as_ref().map(|_| "tmdb"))
                .bind(&film)
                .bind(serde_json::json!(content.languages))
                .bind(content.resolution)
                .bind(content.source)
                .bind(content.seeders.map(|number| number as i32))
                .bind(content.leechers.map(|number| number as i32))
                .bind(self.size as i64)
                .bind(count)
                .bind(&text)
                .execute(&mut **to)
                .await?;
        }
        Ok(())
    }
}
