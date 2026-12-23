//! A side's database: the scenario's rows in, everything committed out.

use std::collections::BTreeMap;

use bitmagnet_model::{
    file_extension_from_path, serialize_files, BlobFile, Content, ContentAttribute,
    ContentCollection,
};
use serde_json::Value;
use sqlx::PgPool;

use crate::scenario::{Hint, Kind, Row, Scenario, Title, Torrent};
use crate::tmdb::genres;

/// When the seeded rows were written.
const SEEDED: &str = "2024-01-02 03:04:05.123456+00";

/// The tables a job can touch.
const TABLES: &[&str] = &[
    "content",
    "content_attributes",
    "content_collections",
    "content_collections_content",
    "deleted_torrents",
    "queue_jobs",
    "torrent_contents",
    "torrent_files",
    "torrent_hints",
    "torrent_tags",
    "torrents",
    "torrents_torrent_sources",
];

/// The rows of each table, in a fixed order.
pub(crate) type Committed = BTreeMap<&'static str, Vec<String>>;

async fn execute(pool: &PgPool, sql: &'static str, values: &[Option<String>]) {
    let mut query = sqlx::query(sql);
    for value in values {
        query = query.bind(value);
    }
    query
        .execute(pool)
        .await
        .unwrap_or_else(|error| panic!("{sql} with {values:?}: {error}"));
}

fn text(value: impl ToString) -> Option<String> {
    Some(value.to_string())
}

pub(crate) async fn seed(pool: &PgPool, scenario: &Scenario) {
    for sql in [
        "DELETE FROM queue_jobs",
        "DELETE FROM torrents",
        "DELETE FROM deleted_torrents",
        "DELETE FROM content",
        "DELETE FROM content_collections",
    ] {
        execute(pool, sql, &[]).await;
    }
    for title in scenario.titles.iter().filter(|title| title.local) {
        seed_title(pool, title).await;
    }
    for (index, torrent) in scenario.torrents.iter().enumerate() {
        seed_torrent(pool, scenario, &scenario.info_hash(index), torrent).await;
    }
}

/// A title as an earlier job stored it.
async fn seed_title(pool: &PgPool, title: &Title) {
    let details = &title.details;
    let id = title.id.to_string();
    let content_type = title.kind.content_type();
    let collections = genres(title).map(|(id, name)| ("genre", id, name));
    let collections: Vec<_> = collections
        .chain((details.collection).then_some(("franchise", 2344, "The Collection")))
        .collect();
    let mut attributes = Vec::new();
    if details.imdb {
        attributes.push(("imdb", "id", title.imdb_id()));
        if title.kind == Kind::Show {
            attributes.push(("tvdb", "id", id.clone()));
        }
    }
    let mut content = Content {
        content_type: title.kind.model(),
        source: "tmdb".into(),
        id: id.clone(),
        title: title.name.into(),
        release_date: None,
        release_year: title.year.map(u32::from),
        adult: Some(title.kind == Kind::Adult),
        original_language: Some("en".into()),
        original_title: Some(title.original_name.into()),
        overview: Some("Stored.".into()),
        runtime: None,
        popularity: None,
        vote_average: None,
        vote_count: None,
        created_at: None,
        updated_at: None,
        tsv: Default::default(),
        collections: collections
            .iter()
            .map(|(kind, id, name)| ContentCollection {
                collection_type: (*kind).into(),
                source: "tmdb".into(),
                id: id.to_string(),
                name: (*name).into(),
            })
            .collect(),
        attributes: attributes
            .iter()
            .map(|(source, key, value)| ContentAttribute {
                content_type: title.kind.model(),
                content_source: "tmdb".into(),
                content_id: id.clone(),
                source: (*source).into(),
                key: (*key).into(),
                value: value.clone(),
            })
            .collect(),
    };
    content.update_tsv();
    execute(
        pool,
        "INSERT INTO content (type, source, id, title, original_title, release_date, release_year, \
         adult, original_language, overview, popularity, vote_average, vote_count, tsv, \
         created_at, updated_at) \
         VALUES ($1, 'tmdb', $2, $3, $4, $5::date, $6::int, $7::bool, 'en', 'Stored.', \
                 $8::float8, $9::float8, 12, $10::tsvector, $11::timestamptz, $11::timestamptz)",
        &[
            text(content_type),
            text(&id),
            text(title.name),
            text(title.original_name),
            title.date(),
            title.year.map(|year| year.to_string()),
            text(title.kind == Kind::Adult),
            text(details.popularity),
            text(details.vote_average),
            text(&content.tsv),
            text(SEEDED),
        ],
    )
    .await;
    for (source, key, value) in attributes {
        execute(
            pool,
            "INSERT INTO content_attributes (content_type, content_source, content_id, source, \
             key, value, created_at, updated_at) \
             VALUES ($1, 'tmdb', $2, $3, $4, $5, $6::timestamptz, $6::timestamptz)",
            &[
                text(content_type),
                text(&id),
                text(source),
                text(key),
                text(value),
                text(SEEDED),
            ],
        )
        .await;
    }
    for (kind, collection, name) in collections {
        execute(
            pool,
            "INSERT INTO content_collections (type, source, id, name, created_at, updated_at) \
             VALUES ($1, 'tmdb', $2, $3, $4::timestamptz, $4::timestamptz) ON CONFLICT DO NOTHING",
            &[text(kind), text(collection), text(name), text(SEEDED)],
        )
        .await;
        execute(
            pool,
            "INSERT INTO content_collections_content (content_type, content_source, content_id, \
             content_collection_type, content_collection_source, content_collection_id) \
             VALUES ($1, 'tmdb', $2, $3, 'tmdb', $4)",
            &[text(content_type), text(&id), text(kind), text(collection)],
        )
        .await;
    }
}

async fn seed_torrent(pool: &PgPool, scenario: &Scenario, hash: &str, torrent: &Torrent) {
    let files: Vec<BlobFile> = (0_u32..)
        .zip(&torrent.files)
        .map(|(index, (path, size))| BlobFile {
            index,
            path: path.clone(),
            extension: file_extension_from_path(path).unwrap_or_default(),
            size: u64::try_from(*size).expect("a size"),
        })
        .collect();
    let stored = (torrent.status == "multi").then(|| serialize_files(&files).expect("a file list"));
    let mut name = torrent.name.concat();
    if torrent.banned {
        name.push_str(" paedo marker");
    }
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, files_count, \
         files_data, created_at, updated_at) \
         VALUES (decode($1, 'hex'), $2, $3, false, $4::\"FilesStatus\", $5, $6, \
                 $7::timestamptz, $7::timestamptz)",
    )
    .bind(hash)
    .bind(name)
    .bind(torrent.size)
    .bind(torrent.status)
    .bind(match torrent.status {
        "multi" => Some(i32::try_from(files.len()).expect("a file count")),
        "over_threshold" => Some(5_000),
        _ => None,
    })
    .bind(stored)
    .bind(SEEDED)
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("seed {torrent:?}: {error}"));
    execute(
        pool,
        "INSERT INTO torrents_torrent_sources (source, info_hash, seeders, leechers, \
         published_at, created_at, updated_at) \
         VALUES ('dht', decode($1, 'hex'), $2::int, $2::int, $3::timestamptz, \
                 $4::timestamptz, $4::timestamptz)",
        &[
            text(hash),
            torrent.seeders.map(|seeders| seeders.to_string()),
            torrent
                .published
                .then(|| "2023-05-06 07:08:09.654321+00".to_owned()),
            text(SEEDED),
        ],
    )
    .await;
    if let Some(hint) = &torrent.hint {
        seed_hint(pool, hash, hint).await;
    }
    for row in &torrent.rows {
        let (content_type, id) = match row {
            Row::Unmatched(content_type) => (content_type.map(str::to_owned), None),
            Row::Matched(id) => match scenario.title(*id).filter(|title| title.local) {
                Some(title) => (text(title.kind.content_type()), text(id)),
                None => continue,
            },
        };
        // Every attribute is one that no classification gives, so that a value
        // left over from this row shows.
        execute(
            pool,
            "INSERT INTO torrent_contents (info_hash, content_type, content_source, content_id, \
             languages, episodes, video_resolution, video_source, video_codec, video_3d, \
             video_modifier, release_group, tsv, seeders, leechers, published_at, size, \
             files_count, created_at, updated_at) \
             VALUES (decode($1, 'hex'), $2, CASE WHEN $3 IS NOT NULL THEN 'tmdb' END, $3, \
                     '[\"vi\"]', '{\"99\":{\"99\":{}}}', 'V4320p', 'WORKPRINT', 'DivX', 'V3DOU', \
                     'RAWHD', 'LEFTOVER', '''leftover'':1', 999, 999, $4::timestamptz, 999, 999, \
                     $4::timestamptz, $4::timestamptz) ON CONFLICT DO NOTHING",
            &[text(hash), content_type, id, text(SEEDED)],
        )
        .await;
    }
    if torrent.tagged {
        execute(
            pool,
            "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
             VALUES (decode($1, 'hex'), 'kept', $2::timestamptz, $2::timestamptz)",
            &[text(hash), text(SEEDED)],
        )
        .await;
    }
}

async fn seed_hint(pool: &PgPool, hash: &str, hint: &Hint) {
    let owned = |value: Option<&str>| value.map(str::to_owned);
    execute(
        pool,
        "INSERT INTO torrent_hints (info_hash, content_type, content_source, content_id, title, \
         release_year, languages, episodes, video_resolution, video_source, video_codec, \
         video_3d, video_modifier, release_group, created_at, updated_at) \
         VALUES (decode($1, 'hex'), $2, $3, $4, 'Ignored', 1901, $5::jsonb, $6::jsonb, $7, $8, \
                 $9, $10, $11, $12, $13::timestamptz, $13::timestamptz)",
        &[
            text(hash),
            text(hint.content_type),
            hint.content.as_ref().map(|(source, _)| source.to_string()),
            hint.content.as_ref().map(|(_, id)| id.clone()),
            owned(hint.languages),
            owned(hint.episodes),
            owned(hint.video_resolution),
            owned(hint.video_source),
            owned(hint.video_codec),
            owned(hint.video_3d),
            owned(hint.video_modifier),
            owned(hint.release_group),
            text(SEEDED),
        ],
    )
    .await;
}

/// Every row but the job that ran, whose id is `job`.
pub(crate) async fn read(pool: &PgPool, job: &str) -> Committed {
    let mut committed = Committed::new();
    for table in TABLES {
        let sql = format!("SELECT to_jsonb(t)::text FROM {table} t");
        let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(pool)
            .await
            .unwrap_or_else(|error| panic!("read {table}: {error}"));
        let mut rows: Vec<Value> = rows
            .iter()
            .map(|row| serde_json::from_str(row).expect("a row"))
            .collect();
        if *table == "queue_jobs" {
            rows.retain(|row| row["id"] != job);
        }
        let mut rows: Vec<String> = rows.into_iter().map(comparable).collect();
        rows.sort();
        committed.insert(table, rows);
    }
    committed
}

/// The row without what differs between any two runs: a generated id, and the
/// exact time of a write. Whether it was written now or before is kept.
fn comparable(mut row: Value) -> String {
    for column in ["created_at", "updated_at", "run_after", "deleted_at"] {
        if let Some(Value::String(time)) = row.get_mut(column) {
            if !time.starts_with("2024-01-02T03:04:05.123456") {
                *time = "now".to_owned();
            }
        }
    }
    let Some(payload) = row.get_mut("payload") else {
        return row.to_string();
    };
    // Go appends the torrents that failed in the order they finish, and the
    // fingerprint covers that order.
    let Value::Array(hashes) = &mut payload["InfoHashes"] else {
        panic!("a job without hashes: {row}");
    };
    let in_order = hashes.len() < 2;
    hashes.sort_by_key(Value::to_string);
    let row = row.as_object_mut().expect("a job");
    row.remove("id");
    if !in_order {
        row.remove("fingerprint");
    }
    Value::Object(std::mem::take(row)).to_string()
}
