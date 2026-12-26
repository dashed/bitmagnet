//! The torrents that both servers read. They are made from a fixed seed, so a request that fails
//! once fails again.

use bitmagnet_campaign::prelude::*;
use bitmagnet_live_parity::names::{free_text, release_name, Pieces};
use bitmagnet_model::{file_extension_from_path, serialize_files, BlobFile};
use sqlx::PgPool;

use crate::files::{Files, FilesOf};

const SEEDED: &str = "2024-01-02 03:04:05.123456+00";

pub(crate) const TORRENTS: usize = 700;

/// Names of a kind that a title or a release group can have, with what XML escapes or refuses.
const HARD_NAMES: &[&str] = &[
    "Tom & Jerry <1965> \"Remastered\" 'uncut'",
    "a]]>b <![CDATA[c]]> &amp; &#38; &lt;",
    "tab\there, line\nbreak, return\rhere",
    "control \u{1}\u{8}\u{b}\u{c}\u{1f}\u{7f}\u{80}\u{85}\u{9f}",
    "not allowed \u{fffe}\u{ffff}, allowed \u{fffd}\u{10000}\u{10ffff}\u{2028}",
    "100% legal + free; 50/50? #1 [x] {y} ~z\\w|v^u`t",
    "  spaces  at  both  ends  ",
    "",
];

/// Words that many names have, so that a search for one finds more than a page.
pub(crate) const WORDS: &[&str] = &["nebula", "aurora", "comet", "titan", "x"];

/// A video codec that neither Go nor Rust has a name for. One torrent has it, and the only one with
/// this word. It has the earliest date, so that the other feeds are still compared.
pub(crate) const ODD_CODEC: &str = "AV9";
pub(crate) const ODD_CODEC_WORD: &str = "oddcodec";

const CONTENT_TYPES: &[Option<&str>] = &[
    Some("movie"),
    Some("movie"),
    Some("tv_show"),
    Some("tv_show"),
    Some("music"),
    Some("ebook"),
    Some("comic"),
    Some("audiobook"),
    Some("software"),
    Some("game"),
    Some("xxx"),
    None,
    None,
];

const RESOLUTIONS: &[Option<&str>] = &[
    None,
    Some("V360p"),
    Some("V480p"),
    Some("V480p"),
    Some("V720p"),
    Some("V1080p"),
    Some("V1440p"),
    Some("V2160p"),
    Some("V4320p"),
];

const EPISODES: &[Option<&str>] = &[
    None,
    Some("{}"),
    Some(r#"{"1":{}}"#),
    Some(r#"{"1":{"1":{}}}"#),
    Some(r#"{"1":{"1":{},"2":{},"10":{}}}"#),
    Some(r#"{"2":{"3":{},"4":{}},"10":{},"1":{}}"#),
    Some(r#"{"0":{"0":{}}}"#),
    Some(r#"{"2024":{"366":{}}}"#),
];

/// Titles that the database knows, by type and TMDB id. The last value is the IMDb id.
pub(crate) const TITLES: &[(&str, &str, Option<&str>)] = &[
    ("movie", "101", Some("tt0000101")),
    ("movie", "102", Some("tt0000102")),
    ("movie", "103", None),
    ("tv_show", "101", Some("tt0000201")),
    ("tv_show", "202", Some("tt0000202")),
    ("tv_show", "203", Some("tt")),
    ("movie", "204", Some("0000204")),
    ("movie", "205", Some("7")),
];

/// Returns what the torrents say about their files.
pub(crate) async fn seed(pool: &PgPool) -> FilesOf {
    for (content_type, id, imdb) in TITLES {
        let year = (*id != "103").then(|| "2021".to_owned());
        execute(
            pool,
            "INSERT INTO content (type, source, id, title, release_year, tsv, created_at, \
             updated_at) VALUES ($1, 'tmdb', $2, 'A title', $3::int, '', $4::timestamptz, \
             $4::timestamptz)",
            &[text(content_type), text(id), year, text(SEEDED)],
        )
        .await;
        if let Some(imdb) = imdb {
            execute(
                pool,
                "INSERT INTO content_attributes (content_type, content_source, content_id, \
                 source, key, value, created_at, updated_at) VALUES ($1, 'tmdb', $2, 'imdb', \
                 'id', $3, $4::timestamptz, $4::timestamptz)",
                &[text(content_type), text(id), text(imdb), text(SEEDED)],
            )
            .await;
        }
    }
    let mut source = Source::new(20_261_224, 10);
    let mut files_of = FilesOf::new();
    for number in 0..TORRENTS {
        let (hash, files) = seed_torrent(pool, &mut source, number).await;
        files_of.insert(hash, files);
    }
    let (hash, files) = seed_the_odd_codec(pool).await;
    files_of.insert(hash, files);
    execute(pool, "ANALYZE", &[]).await;
    files_of
}

async fn seed_the_odd_codec(pool: &PgPool) -> (String, Files) {
    let hash = "f".repeat(40);
    execute(
        pool,
        "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at) \
         VALUES (decode($1, 'hex'), $2, 1, false, 'no_info', $3::timestamptz, $3::timestamptz)",
        &[text(&hash), text(ODD_CODEC_WORD), text(SEEDED)],
    )
    .await;
    execute(
        pool,
        "INSERT INTO torrent_contents (info_hash, languages, video_codec, tsv, published_at, size, \
         created_at, updated_at) VALUES (decode($1, 'hex'), '[]', $2, to_tsvector('simple', $3), \
         '0001-01-01 00:00:00+00', 1, $4::timestamptz, $4::timestamptz)",
        &[
            text(&hash),
            text(ODD_CODEC),
            text(ODD_CODEC_WORD),
            text(SEEDED),
        ],
    )
    .await;
    let files = Files {
        saved: None,
        in_list: 0,
    };
    (hash, files)
}

fn name(g: &mut Source, number: usize) -> String {
    let pieces: Pieces = match g.int(0..=5) {
        0 => vec![(*g.pick(HARD_NAMES)).to_owned()],
        1 | 2 => g.draw(&free_text()),
        _ => g.draw(&release_name()),
    };
    let word = *g.pick(WORDS);
    // PostgreSQL has no text with a NUL.
    format!("{}{word} {number}", pieces.concat()).replace('\0', "")
}

async fn seed_torrent(pool: &PgPool, g: &mut Source, number: usize) -> (String, Files) {
    let hash = format!("{:040x}", (number as u128 + 1) * 0x9e37_79b9_7f4a_7c15);
    let name = name(g, number);
    let size = *g.pick(&[0_i64, 1, 734_003_200, 8_589_934_592, i64::MAX]);
    let files: Vec<BlobFile> = (0..g.int(0..=3_u32))
        .map(|index| {
            let path = format!("dir/{index} {name}.mkv").replace('\n', " ");
            BlobFile {
                index,
                extension: file_extension_from_path(&path).unwrap_or_default(),
                path,
                size: 1,
            }
        })
        .collect();
    let blob = g
        .bool_with(0.8)
        .then(|| serialize_files(&files).expect("a file list"));
    let in_list = blob.as_ref().map_or(0, |_| files.len() as u32);
    // The right number, none, 0, and one more than the list has or than there is a list for.
    let saved = *g.pick(&[Some(in_list), None, Some(0), Some(in_list + 1)]);
    // Neither, one or both of the later hashes.
    let has_v1 = g.bool_with(0.2);
    let has_v2 = g.bool_with(0.1);
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, files_data, \
         files_count, info_hash_v1, info_hash_v2, created_at, updated_at) \
         VALUES (decode($1, 'hex'), $2, $3, false, 'multi', $4, $8, \
                 CASE WHEN $5 THEN decode($1, 'hex') END, \
                 CASE WHEN $6 THEN sha256(decode($1, 'hex')) END, \
                 $7::timestamptz, $7::timestamptz)",
    )
    .bind(&hash)
    .bind(&name)
    .bind(size)
    .bind(&blob)
    .bind(has_v1)
    .bind(has_v2)
    .bind(SEEDED)
    .bind(saved.map(|saved| i32::try_from(saved).expect("a few")))
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("torrent {number} {name:?}: {error}"));
    // An older list can have no summary.
    if blob.is_some() && g.bool_with(0.7) {
        execute(
            pool,
            "INSERT INTO torrent_file_summary (info_hash, file_count) \
             VALUES (decode($1, 'hex'), $2::int)",
            &[text(&hash), text(files.len())],
        )
        .await;
    }
    for source in ["dht", "rarbg"] {
        if g.bool() {
            let count = |g: &mut Source| *g.pick(&[None, Some("0"), Some("7"), Some("2147483647")]);
            let (seeders, leechers) = (count(g), count(g));
            execute(
                pool,
                "INSERT INTO torrents_torrent_sources (source, info_hash, seeders, leechers, \
                 created_at, updated_at) VALUES ($1, decode($2, 'hex'), $3::int, $4::int, \
                 $5::timestamptz, $5::timestamptz)",
                &[
                    text(source),
                    text(&hash),
                    seeders.map(str::to_owned),
                    leechers.map(str::to_owned),
                    text(SEEDED),
                ],
            )
            .await;
        }
    }
    if g.bool_with(0.3) {
        execute(
            pool,
            "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
             VALUES (decode($1, 'hex'), 'kept', $2::timestamptz, $2::timestamptz)",
            &[text(&hash), text(SEEDED)],
        )
        .await;
    }
    // A torrent can have several rows. Most have one.
    let title = g.pick(TITLES);
    let mut rows = vec![if g.bool_with(0.3) {
        (Some(title.0), Some(title.1))
    } else {
        (*g.pick(CONTENT_TYPES), None)
    }];
    if g.bool_with(0.1) && rows[0].0 != Some("xxx") {
        rows.push((Some("xxx"), None));
    }
    for (content_type, id) in rows {
        // Many torrents have the same date, down to the microsecond.
        let published = match g.int(0..=6) {
            0 => "1999-01-01 00:00:00+00".to_owned(),
            1 | 2 => "2024-05-06 07:08:09.5+00".to_owned(),
            3 => format!("2024-05-06 07:08:09.{:06}+00", g.int(499_990..=500_010)),
            4 => (*g.pick(&["1969-12-31 23:59:58.5+00", "0099-02-03 00:00:00+00"])).to_owned(),
            _ => format!("20{:02}-02-28 23:59:59+00", g.int(0..=26)),
        };
        execute(
            pool,
            "INSERT INTO torrent_contents (info_hash, content_type, content_source, content_id, \
             languages, episodes, video_resolution, video_codec, video_3d, release_group, tsv, \
             published_at, size, created_at, updated_at) \
             VALUES (decode($1, 'hex'), $2, CASE WHEN $3 IS NOT NULL THEN 'tmdb' END, $3, '[]', \
                     $4::jsonb, $5, $6, $7, $8, to_tsvector('simple', $9), $10::timestamptz, \
                     $11::bigint, $12::timestamptz, $12::timestamptz)",
            &[
                text(&hash),
                content_type.map(str::to_owned),
                id.map(str::to_owned),
                g.pick(EPISODES).map(str::to_owned),
                g.pick(RESOLUTIONS).map(str::to_owned),
                g.pick(&[None, Some("x264"), Some("x265"), Some("XviD")])
                    .map(str::to_owned),
                g.pick(&[None, None, Some("V3D"), Some("V3DSBS"), Some("V3DOU")])
                    .map(str::to_owned),
                g.pick(&[None, Some("GROUP"), Some("<&\"'>"), Some("")])
                    .map(str::to_owned),
                text(&name),
                text(published),
                text(size),
                text(SEEDED),
            ],
        )
        .await;
    }
    (hash, Files { saved, in_list })
}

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
