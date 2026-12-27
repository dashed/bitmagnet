//! The torrents that the driver searches for. Their text comes from the real writer.

use anyhow::Result;
use bitmagnet_classifier::{ClassifierInput, InputFile};
use bitmagnet_model::{serialize_files, BlobFile, InfoHash};
use bitmagnet_processor::{project_unattached_persistence, TorrentContentWrite, TorrentSnapshot};
use sqlx::PgPool;

/// What people search for in the model.
pub(super) const QUERIES: [&str; 4] = ["Known", "New", "InFiles", "Nothing"];
/// How many torrents match each query but `Nothing`. Two, so that some rows can be there without
/// all.
pub(super) const MATCHES: u8 = 2;
/// The path index is not asked for words that are shorter than this.
pub(super) const SHORTEST: u32 = 9;

/// More paths than PostgreSQL's text of a torrent has room for. The word that people look for is
/// in the last one.
const MANY: u32 = 18_000;

/// The word that a request searches for. It begins with a mark that is in nothing else, so that
/// the network shows whose search it is.
pub(super) fn word(request: &str, query: &str, short: bool) -> String {
    let query = match query {
        "InFiles" => "files".to_owned(),
        "Nothing" => "none".to_owned(),
        other => other.to_lowercase(),
    };
    let long = if short { "" } else { "long" };
    format!("zq{request}{query}{long}")
}

/// The one path that a word is in.
pub(super) fn path(request: &str, query: &str) -> String {
    format!("video/{}.mkv", words(request, query))
}

/// The word that the path index is asked for, and the one that is too short for it.
fn words(request: &str, query: &str) -> String {
    let words = [true, false].map(|short| word(request, query, short));
    words.join(" ")
}

/// The request whose word or torrent is in these bytes, which can be written in hexadecimal.
pub(super) fn request_of(bytes: &[u8]) -> Option<String> {
    let after = |mark: &[u8], length: usize| {
        let mut parts = bytes.windows(mark.len() + length);
        parts
            .find(|part| part.starts_with(mark))
            .map(|part| part[mark.len()..].to_vec())
    };
    let letter = after(b"zq", 1).or_else(|| {
        let digits = String::from_utf8(after(b"7a71", 2)?).ok()?;
        Some(vec![u8::from_str_radix(&digits, 16).ok()?])
    })?;
    String::from_utf8(letter).ok()
}

/// The torrents that match, the best first.
pub(super) fn matching(request: &str, query: &str) -> Vec<InfoHash> {
    let numbers = if query == "Nothing" { 0 } else { MATCHES };
    let word = word(request, query, true);
    (1..=numbers)
        .map(|number| {
            let hash = format!("{word:-<18}{number:02}");
            InfoHash::from_slice(hash.as_bytes()).expect("twenty bytes")
        })
        .collect()
}

/// Writes what the crawler and the processor would write.
pub(super) async fn write(pool: &PgPool, request: &str) -> Result<()> {
    for query in QUERIES {
        let words = words(request, query);
        let only_in_files = query == "InFiles";
        for (number, id) in matching(request, query).into_iter().enumerate() {
            let name = if only_in_files {
                format!("Collection {number}")
            } else {
                format!("{words} {number}")
            };
            let mut paths: Vec<String> = (0..if only_in_files { MANY } else { 1 })
                .map(|file| format!("disc {file:05}/scan{file:05} of page{:05}.jpg", file * 7))
                .collect();
            paths.push(path(request, query));
            write_torrent(pool, id, &name, &paths).await?;
        }
    }
    Ok(())
}

async fn write_torrent(pool: &PgPool, id: InfoHash, name: &str, paths: &[String]) -> Result<()> {
    let extension = |path: &str| path.rsplit('.').next().unwrap_or_default().to_owned();
    let files: Vec<BlobFile> = (0..)
        .zip(paths)
        .map(|(index, path)| BlobFile {
            index,
            path: path.clone(),
            extension: extension(path),
            size: 1,
        })
        .collect();
    let size = i64::try_from(files.len())?;
    let input = ClassifierInput {
        id: id.to_string(),
        name: name.to_owned(),
        size: size.try_into()?,
        files_status: "multi".to_owned(),
        extension: None,
        files_count: Some(files.len().try_into()?),
        files: files
            .iter()
            .map(|file| InputFile {
                index: file.index,
                path: file.path.clone(),
                extension: file.extension.clone(),
                size: 1,
            })
            .collect(),
        hint: None,
        contents: Vec::new(),
    };
    let row = TorrentContentWrite {
        id: String::new(),
        info_hash: id.to_string(),
        content_type: Some("movie".to_owned()),
        content_source: None,
        content_id: None,
        languages: Vec::new(),
        episodes: "[]".to_owned(),
        video_resolution: None,
        video_source: None,
        video_codec: None,
        video_3d: None,
        video_modifier: None,
        release_group: None,
        size: size.try_into()?,
        files_count: Some(files.len().try_into()?),
    };
    let created = TorrentSnapshot {
        created_at_micros: 1_700_000_000_000_000,
    };
    let text = project_unattached_persistence(&row, &input, created, &[])?.tsv;

    let blob = serialize_files(&files)?;
    let compressed = i64::try_from(blob.len())?;
    let count = i32::try_from(files.len())?;
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, files_count, \
         files_data, file_extensions, created_at, updated_at) \
         VALUES ($1, $2, $3, false, 'multi', $4, $5, '[\"jpg\", \"mkv\"]', now(), now())",
    )
    .bind(id.as_bytes().as_slice())
    .bind(name)
    .bind(size)
    .bind(count)
    .bind(blob)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO torrent_file_summary (info_hash, file_count, total_size, \
         largest_file_size, extensions, compressed_bytes, created_at, updated_at) \
         VALUES ($1, $2, $3, 1, '[\"jpg\", \"mkv\"]', $4, now(), now())",
    )
    .bind(id.as_bytes().as_slice())
    .bind(count)
    .bind(size)
    .bind(compressed)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO torrent_contents (info_hash, content_type, languages, tsv, size, \
         files_count, published_at, created_at, updated_at) \
         VALUES ($1, 'movie', '[]', $2::text::tsvector, $3, $4, now(), now(), now())",
    )
    .bind(id.as_bytes().as_slice())
    .bind(text)
    .bind(size)
    .bind(count)
    .execute(pool)
    .await?;
    Ok(())
}
