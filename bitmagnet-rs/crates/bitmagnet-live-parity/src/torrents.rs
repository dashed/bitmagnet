//! Generators for whole torrents and classifier flags.
//!
//! Sizes sit around the thresholds of `classifier.core.yml`, and words come
//! from its keyword lists. The `banned` list is not generated: the recorded
//! corpus covers it.

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::prelude::{gens, BoxGen};
use bitmagnet_classifier::{ContentType, FlagValue, Flags};
use serde_json::{json, Map, Value};

use crate::names::{extension, release_name_with, Pieces};
use crate::oracle::{go, Request};

const MB: u64 = 1_000_000;

/// `kar` and `k` matter because `names` respells `k` as U+212A, which is longer
/// than the letter it lower-cases to.
#[rustfmt::skip]
const EXTENSIONS: &[&str] = &[
    "k", "kar", "mkv", "mp4", "avi", "iso", "ts", "mp3", "flac", "m4b", "m4b", "dsf", "ape", "cbz",
    "epub", "pdf", "jpg", "png", "exe", "bin", "srt", "nfo", "txt", "unknownext",
];

#[rustfmt::skip]
const KEYWORDS: &[&str] = &[
    "audiobook", "Audiobooks", "book", "unabridged", "narrated", "novels", "autobiography",
    "discography", "V.A.", "VA", "V A", "various artists", "variousartists", "ep", "LP", "vinyl",
    "House", "xxx", "axxxb", "hardcore", "pov", "onlyfans",
];

pub const CONTENT_TYPES: &[&str] = &[
    "movie",
    "tv_show",
    "music",
    "ebook",
    "comic",
    "audiobook",
    "software",
    "xxx",
];

/// One file: the pieces of its path, and its size.
#[derive(Clone, Debug, PartialEq)]
pub struct File {
    pub path: Pieces,
    pub size: u64,
}

/// A torrent as the classifier sees it, before the workflow runs.
#[derive(Clone, Debug, PartialEq)]
pub struct Torrent {
    pub name: Pieces,
    pub status: String,
    pub size: u64,
    pub files: Vec<File>,
    /// Content type, and whether the hint also names a content ID.
    pub hint: Option<(String, bool)>,
}

impl Torrent {
    /// The shape both `classifierInput` in Go and `ClassifierInput` in Rust
    /// decode. Extensions are derived, as in the database, where both are
    /// generated columns and only a single-file torrent has its own.
    pub fn to_json(&self) -> Value {
        let name = self.name.concat();
        let mut out = Map::new();
        out.insert("id".into(), json!("generated"));
        out.insert("size".into(), json!(self.size));
        out.insert("filesStatus".into(), json!(self.status));
        if self.status == "single" {
            let extension = stored_extension(&name);
            if !extension.is_empty() {
                out.insert("extension".into(), json!(extension));
            }
        }
        out.insert("name".into(), json!(name));
        if !self.files.is_empty() {
            out.insert("filesCount".into(), json!(self.files.len()));
            let files = self.files.iter().enumerate().map(|(index, file)| {
                let path = file.path.concat();
                let extension = stored_extension(&path);
                json!({ "index": index, "path": path, "extension": extension, "size": file.size })
            });
            out.insert("files".into(), files.collect());
        }
        if let Some((content_type, with_id)) = &self.hint {
            let mut hint = json!({ "contentType": content_type });
            if *with_id {
                hint["contentSource"] = json!("tmdb");
                hint["contentId"] = json!("603");
            }
            out.insert("hint".into(), hint);
        }
        Value::Object(out)
    }
}

/// Go's rule, which agrees with the generated columns under `en_US.utf8`.
fn stored_extension(path: &str) -> String {
    go(&Request {
        op: "extension",
        text: path,
        ..Request::default()
    })
}

fn owned(words: &[&str]) -> Vec<String> {
    words.iter().map(|w| (*w).to_string()).collect()
}

/// A release name, most often with an extension.
fn name() -> BoxGen<Pieces> {
    (
        release_name_with(KEYWORDS),
        gens::option(extension(EXTENSIONS)),
    )
        .iso(
            |(mut pieces, extension)| {
                pieces.extend(extension.map(|extension| format!(".{extension}")));
                pieces
            },
            // Every list of pieces is also one without an extension.
            |pieces: &Pieces| (pieces.clone(), None),
        )
        .boxed()
}

/// Most often a threshold or its neighbour, where an off-by-one shows.
fn size() -> BoxGen<u64> {
    let limits = vec![0, 1, 50 * MB, 50 * MB + 1, 100 * MB, 100 * MB + 1];
    let large = vec![4_294_967_296, 1_000_000_000_000];
    gens::frequency(vec![
        (6, gens::pick_from(limits).boxed()),
        (1, gens::pick_from(large).boxed()),
        (2, gens::int(0..=300 * MB).boxed()),
    ])
    .boxed()
}

/// A torrent with up to four files. The parts vary independently, so some
/// combinations never occur in production; the two languages must still agree.
pub fn torrent() -> BoxGen<Torrent> {
    let file = (name(), size()).iso(
        |(path, size)| File { path, size },
        |file: &File| (file.path.clone(), file.size),
    );
    let status = gens::pick_from(owned(&["single", "multi", "no_info", "over_threshold"]));
    let hint = gens::option((gens::pick_from(owned(CONTENT_TYPES)), gens::bool()));
    let files = gens::vec(file).len(0..=4);
    (name(), status, size(), files, hint)
        .iso(
            |(name, status, size, files, hint)| Torrent {
                name,
                status,
                size,
                files,
                hint,
            },
            |t: &Torrent| {
                let files = t.files.clone();
                (
                    t.name.clone(),
                    t.status.clone(),
                    t.size,
                    files,
                    t.hint.clone(),
                )
            },
        )
        .boxed()
}

/// The attach flags off, so no content source is asked, and the delete flags
/// varied.
pub fn flags(delete_xxx: bool, delete: &[String]) -> (Flags, Value) {
    let mut flags = bitmagnet_classifier::Classifier::flags_off();
    flags.insert("delete_xxx".into(), FlagValue::Bool(delete_xxx));
    let types = delete.iter().filter_map(|name| ContentType::parse(name));
    flags.insert(
        "delete_content_types".into(),
        FlagValue::ContentTypeList(types.collect()),
    );
    let go = json!({
        "local_search_enabled": false,
        "apis_enabled": false,
        "tmdb_enabled": false,
        "delete_xxx": delete_xxx,
        "delete_content_types": delete,
    });
    (flags, go)
}
