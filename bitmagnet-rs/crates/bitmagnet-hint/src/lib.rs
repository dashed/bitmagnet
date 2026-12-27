//! The importer checks proposed hints with the same decoder that the worker uses on read.

use std::collections::BTreeMap;

use bitmagnet_model::ContentType;
use bitmagnet_release::{
    Episodes, Video3D, VideoCodec, VideoModifier, VideoResolution, VideoSource,
};

/// A `torrent_hints` row as PostgreSQL returns it, before Go's GORM scan.
///
/// The jsonb columns are their text rendering; `title` and `release_year` are
/// absent because Go never reads them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoredHint {
    pub content_type: String,
    pub content_source: Option<String>,
    pub content_id: Option<String>,
    pub languages: Option<String>,
    pub episodes: Option<String>,
    pub video_resolution: Option<String>,
    pub video_source: Option<String>,
    pub video_codec: Option<String>,
    pub video_3d: Option<String>,
    pub video_modifier: Option<String>,
    pub release_group: Option<String>,
}

impl StoredHint {
    /// The hint as Go's `model.TorrentHint` scan reads it, or the column the
    /// writer cannot reproduce it from.
    ///
    /// Go fails the whole job's load on every value it rejects, so refusing
    /// one leaves the job to Go, which fails it as before. A few values Go
    /// accepts are refused too, because Rust would not write them back the way
    /// Go does or does not need to read them at all. The
    /// `testdata/parity/torrent-hint-decode` fixture, generated from Go's own
    /// scan, pins both sets.
    ///
    /// # Errors
    ///
    /// The name of the first column whose value is refused.
    pub fn decode(self) -> Result<CurrentHint, &'static str> {
        // Go's go-enum scan folds case; only the canonical spelling is taken.
        if self.content_type.parse::<ContentType>().is_err() {
            return Err("content_type");
        }
        match (self.content_source.as_deref(), self.content_id.as_deref()) {
            // A non-NULL empty source is valid in Go (`hasHintedContentId`) and
            // indistinguishable from no source in Rust.
            (Some(""), _) => return Err("content_source"),
            (Some(_), id) if !id.is_some_and(is_reproducible_content_id) => {
                return Err("content_id");
            }
            _ => {}
        }
        let attributes = HintAttributes {
            episodes: decode_episodes(self.episodes.as_deref())?,
            languages: decode_languages(self.languages.as_deref())?,
            video_resolution: decode_video(
                self.video_resolution,
                VideoResolution::ALL,
                VideoResolution::as_str,
                "video_resolution",
            )?,
            video_source: decode_video(
                self.video_source,
                VideoSource::ALL,
                VideoSource::as_str,
                "video_source",
            )?,
            video_codec: decode_video(
                self.video_codec,
                VideoCodec::ALL,
                VideoCodec::as_str,
                "video_codec",
            )?,
            video_3d: decode_video(self.video_3d, Video3D::ALL, Video3D::as_str, "video_3d")?,
            video_modifier: decode_video(
                self.video_modifier,
                VideoModifier::ALL,
                VideoModifier::as_str,
                "video_modifier",
            )?,
            // Go applies a valid empty group too.
            release_group: self.release_group,
        };
        Ok(CurrentHint {
            content_type: self.content_type,
            content_source: self.content_source,
            content_id: self.content_id,
            attributes,
        })
    }
}

/// A sourced hint's id must be safe to put in a TMDB path as it stands.
///
/// Go concatenates `"/find/" + id` raw, while Rust's client parses the URL, so
/// an id with a separator, an escape or a leading dot (`..`) would not reach
/// TMDB as the same request.
fn is_reproducible_content_id(id: &str) -> bool {
    let mut bytes = id.bytes();
    bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// `languages` as Go's `Languages.UnmarshalJSON` reads it, limited to what
/// Go's `MarshalJSON` writes: lowercase alpha-2 codes. Go also takes alpha-3
/// codes, names and aliases in any case, and picks among ambiguous aliases by
/// map order.
fn decode_languages(text: Option<&str>) -> Result<Vec<String>, &'static str> {
    let Some(text) = text else {
        return Ok(Vec::new());
    };
    let codes = serde_json::from_str::<Option<Vec<String>>>(text)
        .map_err(|_| "languages")?
        .unwrap_or_default();
    if codes
        .iter()
        .any(|code| bitmagnet_release::parse_language(code).as_deref() != Some(code.as_str()))
    {
        return Err("languages");
    }
    // Go's set, rendered in `Languages.Slice()` order.
    Ok(bitmagnet_release::slice_order(codes))
}

/// `episodes` as Go's JSON decode into `map[int]map[int]struct{}` reads it,
/// limited to the shape Go's encoder writes: seasons with canonical decimal
/// keys, each an object of episodes whose values are `{}`.
///
/// 🚨 `{"1": null}` decodes in Go to a nil episode map, which Go then persists
/// as `{"1":null}`; Rust's set cannot carry that, so it is refused. So are
/// `"01"`, `"+1"` and `"-1"` keys, numbers above `u16`, and episode values
/// other than `{}`.
fn decode_episodes(text: Option<&str>) -> Result<Episodes, &'static str> {
    let Some(text) = text else {
        return Ok(Episodes::new());
    };
    let Some(seasons) =
        serde_json::from_str::<Option<BTreeMap<String, BTreeMap<String, serde_json::Value>>>>(text)
            .map_err(|_| "episodes")?
    else {
        return Ok(Episodes::new());
    };
    let mut episodes = Episodes::allocated();
    for (season, numbers) in seasons {
        let season = canonical_number(&season).ok_or("episodes")?;
        if numbers.is_empty() {
            episodes.add_season(season);
        }
        for (episode, value) in numbers {
            if !value.as_object().is_some_and(serde_json::Map::is_empty) {
                return Err("episodes");
            }
            episodes.add_episode(season, canonical_number(&episode).ok_or("episodes")?);
        }
    }
    Ok(episodes)
}

/// A JSON object key as Go's encoder writes an `int`: no sign, no leading zero.
///
/// Bounded to `u16`, because the writer persists episodes through their
/// `S01E02` rendering and parses each number back as one; Go takes any `int`.
fn canonical_number(key: &str) -> Option<i64> {
    let canonical = key == "0"
        || (!key.is_empty()
            && !key.starts_with('0')
            && key.bytes().all(|byte| byte.is_ascii_digit()));
    canonical
        .then(|| key.parse::<u16>().ok())
        .flatten()
        .map(i64::from)
}

/// A video attribute as Go's go-enum scan reads it: the canonical spelling,
/// matched ignoring ASCII case. Go lowercases with Unicode rules, so it also
/// takes a few non-ASCII spellings (`WOR\u{212A}PRINT`), which are refused.
fn decode_video<T: Copy>(
    value: Option<String>,
    all: &[T],
    as_str: fn(T) -> &'static str,
    column: &'static str,
) -> Result<Option<String>, &'static str> {
    value
        .map(|value| {
            all.iter()
                .map(|variant| as_str(*variant))
                .find(|canonical| canonical.eq_ignore_ascii_case(&value))
                .map(str::to_owned)
                .ok_or(column)
        })
        .transpose()
}

/// A decoded `torrent_hints` row — Go's explicit hint, before the processor
/// decides what the classifier actually sees.
#[derive(Debug, Clone, Default)]
pub struct CurrentHint {
    pub content_type: String,
    pub content_source: Option<String>,
    pub content_id: Option<String>,
    pub attributes: HintAttributes,
}

/// What Go's `ContentAttributes.ApplyHint` copies from a hint, decoded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HintAttributes {
    pub episodes: Episodes,
    /// Alpha-2 codes in `Languages.Slice()` order.
    pub languages: Vec<String>,
    /// Canonical spellings.
    pub video_resolution: Option<String>,
    pub video_source: Option<String>,
    pub video_codec: Option<String>,
    pub video_3d: Option<String>,
    pub video_modifier: Option<String>,
    pub release_group: Option<String>,
}
