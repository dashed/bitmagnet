//! One line, and what is wrong with it.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use bitmagnet_import_lines::Line;
use bitmagnet_model::ContentType;
use bitmagnet_processor::load::StoredHint;
use bitmagnet_release::{Video3D, VideoCodec, VideoModifier, VideoResolution, VideoSource};
use chrono::{DateTime, Utc};
use serde::de::IgnoredAny;
use serde_json::value::RawValue;

use crate::json::{as_text, string, Fields};

/// The most bytes of a line, without its newline.
pub const LONGEST_LINE: usize = 64 * 1024;
/// The most bytes of a text in a line.
pub const LONGEST_TEXT: usize = 1_000;
/// So many characters of a value stand in a reason.
const LONGEST_QUOTE: usize = 60;
/// So many characters has the reason why something isn't JSON.
const LONGEST_REASON: usize = 160;
/// What `metadata_sources` has. Only a migration adds to it.
const CONTENT_SOURCES: [&str; 3] = ["imdb", "tmdb", "tvdb"];

/// What a line says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub item: Item,
    /// The line has hints and no `contentType`. They are not in the item: `torrent_hints` can't have
    /// them.
    pub lost_hints: bool,
}

/// A torrent that can be saved.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Item {
    /// Not all zeros.
    pub info_hash: [u8; 20],
    pub name: String,
    pub size: i64,
    pub private: bool,
    pub source: String,
    pub published_at: Option<DateTime<Utc>>,
    pub hint: Option<Hint>,
}

/// What the importer knows about the content of a torrent. The worker can read it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Hint {
    pub content_type: ContentType,
    /// One of `metadata_sources`. Then there is a `content_id` too.
    pub content_source: Option<String>,
    pub content_id: Option<String>,
    pub title: Option<String>,
    pub release_year: Option<u16>,
    /// JSON such as `{"1":{"2":{}}}`, for the second episode of the first season.
    pub episodes: Option<String>,
    pub video_resolution: Option<VideoResolution>,
    pub video_source: Option<VideoSource>,
    pub video_codec: Option<VideoCodec>,
    pub video_3d: Option<Video3D>,
    pub video_modifier: Option<VideoModifier>,
    pub release_group: Option<String>,
}

/// Why a line can't be saved. It is always one line of text, whatever the line had in it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("it has more than {LONGEST_LINE} bytes")]
    LineTooLong,
    #[error("not a JSON object: {0}")]
    NotJson(String),
    #[error("it has no `infoHash`")]
    NoInfoHash,
    #[error("`{field}` has to be {expected}, not {found}")]
    Not {
        field: &'static str,
        expected: String,
        found: String,
    },
    #[error("`{field}` has {bytes} bytes, and at most {LONGEST_TEXT} are allowed")]
    TextTooLong { field: &'static str, bytes: usize },
    #[error("`{field}` has a null character")]
    NullCharacter { field: &'static str },
    #[error("it has a `contentSource` and no `contentId`")]
    NoContentId,
}

impl Record {
    /// Reads a line. An empty one says nothing.
    ///
    /// # Errors
    ///
    /// The first thing that is wrong with it.
    pub fn read(line: &Line) -> Result<Option<Self>, Refusal> {
        let bytes = match line {
            Line::Whole(bytes) => bytes,
            Line::TooLong => return Err(Refusal::LineTooLong),
        };
        let text = as_text(bytes);
        // The white space of JSON.
        let json = text.trim_matches([' ', '\t', '\r', '\n']);
        if json.is_empty() {
            return Ok(None);
        }
        let Fields(fields) = serde_json::from_str(json).map_err(|error| {
            // serde_json counts lines too, and here that would be always 1. Its reason can quote the
            // whole line.
            let error = error.to_string();
            let error = error.replace(" at line 1 column ", " at character ");
            Refusal::NotJson(shortened(&error, LONGEST_REASON))
        })?;
        let mut draft = Draft::default();
        for (name, value) in fields {
            draft.set(&name, value)?;
        }
        draft.finish().map(Some)
    }
}

/// The fields of a line so far. A field that is there twice counts as it was the last time.
#[derive(Default)]
struct Draft {
    info_hash: Option<[u8; 20]>,
    name: String,
    size: i64,
    private: bool,
    source: String,
    published_at: Option<DateTime<Utc>>,
    content_type: Option<ContentType>,
    content_source: Option<String>,
    content_id: Option<String>,
    title: Option<String>,
    release_year: Option<u16>,
    episodes: Option<String>,
    video_resolution: Option<VideoResolution>,
    video_source: Option<VideoSource>,
    video_codec: Option<VideoCodec>,
    video_3d: Option<Video3D>,
    video_modifier: Option<VideoModifier>,
    release_group: Option<String>,
}

impl Draft {
    /// Takes a value. Names count in any case, and one that nobody knows is passed over.
    ///
    /// A `null` leaves the fields that Go can't leave empty as they are.
    fn set(&mut self, name: &str, value: &RawValue) -> Result<(), Refusal> {
        let is = |field: &str| name.eq_ignore_ascii_case(field);
        if is("infoHash") {
            self.info_hash = Some(info_hash(value)?);
        } else if is("name") {
            keep(&mut self.name, text("name", value)?);
        } else if is("size") {
            keep(&mut self.size, size(value)?);
        } else if is("private") {
            keep(&mut self.private, truth("private", value)?);
        } else if is("source") {
            keep(&mut self.source, text("source", value)?);
        } else if is("publishedAt") {
            if let Some(time) = time("publishedAt", value)? {
                self.published_at = (time != no_time()).then_some(time);
            }
        } else if is("contentType") {
            let types: Vec<_> = (1..).map_while(ContentType::from_proto_value).collect();
            self.content_type = one_of("contentType", value, &types, ContentType::as_str)?;
        } else if is("contentSource") {
            self.content_source = text("contentSource", value)?;
        } else if is("contentId") {
            self.content_id = text("contentId", value)?;
        } else if is("title") {
            self.title = text("title", value)?;
        } else if is("releaseYear") {
            if let Some(year) = year(value)? {
                self.release_year = (year != 0).then_some(year);
            }
        } else if is("episodes") {
            self.episodes = episodes(value)?;
        } else if is("videoResolution") {
            let all = VideoResolution::ALL;
            self.video_resolution = one_of("videoResolution", value, all, VideoResolution::as_str)?;
        } else if is("videoSource") {
            let all = VideoSource::ALL;
            self.video_source = one_of("videoSource", value, all, VideoSource::as_str)?;
        } else if is("videoCodec") {
            let all = VideoCodec::ALL;
            self.video_codec = one_of("videoCodec", value, all, VideoCodec::as_str)?;
        } else if is("video3D") {
            self.video_3d = one_of("video3D", value, Video3D::ALL, Video3D::as_str)?;
        } else if is("videoModifier") {
            let all = VideoModifier::ALL;
            self.video_modifier = one_of("videoModifier", value, all, VideoModifier::as_str)?;
        } else if is("releaseGroup") {
            self.release_group = text("releaseGroup", value)?;
        }
        Ok(())
    }

    fn finish(self) -> Result<Record, Refusal> {
        // One of zeros is none: a batch job from the beginning starts after it.
        let info_hash = self.info_hash.filter(|hash| *hash != [0; 20]);
        let info_hash = info_hash.ok_or(Refusal::NoInfoHash)?;
        let has_hints = self.content_source.is_some()
            || self.content_id.is_some()
            || self.title.is_some()
            || self.release_year.is_some()
            || self.episodes.is_some()
            || self.video_resolution.is_some()
            || self.video_source.is_some()
            || self.video_codec.is_some()
            || self.video_3d.is_some()
            || self.video_modifier.is_some()
            || self.release_group.is_some();
        let hint = self.content_type.map(|content_type| Hint {
            content_type,
            content_source: self.content_source,
            content_id: self.content_id,
            title: self.title,
            release_year: self.release_year,
            episodes: self.episodes,
            video_resolution: self.video_resolution,
            video_source: self.video_source,
            video_codec: self.video_codec,
            video_3d: self.video_3d,
            video_modifier: self.video_modifier,
            release_group: self.release_group,
        });
        if let Some(hint) = &hint {
            hint.check()?;
        }
        Ok(Record {
            lost_hints: has_hints && hint.is_none(),
            item: Item {
                info_hash,
                name: self.name,
                size: self.size,
                private: self.private,
                source: self.source,
                published_at: self.published_at,
                hint,
            },
        })
    }
}

impl Hint {
    /// Whether the database takes it, and the worker can read it then.
    fn check(&self) -> Result<(), Refusal> {
        if let Some(source) = &self.content_source {
            if !CONTENT_SOURCES.contains(&source.as_str()) {
                return Err(not("contentSource", one_of_these(CONTENT_SOURCES), source));
            }
            if self.content_id.is_none() {
                return Err(Refusal::NoContentId);
            }
        }
        let read = StoredHint {
            content_type: self.content_type.as_str().to_owned(),
            content_source: self.content_source.clone(),
            content_id: self.content_id.clone(),
            languages: None,
            episodes: self.episodes.clone(),
            video_resolution: self.video_resolution.map(|value| value.as_str().to_owned()),
            video_source: self.video_source.map(|value| value.as_str().to_owned()),
            video_codec: self.video_codec.map(|value| value.as_str().to_owned()),
            video_3d: self.video_3d.map(|value| value.as_str().to_owned()),
            video_modifier: self.video_modifier.map(|value| value.as_str().to_owned()),
            release_group: self.release_group.clone(),
        }
        .decode();
        match read {
            Ok(_) => Ok(()),
            Err("content_id") => {
                let expected = "letters and digits, with `.`, `_` or `-` after the first";
                let found = self.content_id.as_deref().unwrap_or_default();
                Err(not("contentId", expected.to_owned(), found))
            }
            Err("episodes") => Err(no_episodes(self.episodes.as_deref().unwrap_or_default())),
            Err(field) => Err(Refusal::Not {
                field,
                expected: "something that the worker can read".to_owned(),
                found: "this".to_owned(),
            }),
        }
    }
}

fn keep<T>(field: &mut T, value: Option<T>) {
    if let Some(value) = value {
        *field = value;
    }
}

fn not(field: &'static str, expected: String, found: &str) -> Refusal {
    Refusal::Not {
        field,
        expected,
        found: quoted(found),
    }
}

/// The beginning of a value, in quotes. Whatever could end a line in an answer is escaped.
fn quoted(value: &str) -> String {
    shortened(&format!("{value:?}"), LONGEST_QUOTE)
}

/// The first characters of a text, with a mark if there are more.
fn shortened(text: &str, longest: usize) -> String {
    match text.char_indices().nth(longest) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

/// The value as it stands in the line, for a reason. A text has its own quotes already.
fn found(value: &RawValue) -> String {
    string(value.get()).map_or_else(|_| quoted(value.get()), |text| quoted(&text))
}

fn is_null(value: &RawValue) -> bool {
    value.get() == "null"
}

/// A text. A whole number stands for its digits, since programs that write JSON from a table do that
/// to an ID, or to a title such as 1917.
fn text(field: &'static str, value: &RawValue) -> Result<Option<String>, Refusal> {
    let json = value.get();
    if is_null(value) {
        return Ok(None);
    }
    let is_whole = json
        .trim_start_matches('-')
        .bytes()
        .all(|byte| byte.is_ascii_digit());
    let text = if is_whole {
        json.to_owned()
    } else {
        string(json).map_err(|_| Refusal::Not {
            field,
            expected: "a text".to_owned(),
            found: found(value),
        })?
    };
    if text.len() > LONGEST_TEXT {
        return Err(Refusal::TextTooLong {
            field,
            bytes: text.len(),
        });
    }
    if text.contains('\0') {
        return Err(Refusal::NullCharacter { field });
    }
    Ok(Some(text))
}

fn info_hash(value: &RawValue) -> Result<[u8; 20], Refusal> {
    if is_null(value) {
        return Err(Refusal::NoInfoHash);
    }
    let mut hash = [0; 20];
    string(value.get())
        .ok()
        .and_then(|text| {
            let digits = text.strip_prefix("0x").unwrap_or(&text);
            hex::decode_to_slice(digits, &mut hash).ok()
        })
        .map(|()| hash)
        .ok_or_else(|| Refusal::Not {
            field: "infoHash",
            expected: "40 hexadecimal digits".to_owned(),
            found: found(value),
        })
}

fn size(value: &RawValue) -> Result<Option<i64>, Refusal> {
    if is_null(value) {
        return Ok(None);
    }
    let size: Option<u64> = serde_json::from_str(value.get()).ok();
    match size.and_then(|size| i64::try_from(size).ok()) {
        Some(size) => Ok(Some(size)),
        None => Err(Refusal::Not {
            field: "size",
            expected: format!("a whole number from 0 to {}", i64::MAX),
            found: found(value),
        }),
    }
}

fn year(value: &RawValue) -> Result<Option<u16>, Refusal> {
    serde_json::from_str(value.get()).map_err(|_| Refusal::Not {
        field: "releaseYear",
        expected: format!("a whole number from 0 to {}", u16::MAX),
        found: found(value),
    })
}

fn truth(field: &'static str, value: &RawValue) -> Result<Option<bool>, Refusal> {
    serde_json::from_str(value.get()).map_err(|_| Refusal::Not {
        field,
        expected: "true or false".to_owned(),
        found: found(value),
    })
}

fn time(field: &'static str, value: &RawValue) -> Result<Option<DateTime<Utc>>, Refusal> {
    if is_null(value) {
        return Ok(None);
    }
    string(value.get())
        .ok()
        .and_then(|text| DateTime::parse_from_rfc3339(&text).ok())
        .map(|time| Some(time.to_utc()))
        .ok_or_else(|| Refusal::Not {
            field,
            expected: "a time such as \"2006-01-02T15:04:05Z\"".to_owned(),
            found: found(value),
        })
}

/// Go's zero time, which stands for none.
fn no_time() -> DateTime<Utc> {
    const SECONDS_BEFORE_1970: i64 = 62_135_596_800;
    DateTime::from_timestamp(-SECONDS_BEFORE_1970, 0).expect("the year 1 is a time")
}

/// One of the names of `all`, in any case.
fn one_of<T: Copy>(
    field: &'static str,
    value: &RawValue,
    all: &[T],
    name: fn(T) -> &'static str,
) -> Result<Option<T>, Refusal> {
    if is_null(value) {
        return Ok(None);
    }
    let given = string(value.get()).unwrap_or_default();
    all.iter()
        .copied()
        .find(|one| name(*one).eq_ignore_ascii_case(&given))
        .map(Some)
        .ok_or_else(|| Refusal::Not {
            field,
            expected: one_of_these(all.iter().map(|one| name(*one))),
            found: found(value),
        })
}

fn one_of_these<'a>(names: impl IntoIterator<Item = &'a str>) -> String {
    let mut text = "one of ".to_owned();
    for (index, name) in names.into_iter().enumerate() {
        let comma = if index == 0 { "" } else { ", " };
        write!(text, "{comma}{name}").expect("a String takes everything");
    }
    text
}

fn no_episodes(found: &str) -> Refusal {
    let expected = r#"seasons with their episodes, such as {"1":{"2":{},"3":{}}}"#;
    not("episodes", expected.to_owned(), found)
}

/// Seasons and episodes, in the one form that the worker reads: `"01"` is season 1, and a season with
/// `null` has all its episodes, like one with `{}`.
fn episodes(value: &RawValue) -> Result<Option<String>, Refusal> {
    type Episodes = BTreeMap<String, Option<BTreeMap<String, IgnoredAny>>>;

    let refusal = || no_episodes(value.get());
    let given: Option<BTreeMap<String, Option<Episodes>>> =
        serde_json::from_str(value.get()).map_err(|_| refusal())?;
    let Some(given) = given else {
        return Ok(None);
    };
    let number = |text: &str| text.parse::<i64>().map_err(|_| refusal());
    let mut seasons = BTreeMap::<i64, BTreeSet<i64>>::new();
    for (season, episodes) in given {
        let numbers = seasons.entry(number(&season)?).or_default();
        for episode in episodes.unwrap_or_default().into_keys() {
            numbers.insert(number(&episode)?);
        }
    }
    let seasons: Vec<_> = seasons
        .into_iter()
        .map(|(season, episodes)| {
            let episodes: Vec<_> = (episodes.into_iter())
                .map(|episode| format!(r#""{episode}":{{}}"#))
                .collect();
            format!(r#""{season}":{{{}}}"#, episodes.join(","))
        })
        .collect();
    Ok(Some(format!("{{{}}}", seasons.join(","))))
}
