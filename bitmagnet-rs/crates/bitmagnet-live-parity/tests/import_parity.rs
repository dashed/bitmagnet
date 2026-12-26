//! A line of an import becomes the same torrent in Go and in Rust, on generated lines.
//!
//! ```sh
//! go test -c -o /tmp/liveimport ./internal/importer
//! BITMAGNET_LIVE_IMPORT=/tmp/liveimport \
//!   cargo test -p bitmagnet-live-parity --test import_parity -- --ignored
//! ```
//!
//! Rust refuses some lines that Go takes. [`only_rust_refuses`] has the list, and any other difference
//! fails. Not generated is what Rust reads in another way: a whole number that stands for a text, a
//! `releaseDate`, which it passes over as nothing uses it, and `episodes` twice in a line.

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Seen};
use bitmagnet_import_lines::Line;
use bitmagnet_importer::{Item, Record, Refusal};
use bitmagnet_live_parity::names::release_name;
use bitmagnet_live_parity::oracle::GoProcess;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Mutex;

/// What both make of a line.
#[derive(Debug, PartialEq, Deserialize)]
struct Torrent {
    info_hash: String,
    name: String,
    size: u64,
    private: bool,
    source: String,
    published_at: Option<DateTime<Utc>>,
    hint: Option<Hint>,
}

#[derive(Debug, PartialEq, Deserialize)]
struct Hint {
    content_type: String,
    content_source: Option<String>,
    content_id: Option<String>,
    title: Option<String>,
    release_year: Option<u16>,
    episodes: Option<Value>,
    video_resolution: Option<String>,
    video_source: Option<String>,
    video_codec: Option<String>,
    video_3d: Option<String>,
    video_modifier: Option<String>,
    release_group: Option<String>,
}

impl From<Item> for Torrent {
    fn from(item: Item) -> Self {
        Self {
            info_hash: hex::encode(item.info_hash),
            name: item.name,
            size: item.size.unsigned_abs(),
            private: item.private,
            source: item.source,
            published_at: item.published_at,
            hint: item.hint.map(|hint| Hint {
                content_type: hint.content_type.as_str().to_owned(),
                content_source: hint.content_source,
                content_id: hint.content_id,
                title: hint.title,
                release_year: hint.release_year,
                episodes: hint
                    .episodes
                    .map(|json| serde_json::from_str(&json).expect("episodes are JSON")),
                video_resolution: hint.video_resolution.map(|value| value.as_str().to_owned()),
                video_source: hint.video_source.map(|value| value.as_str().to_owned()),
                video_codec: hint.video_codec.map(|value| value.as_str().to_owned()),
                video_3d: hint.video_3d.map(|value| value.as_str().to_owned()),
                video_modifier: hint.video_modifier.map(|value| value.as_str().to_owned()),
                release_group: hint.release_group,
            }),
        }
    }
}

/// Go keeps a season that has `null` for its episodes so. For the worker it is one with `{}`.
fn without_null_seasons(mut torrent: Torrent) -> Torrent {
    let episodes = torrent
        .hint
        .as_mut()
        .and_then(|hint| hint.episodes.as_mut());
    if let Some(Value::Object(seasons)) = episodes {
        for season in seasons.values_mut().filter(|season| season.is_null()) {
            *season = json!({});
        }
    }
    torrent
}

/// Whether this is one of the lines that Go takes, and that Rust refuses on purpose.
fn only_rust_refuses(refusal: &Refusal) -> bool {
    match refusal {
        Refusal::NullCharacter { .. } | Refusal::NoContentId => true,
        // Go passes over a value of the wrong kind in these.
        Refusal::Not {
            field: "contentSource" | "contentId" | "title" | "releaseGroup",
            ..
        } => true,
        // More than the database or the worker takes.
        Refusal::Not { field, .. } => matches!(*field, "size" | "episodes"),
        _ => false,
    }
}

/// A field with a value that fits, or now and then one that may not.
fn field(g: &mut Source) -> String {
    /// For any field.
    const ODD: &[&str] = &[
        "null",
        "true",
        r#""""#,
        "[1]",
        "{}",
        "1.5",
        "1e3",
        r#""a\u0000b""#,
        r#""\ud83d""#,
        r#""\ud83c\udfac""#,
        r#"{"a":{}}"#,
        r#"[{"a":[null]}]"#,
        "nul",
        r#""a"#,
    ];
    /// The name, values that fit, and some that don't.
    const FIELDS: &[(&str, &[&str], &[&str])] = &[
        ("name", &[r#""n""#, r#""\u00e9\n\"""#], &[]),
        ("source", &[r#""rarbg""#, r#""""#], &[]),
        (
            "size",
            &["0", "123", "9223372036854775807"],
            &["-1", "9223372036854775808", "18446744073709551616"],
        ),
        ("private", &["true", "false"], &["1"]),
        (
            "publishedAt",
            &[
                r#""2020-01-02T03:04:05Z""#,
                r#""2020-01-02T03:04:05.123456789+01:30""#,
                r#""0001-01-01T00:00:00Z""#,
            ],
            &[r#""2020-01-02""#, r#""2020-02-30T03:04:05Z""#],
        ),
        (
            "contentType",
            &[r#""movie""#, r#""TV_show""#, r#""xxx""#, r#""audiobook""#],
            &[r#""film""#],
        ),
        (
            "contentSource",
            &[r#""imdb""#, r#""tmdb""#, r#""tvdb""#],
            &[r#""IMDB""#],
        ),
        ("contentId", &[r#""tt0123456""#, r#""603""#], &[r#""a/b""#]),
        ("title", &[r#""A Film""#], &[]),
        ("releaseYear", &["1999", "0", "65535"], &["-1", "65536"]),
        (
            "episodes",
            &[
                r#"{"1":{"2":{},"10":{}},"3":{}}"#,
                r#"{"01":null,"2":{"3":null}}"#,
            ],
            &[r#"{"-1":{}}"#, r#"{"1":{"2":3}}"#, r#"{"70000":{}}"#],
        ),
        (
            "videoResolution",
            &[r#""V1080p""#, r#""v720P""#],
            &[r#""1080p""#],
        ),
        (
            "videoSource",
            &[r#""BluRay""#, r#""webdl""#],
            &[r#""blu-ray""#],
        ),
        ("videoCodec", &[r#""x264""#, r#""X265""#], &[r#""h.264""#]),
        ("video3D", &[r#""V3D""#, r#""v3dsbs""#], &[r#""3D""#]),
        (
            "videoModifier",
            &[r#""REMUX""#, r#""remux""#],
            &[r#""remuxed""#],
        ),
        ("releaseGroup", &[r#""GROUP""#], &[]),
        ("other", &["12", r#"{"infoHash":1}"#], &[]),
        (
            "infoHash",
            &[r#""0x00000000000000000000000000000000000000ff""#],
            &[r#""00""#, "null"],
        ),
    ];
    let (name, fitting, others) = *g.pick(FIELDS);
    let value = match g.int(0..=29) {
        0 => *g.pick(ODD),
        1 if !others.is_empty() => *g.pick(others),
        _ => *g.pick(fitting),
    };
    let name = match g.int(0..=9) {
        0 => name.to_ascii_uppercase(),
        1 => name.to_ascii_lowercase(),
        _ => name.to_owned(),
    };
    format!("\"{name}\":{value}")
}

/// Fields, a name, whether there is a hint, and where a byte is changed and to what: most often nowhere.
type Input = (Vec<String>, Vec<String>, bool, Option<(usize, u8)>);

fn input() -> BoxGen<Input> {
    let damage = (gens::int(0..=400usize), gens::int(0..=255u8));
    let damage = gens::frequency(vec![
        (9, gens::constant(None).boxed()),
        (1, gens::option(damage).boxed()),
    ]);
    let field = field.with_shrink(|_: &String, _| std::ops::ControlFlow::Continue(()));
    let fields = gens::vec(field).len(0..=9);
    (fields, release_name(), gens::bool(), damage).boxed()
}

fn line((mut fields, name, has_hint, damage): Input) -> Vec<u8> {
    let mut has_episodes = false;
    fields.retain(|field| {
        let is_episodes = field.to_ascii_lowercase().starts_with("\"episodes\"");
        !(is_episodes && std::mem::replace(&mut has_episodes, is_episodes))
    });
    let hash = "0123456789abcdef0123456789abcdef01234567";
    let mut all = vec![
        format!("\"infoHash\":\"{hash}\""),
        format!("\"name\":{}", json!(name.concat())),
    ];
    if has_hint {
        all.push(r#""contentType":"tv_show""#.to_owned());
    }
    all.append(&mut fields);
    let mut line = format!("{{{}}}", all.join(",")).into_bytes();
    if let Some((at, byte)) = damage {
        // The end of a line is not what this is about.
        if let Some(there) = line.get_mut(at).filter(|_| byte != b'\n') {
            *there = byte;
        }
    }
    line
}

#[test]
#[ignore = "needs BITMAGNET_LIVE_IMPORT"]
fn a_line_becomes_the_same_torrent() {
    let serve = ("BITMAGNET_LIVE_IMPORT_SERVE", "1");
    let go = GoProcess::start(
        "BITMAGNET_LIVE_IMPORT",
        "./internal/importer",
        "TestLiveImport",
        serve,
    );
    let go = Mutex::new(go.expect("start the Go oracle"));
    let config = Config::default()
        .name("import_line")
        .seed(20_261_225)
        .tests(20_000)
        .no_regressions();
    let report = bitmagnet_campaign::run(&config, input(), |input: Input| {
        let line = line(input);
        let shown = String::from_utf8_lossy(&line).into_owned();
        let asked = go
            .lock()
            .expect("Go failed earlier")
            .ask(&hex::encode(&line));
        let expected: Option<Torrent> = asked.expect("an answer from the Go oracle");
        let expected = expected.map(without_null_seasons);
        let is_taken = expected.is_some();
        let mut seen = Seen::nothing();
        let wrong = match Record::read(&Line::Whole(line)) {
            Ok(Some(Record { item, .. })) => {
                seen.mark(item.hint.is_some(), "a hint");
                seen.mark(item.published_at.is_some(), "a time");
                match &expected {
                    None => Some("only Go refuses"),
                    go => (Some(item.into()) != *go).then_some("another torrent"),
                }
            }
            Ok(None) => Some("no torrent in Rust"),
            Err(refusal) => {
                seen.mark(is_taken, "only Rust refuses");
                seen.mark(!is_taken, "both refuse");
                (is_taken && !only_rust_refuses(&refusal)).then_some("Rust refuses, and may not")
            }
        };
        let Some(wrong) = wrong else {
            return Ok(seen);
        };
        let rust = Record::read(&Line::Whole(shown.clone().into_bytes()));
        Err(bitmagnet_campaign::Refusal::new(
            wrong,
            format!("{shown}\n  go:   {expected:?}\n  rust: {rust:?}"),
        ))
    });
    // One in twenty.
    let least = report.tests.div_ceil(20);
    let labels = ["a hint", "a time", "only Rust refuses", "both refuse"];
    assert_seen(&report, labels.map(|label| (label, least)));
}
