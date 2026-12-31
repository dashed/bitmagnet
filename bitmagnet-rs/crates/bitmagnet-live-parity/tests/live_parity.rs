//! Go and Rust give the same answer on generated text.
//!
//! Needs the Go oracle, so every test is ignored by default:
//!
//! ```sh
//! go test -c -o /tmp/liveoracle ./internal/classifier
//! BITMAGNET_LIVE_ORACLE=/tmp/liveoracle \
//!   cargo test -p bitmagnet-live-parity --test live_parity -- --ignored
//! ```
//!
//! `EPHYRA_TESTS` changes the number of inputs, `EPHYRA_SEED` the inputs.

use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_classifier::{Classifier, ClassifierInput};
use bitmagnet_live_parity::names::{self, free_text, release_name, Pieces};
use bitmagnet_live_parity::oracle::{go, Request};
use bitmagnet_live_parity::torrents::{flags, torrent, Torrent, CONTENT_TYPES};
use bitmagnet_release::{parse_video_content, ContentType};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct VideoContent {
    ok: bool,
    content_type: Option<String>,
    base_title: Option<String>,
    year: u16,
    episodes: String,
    episodes_nil: bool,
    languages: Vec<String>,
    language_multi: bool,
    video_resolution: Option<String>,
    video_source: Option<String>,
    video_codec: Option<String>,
    video_3d: Option<String>,
    video_modifier: Option<String>,
    release_group: Option<String>,
}

const HINTS: &[&str] = &["", "", "", "movie", "tv_show", "music", "ebook", "xxx"];

fn rust_video_content(name: &str, hint: &str, date_valid: bool) -> VideoContent {
    let Some(attrs) = parse_video_content(name, ContentType::parse_ci(hint), date_valid) else {
        return VideoContent::default();
    };
    VideoContent {
        ok: true,
        content_type: attrs.content_type.map(|v| v.as_str().to_string()),
        base_title: attrs.base_title,
        year: attrs.year,
        episodes: attrs.episodes.to_string(),
        episodes_nil: attrs.episodes.is_nil(),
        languages: attrs.languages,
        language_multi: attrs.language_multi,
        video_resolution: attrs.video_resolution.map(|v| v.as_str().to_string()),
        video_source: attrs.video_source.map(|v| v.as_str().to_string()),
        video_codec: attrs.video_codec.map(|v| v.as_str().to_string()),
        video_3d: attrs.video_3d.map(|v| v.as_str().to_string()),
        video_modifier: attrs.video_modifier.map(|v| v.as_str().to_string()),
        release_group: attrs.release_group,
    }
}

/// An error names the first part of the answer that differs.
fn agree<T: PartialEq + std::fmt::Debug + Serialize>(
    text: &str,
    go: &T,
    rust: &T,
) -> Result<(), Refusal> {
    if go == rust {
        return Ok(());
    }
    let parts = |answer: &T| serde_json::to_value(answer).expect("an answer");
    let reason = match (parts(go), parts(rust)) {
        (Value::Object(go), Value::Object(rust)) => {
            let mut parts = go.keys().chain(rust.keys());
            let part = parts.find(|part| go.get(*part) != rust.get(*part));
            format!("Go and Rust differ in {}", part.expect("a part"))
        }
        _ => "Go and Rust differ".to_owned(),
    };
    let shown = format!("{text:?}\n  go:   {go:?}\n  rust: {rust:?}");
    Err(Refusal::new(reason, shown))
}

/// Fixed inputs, so a run repeats exactly. A disagreement becomes a unit test
/// beside the fix rather than an entry in a regressions file.
fn config(name: &str) -> Config {
    Config::default()
        .name(name)
        .seed(20_261_223)
        .tests(20_000)
        .no_regressions()
}

/// Agreement on inputs that never reach the interesting answers shows nothing:
/// each `label` must have come up in at least one test in a hundred.
fn assert_agreed(report: &bitmagnet_campaign::prelude::Report, labels: &[&str]) {
    let one_percent = report.tests.div_ceil(100);
    assert_seen(report, labels.iter().map(|label| (label, one_percent)));
}

#[test]
#[ignore = "needs BITMAGNET_LIVE_ORACLE"]
fn video_content() {
    let hints = gens::pick_from(HINTS.iter().map(|h| (*h).to_string()).collect());
    let input = (release_name(), hints, gens::bool());
    let report = run(
        &config("video_content"),
        input,
        |(name, hint, date_valid): (Pieces, String, bool)| {
            let name = name.concat();
            let expected: VideoContent = go(&Request {
                op: "video_content",
                text: &name,
                hint: &hint,
                date_valid,
                ..Request::default()
            });
            let rust = rust_video_content(&name, &hint, date_valid);
            agree(&name, &expected, &rust)?;
            let mut seen = Seen::nothing();
            seen.mark(rust.ok, "matched");
            seen.mark(!rust.episodes.is_empty(), "episodes");
            seen.mark(rust.year != 0, "year");
            seen.mark(!rust.languages.is_empty(), "languages");
            seen.mark(rust.video_codec.is_some(), "codec");
            seen.mark(rust.release_group.is_some(), "release group");
            Ok(seen)
        },
    );
    assert_agreed(
        &report,
        &[
            "matched",
            "episodes",
            "year",
            "languages",
            "codec",
            "release group",
        ],
    );
}

fn text_property<T>(cfg: &Config, op: &'static str, rust: impl Fn(&str) -> T)
where
    T: Default + PartialEq + std::fmt::Debug + serde::de::DeserializeOwned + Serialize,
{
    let empty = T::default();
    let input = gens::one_of(vec![release_name(), free_text(), names::search_query()]);
    let report = run(cfg, input, |pieces: Pieces| {
        let text = pieces.concat();
        let expected: T = go(&Request {
            op,
            text: &text,
            ..Request::default()
        });
        let rust = rust(&text);
        agree(&text, &expected, &rust)?;
        let mut seen = Seen::nothing();
        seen.mark(rust != empty, "an answer that is not empty");
        Ok(seen)
    });
    assert_agreed(&report, &["an answer that is not empty"]);
}

#[test]
#[ignore = "needs BITMAGNET_LIVE_ORACLE"]
fn search_tokens() {
    text_property(
        &config("search_tokens"),
        "tokens",
        bitmagnet_fts::tokenize_flat,
    );
}

#[test]
#[ignore = "needs BITMAGNET_LIVE_ORACLE"]
fn search_query() {
    text_property(
        &config("search_query"),
        "tsquery",
        bitmagnet_fts::app_query_to_tsquery,
    );
}

#[test]
#[ignore = "needs BITMAGNET_LIVE_ORACLE"]
fn title_normalization() {
    text_property(
        &config("title_normalization"),
        "normalize",
        bitmagnet_textmatch::levenshtein_normalize_string,
    );
}

#[test]
#[ignore = "needs BITMAGNET_LIVE_ORACLE"]
fn file_extension() {
    text_property(&config("file_extension"), "extension", |path| {
        bitmagnet_model::file_extension_from_path(path).unwrap_or_default()
    });
}

#[test]
#[ignore = "needs BITMAGNET_LIVE_ORACLE"]
fn title_distance() {
    let report = run(
        &config("title_distance"),
        (free_text(), free_text()),
        |(a, b): (Pieces, Pieces)| {
            let (a, b) = (a.concat(), b.concat());
            let expected: usize = go(&Request {
                op: "distance",
                text: &a,
                other: std::slice::from_ref(&b),
                ..Request::default()
            });
            let rust = bitmagnet_textmatch::compute_distance(&a, &b);
            agree(&format!("{a} | {b}"), &expected, &rust)?;
            let mut seen = Seen::nothing();
            seen.mark(rust == 0, "no distance");
            seen.mark(rust > 0, "some distance");
            Ok(seen)
        },
    );
    assert_seen(&report, [("no distance", 1), ("some distance", 200)]);
}

#[test]
#[ignore = "needs BITMAGNET_LIVE_ORACLE"]
fn best_title_match() {
    let input = (free_text(), gens::vec(free_text()).len(0..=5), gens::bool());
    let report = run(
        &config("best_title_match"),
        input,
        |(target, items, similar): (Pieces, Vec<Pieces>, bool)| {
            let target = target.concat();
            let mut items: Vec<String> = items.iter().map(|pieces| pieces.concat()).collect();
            if similar {
                // Random texts are rarely within the threshold of each other.
                items.push(target.chars().skip(2).collect());
                items.push(format!("{target} abc"));
            }
            let expected: Vec<String> = go(&Request {
                op: "best_match",
                text: &target,
                other: &items,
                ..Request::default()
            });
            let rust =
                bitmagnet_textmatch::find_best_match(&target, &items, |item| vec![item.clone()]);
            let rust: Vec<String> = rust.into_iter().cloned().collect();
            agree(&target, &expected, &rust)?;
            let mut seen = Seen::nothing();
            seen.mark(!rust.is_empty(), "matched");
            Ok(seen)
        },
    );
    assert_agreed(&report, &["matched"]);
}

#[test]
#[ignore = "needs BITMAGNET_LIVE_ORACLE"]
fn classification() {
    let classifier = Classifier::from_core().expect("compile classifier.core.yml");
    let deleted = CONTENT_TYPES.iter().map(|t| (*t).to_string()).collect();
    let deleted = gens::vec(gens::pick_from(deleted)).len(0..=2);
    let input = (torrent(), gens::bool_with(0.2), deleted);
    let report = run(
        &config("classification"),
        input,
        |(torrent, delete_xxx, deleted): (Torrent, bool, Vec<String>)| {
            let torrent = torrent.to_json();
            let (flags, go_flags) = flags(delete_xxx, &deleted);
            let expected: Value = go(&Request {
                op: "classify",
                flags: Some(&go_flags),
                torrent: Some(&torrent),
                ..Request::default()
            });
            let input: ClassifierInput = serde_json::from_value(torrent.clone()).expect("an input");
            let rust = futures::executor::block_on(classifier.run("default", &flags, &input));
            agree(&torrent.to_string(), &expected, &rust)?;
            let mut seen = Seen::nothing();
            seen.mark(true, rust["outcome"].as_str().unwrap_or("no outcome"));
            let content_type = rust["contentType"].as_str();
            let content_type = content_type.filter(|name| !name.is_empty());
            let no_type = || "no type".to_owned();
            seen.mark(
                true,
                content_type.map_or_else(no_type, |name| format!("type {name}")),
            );
            seen.mark(!rust["date"].is_null(), "date");
            Ok(seen)
        },
    );
    let types = CONTENT_TYPES.iter().map(|t| format!("type {t}"));
    let labels: Vec<String> = types.chain(["deleted".into(), "date".into()]).collect();
    assert_agreed(
        &report,
        &labels.iter().map(String::as_str).collect::<Vec<_>>(),
    );
}
