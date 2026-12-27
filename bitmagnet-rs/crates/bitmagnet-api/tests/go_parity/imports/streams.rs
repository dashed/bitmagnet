//! Send complete files to the two import endpoints. They report counts differently. On a
//! malformed JSON line Go stops at the prefix, while Rust reports it and saves later records.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use anyhow::Result;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use reqwest::StatusCode;
use serde_json::{json, Value};
use sqlx::PgPool;

use super::{clear, effects, post, waiting, Access, Side, Sides};

const KINDS: [&str; 9] = [
    "movie",
    "tv_show",
    "music",
    "ebook",
    "comic",
    "audiobook",
    "game",
    "software",
    "xxx",
];

#[derive(Clone, Copy, Debug)]
enum Upload {
    Whole(usize),
    BrokenMiddle,
    NewHint,
}

/// A compact description, including the offset of the first hint in the rotation.
#[derive(Clone, Copy, Debug)]
struct File {
    upload: Upload,
    offset: usize,
    size: u32,
    newline: bool,
}

fn file(g: &mut Source) -> File {
    let upload = match g.int(0..=6_u32) {
        0 => Upload::BrokenMiddle,
        1 => Upload::NewHint,
        _ => Upload::Whole(*g.pick(&[0, 1, 99, 100, 101])),
    };
    File {
        upload,
        offset: g.int(0..=9_u32) as usize,
        size: g.int(1..=1_000_000_u32),
        newline: g.bool(),
    }
}

fn shrink(it: &File, visit: &mut dyn FnMut(File) -> ControlFlow<()>) -> ControlFlow<()> {
    if let Upload::Whole(count) = it.upload {
        for n in 0..count {
            visit(File {
                upload: Upload::Whole(n),
                ..*it
            })?;
        }
    }
    if it.newline {
        visit(File {
            newline: false,
            ..*it
        })?;
    }
    if it.offset != 0 {
        visit(File { offset: 0, ..*it })?;
    }
    if it.size != 1 {
        visit(File { size: 1, ..*it })?;
    }
    ControlFlow::Continue(())
}

impl File {
    fn count(self) -> usize {
        match self.upload {
            Upload::Whole(count) => count,
            Upload::BrokenMiddle => 2,
            Upload::NewHint => 1,
        }
    }

    fn kind(self, n: usize, again: bool) -> Option<&'static str> {
        if matches!(self.upload, Upload::NewHint) {
            return Some(if again { "music" } else { "movie" });
        }
        KINDS.get((self.offset + n) % (KINDS.len() + 1)).copied()
    }

    fn body(self, again: bool) -> String {
        let mut lines = Vec::new();
        for n in 1..=self.count() {
            if n == 2 && matches!(self.upload, Upload::BrokenMiddle) {
                lines.push("{not json".to_owned());
            }
            let mut item = json!({
                "infoHash": format!("{n:040x}"),
                "name": if again { "replacement".to_owned() } else { format!("item {n}") },
                "private": !again && !n.is_multiple_of(2),
                "size": if again { 0 } else { self.size },
            });
            if again {
                item["source"] = json!("second");
            } else if n.is_multiple_of(2) {
                item["source"] = json!("first");
            }
            if let Some(kind) = self.kind(n, again) {
                item["contentType"] = json!(kind);
                item["title"] = json!(format!("title {n}"));
                if kind == "movie" {
                    let fields = json!({
                        "contentSource":"imdb", "contentId":"tt0123456", "releaseYear":1999,
                        "episodes":{"1":{"2":{},"10":{}},"3":{}}, "videoResolution":"V1080p",
                        "videoSource":"BluRay", "videoCodec":"x264", "video3D":"V3D",
                        "videoModifier":"REMUX", "releaseGroup":"GROUP"
                    });
                    for (key, value) in fields.as_object().unwrap() {
                        item[key] = value.clone();
                    }
                }
            }
            lines.push(item.to_string());
        }
        let mut body = lines.join("\n");
        if self.newline && !body.is_empty() {
            body.push('\n');
        }
        body
    }

    fn agrees(self, side: Side, code: StatusCode, answer: &str) -> bool {
        match (side, self.upload) {
            (Side::Go, Upload::BrokenMiddle) => {
                code == StatusCode::BAD_REQUEST
                    && answer == "invalid character 'n' looking for beginning of object key string"
            }
            (Side::Rust, Upload::BrokenMiddle) => {
                code == StatusCode::OK
                    && answer
                        .strip_prefix("line 2 refused: not a JSON object: ")
                        .and_then(|rest| {
                            rest.strip_suffix(
                                "\nimport incomplete: 2 saved, 1 refused, 0 unknown\n",
                            )
                        })
                        .is_some_and(|why| !why.trim().is_empty() && !why.contains(['\n', '\r']))
            }
            (Side::Go, _) => {
                code == StatusCode::OK
                    && answer == format!("{} items imported\nimport complete\n", self.count())
            }
            (Side::Rust, _) => code == StatusCode::OK && answer == "import complete\n",
        }
    }
}

/// Read on a different connection after the complete reply. A timer can split a batch,
/// so compare the work for each hash and the bounds of each job, not the number of jobs.
#[derive(Debug, Default)]
struct Saved {
    rows: Vec<Value>,
    jobs: Vec<Value>,
    hints: Vec<Value>,
    sources: Vec<Value>,
}

impl Saved {
    async fn read(pool: &PgPool) -> Result<Self> {
        let [rows, jobs] = effects(pool).await?;
        let hints = sqlx::query_scalar(
            "SELECT jsonb_build_array(encode(info_hash, 'hex'), content_type, title, languages, \
             content_source, content_id, release_year, episodes, video_resolution, video_source, \
             video_codec, video_3d, video_modifier, release_group) FROM torrent_hints ORDER BY info_hash",
        )
        .fetch_all(pool)
        .await?;
        let sources = sqlx::query_scalar(
            "SELECT jsonb_build_array(key, name) FROM torrent_sources ORDER BY key COLLATE \"C\"",
        )
        .fetch_all(pool)
        .await?;
        Ok(Self {
            rows,
            jobs,
            hints,
            sources,
        })
    }

    fn expected(file: File, side: Side, again: bool) -> Self {
        let mut saved = Self::default();
        let count = match (side, file.upload) {
            (Side::Go, Upload::BrokenMiddle) => 1,
            _ => file.count(),
        };
        let mut names = BTreeSet::new();
        for n in 1..=count {
            let hash = format!("{n:040x}");
            let title = format!("title {n}");
            let kind = file.kind(n, again);
            let first = if n.is_multiple_of(2) { "first" } else { "" };
            for source in [first].into_iter().chain(again.then_some("second")) {
                names.insert(source);
                saved.rows.push(json!([
                    hash,
                    format!("item {n}"),
                    file.size,
                    !n.is_multiple_of(2),
                    source,
                    "file",
                    null,
                    kind.is_none()
                ]));
            }
            saved.jobs.push(waiting(&hash));
            if let Some(kind) = kind {
                let row = if kind == "movie" {
                    json!([hash, "movie", title, [], "imdb", "tt0123456", 1999,
                        {"1":{"2":{},"10":{}},"3":{}}, "V1080p", "BluRay", "x264", "V3D", "REMUX", "GROUP"])
                } else {
                    json!([
                        hash,
                        kind,
                        title,
                        [],
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null
                    ])
                };
                saved.hints.push(row);
            }
        }
        saved.sources = names.into_iter().map(|name| json!([name, name])).collect();
        saved
    }

    fn check(&self, file: File, side: Side, again: bool, seen: &mut Seen) -> Result<(), Refusal> {
        let want = Self::expected(file, side, again);
        for (part, actual, expected) in [
            ("links or torrents", &self.rows, &want.rows),
            ("pending work", &self.jobs, &want.jobs),
            ("hints", &self.hints, &want.hints),
            ("sources", &self.sources, &want.sources),
        ] {
            if actual != expected {
                let first = actual
                    .iter()
                    .zip(expected)
                    .take_while(|(a, b)| a == b)
                    .count();
                return Err(Refusal::new(
                    format!("{side:?} {part}"),
                    format!(
                        "{file:?} second={again} row {first}: {:?} expected {:?}",
                        actual.get(first),
                        expected.get(first)
                    ),
                ));
            }
        }
        if matches!(file.upload, Upload::Whole(_)) {
            seen.mark(true, format!("{} links", self.rows.len()));
        }
        seen.mark(self.sources.contains(&json!(["", ""])), "empty source");
        seen.mark(
            again && self.rows.len() == 2 && self.jobs.len() == 1,
            "updated hint on one waiting job",
        );
        for hint in &self.hints {
            seen.mark(
                true,
                format!("hint {}", hint[1].as_str().expect("content type")),
            );
            seen.mark(hint[13] == "GROUP", "all hint fields");
        }
        Ok(())
    }
}

fn compare(sides: &Sides, file: File) -> Result<Seen, Refusal> {
    let (go, rust) = sides.servers().addresses();
    let mut seen = Seen::nothing();
    for (side, address) in [(Side::Go, go), (Side::Rust, rust)] {
        sides
            .runtime
            .block_on(clear(&sides.pool))
            .expect("empty database");
        for again in [false]
            .into_iter()
            .chain(matches!(file.upload, Upload::NewHint).then_some(true))
        {
            let body = file.body(again);
            let delimited = body.ends_with('\n');
            let (code, answer) = sides
                .runtime
                .block_on(post(address, body))
                .expect("complete response");
            if !file.agrees(side, code, &answer) {
                return Err(Refusal::new(
                    format!("{side:?} import verdict"),
                    format!("{file:?} second={again}: {code} {answer}"),
                ));
            }
            let saved = sides
                .runtime
                .block_on(Saved::read(&sides.pool))
                .expect("committed effects");
            saved.check(file, side, again, &mut seen)?;
            if again == matches!(file.upload, Upload::NewHint) {
                seen.mark(true, format!("{side:?} reply and committed effects"));
            }
            if matches!(file.upload, Upload::BrokenMiddle) {
                seen.mark(
                    matches!(side, Side::Go) && saved.rows.len() == 1,
                    "Go saved only the prefix",
                );
                seen.mark(
                    matches!(side, Side::Rust) && saved.rows.len() == 2,
                    "Rust saved both valid lines",
                );
            } else {
                seen.mark(
                    !saved.rows.is_empty() && delimited,
                    "last record with a newline",
                );
                seen.mark(!saved.rows.is_empty() && !delimited, "last record at EOF");
            }
        }
    }
    Ok(seen)
}

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_endpoints_account_for_the_imported_lines() {
    let sides = Sides::start_with("import_streams", Access::Import, |_| Ok(Vec::new()))
        .expect("start both servers");
    let config = Config::default()
        .name("import_stream_parity")
        .seed(20_261_226)
        .tests(100)
        .no_regressions();
    let report = run(&config, file.with_shrink(shrink), |it| compare(&sides, it));
    let required = [
        ("Go reply and committed effects", 100),
        ("Rust reply and committed effects", 100),
        ("0 links", 3),
        ("1 links", 3),
        ("99 links", 3),
        ("100 links", 3),
        ("101 links", 3),
        ("empty source", 50),
        ("updated hint on one waiting job", 3),
        ("all hint fields", 20),
        ("Go saved only the prefix", 3),
        ("Rust saved both valid lines", 3),
        ("last record with a newline", 10),
        ("last record at EOF", 10),
    ];
    let labels = required
        .into_iter()
        .map(|(label, n)| (label.to_owned(), n))
        .chain(KINDS.map(|kind| (format!("hint {kind}"), 20)));
    assert_seen(&report, labels);
}
