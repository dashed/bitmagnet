//! Generated situations: the titles that exist, the torrents, and the job.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::*;
use bitmagnet_live_parity::names::{release_name_with, Pieces};
use bitmagnet_model::ContentType;
use serde_json::{json, Map, Value};

/// A movie, show or adult movie that the database, TMDB or both know.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Title {
    /// Its TMDB id.
    pub(crate) id: i64,
    pub(crate) kind: Kind,
    pub(crate) name: &'static str,
    pub(crate) original_name: &'static str,
    pub(crate) year: Option<u16>,
    pub(crate) local: bool,
    pub(crate) tmdb: bool,
    pub(crate) details: Details,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Movie,
    Show,
    Adult,
}

impl Kind {
    pub(crate) const fn content_type(self) -> &'static str {
        match self {
            Self::Movie => "movie",
            Self::Show => "tv_show",
            Self::Adult => "xxx",
        }
    }

    pub(crate) const fn model(self) -> ContentType {
        match self {
            Self::Movie => ContentType::Movie,
            Self::Show => ContentType::TvShow,
            Self::Adult => ContentType::Xxx,
        }
    }
}

/// What becomes the `content` row and its associations.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Details {
    pub(crate) imdb: bool,
    pub(crate) images: bool,
    pub(crate) collection: bool,
    pub(crate) genres: usize,
    pub(crate) language: &'static str,
    pub(crate) overview: &'static str,
    pub(crate) popularity: f64,
    pub(crate) vote_average: f64,
    pub(crate) vote_count: i64,
    pub(crate) runtime: i64,
    /// TMDB sends a date that is none.
    pub(crate) bad_date: bool,
    /// TMDB answers with a server error.
    pub(crate) broken: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Torrent {
    pub(crate) name: Pieces,
    pub(crate) size: i64,
    pub(crate) status: &'static str,
    /// Paths and sizes, stored only for a `multi` torrent.
    pub(crate) files: Vec<(String, i64)>,
    pub(crate) published: bool,
    pub(crate) seeders: Option<i32>,
    pub(crate) hint: Option<Hint>,
    pub(crate) rows: Vec<Row>,
    pub(crate) tagged: bool,
    /// Its name has a word for which the classifier deletes a torrent.
    pub(crate) banned: bool,
}

/// What an importer stores in `torrent_hints`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Hint {
    pub(crate) content_type: &'static str,
    /// Source and id.
    pub(crate) content: Option<(&'static str, String)>,
    pub(crate) episodes: Option<&'static str>,
    pub(crate) languages: Option<&'static str>,
    pub(crate) video_resolution: Option<&'static str>,
    pub(crate) video_source: Option<&'static str>,
    pub(crate) video_codec: Option<&'static str>,
    pub(crate) video_3d: Option<&'static str>,
    pub(crate) video_modifier: Option<&'static str>,
    pub(crate) release_group: Option<&'static str>,
}

/// A row that an earlier job left in `torrent_contents`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Row {
    Unmatched(Option<&'static str>),
    /// Matched to the title with this id, if the database knows it.
    Matched(i64),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Job {
    /// A page names only these seeded torrents. Generated jobs name them all.
    pub(crate) members: Option<BTreeSet<usize>>,
    pub(crate) rematch: bool,
    pub(crate) names_workflow: bool,
    /// `local_search_enabled`, `apis_enabled` and `tmdb_enabled`, where set.
    pub(crate) flags: [Option<bool>; 3],
    /// It also names a torrent that does not exist, before the others or after.
    pub(crate) missing: Option<bool>,
    /// It names the first torrent twice.
    pub(crate) repeats: bool,
    pub(crate) priority: i32,
    /// The worker runs with `--sole`, as it does once Go is off.
    pub(crate) sole: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Scenario {
    pub(crate) titles: Vec<Title>,
    pub(crate) torrents: Vec<Torrent>,
    pub(crate) job: Job,
    /// Sets the info hashes apart from other scenarios'. Both sides delete the
    /// torrents that they blocked once more, up to five minutes later.
    pub(crate) salt: i64,
}

pub(crate) const MISSING: &str = "f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0";

impl Title {
    pub(crate) fn date(&self) -> Option<String> {
        self.year.map(|year| format!("{year}-03-31"))
    }

    pub(crate) fn imdb_id(&self) -> String {
        format!("tt{:07}", self.id)
    }
}

impl Scenario {
    pub(crate) fn info_hash(&self, torrent: usize) -> String {
        format!("{:02x}{:038x}", 0xa0 + torrent, self.salt)
    }

    pub(crate) fn info_hashes(&self) -> impl Iterator<Item = String> + '_ {
        (0..self.torrents.len()).map(|torrent| self.info_hash(torrent))
    }

    /// The same, and the job also names a torrent that any worker classifies,
    /// without asking TMDB. Returns that torrent's hash too.
    pub(crate) fn with_neighbour(&self) -> (Self, String) {
        let mut scenario = self.clone();
        scenario.torrents.push(Torrent {
            name: vec!["Synthetic Story.m4b".to_owned()],
            size: 60_000_000,
            status: "single",
            files: Vec::new(),
            published: false,
            seeders: None,
            hint: None,
            rows: Vec::new(),
            tagged: false,
            banned: false,
        });
        (scenario, self.info_hash(self.torrents.len()))
    }

    pub(crate) fn title(&self, id: i64) -> Option<&Title> {
        self.titles.iter().find(|title| title.id == id)
    }

    /// The payload, with keys in Go's order.
    pub(crate) fn payload(&self) -> String {
        let job = &self.job;
        let mut hashes: Vec<String> = match &job.members {
            Some(members) => members.iter().map(|&at| self.info_hash(at)).collect(),
            None => self.info_hashes().collect(),
        };
        if job.repeats {
            hashes.push(self.info_hash(0));
        }
        match job.missing {
            Some(true) => hashes.insert(0, MISSING.to_owned()),
            Some(false) => hashes.push(MISSING.to_owned()),
            None => {}
        }
        let names = ["local_search_enabled", "apis_enabled", "tmdb_enabled"];
        let flags: Map<String, Value> = (names.iter().zip(job.flags))
            .filter_map(|(name, value)| Some(((*name).to_owned(), json!(value?))))
            .collect();
        let mut payload = Map::new();
        if job.rematch {
            payload.insert("ClassifyMode".into(), json!(1));
        }
        if job.names_workflow {
            payload.insert("ClassifierWorkflow".into(), json!("default"));
        }
        if !flags.is_empty() {
            payload.insert("ClassifierFlags".into(), Value::Object(flags));
        }
        payload.insert("InfoHashes".into(), json!(hashes));
        Value::Object(payload).to_string()
    }

    /// Each hash that the job names, once, in the order of the request.
    pub(crate) fn requested(&self) -> Vec<String> {
        let payload: Value = serde_json::from_str(&self.payload()).expect("a payload");
        let hashes = payload["InfoHashes"].as_array().expect("hashes").iter();
        let mut seen = BTreeSet::new();
        hashes
            .map(|hash| hash.as_str().expect("a hash").to_owned())
            .filter(|hash| seen.insert(hash.clone()))
            .collect()
    }

    /// The label that `sole_settlement.spock` has for a requested hash.
    pub(crate) fn label(&self, hash: &str) -> &'static str {
        let labels = ["t1", "t2", "t3"].into_iter().enumerate();
        let mut known = labels.filter(|(torrent, _)| self.info_hash(*torrent) == hash);
        known.next().map_or("missing", |(_, label)| label)
    }

    pub(crate) fn exists(&self, hash: &str) -> bool {
        self.info_hashes().any(|other| other == hash)
    }

    /// The payload of the job that carries on with `hashes`: the request's mode
    /// and flags, and the workflow that it ran, as Go writes them.
    pub(crate) fn republished(&self, hashes: &[String]) -> String {
        let [local, apis, tmdb] = self.job.flags;
        let flags = [
            ("apis_enabled", apis),
            ("local_search_enabled", local),
            ("tmdb_enabled", tmdb),
        ];
        let flags: Vec<String> = (flags.iter())
            .filter_map(|(name, value)| Some(format!("\"{name}\":{}", (*value)?)))
            .collect();
        let mut fields = Vec::new();
        if self.job.rematch {
            fields.push(r#""ClassifyMode":1"#.to_owned());
        }
        fields.push(r#""ClassifierWorkflow":"default""#.to_owned());
        if !flags.is_empty() {
            fields.push(format!("\"ClassifierFlags\":{{{}}}", flags.join(",")));
        }
        fields.push(format!("\"InfoHashes\":[\"{}\"]", hashes.join("\",\"")));
        format!("{{{}}}", fields.join(","))
    }

    /// Whether the worker refuses the torrent whatever else the job names. The
    /// reasons are in `bitmagnet-processor/CONTRACT.md`, Milestone 10: a hint
    /// that Go reads and does not write itself, or rows of which Go takes
    /// whichever it reads first. Alone, the worker still saves the others of the
    /// job, and beside Go it leaves the whole job to Go.
    pub(crate) fn is_refused(&self, torrent: usize) -> bool {
        let torrent = &self.torrents[torrent];
        let hint = torrent.hint.as_ref();
        if hint.is_some_and(Hint::is_odd) {
            return true;
        }
        if hint.is_some_and(|hint| hint.content.is_some()) {
            return false;
        }
        let matched = torrent.rows.iter().filter_map(|row| match row {
            Row::Matched(id) => self.title(*id).filter(|title| title.local),
            Row::Unmatched(_) => None,
        });
        let reusable: BTreeSet<i64> = matched
            .filter(|_| !self.job.rematch)
            .filter(|title| hint.is_none_or(|h| h.content_type == title.kind.content_type()))
            .map(|title| title.id)
            .collect();
        let types = torrent.rows.iter().filter_map(|row| match row {
            Row::Unmatched(content_type) => *content_type,
            Row::Matched(_) => None,
        });
        // Without a file list, the classifier cannot find the type again.
        let no_files = ["no_info", "over_threshold"].contains(&torrent.status);
        let keeps_a_type = hint.is_none() && no_files && reusable.is_empty();
        reusable.len() > 1 || keeps_a_type && types.collect::<BTreeSet<_>>().len() > 1
    }
}

/// The payload of the same job, which also names `hash`.
pub(crate) fn also_naming(payload: &str, hash: &str) -> String {
    let mut payload: Value = serde_json::from_str(payload).expect("a payload");
    let hashes = payload["InfoHashes"].as_array_mut().expect("hashes");
    hashes.push(json!(hash));
    payload.to_string()
}

impl Hint {
    /// Values that Go reads and does not write itself.
    fn is_odd(&self) -> bool {
        self.video_source == Some("bogus")
            || self.languages == Some(r#"["eng"]"#)
            || self.episodes == Some(r#"{"1":null}"#)
    }
}

/// Names that are near each other, or that normalize oddly.
#[rustfmt::skip]
const NAMES: &[&str] = &[
    "The Matrix", "Matrix", "The Matrix Reloaded", "Amélie", "Spider-Man", "Spiderman", "Stalker",
    "Сталкер", "S.W.A.T.", "SWAT", "24", "1917", "千と千尋の神隠し", "Doctor Who", "Dr. Who",
    "Don't Look Up", "M*A*S*H", "It", "Straße",
];

#[rustfmt::skip]
const QUALITY: &[&str] = &[
    "1080p", "720p", "BluRay", "WEB-DL", "x264", "HEVC", "3D", "REMUX", "FRENCH", "MULTi", "-GROUP",
];

const TYPES: &[&str] = &[
    "movie", "movie", "tv_show", "tv_show", "xxx", "music", "ebook",
];

pub(crate) fn title(g: &mut Source, id: i64) -> Title {
    let name = *g.pick(NAMES);
    let (local, tmdb) = *g.pick(&[(true, true), (true, false), (false, true), (false, true)]);
    Title {
        id,
        kind: *g.pick(&[
            Kind::Movie,
            Kind::Movie,
            Kind::Show,
            Kind::Show,
            Kind::Adult,
        ]),
        name,
        original_name: if g.bool_with(0.3) {
            g.pick(NAMES)
        } else {
            name
        },
        year: g.bool_with(0.9).then(|| *g.pick(&[1999, 1999, 2000, 2021])),
        local,
        tmdb,
        details: Details {
            imdb: g.bool_with(0.7),
            images: g.bool(),
            collection: g.bool_with(0.3),
            genres: g.int(0..=3usize),
            language: g.pick(&["en", "fr", "ja", "cn", "xx", "", "EN"]),
            overview: g.pick(&[
                "",
                "Plain.",
                "\"Quoted\" & <b>\\ 100%\n\u{2028}é\u{0301} 🎬",
            ]),
            popularity: *g.pick(&[0.0, 0.1, 12.345_678, 1_234.567_89, 1e-7, 16_777_217.0]),
            vote_average: *g.pick(&[0.0, 7.5, 8.123_456]),
            vote_count: *g.pick(&[0, 1, 24_000]),
            // Go cuts a runtime to 16 bits. Rust stores what TMDB says.
            runtime: *g.pick(&[0, 1, 136, 65_535]),
            bad_date: g.bool_with(0.1),
            broken: g.bool_with(0.1),
        },
    }
}

/// The name of a title as a release would spell it, or any release name.
fn torrent_name(g: &mut Source, titles: &[Title]) -> Pieces {
    let mut pieces = Vec::new();
    if titles.is_empty() || g.bool_with(0.15) {
        pieces = g.draw(&release_name_with(&[
            "xxx",
            "audiobook",
            "discography",
            "book",
        ]));
    } else {
        let title = g.pick(titles).clone();
        pieces.push(title.name.replace(' ', if g.bool() { "." } else { " " }));
        if title.kind == Kind::Show || g.bool_with(0.1) {
            pieces.push((*g.pick(&[".S01E02", ".S01", " S02E01-E03", ".1x05"])).to_owned());
        }
        if let Some(year) = title.year.filter(|_| g.bool_with(0.8)) {
            pieces.push(format!("{}{year}", g.pick(&[".", " ", " ("])));
        }
        for _ in 0..g.int(0..=3usize) {
            pieces.push(format!(".{}", g.pick(QUALITY)));
        }
    }
    if g.bool_with(0.7) {
        pieces.push((*g.pick(&[".mkv", ".mp4", ".mp3", ".epub", ".iso", ".exe"])).to_owned());
    }
    // PostgreSQL has no NUL, and Go removes it before it stores a name.
    pieces.iter().map(|piece| piece.replace('\0', "")).collect()
}

fn hint(g: &mut Source, titles: &[Title]) -> Hint {
    let known = (!titles.is_empty() && g.bool_with(0.8)).then(|| g.pick(titles).clone());
    let id = known.as_ref().map_or(777, |title| title.id);
    let content = g.bool_with(0.6).then(|| {
        let imdb = known
            .as_ref()
            .map_or("tt0000777".to_owned(), Title::imdb_id);
        match g.int(0..=4) {
            0 | 1 => ("tmdb", id.to_string()),
            2 | 3 => ("imdb", imdb),
            _ => ("tvdb", id.to_string()),
        }
    });
    let content_type = match &known {
        Some(title) if g.bool_with(0.8) => title.kind.content_type(),
        _ => *g.pick(TYPES),
    };
    let mut some = |values: &[&'static str]| g.bool_with(0.2).then(|| *g.pick(values));
    Hint {
        content_type,
        content,
        episodes: some(&[
            r#"{"1":{"2":{}}}"#,
            r#"{"1":{}}"#,
            "{}",
            "null",
            r#"{"1":null}"#,
        ]),
        languages: some(&[r#"["en"]"#, r#"["fr","en"]"#, "[]", "null", r#"["eng"]"#]),
        video_resolution: some(&["V1080p", "v720P"]),
        video_source: some(&["BluRay", "WEBDL", "bogus"]),
        video_codec: some(&["x264", "H264", "XviD"]),
        video_3d: some(&["V3D", "V3DSBS"]),
        video_modifier: some(&["REMUX", "SCREENER"]),
        release_group: some(&["HINTED", ""]),
    }
}

pub(crate) fn torrent(g: &mut Source, titles: &[Title]) -> Torrent {
    let status = *g.pick(&[
        "single",
        "single",
        "multi",
        "multi",
        "no_info",
        "over_threshold",
    ]);
    let files = if status == "multi" {
        g.int(1..=3usize)
    } else {
        0
    };
    let rows = *g.pick(&[0, 0, 0, 1, 1, 1, 2]);
    Torrent {
        name: torrent_name(g, titles),
        size: *g.pick(&[0, 1, 50_000_000, 700_000_000, 5_000_000_000]),
        status,
        files: (0..files)
            .map(|_| {
                let path = torrent_name(g, titles).concat();
                (path, *g.pick(&[0, 1, 60_000_000, 700_000_000]))
            })
            .collect(),
        published: g.bool(),
        seeders: *g.pick(&[None, Some(0), Some(7)]),
        hint: g.bool_with(0.4).then(|| hint(g, titles)),
        rows: (0..rows)
            .map(|_| match titles {
                [_, ..] if g.bool_with(0.6) => Row::Matched(g.pick(titles).id),
                _ => Row::Unmatched(g.bool_with(0.7).then(|| *g.pick(TYPES))),
            })
            .collect(),
        tagged: g.bool_with(0.2),
        banned: g.bool_with(0.12),
    }
}

pub(crate) fn scenario(g: &mut Source) -> Scenario {
    let count = g.int(0..=4i64);
    let titles: Vec<Title> = (0..count).map(|index| title(g, 600 + index)).collect();
    let torrents: Vec<Torrent> = (0..*g.pick(&[0, 1, 1, 1, 1, 1, 2, 2, 3]))
        .map(|_| torrent(g, &titles))
        .collect();
    // The default flags, as from the crawler and the importer, or some of them.
    let flags = if g.bool_with(0.4) {
        [None; 3]
    } else {
        [(); 3].map(|()| *g.pick(&[None, Some(true), Some(false)]))
    };
    // A job can outlive its torrents, but it always names one.
    let gone = torrents.is_empty() || g.bool_with(0.15);
    Scenario {
        titles,
        torrents,
        job: Job {
            members: None,
            rematch: g.bool_with(0.3),
            names_workflow: g.bool(),
            flags,
            missing: gone.then(|| g.bool()),
            repeats: g.bool_with(0.1),
            priority: *g.pick(&[0, 4, 10, 20]),
            sole: g.bool_with(0.4),
        },
        salt: g.int(0..=i64::MAX),
    }
}

/// Fewer torrents and titles first, then plainer ones.
pub(crate) fn shrink(
    scenario: &Scenario,
    visit: &mut dyn FnMut(Scenario) -> ControlFlow<()>,
) -> ControlFlow<()> {
    let mut change = |edit: &dyn Fn(&mut Scenario)| {
        let mut smaller = scenario.clone();
        edit(&mut smaller);
        if smaller == *scenario || (smaller.torrents.is_empty() && smaller.job.missing.is_none()) {
            return ControlFlow::Continue(());
        }
        visit(smaller)
    };
    for at in 0..scenario.torrents.len() {
        change(&|s| {
            s.torrents.remove(at);
        })?;
    }
    for at in 0..scenario.titles.len() {
        change(&|s| {
            s.titles.remove(at);
        })?;
    }
    change(&|s| s.job = Job::default())?;
    change(&|s| s.job.rematch = false)?;
    change(&|s| s.job.names_workflow = false)?;
    change(&|s| s.job.missing = None)?;
    change(&|s| s.job.repeats = false)?;
    change(&|s| s.job.sole = false)?;
    change(&|s| s.job.priority = 0)?;
    for flag in 0..3 {
        change(&|s| s.job.flags[flag] = None)?;
    }
    for (at, torrent) in scenario.torrents.iter().enumerate() {
        change(&|s| s.torrents[at].hint = None)?;
        for row in 0..torrent.rows.len() {
            change(&|s| {
                s.torrents[at].rows.remove(row);
            })?;
        }
        for file in 0..torrent.files.len() {
            change(&|s| {
                s.torrents[at].files.remove(file);
            })?;
        }
        for piece in 0..torrent.name.len() {
            change(&|s| {
                s.torrents[at].name.remove(piece);
            })?;
        }
        change(&|s| {
            s.torrents[at].status = "single";
            s.torrents[at].files.clear();
        })?;
        change(&|s| s.torrents[at].tagged = false)?;
        change(&|s| s.torrents[at].banned = false)?;
        change(&|s| s.torrents[at].published = false)?;
        change(&|s| s.torrents[at].seeders = None)?;
        change(&|s| s.torrents[at].size = 0)?;
        let clear: [fn(&mut Hint); 9] = [
            |h| h.content = None,
            |h| h.episodes = None,
            |h| h.languages = None,
            |h| h.video_resolution = None,
            |h| h.video_source = None,
            |h| h.video_codec = None,
            |h| h.video_3d = None,
            |h| h.video_modifier = None,
            |h| h.release_group = None,
        ];
        for clear in clear {
            change(&|s| {
                s.torrents[at].hint.as_mut().map(clear);
            })?;
        }
    }
    for (at, title) in scenario.titles.iter().enumerate() {
        change(&|s| s.titles[at].details = Details::default())?;
        change(&|s| s.titles[at].original_name = title.name)?;
        let clear: [fn(&mut Details); 12] = [
            |d| d.imdb = false,
            |d| d.images = false,
            |d| d.collection = false,
            |d| d.genres = 0,
            |d| d.language = "",
            |d| d.overview = "",
            |d| d.popularity = 0.0,
            |d| d.vote_average = 0.0,
            |d| d.vote_count = 0,
            |d| d.runtime = 0,
            |d| d.bad_date = false,
            |d| d.broken = false,
        ];
        for clear in clear {
            change(&|s| clear(&mut s.titles[at].details))?;
        }
    }
    ControlFlow::Continue(())
}
