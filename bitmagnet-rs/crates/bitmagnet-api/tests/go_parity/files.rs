//! The JSON API finds the files and paths that Go's GraphQL server finds.
//!
//! Both servers ask the same two indexes, which have what the test puts into them (see [`Indexes`]).
//! These answers are meant to be different:
//!
//! - From the index of files, both can show only the first [`WINDOW`] files. Go offers a page behind
//!   them and then refuses it. The JSON API has no page there, and says that more files match.
//! - If a page has a file whose torrent is gone, Go has no answer. The JSON API leaves the file out.
//! - With the index of paths, Go's number is that of the torrents. The JSON API has that of the files.
//! - Go refuses a search without any filter. The JSON API has the largest files.
//! - Go suggests nothing for one letter. The JSON API does if the index can.
//!
//! Go looks at more torrents for a later page, and the JSON API at the same ones for each. That does
//! not show here, as Go is set to look at all of these few torrents for every page.

use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::time::Duration;

use anyhow::{ensure, Context as _, Result};
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_proto::v1::{FileFilters, FileHit, FileSortBy};
use serde_json::{json, Value};

use crate::database::some_of;
use crate::indexes::{Contents, Indexed, Indexes};
use crate::library::{files, library, Library};
use crate::recorded::Request;
use crate::{differences, Differences, Sides, ALL};

/// What the React app selects.
const FILES: &str = "query($input: FileSearchInput!) {
  torrentContent { answer: fileSearch(input: $input) {
    totalCount totalCountIsEstimate hasNextPage
    items {
      infoHash index path extension size
      torrentContent {
        title seeders leechers dhtSeenCount dhtLastSeenAt publishedAt updatedAt
        torrent { name magnetUri }
      }
    }
  } }
}";

const PATHS: &str = "query($input: TorrentContentCollapsePathsInput!) {
  torrentContent { answer: collapsePaths(input: $input) { groups { path infoHashes } } }
}";

const SUGGESTIONS: &str = "query($input: PathTypeaheadInput!) {
  torrentContent { answer: pathTypeahead(input: $input) { suggestions } }
}";

/// How many files of the index of files a search can show. In production it is 500.
const WINDOW: usize = 8;
/// The index of paths is not asked for less, in bytes.
const SHORTEST: usize = 3;

/// Parts of paths, and some that no path has. The other texts are from the paths of the run.
#[rustfmt::skip]
const TEXTS: &[&str] = &[
    "mat", "MATRIX", ".mkv", ".MKV", ".srt", "a/m", "a.b/", "S01", "тал", "千", "千と", "quoted", "100%", "\\ back", "m%t",
    "zzz", "a", "é", "_", "mk",
];
const EXTENSIONS: &[&str] = &["mkv", ".MKV", " srt", "mp3", "gz", "odd"];

#[derive(Debug, Clone, PartialEq)]
struct Scenario {
    library: Library,
    /// The files of torrents that are gone. The indexes still have them.
    gone: Vec<Vec<(String, u64)>>,
    /// The index of paths names a torrent for every text if it does not have its files.
    names_the_unknown: bool,
    /// The index of paths can suggest paths by itself.
    suggests: bool,
    asked: Vec<Asked>,
}

#[derive(Debug, Clone, PartialEq)]
struct Asked {
    text: Option<String>,
    extensions: Vec<&'static str>,
    min: Option<u64>,
    max: Option<u64>,
    order: Option<(&'static str, bool)>,
    page: u32,
    limit: u32,
}

fn scenario(g: &mut Source) -> Scenario {
    let mut library = library(g);
    if g.bool_with(0.4) {
        copy_a_list(&mut library);
    }
    if g.bool() {
        share_a_folder(&mut library);
    }
    let gone: Vec<_> = (0..g.int(0..=2_u32)).map(|_| files(g).stored).collect();
    let here = library.torrents.iter().map(|torrent| &torrent.files.stored);
    let paths = here.chain(&gone).flatten().map(|(path, _)| path.as_str());
    let paths: Vec<_> = paths.collect();
    let mut asked: Vec<_> = (0..4).map(|_| asked(g, &paths)).collect();
    // Keep the four generated questions. Ask for the last page of the file window
    // and the first path of a shared folder whenever the data allow it.
    if paths.len() > WINDOW {
        asked.push(Asked {
            text: None,
            extensions: Vec::new(),
            min: Some(1),
            max: None,
            order: Some(("size", false)),
            page: 2,
            limit: u32::try_from(WINDOW / 2).expect("a small window"),
        });
    }
    if paths
        .iter()
        .filter(|p| p.starts_with(SHARED_FOLDER))
        .count()
        > 1
    {
        asked.push(Asked {
            text: Some(SHARED_FOLDER.to_owned()),
            extensions: Vec::new(),
            min: None,
            max: None,
            order: None,
            page: 1,
            limit: 1,
        });
    }
    Scenario {
        library,
        gone,
        names_the_unknown: g.bool_with(0.6),
        suggests: g.bool(),
        asked,
    }
}

/// Two torrents have the same files, as when a film is there twice.
fn copy_a_list(library: &mut Library) {
    let torrents = &mut library.torrents;
    let from = torrents
        .iter()
        .position(|torrent| !torrent.files.stored.is_empty());
    if let Some(from) = from {
        let files = torrents[from].files.clone();
        let to = (from + 1) % torrents.len();
        torrents[to].files = files;
    }
}

const SHARED_FOLDER: &str = "Season 1/";

/// All files are in one folder, so many paths have the same text.
fn share_a_folder(library: &mut Library) {
    for torrent in &mut library.torrents {
        for (path, _) in &mut torrent.files.stored {
            path.insert_str(0, SHARED_FOLDER);
        }
    }
}

/// The folder, the start or the end of a path. The last two often have a space that nobody meant.
fn part(g: &mut Source, path: &str) -> String {
    let letters: Vec<_> = path.chars().collect();
    let length = g.int(1..=8_usize).min(letters.len());
    let folder = letters.iter().position(|letter| *letter == '/');
    let part = match (g.int(0..=2_u32), folder) {
        (0, Some(end)) => &letters[..=end],
        (0 | 1, _) => &letters[..length],
        _ => &letters[letters.len() - length..],
    };
    part.iter().collect()
}

fn asked(g: &mut Source, paths: &[&str]) -> Asked {
    let text = g.bool_with(0.7).then(|| {
        let part = if paths.is_empty() || g.bool() {
            String::new()
        } else {
            let path = *g.pick(paths);
            part(g, path)
        };
        if part.trim().is_empty() {
            (*g.pick(TEXTS)).to_owned()
        } else {
            part
        }
    });
    let of_the_torrent = ["seeders", "publishedAt", "updatedAt", "dhtLastSeenAt"];
    let by = if text.is_some() && g.bool() {
        *g.pick(&of_the_torrent)
    } else {
        *g.pick(&["size", "path"])
    };
    let is_filtered = g.bool_with(0.4);
    Asked {
        text,
        extensions: if is_filtered {
            some_of(g, EXTENSIONS)
        } else {
            Vec::new()
        },
        min: (is_filtered && g.bool()).then(|| *g.pick(&[1, 1000])),
        max: (is_filtered && g.bool()).then(|| *g.pick(&[1000, 2_147_483_648])),
        order: g.bool_with(0.8).then(|| (by, g.bool())),
        page: *g.pick(&[1, 1, 1, 2, 3, 4, 50]),
        limit: *g.pick(&[1, 1, 2, 3, 4, 100]),
    }
}

fn shrink(it: &Scenario, visit: &mut dyn FnMut(Scenario) -> ControlFlow<()>) -> ControlFlow<()> {
    for library in it.library.smaller() {
        visit(Scenario {
            library,
            ..it.clone()
        })?;
    }
    for at in 0..it.gone.len() {
        let mut smaller = it.clone();
        smaller.gone.remove(at);
        visit(smaller)?;
    }
    for at in 0..it.asked.len() {
        let mut smaller = it.clone();
        smaller.asked.remove(at);
        visit(smaller)?;
    }
    ControlFlow::Continue(())
}

/// The info hash of a torrent of the library, see [`crate::library::hash`].
fn hash(at: usize) -> [u8; 20] {
    [u8::try_from(at + 1).expect("a few torrents"); 20]
}

const FIRST_GONE: usize = 200;

fn is_gone(hit: &FileHit) -> bool {
    hit.info_hash >= crate::library::hash(FIRST_GONE)
}

impl Scenario {
    fn contents(&self) -> Contents {
        let torrents = self.library.torrents.iter().enumerate();
        let torrents = torrents.map(|(at, torrent)| {
            let is_file = torrent.files.status == "single";
            Indexed {
                info_hash: hash(at),
                files: torrent.files.stored.clone(),
                name: is_file.then(|| torrent.name.clone()),
                for_every_text: self.names_the_unknown && torrent.files.stored.is_empty(),
            }
        });
        let gone = self.gone.iter().enumerate().map(|(at, files)| Indexed {
            info_hash: hash(FIRST_GONE + at),
            files: files.clone(),
            name: None,
            for_every_text: false,
        });
        let torrents: Vec<_> = torrents.chain(gone).collect();
        let paths = torrents.iter().flat_map(|torrent| &torrent.files);
        let paths = paths.map(|(path, _)| path.clone()).collect();
        Contents {
            suggestions: self.suggests.then_some(paths),
            torrents,
        }
    }

    fn has_two_contents(&self, info_hash: &Value) -> bool {
        let mut torrents = self.library.torrents.iter().enumerate();
        torrents
            .any(|(at, torrent)| torrent.taken.len() > 1 && *info_hash == crate::library::hash(at))
    }
}

impl Asked {
    fn json(&self, page: u32) -> Value {
        let mut body = json!({ "page": page, "limit": self.limit });
        if let Some(text) = &self.text {
            body["query"] = json!(text);
        }
        if !self.extensions.is_empty() {
            body["extension"] = json!(self.extensions);
        }
        if self.min.is_some() || self.max.is_some() {
            body["size"] = json!({ "min": self.min, "max": self.max });
        }
        if let Some((by, descending)) = self.order {
            body["order"] = json!({ "by": by, "descending": descending });
        }
        body
    }

    fn graphql(&self, offset: u32, limit: u32) -> Value {
        let mut input = json!({
            "query": self.text, "extensions": self.extensions, "minSize": self.min,
            "maxSize": self.max, "offset": offset, "limit": limit,
        });
        if let Some((by, descending)) = self.order {
            let field = match by {
                "publishedAt" => "published_at",
                "updatedAt" => "updated_at",
                "dhtLastSeenAt" => "last_seen",
                by => by,
            };
            input["sort"] = json!([{ "field": field, "descending": descending }]);
        }
        input
    }

    const fn offset(&self) -> u32 {
        (self.page - 1) * self.limit
    }

    const fn has_a_filter(&self) -> bool {
        self.text.is_some()
            || !self.extensions.is_empty()
            || self.min.is_some()
            || self.max.is_some()
    }

    /// Both servers drop the space around it.
    fn text(&self) -> Option<&str> {
        self.text.as_deref().map(str::trim)
    }

    fn suits_the_index_of_paths(&self) -> bool {
        self.text().is_some_and(|text| text.len() >= SHORTEST)
    }

    fn needs_the_index_of_paths(&self) -> bool {
        self.order
            .is_some_and(|(by, _)| !matches!(by, "size" | "path"))
    }

    /// What the index of files has for this, on all pages together.
    fn hits(&self, indexes: &Indexes) -> Vec<FileHit> {
        let extensions = self.extensions.iter();
        let wanted = FileFilters {
            path_query: self.text().map(str::to_owned),
            extensions: extensions
                .map(|written| written.trim().trim_start_matches('.').to_lowercase())
                .collect(),
            size_min: self.min,
            size_max: self.max,
            ..FileFilters::default()
        };
        let order = self.order.map(|(by, descending)| FileSortBy {
            field: by.to_owned(),
            descending,
        });
        indexes.files(&wanted, order.as_slice())
    }
}

/// Go's file in the form of the JSON API.
fn found_file(mut file: Value) -> Value {
    let mut torrent = file["torrentContent"].take();
    let Value::Object(own) = torrent["torrent"].take() else {
        return Value::Null;
    };
    let fields = torrent.as_object_mut().expect("fields");
    fields.remove("torrent");
    fields.extend(own);
    let file = file.as_object_mut().expect("fields");
    file.remove("torrentContent");
    file.insert("torrent".to_owned(), torrent);
    json!(file)
}

fn list(of: &Value) -> Result<&Vec<Value>> {
    of.as_array().with_context(|| format!("no list: {of}"))
}

/// What a file is, without its torrent.
pub(super) fn file_alone(file: &Value) -> Value {
    json!([
        file["infoHash"],
        file["index"],
        file["path"],
        file["extension"],
        file["size"]
    ])
}

fn hit_alone(hit: &FileHit) -> Value {
    json!([
        hit.info_hash,
        hit.file_index,
        hit.path,
        hit.extension,
        hit.size
    ])
}

fn number(number: u32) -> usize {
    usize::try_from(number).expect("a small number")
}

/// Both sides of one scenario.
struct Both<'a> {
    sides: &'a Sides,
    indexes: &'a Indexes,
    it: &'a Scenario,
    found: Differences,
    seen: Seen,
}

impl Both<'_> {
    fn differ(&mut self, part: &str, go: &Value, rust: &Value) {
        differences(part, go, rust, &mut self.found);
    }

    /// The status, and the answer or the error.
    async fn rust(&self, path: &str, body: Value) -> Result<(u16, Value)> {
        let request = Request {
            method: "POST".to_owned(),
            path: path.to_owned(),
            body: Some(body),
        };
        let answer = self.sides.servers().send_to_rust(&request).await?;
        ensure!(
            matches!(answer.status, 200 | 400 | 503),
            "{path}: {} {}",
            answer.status,
            answer.body
        );
        Ok((answer.status, answer.body))
    }

    async fn go(&self, query: &str, input: Value) -> Result<Result<Value, Value>> {
        let servers = self.sides.servers();
        let answer = servers.ask_go(query, json!({ "input": input })).await?;
        Ok(answer.map(|mut data| data["torrentContent"]["answer"].take()))
    }

    /// Go refuses as well what only the index of paths can answer, if that does not suit or has no
    /// answer. The JSON API says which of the two it is.
    fn both_refuse(&mut self, part: &str, asked: &Asked, status: u16, go: &Result<Value, Value>) {
        let expected = if asked.suits_the_index_of_paths() {
            503
        } else {
            400
        };
        let refused = json!([go.is_err(), status]);
        self.differ(part, &json!([true, expected]), &refused);
    }

    async fn compare(&mut self) -> Result<()> {
        let (it, pool) = (self.it, &self.sides.pool);
        it.library.write(pool, &self.sides.now).await?;
        it.library.store_as_lists(pool).await?;
        it.library.classify_the_others(pool).await?;
        self.indexes.contain(it.contents());
        for asked in &it.asked {
            self.compare_files(asked).await?;
            if let Some(text) = &asked.text {
                self.compare_paths(asked, text).await?;
                self.compare_suggestions(asked, text).await?;
            }
        }
        Ok(())
    }

    async fn compare_files(&mut self, asked: &Asked) -> Result<()> {
        let body = asked.json(asked.page);
        let (status, rust) = self.rust("/api/files/search", body).await?;
        let go = self.go(FILES, asked.graphql(asked.offset(), asked.limit));
        let go = go.await?;
        if status != 200 {
            self.seen.count(true, "an order that nobody can give");
            self.both_refuse("no files", asked, status, &go);
            return Ok(());
        }
        if asked.needs_the_index_of_paths() && rust["backend"] != "path_index" {
            let nobody = json!("only the index of paths can give it");
            self.differ("the order", &nobody, &rust["backend"]);
            return Ok(());
        }
        let items = list(&rust["items"])?;
        let it = self.it;
        let two_contents = |file: &Value| it.has_two_contents(&file["infoHash"]);
        self.seen.count(!items.is_empty(), "files on the page");
        self.seen
            .count(rust["total"]["count"] == 0, "no file matches");
        self.seen
            .count(rust["hasNextPage"] == true, "another page of files");
        self.seen.count(
            items.iter().any(two_contents),
            "a file of a torrent with two contents",
        );
        let level = items.windows(2).any(|two| two[0]["size"] == two[1]["size"]);
        self.seen.count(level, "files that have the same size");
        let (by, _) = asked.order.unwrap_or(("size", true));
        self.seen.count(true, format!("files by {by}"));

        let all = if rust["backend"] == "path_index" {
            self.seen.count(true, "files from the index of paths");
            self.compare_path_index(asked, go, &rust).await?
        } else {
            self.seen.count(true, "files from the index of files");
            self.compare_file_index(asked, go, &rust)?
        };
        // A wrong page may have no last one.
        if asked.page == 1 && self.found.is_empty() {
            self.compare_all_pages(asked, all).await?;
        }
        Ok(())
    }

    /// Gives the files that all pages together have to have.
    async fn compare_path_index(
        &mut self,
        asked: &Asked,
        go: Result<Value, Value>,
        rust: &Value,
    ) -> Result<Vec<Value>> {
        let answers = [go, self.go(FILES, asked.graphql(0, ALL)).await?];
        for answer in &answers {
            if let Err(errors) = answer {
                self.differ("refused by Go", errors, rust);
                return Ok(Vec::new());
            }
        }
        let [Ok(page), Ok(all)] = answers else {
            unreachable!("both are answers");
        };
        // Only this index gives an estimate.
        self.differ("Go's index", &page["totalCountIsEstimate"], &json!(true));
        let on_page = list(&page["items"])?.iter().cloned().map(found_file);
        let all: Vec<_> = list(&all["items"])?.iter().map(file_alone).collect();
        let expected = json!({
            "items": on_page.collect::<Vec<_>>(),
            "total": { "count": all.len(), "isEstimate": false },
            "hasNextPage": page["hasNextPage"],
            "moreMatch": false,
            "incomplete": [],
            "backend": "path_index",
        });
        self.differ("index of paths", &expected, rust);
        Ok(all)
    }

    /// The same as above. Here the pages end with the window.
    fn compare_file_index(
        &mut self,
        asked: &Asked,
        go: Result<Value, Value>,
        rust: &Value,
    ) -> Result<Vec<Value>> {
        let hits = asked.hits(self.indexes);
        let (offset, limit) = (number(asked.offset()), number(asked.limit));
        let end = offset + limit;
        let window = &hits[..hits.len().min(WINDOW)];
        let page: Vec<_> = window.iter().skip(offset).take(limit).collect();
        let some_are_gone = page.iter().any(|hit| is_gone(hit));
        let there = |hit: &&FileHit| !is_gone(hit);

        let items = list(&rust["items"])?;
        let alone: Vec<_> = items.iter().map(file_alone).collect();
        let expected: Vec<_> = page.into_iter().filter(there).map(hit_alone).collect();
        self.differ("index of files.items", &json!(expected), &json!(alone));
        let mut expected = json!({
            "items": rust["items"],
            "total": { "count": hits.len(), "isEstimate": false },
            "hasNextPage": hits.len() > end && end < WINDOW,
            "moreMatch": hits.len() > WINDOW,
            "incomplete": [],
            "backend": "file_index",
        });
        if asked.suits_the_index_of_paths() {
            self.seen.count(true, "the index of paths has no answer");
            expected["fallback"] = json!("candidates_unreadable");
        }
        self.differ("index of files", &expected, rust);

        let refuses = !asked.has_a_filter() || end > WINDOW || some_are_gone;
        self.differ("Go refuses", &json!(refuses), &json!(go.is_err()));
        if let Ok(go) = go {
            let files = list(&go["items"])?.iter().cloned().map(found_file);
            let files: Vec<_> = files.collect();
            self.differ("the same files", &json!(files), &rust["items"]);
            self.differ("the same total", &go["totalCount"], &rust["total"]["count"]);
            let more = json!(hits.len() > end);
            self.differ("Go's next page", &go["hasNextPage"], &more);
        }
        self.seen
            .count(some_are_gone, "a file whose torrent is gone");
        self.seen.count(
            hits.len() > WINDOW && end >= WINDOW,
            "a page at the end of the window, and more match",
        );
        self.seen.count(
            items.is_empty() && rust["hasNextPage"] == true,
            "an empty page before the last one",
        );
        self.seen
            .count(!asked.has_a_filter(), "a search without any filter");
        Ok(window.iter().filter(there).map(hit_alone).collect())
    }

    /// Whoever follows `hasNextPage` gets each file once, also after a page that is empty.
    async fn compare_all_pages(&mut self, asked: &Asked, all: Vec<Value>) -> Result<()> {
        let mut seen = Vec::new();
        let mut part = "all pages";
        for page in 1.. {
            ensure!(page <= ALL, "{asked:?} has no last page");
            let (status, rust) = self.rust("/api/files/search", asked.json(page)).await?;
            ensure!(status == 200, "{asked:?}, page {page}: {status} {rust}");
            let items = list(&rust["items"])?;
            seen.extend(items.iter().map(file_alone));
            if rust["hasNextPage"] == false {
                if items.is_empty() && seen.len() < all.len() {
                    part = "all pages stopped early on an empty page";
                }
                break;
            }
        }
        self.differ(part, &json!(all), &json!(seen));
        Ok(())
    }

    async fn compare_paths(&mut self, asked: &Asked, text: &str) -> Result<()> {
        let body = json!({ "query": text, "page": asked.page, "limit": asked.limit });
        let (status, rust) = self.rust("/api/files/paths/search", body).await?;
        let groups =
            |offset, limit| json!({ "queryString": text, "offset": offset, "limit": limit });
        let page = self.go(PATHS, groups(asked.offset(), asked.limit)).await?;
        let all = self.go(PATHS, groups(0, ALL)).await?;
        let (Ok(page), Ok(all)) = (&page, &all) else {
            self.seen.count(true, "no paths without the index of paths");
            self.both_refuse("no paths", asked, status, &page);
            return Ok(());
        };
        let all = list(&all["groups"])?;
        let expected = json!({
            "items": page["groups"],
            "hasNextPage": all.len() > number(asked.offset() + asked.limit),
            "moreMatch": false,
            "incomplete": [],
        });
        self.differ("paths", &expected, &rust);
        let torrents = |group: &Value| group["infoHashes"].as_array().cloned().unwrap_or_default();
        let shared = |group: &Value| torrents(group).len() > 1;
        let it = self.it;
        let two_contents = |hash: &Value| it.has_two_contents(hash);
        self.seen
            .count(rust["items"] != json!([]), "paths on the page");
        self.seen
            .count(rust["hasNextPage"] == true, "another page of paths");
        self.seen
            .count(all.iter().any(shared), "a path that two torrents have");
        self.seen.count(
            all.iter()
                .any(|group| torrents(group).iter().any(two_contents)),
            "a path of a torrent with two contents",
        );
        Ok(())
    }

    async fn compare_suggestions(&mut self, asked: &Asked, text: &str) -> Result<()> {
        let limit = asked.limit.min(25);
        let body = json!({ "prefix": text, "limit": limit });
        let (status, rust) = self.rust("/api/files/paths/suggest", body).await?;
        let go = self.go(SUGGESTIONS, json!({ "prefix": text, "limit": limit }));
        let go = go.await?;
        let own = self.indexes.suggestions(text.trim(), limit);
        let one_letter = text.trim().chars().count() < 2;
        self.seen
            .count(own.is_some(), "suggestions of the index itself");
        if one_letter {
            self.differ("Go and one letter", &json!(true), &json!(go.is_err()));
        } else if status != 200 {
            self.seen
                .count(true, "no suggestions without the index of paths");
            self.both_refuse("no suggestions", asked, status, &go);
            return Ok(());
        }
        let suggestions = match (own, go) {
            (Some(own), _) => json!(own),
            (None, Ok(go)) => {
                self.seen
                    .count(go["suggestions"] != json!([]), "suggestions from the files");
                go["suggestions"].clone()
            }
            (None, Err(_)) if one_letter => return Ok(()),
            (None, Err(errors)) => errors,
        };
        let expected = json!({ "suggestions": suggestions, "incomplete": [] });
        self.differ("suggestions", &expected, &rust);
        Ok(())
    }
}

const DATABASES: u64 = 300;

/// How many of the requests have to reach what.
#[rustfmt::skip]
const AT_LEAST: &[(&str, u64)] = &[
    ("files on the page", 200),
    ("no file matches", 100),
    ("another page of files", 100),
    ("files that have the same size", 50),
    ("a file of a torrent with two contents", 30),
    ("files from the index of paths", 200),
    ("files from the index of files", 200),
    ("the index of paths has no answer", 30),
    ("an order that nobody can give", 50),
    ("a file whose torrent is gone", 50),
    ("an empty page before the last one", 10),
    ("a page at the end of the window, and more match", 50),
    ("a search without any filter", 50),
    ("files by size", 200),
    ("files by path", 100),
    ("files by seeders", 30),
    ("files by publishedAt", 30),
    ("files by updatedAt", 30),
    ("files by dhtLastSeenAt", 30),
    ("paths on the page", 100),
    ("another page of paths", 50),
    ("a path that two torrents have", 30),
    ("a path of a torrent with two contents", 30),
    ("no paths without the index of paths", 50),
    ("suggestions of the index itself", 200),
    ("suggestions from the files", 50),
    ("no suggestions without the index of paths", 10),
];

/// The settings have the same names in both servers.
fn settings(indexes: SocketAddr) -> Vec<(&'static str, String)> {
    let on = || "true".to_owned();
    vec![
        ("SEARCH_FEATURES_FILE_SEARCH_ENABLED", on()),
        ("SEARCH_FEATURES_FILE_SEARCH_TYPEAHEAD_RPC_ENABLED", on()),
        ("SEARCH_FILE_SEARCH_ENABLED", on()),
        ("SEARCH_FILE_SEARCH_ADDRESS", indexes.to_string()),
        ("SEARCH_FILE_SEARCH_MAX_ROWS", WINDOW.to_string()),
        ("SEARCH_PATHSEARCH_ENABLED", on()),
        ("SEARCH_PATHSEARCH_ADDRESS", indexes.to_string()),
        ("SEARCH_PATH_TYPEAHEAD_ENABLED", on()),
        ("SEARCH_PATH_COLLAPSE_ENABLED", on()),
        ("SEARCH_PATHSEARCH_HEALTH_INTERVAL", "1s".to_owned()),
        // So Go looks at all torrents for every page.
        ("SEARCH_PATHSEARCH_OVERSAMPLE", ALL.to_string()),
    ]
}

/// Neither asks the index of paths before it has seen that it is well.
async fn both_trust_the_index_of_paths(sides: &Sides) -> Result<()> {
    let servers = sides.servers();
    let mut last = Value::Null;
    for _ in 0..300 {
        let input = json!({ "queryString": "nothing" });
        let go = servers.ask_go(PATHS, json!({ "input": input })).await?;
        let request = Request {
            method: "POST".to_owned(),
            path: "/api/files/paths/search".to_owned(),
            body: Some(json!({ "query": "nothing" })),
        };
        let rust = servers.send_to_rust(&request).await?;
        if go.is_ok() && rust.status == 200 {
            return Ok(());
        }
        last = json!([go.err(), rust.body]);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    anyhow::bail!("a server does not trust the index of paths: {last}")
}

/// Both servers, which ask these two indexes and trust them.
pub(crate) fn start_with_indexes(test: &str) -> Result<(Sides, Indexes)> {
    let mut indexes = None;
    let sides = Sides::start_with(test, super::Access::Read, |runtime| {
        let (started, address) = runtime.block_on(Indexes::start())?;
        indexes = Some(started);
        Ok(settings(address))
    })?;
    let trust = both_trust_the_index_of_paths(&sides);
    sides.runtime.block_on(trust)?;
    Ok((sides, indexes.context("the indexes")?))
}

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_find_the_same_files() {
    let (sides, indexes) = start_with_indexes("files").expect("start both servers");
    let config = Config::default()
        .name("file_search_parity")
        .seed(20_261_225)
        .tests(DATABASES)
        .no_regressions();
    let report = run(&config, scenario.with_shrink(shrink), |it: Scenario| {
        let mut both = Both {
            sides: &sides,
            indexes: &indexes,
            it: &it,
            found: Differences::new(),
            seen: Seen::nothing(),
        };
        let compared = sides.runtime.block_on(both.compare());
        compared.expect("both servers answer");
        let found = both.found.into_iter();
        Refusal::of(found.map(|(part, both)| Refusal::new(format!("{part}:"), both)))?;
        Ok(both.seen)
    });
    assert_seen(&report, AT_LEAST.iter().copied());
}
