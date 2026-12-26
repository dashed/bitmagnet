//! The JSON API knows about a torrent what Go's GraphQL server knows.
//!
//! Three of the answers are meant to be different:
//!
//! - A torrent that the classifier has not looked at yet is there. Go doesn't find it. What is known
//!   about it has to be what Go says as soon as the classifier has saved that it knows nothing.
//! - A torrent that is a file is in its own list. Go's list is empty.
//! - If a torrent has two contents, it is always the one that was saved last. Go gives any of them, so
//!   it is asked for both.

use std::ops::ControlFlow;

use anyhow::{ensure, Context as _, Result};
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use serde_json::{json, Map, Value};

use crate::library::{hash, library, page, suggest, Files, Library, Page, Suggest};
use crate::{differences, Differences, Sides};

/// What the React app selects, and the `id`.
const DETAIL: &str = "query($input: TorrentContentSearchQueryInput!) {
  torrentContent { search(input: $input) { items {
    id infoHash title contentType seeders leechers dhtSeenCount dhtFirstSeenAt dhtLastSeenAt
    publishedAt languages { id name } episodes { label }
    torrent {
      name size createdAt filesStatus filesCount fileType magnetUri
      sources { key name seenCount firstSeenAt lastSeenAt }
    }
    content {
      title originalTitle releaseDate releaseYear overview voteAverage voteCount
      originalLanguage { id name } attributes { source key value } collections { type name }
      externalLinks { metadataSource { key name } url }
    }
  } } }
}";

const FILES: &str = "query($input: TorrentFilesQueryInput!) {
  torrent { files(input: $input) { totalCount hasNextPage items { index path fileType size } } }
}";

const TAGS: &str = "query($input: SuggestTagsQueryInput!) {
  torrent { suggestTags(input: $input) { suggestions { name count } } }
}";

#[derive(Debug, Clone, PartialEq)]
struct Scenario {
    library: Library,
    /// What is asked about the files of each torrent.
    pages: Vec<Page>,
    suggest: Vec<Suggest>,
}

fn scenario(g: &mut Source) -> Scenario {
    Scenario {
        library: library(g),
        pages: (0..3).map(|_| page(g)).collect(),
        suggest: (0..3).map(|_| suggest(g)).collect(),
    }
}

fn shrink(it: &Scenario, visit: &mut dyn FnMut(Scenario) -> ControlFlow<()>) -> ControlFlow<()> {
    for library in it.library.smaller() {
        visit(Scenario {
            library,
            ..it.clone()
        })?;
    }
    for at in 0..it.pages.len() {
        let mut smaller = it.clone();
        smaller.pages.remove(at);
        visit(smaller)?;
    }
    for at in 0..it.suggest.len() {
        let mut smaller = it.clone();
        smaller.suggest.remove(at);
        visit(smaller)?;
    }
    ControlFlow::Continue(())
}

/// Both sides of one scenario.
struct Asked<'a> {
    sides: &'a Sides,
    it: &'a Scenario,
    found: Differences,
    /// What the JSON API was seen to answer.
    seen: Seen,
}

impl Asked<'_> {
    async fn rust(&self, path: &str, body: &Value) -> Result<Value> {
        let (status, answer) = self.sides.servers().ask_rust(path, body).await?;
        ensure!(status.is_success(), "{path} {body}: {status} {answer}");
        Ok(answer)
    }

    async fn go(&self, query: &str, input: Value) -> Result<Value> {
        let answer = self
            .sides
            .servers()
            .ask_go(query, json!({ "input": input }))
            .await?;
        answer.map_err(|errors| anyhow::anyhow!("Go refused {input}: {errors}"))
    }

    async fn rust_detail(&self, info_hash: &str) -> Result<Value> {
        let body = json!({ "infoHash": info_hash });
        let mut answer = self.rust("/api/torrents/detail", &body).await?;
        ensure!(answer.as_object().is_some_and(|answer| answer.len() == 1));
        let mut torrent = answer["torrent"].take();
        if let Some(vote) = torrent.pointer_mut("/classified/content/voteAverage") {
            *vote = rounded(vote);
        }
        Ok(torrent)
    }

    async fn go_items(&self, info_hash: &str) -> Result<Vec<Value>> {
        let input = json!({ "infoHashes": [info_hash], "limit": 10 });
        let mut data = self.go(DETAIL, input).await?;
        let items = data["torrentContent"]["search"]["items"].take();
        serde_json::from_value(items).context("items")
    }

    async fn compare(&mut self) -> Result<()> {
        let Scenario {
            library,
            pages,
            suggest,
        } = self.it;
        let (pool, now) = (&self.sides.pool, self.sides.now.as_str());
        library.write(pool, now).await?;

        let mut unclassified = Vec::new();
        for (at, torrent) in library.torrents.iter().enumerate() {
            let info_hash = hash(at);
            let rust = self.rust_detail(&info_hash).await?;
            self.look_at(&rust, torrent.taken.len());
            let go = self.go_items(&info_hash).await?;
            differences(
                "contents",
                &json!(torrent.taken.len()),
                &json!(go.len()),
                &mut self.found,
            );
            if let Some(id) = library.last_id(at) {
                let last = go.iter().find(|item| item["id"] == id);
                let go = detail(last.with_context(|| format!("Go has no {id}"))?);
                differences("detail", &go, &rust, &mut self.found);
            } else {
                let there = json!(rust.is_object());
                differences("is there", &json!(true), &there, &mut self.found);
                differences(
                    "no class",
                    &Value::Null,
                    &rust["classified"],
                    &mut self.found,
                );
                if rust.is_object() {
                    unclassified.push((info_hash, rust));
                }
            }
        }

        // Neither has a torrent that is not there.
        let nobody = hash(200);
        let rust = self.rust_detail(&nobody).await?;
        differences("no torrent", &Value::Null, &rust, &mut self.found);
        let rust = self
            .rust("/api/torrents/files", &json!({ "infoHash": nobody }))
            .await?;
        differences(
            "no torrent's files",
            &json!({ "files": null }),
            &rust,
            &mut self.found,
        );

        // Files that are kept as rows are the same as those in a list.
        let rows = self.all_pages(pages).await?;
        library.store_as_lists(pool).await?;
        let lists = self.all_pages(pages).await?;
        for ((at, page, rows), (_, _, list)) in rows.iter().zip(&lists) {
            differences("rows and list", rows, list, &mut self.found);
            self.compare_page(*at, page, list).await?;
        }
        for (at, torrent) in library.torrents.iter().enumerate() {
            let Files { count, stored, .. } = &torrent.files;
            if count.is_none() && !stored.is_empty() {
                // Go does not know the number, though it has the list.
                let rust = self.rust_detail(&hash(at)).await?;
                let (listed, says) = (json!(stored.len()), &rust["filesCount"]);
                differences(
                    "a number that only the list has",
                    &listed,
                    says,
                    &mut self.found,
                );
                self.seen.count(true, "a number that only the list has");
            }
        }

        for suggest in suggest {
            self.compare_tags(suggest).await?;
        }

        library.classify_the_others(pool).await?;
        for (info_hash, mut rust) in unclassified {
            let go = self.go_items(&info_hash).await?;
            let mut go = detail(go.first().context("Go has the torrent now")?);
            for side in [&mut go, &mut rust] {
                side.as_object_mut()
                    .context("a torrent")?
                    .remove("classified");
            }
            differences("unclassified", &go, &rust, &mut self.found);
        }
        Ok(())
    }

    fn look_at(&mut self, rust: &Value, contents: usize) {
        let (seen, classified) = (&mut self.seen, &rust["classified"]);
        let is_classified = classified.is_object();
        seen.count(
            rust.is_object() && !is_classified,
            "nobody has looked at the torrent",
        );
        seen.count(is_classified && contents > 1, "a torrent with two contents");
        let has_some = |what: &str| {
            let list = classified["content"][what].as_array();
            list.is_some_and(|list| !list.is_empty())
        };
        seen.count(
            has_some("externalLinks")
                && has_some("collections")
                && classified["content"]["voteAverage"].is_number(),
            "a film with links, collections and votes",
        );
        let status = rust["filesStatus"].as_str().unwrap_or("none");
        seen.count(true, format!("files: {status}"));
    }

    /// The answers of the JSON API for every torrent.
    async fn all_pages<'p>(&self, pages: &'p [Page]) -> Result<Vec<(usize, &'p Page, Value)>> {
        let mut all = Vec::new();
        for at in 0..self.it.library.torrents.len() {
            for page in pages {
                let mut body = json!({
                    "infoHash": hash(at), "page": page.page, "limit": page.limit,
                });
                if let Some((by, descending)) = page.order {
                    body["order"] = json!({ "by": by, "descending": descending });
                }
                let mut answer = self.rust("/api/torrents/files", &body).await?;
                all.push((at, page, answer["files"].take()));
            }
        }
        Ok(all)
    }

    async fn compare_page(&mut self, at: usize, page: &Page, rust: &Value) -> Result<()> {
        let torrent = &self.it.library.torrents[at];
        let (by, descending) = page.order.unwrap_or(("index", false));
        let input = json!({
            "infoHashes": [hash(at)], "page": page.page, "limit": page.limit,
            "orderBy": [{ "field": by, "descending": descending }, { "field": "index" }],
            "totalCount": true, "hasNextPage": true,
        });
        let mut data = self.go(FILES, input).await?;
        let go = data["torrent"]["files"].take();
        let files = &torrent.files;
        let expected = if files.status == "single" {
            let nothing = json!({ "totalCount": 0, "hasNextPage": false, "items": [] });
            differences("a file's files in Go", &nothing, &go, &mut self.found);
            let kind = self.go_items(&hash(at)).await?;
            let kind = kind.first().map(|item| item["torrent"]["fileType"].clone());
            let itself = json!({
                "index": 0,
                "path": torrent.name,
                // Go finds only what the classifier has looked at.
                "fileType": kind.unwrap_or_else(|| rust["items"][0]["fileType"].clone()),
                "size": torrent.size,
            });
            let items = if page.page == 1 {
                vec![itself]
            } else {
                Vec::new()
            };
            json!({
                "status": "single", "total": 1, "listed": 1, "items": items, "hasNextPage": false,
            })
        } else {
            let listed = u64::try_from(files.stored.len())?;
            let listed = (listed > 0).then_some(listed);
            json!({
                "status": files.status,
                "total": files.count.map(u64::from).or(listed),
                "listed": go["totalCount"],
                "items": go["items"],
                "hasNextPage": go["hasNextPage"],
            })
        };
        differences("files", &expected, rust, &mut self.found);

        let items = rust["items"].as_array().context("items")?;
        let listed = rust["listed"].as_u64().context("a number")?;
        let sorted_by = |item: &Value| match by {
            "extension" => item["path"].as_str().and_then(ending).map(str::to_owned),
            by => Some(item[by].to_string()),
        };
        let sorted_by: Vec<_> = items.iter().map(sorted_by).collect();
        let level = sorted_by
            .windows(2)
            .any(|two| two[0].is_some() && two[0] == two[1]);
        self.seen.count(!items.is_empty(), "files on the page");
        self.seen.count(level, "files that are level");
        self.seen
            .count(rust["hasNextPage"] == true, "another page of files");
        self.seen.count(
            page.page > 1 && !items.is_empty() && rust["hasNextPage"] == false,
            "the last page of several",
        );
        self.seen
            .count(listed > 0 && items.is_empty(), "a page after the last file");
        self.seen.count(
            rust["total"].as_u64() > Some(listed),
            "more files than are listed",
        );
        self.seen
            .count(rust["total"].is_null(), "nobody knows how many files");
        self.seen.count(true, format!("files by {by}"));
        Ok(())
    }

    async fn compare_tags(&mut self, suggest: &Suggest) -> Result<()> {
        let mut body = Map::new();
        let mut input = Map::new();
        if let Some(prefix) = suggest.prefix {
            body.insert("prefix".to_owned(), json!(prefix));
            input.insert("prefix".to_owned(), json!(prefix));
        }
        if !suggest.exclude.is_empty() {
            body.insert("exclude".to_owned(), json!(suggest.exclude));
            input.insert("exclusions".to_owned(), json!(suggest.exclude));
        }
        let rust = self
            .rust("/api/torrents/tags/suggest", &body.into())
            .await?;
        let go = self.go(TAGS, input.into()).await?;
        differences(
            "tags",
            &go["torrent"]["suggestTags"],
            &rust,
            &mut self.found,
        );

        let tags = rust["suggestions"].as_array().context("suggestions")?;
        let level = tags
            .windows(2)
            .any(|two| two[0]["count"] == two[1]["count"]);
        let several = tags.iter().any(|tag| tag["count"].as_u64() > Some(1));
        self.seen.count(tags.is_empty(), "no tag");
        self.seen
            .count(tags.len() == 10, "as many tags as there may be");
        self.seen.count(level, "tags that are level");
        self.seen.count(several, "a tag that several torrents have");
        Ok(())
    }
}

/// What comes after the last dot of the file's name. Two files with the same have one extension.
fn ending(path: &str) -> Option<&str> {
    let name = path.rsplit('/').next()?;
    Some(name.rsplit_once('.')?.1).filter(|ending| !ending.is_empty())
}

/// Go's item in the form of the JSON API's answer.
fn detail(item: &Value) -> Value {
    let mut item = item.clone();
    let torrent = item["torrent"].take();
    let mut detail = json!({
        "classified": {
            "title": item["title"],
            "contentType": item["contentType"],
            // Go says null if there are none.
            "languages": item["languages"].as_array().cloned().unwrap_or_default(),
            "episodes": item["episodes"]["label"],
            "content": content(item["content"].take()),
        }
    });
    let fields = detail.as_object_mut().expect("an object");
    for field in [
        "infoHash",
        "seeders",
        "leechers",
        "dhtSeenCount",
        "dhtFirstSeenAt",
        "dhtLastSeenAt",
        "publishedAt",
    ] {
        fields.insert(field.to_owned(), item[field].take());
    }
    fields.extend(torrent.as_object().expect("a torrent").clone());
    // Go leaves this order to PostgreSQL.
    let sources = fields["sources"].as_array_mut().expect("sources");
    sources.sort_by_key(|source| source["key"].to_string());
    detail
}

fn content(mut content: Value) -> Value {
    if content.is_null() {
        return content;
    }
    let sort_key = |one: &Value| (one["type"].to_string(), one["name"].to_string());
    let collections = content["collections"].as_array_mut().expect("collections");
    // Go has them by the number of their id.
    collections.sort_by_key(sort_key);
    // Go leaves this order to PostgreSQL.
    let attributes = content["attributes"].as_array_mut().expect("attributes");
    attributes.sort_by_key(|one| (one["source"].to_string(), one["key"].to_string()));
    let links = content["externalLinks"].as_array().expect("links").iter();
    let links = links.map(|link| {
        let source = &link["metadataSource"];
        json!({ "key": source["key"], "name": source["name"], "url": link["url"] })
    });
    content["externalLinks"] = links.collect();
    content["voteAverage"] = rounded(&content["voteAverage"]);
    content
}

/// Go writes the digits of a 32-bit number that no 64-bit number needs.
fn rounded(vote: &Value) -> Value {
    vote.as_f64()
        .map_or(Value::Null, |vote| json!(f64::from(vote as f32)))
}

const LIBRARIES: u64 = 300;

/// How many have to reach what, of the torrents, the pages of files and the suggestions.
#[rustfmt::skip]
const AT_LEAST: &[(&str, u64)] = &[
    ("nobody has looked at the torrent", 50),
    ("a torrent with two contents", 50),
    ("a film with links, collections and votes", 30),
    ("files: no_info", 30),
    ("files: single", 30),
    ("files: multi", 100),
    ("files: over_threshold", 50),
    ("files on the page", 500),
    ("files that are level", 30),
    ("another page of files", 100),
    ("the last page of several", 50),
    ("a page after the last file", 100),
    ("more files than are listed", 100),
    ("nobody knows how many files", 50),
    ("a number that only the list has", 30),
    ("files by index", 100),
    ("files by path", 100),
    ("files by extension", 100),
    ("files by size", 100),
    ("no tag", 50),
    ("as many tags as there may be", 20),
    ("tags that are level", 50),
    ("a tag that several torrents have", 50),
];

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_know_the_same_about_a_torrent() {
    let sides = Sides::start("reads").expect("start both servers");
    let config = Config::default()
        .name("torrent_parity")
        .seed(20_261_225)
        .tests(LIBRARIES)
        .no_regressions();
    let report = run(&config, scenario.with_shrink(shrink), |it: Scenario| {
        let mut asked = Asked {
            sides: &sides,
            it: &it,
            found: Differences::new(),
            seen: Seen::nothing(),
        };
        sides
            .runtime
            .block_on(asked.compare())
            .expect("both servers answer");
        let found = asked.found.into_iter();
        Refusal::of(found.map(|(part, both)| Refusal::new(format!("{part}:"), both)))?;
        Ok(asked.seen)
    });
    assert_seen(&report, AT_LEAST.iter().copied());
}
