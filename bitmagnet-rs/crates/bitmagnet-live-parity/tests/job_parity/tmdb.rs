//! A TMDB that knows the scenario's titles and remembers what it was asked.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

use crate::scenario::{Kind, Title};

#[derive(Default)]
struct Shared {
    titles: Vec<Title>,
    /// Requests by side: `go` or `rust`.
    asked: BTreeMap<String, Vec<String>>,
}

#[derive(Clone, Default)]
pub(crate) struct Tmdb(Arc<Mutex<Shared>>);

impl Tmdb {
    /// Serves on a free port, and returns the address. Each side has its own
    /// base URL under it.
    pub(crate) async fn serve(&self) -> String {
        let app = axum::Router::new()
            .route("/{side}/{*path}", axum::routing::get(answer))
            .with_state(self.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a port for TMDB");
        let address = listener.local_addr().expect("TMDB's address");
        tokio::spawn(async move { axum::serve(listener, app).await.expect("serve TMDB") });
        format!("http://{address}")
    }

    pub(crate) fn set(&self, titles: &[Title]) {
        let mut shared = self.0.lock().expect("TMDB");
        shared.titles = titles.iter().filter(|title| title.tmdb).cloned().collect();
        shared.asked.clear();
    }

    /// What `side` asked, sorted, because a job's torrents run concurrently.
    pub(crate) fn asked(&self, side: &str) -> Vec<String> {
        let shared = self.0.lock().expect("TMDB");
        let mut asked = shared.asked.get(side).cloned().unwrap_or_default();
        asked.sort();
        asked
    }
}

async fn answer(
    State(tmdb): State<Tmdb>,
    Path((side, path)): Path<(String, String)>,
    Query(mut query): Query<BTreeMap<String, String>>,
    uri: Uri,
) -> Response {
    query.remove("api_key");
    // Each side checks its key once, whenever it first asks something.
    if path == "authentication" {
        return Json(json!({"success": true})).into_response();
    }
    let mut shared = tmdb.0.lock().expect("TMDB");
    let raw_path = uri
        .path()
        .trim_start_matches(&format!("/{side}"))
        .to_owned();
    shared
        .asked
        .entry(side)
        .or_default()
        .push(format!("{raw_path} {query:?}"));
    let parts: Vec<&str> = path.split('/').collect();
    let found = match parts[..] {
        ["search", "movie"] => Some(search(&shared.titles, false, &query, "year")),
        ["search", "tv"] => Some(search(&shared.titles, true, &query, "first_air_date_year")),
        ["find", id] => Some(find(&shared.titles, id)),
        ["movie", id] => details(&shared.titles, false, id),
        ["tv", id] => details(&shared.titles, true, id),
        _ => None,
    };
    match found {
        Some(Ok(body)) => Json(body).into_response(),
        Some(Err(status)) => (status, Json(json!({"status_message": "Broken."}))).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"status_code": 34, "status_message": "Not found."})),
        )
            .into_response(),
    }
}

type Answer = Result<Value, StatusCode>;

/// Every title of the kind that shares a word with the query, in catalogue
/// order: a loose match, so that the callers have to choose.
fn search(titles: &[Title], shows: bool, query: &BTreeMap<String, String>, year: &str) -> Answer {
    let words = |text: &str| -> Vec<String> {
        text.to_lowercase()
            .split(|c: char| !c.is_alphanumeric())
            .filter(|word| !word.is_empty())
            .map(str::to_owned)
            .collect()
    };
    let wanted = words(query.get("query").map_or("", String::as_str));
    let year = query.get(year);
    let results: Vec<Value> = titles
        .iter()
        .filter(|title| (title.kind == Kind::Show) == shows)
        .filter(|title| {
            let names = [words(title.name), words(title.original_name)].concat();
            names.iter().any(|word| wanted.contains(word))
        })
        .filter(|title| year.is_none() || title.year.map(|y| y.to_string()).as_ref() == year)
        .map(summary)
        .collect();
    Ok(json!({"page": 1, "total_pages": 1, "total_results": results.len(), "results": results}))
}

fn find(titles: &[Title], id: &str) -> Answer {
    let found = |shows: bool| -> Vec<Value> {
        titles
            .iter()
            .filter(|title| (title.kind == Kind::Show) == shows)
            .filter(|title| title.imdb_id() == id || title.id.to_string() == id)
            .map(summary)
            .collect()
    };
    Ok(json!({"movie_results": found(false), "tv_results": found(true)}))
}

fn names(title: &Title) -> Value {
    if title.kind == Kind::Show {
        json!({
            "name": title.name,
            "original_name": title.original_name,
            "first_air_date": date(title),
        })
    } else {
        json!({
            "title": title.name,
            "original_title": title.original_name,
            "release_date": date(title),
            "adult": title.kind == Kind::Adult,
        })
    }
}

fn date(title: &Title) -> String {
    if title.details.bad_date {
        return "1999-13-45".to_owned();
    }
    title.date().unwrap_or_default()
}

fn summary(title: &Title) -> Value {
    let mut summary = names(title);
    summary["id"] = json!(title.id);
    summary["popularity"] = json!(title.details.popularity);
    summary
}

fn details(titles: &[Title], shows: bool, id: &str) -> Option<Answer> {
    let title = titles
        .iter()
        .find(|title| (title.kind == Kind::Show) == shows && title.id.to_string() == id)?;
    let d = &title.details;
    if d.broken {
        return Some(Err(StatusCode::INTERNAL_SERVER_ERROR));
    }
    let mut body = summary(title);
    body["original_language"] = json!(d.language);
    body["overview"] = json!(d.overview);
    body["vote_average"] = json!(d.vote_average);
    body["vote_count"] = json!(d.vote_count);
    body["runtime"] = json!(d.runtime);
    body["genres"] = genres(title)
        .map(|(id, name)| json!({"id": id, "name": name}))
        .collect();
    if d.collection {
        body["belongs_to_collection"] = json!({"id": 2344, "name": "The Collection"});
    }
    if d.images {
        body["poster_path"] = json!("/poster.jpg");
        body["backdrop_path"] = json!("/backdrop.jpg");
    }
    if d.imdb {
        body["imdb_id"] = json!(title.imdb_id());
        body["external_ids"] = json!({"imdb_id": title.imdb_id(), "tvdb_id": title.id});
    }
    Some(Ok(body))
}

pub(crate) fn genres(title: &Title) -> impl Iterator<Item = (i64, &'static str)> {
    const GENRES: [(i64, &str); 3] = [
        (28, "Action"),
        (878, "Science Fiction"),
        (10765, "Sci-Fi & Fantasy"),
    ];
    GENRES.into_iter().take(title.details.genres)
}
