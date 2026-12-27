//! The React page at /app and the files built with it. No listener or filesystem of its own.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use anyhow::{bail, ensure, Context as _, Result};
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{header, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;

const TAG: &str = r#"<meta name="bitmagnet-api" content="graphql" />"#;

/// The browser chooses its API once, when it reads the page.
pub enum ReactPage<'a> {
    /// Go still answers GraphQL. Only the operations on this comma-separated list use JSON.
    /// The empty list leaves the built page intact.
    WithGo(&'a str),
    /// Every operation goes over JSON, including health and changes.
    Json,
}

impl ReactPage<'_> {
    /// A caller must explicitly supply the trusted build output and mount these routes.
    /// Request paths can only select bytes in this snapshot.
    pub fn routes(self, mut files: BTreeMap<String, Bytes>) -> Result<Router> {
        let page = files
            .remove("index.html")
            .context("missing React index.html")?;
        let index = self.render(page)?;
        let mut assets = BTreeMap::new();
        for (path, body) in files {
            let name = path
                .strip_prefix("assets/")
                .context("expected a React asset")?;
            ensure!(
                !name.contains(['/', '\\']) && !name.starts_with('.'),
                "invalid asset name"
            );
            let mime = match name.rsplit_once('.') {
                Some((_, "js")) => "text/javascript; charset=utf-8",
                Some((_, "css")) => "text/css; charset=utf-8",
                _ => bail!("unknown React asset type in {path}"),
            };
            assets.insert(path, (mime, body));
        }
        let app = Arc::new(App { index, assets });
        Ok(Router::new()
            .route("/app", get(|uri: Uri| async move { moved("/app/", &uri) }))
            .route("/app/", get(index_page))
            .route("/app/{*file}", get(file))
            .with_state(app))
    }

    fn render(self, page: Bytes) -> Result<Bytes> {
        let choice = match self {
            Self::WithGo("") => return Ok(page),
            Self::WithGo(list) => {
                // webui-react/operations.go checks the syntax. Only the browser knows the names.
                let mut seen = HashSet::new();
                for name in list.split(',') {
                    ensure!(
                        !name.is_empty()
                            && name.bytes().all(|b| b.is_ascii_alphabetic())
                            && seen.insert(name),
                        "invalid or repeated React operation"
                    );
                }
                format!("graphql json={list}")
            }
            Self::Json => "json".to_owned(),
        };
        let page = std::str::from_utf8(&page)?;
        ensure!(page.matches(TAG).count() == 1, "expected one React API tag");
        let tag = format!(r#"<meta name="bitmagnet-api" content="{choice}" />"#);
        Ok(page.replacen(TAG, &tag, 1).into())
    }
}

struct App {
    index: Bytes,
    assets: BTreeMap<String, (&'static str, Bytes)>,
}

fn moved(to: &str, uri: &Uri) -> Response {
    let location = match uri.query() {
        Some(query) if !query.is_empty() => format!("{to}?{query}"),
        _ => to.to_owned(),
    };
    (
        StatusCode::MOVED_PERMANENTLY,
        [(header::LOCATION, location)],
    )
        .into_response()
}

// Go's file server redirects a trailing slash on an extensionless deep link.
async fn index_page(State(app): State<Arc<App>>, uri: Uri) -> Response {
    let reply = match uri.path().strip_suffix('/') {
        Some(path) if path != "/app" => {
            let last = path.rsplit('/').next().unwrap_or_default();
            moved(&format!("../{last}"), &uri)
        }
        _ => (
            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
            app.index.clone(),
        )
            .into_response(),
    };
    ([(header::CACHE_CONTROL, "no-cache")], reply).into_response()
}

async fn file(State(app): State<Arc<App>>, Path(path): Path<String>, uri: Uri) -> Response {
    if path.split('/').any(|part| matches!(part, "." | "..")) || path.contains('\\') {
        return StatusCode::NOT_FOUND.into_response();
    }
    if path == "index.html" {
        return moved("./", &uri);
    }
    if let Some((mime, body)) = app.assets.get(&path) {
        return ([(header::CONTENT_TYPE, *mime)], body.clone()).into_response();
    }
    // A missing file, for instance a chunk from an older build, must never receive HTML.
    let last = path
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or_default();
    if path.starts_with("assets/") || path == "assets" || last.contains('.') || last.is_empty() {
        return StatusCode::NOT_FOUND.into_response();
    }
    index_page(State(app), uri).await
}
