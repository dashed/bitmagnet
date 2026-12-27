//! The React shell is an explicit addition to a router. The API itself never selects a page.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::{Command, Stdio};

use axum::body::{to_bytes, Body, Bytes};
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::Router;
use bitmagnet_api::ReactPage;
use serde::Serialize;
use serde_json::{json, Value};
use tower::ServiceExt as _;

const PAGE: &str =
    r#"<head><meta name="bitmagnet-api" content="graphql" /></head><body>äöü</body>"#;
const FOUR: &str = "torrent,torrentFiles,jobs,countJobs";
const BAD: &[&str] = &[
    ",",
    " ",
    "version,",
    ",version",
    "version,,health",
    "version, health",
    "version health",
    "version,version",
    "version\n",
    "version\"",
    "json=version",
    "vérsion",
];

type Files = BTreeMap<String, Bytes>;

fn example(page: &str) -> Files {
    Files::from([
        (
            "index.html".to_owned(),
            Bytes::copy_from_slice(page.as_bytes()),
        ),
        (
            "assets/main.js".to_owned(),
            Bytes::from_static(PAGE.as_bytes()),
        ),
        ("assets/main.css".to_owned(), Bytes::from_static(b"body{}")),
    ])
}

async fn ask(router: &Router, method: &str, target: &str) -> (StatusCode, HeaderMap, Bytes) {
    let request = Request::builder()
        .method(method)
        .uri(target)
        .body(Body::empty())
        .unwrap();
    let reply = router.clone().oneshot(request).await.unwrap();
    let (head, body) = reply.into_parts();
    let bytes = to_bytes(body, usize::MAX).await.unwrap();
    if method == "HEAD" {
        assert!(bytes.is_empty(), "{target}");
    }
    (head.status, head.headers, bytes)
}

#[test]
fn the_list_and_the_page_must_be_unambiguous() {
    for name in BAD {
        assert!(
            ReactPage::WithGo(name).routes(example(PAGE)).is_err(),
            "{name:?}"
        );
    }
    for page in [String::new(), PAGE.repeat(2)] {
        assert!(ReactPage::WithGo("").routes(example(&page)).is_ok());
        assert!(ReactPage::WithGo(FOUR).routes(example(&page)).is_err());
        assert!(ReactPage::Json.routes(example(&page)).is_err());
    }
    assert!(ReactPage::Json.routes(Files::new()).is_err());
    for name in [
        "other.js",
        "assets/.hidden.js",
        "assets/sub/file.js",
        "assets/file.map",
    ] {
        let mut files = example(PAGE);
        files.insert(name.into(), Bytes::new());
        assert!(ReactPage::Json.routes(files).is_err(), "{name}");
    }
}

#[tokio::test]
async fn only_the_page_names_the_api() {
    for (page, choice) in [
        (ReactPage::WithGo(""), "graphql"),
        (
            ReactPage::WithGo(FOUR),
            "graphql json=torrent,torrentFiles,jobs,countJobs",
        ),
        (
            ReactPage::WithGo("version,unknown"),
            "graphql json=version,unknown",
        ),
        (ReactPage::WithGo("json"), "graphql json=json"),
        (ReactPage::Json, "json"),
    ] {
        let router = page.routes(example(PAGE)).unwrap();
        let wanted = PAGE.replace("graphql", choice);
        for target in ["/app/", "/app/queue", "/app/some/deep/route?q=a.b"] {
            for method in ["GET", "HEAD"] {
                let (status, headers, body) = ask(&router, method, target).await;
                assert_eq!(status, StatusCode::OK);
                assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
                assert_eq!(headers[header::CONTENT_TYPE], "text/html; charset=utf-8");
                assert_eq!(headers[header::CONTENT_LENGTH], wanted.len().to_string());
                assert!(!headers.contains_key(header::ETAG));
                assert!(!headers.contains_key(header::LAST_MODIFIED));
                if method == "GET" {
                    assert_eq!(body.as_ref(), wanted.as_bytes());
                }
            }
        }
        let (status, headers, body) = ask(&router, "GET", "/app/assets/main.js").await;
        assert_eq!(status, StatusCode::OK);
        assert!(headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .contains("javascript"));
        assert!(!headers.contains_key(header::CACHE_CONTROL));
        assert_eq!(body.as_ref(), PAGE.as_bytes());
    }
}

#[tokio::test]
async fn only_an_explicit_mount_serves_the_app() {
    let (api, search) = super::server(None);
    assert_eq!(ask(&api, "GET", "/app/").await.0, StatusCode::NOT_FOUND);
    let router = api.merge(ReactPage::WithGo(FOUR).routes(example(PAGE)).unwrap());
    for (path, location) in [
        ("/app?q=a%20b&x=2", "/app/?q=a%20b&x=2"),
        ("/app/index.html?q=x", "./?q=x"),
        ("/app/dashboard/?q=x", "../dashboard?q=x"),
    ] {
        for method in ["GET", "HEAD"] {
            let (status, headers, _) = ask(&router, method, path).await;
            assert_eq!(status, StatusCode::MOVED_PERMANENTLY);
            assert_eq!(headers[header::LOCATION], location);
        }
    }
    assert_eq!(ask(&router, "GET", "/app/").await.0, StatusCode::OK);
    let (status, _, body) = ask(&router, "GET", "/app/assets/stale.js").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body.is_empty());
    assert_eq!(
        ask(&router, "POST", "/app/").await.0,
        StatusCode::METHOD_NOT_ALLOWED
    );
    for other in ["/", "/webui", "/graphql", "/appended", "/api/absent"] {
        let (status, _, reply) = super::send(
            router.clone(),
            Request::get(other).body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{other}");
        assert_eq!(reply["error"]["code"], "not_found");
    }
    let wrong = Request::get("/api/torrents/search")
        .body(Body::empty())
        .unwrap();
    let (status, _, reply) = super::send(router.clone(), wrong).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(reply["error"]["code"], "method_not_allowed");
    let version = Request::get("/api/version").body(Body::empty()).unwrap();
    assert_eq!(
        super::send(router.clone(), version).await.2,
        json!({"version":"1.2.3"})
    );
    let (status, _, reply) = super::post(
        router,
        "/api/queue/purge",
        r#"{"queues":null,"statuses":null}"#,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(reply["error"]["code"], "read_only");
    assert!(search.queries.lock().unwrap().is_empty());
}

#[derive(Serialize)]
struct Case<'a> {
    list: &'a str,
    method: &'a str,
    target: String,
}

fn go(root: &Path, cases: &[Case<'_>]) -> Vec<Value> {
    let mut go = Command::new("go")
        .current_dir(root)
        .env("GOPROXY", "off")
        .env("GOTOOLCHAIN", "local")
        .args([
            "run",
            "-mod=readonly",
            "-tags=webuireact",
            "./webui-react/testdata/shell",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    serde_json::to_writer(go.stdin.take().unwrap(), cases).unwrap();
    let result = go.wait_with_output().unwrap();
    assert!(result.status.success(), "Go must serve the embedded build");
    serde_json::Deserializer::from_slice(&result.stdout)
        .into_iter()
        .map(Result::unwrap)
        .collect()
}

fn read_all(root: &Path, folder: &Path, files: &mut Files) {
    for entry in fs::read_dir(folder).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            read_all(root, &path, files);
        } else {
            assert!(kind.is_file());
            let name = path.strip_prefix(root).unwrap().to_str().unwrap();
            files.insert(name.to_owned(), fs::read(path).unwrap().into());
        }
    }
}

/// Read the same build independently from disk and from Go's embedded filesystem.
#[tokio::test]
#[ignore = "requires pnpm build in webui-react and Go"]
async fn every_built_file_and_deep_link_agrees_with_go() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let dist = root.join("webui-react/dist");
    let mut files = Files::new();
    read_all(&dist, &dist, &mut files);
    assert!(files.contains_key("index.html"));
    assert!(files.keys().any(|name| name.ends_with(".css")));
    assert!(files.keys().filter(|name| name.ends_with(".js")).count() > 1);

    let mut cases = Vec::new();
    for method in ["GET", "HEAD"] {
        for target in [
            "/app",
            "/app?q=a%20b&x=2",
            "/app/",
            "/app/dashboard",
            "/app/dashboard/?q=x",
            "/app/torrents/0123456789abcdef0123456789abcdef01234567",
            "/app/queue",
            "/app/health",
            "/app/torrents/permalink/0123456789abcdef0123456789abcdef01234567",
            "/app/some/deep/route?q=a.b",
            "/app/assets/missing.js",
            "/app/missing.css",
        ] {
            cases.push(Case {
                list: FOUR,
                method,
                target: target.to_owned(),
            });
        }
        for file in files.keys() {
            cases.push(Case {
                list: FOUR,
                method,
                target: format!("/app/{file}"),
            });
        }
    }
    for list in [
        "",
        "version",
        "version,searchTorrents",
        "unknown",
        "json",
        "version,Version",
    ]
    .into_iter()
    .chain(BAD.iter().copied())
    {
        cases.push(Case {
            list,
            method: "GET",
            target: "/app/".to_owned(),
        });
    }
    let answers = go(&root, &cases);
    assert_eq!(answers.len(), cases.len());
    for (case, expected) in cases.into_iter().zip(answers) {
        let Case {
            list,
            method,
            target,
        } = case;
        let at = format!("{method} {target} with {list:?}");
        let router = ReactPage::WithGo(list).routes(files.clone());
        assert_eq!(expected["refused"] == true, BAD.contains(&list), "{at}");
        assert_eq!(router.is_err(), BAD.contains(&list), "{at}");
        let Ok(router) = router else { continue };
        let (status, headers, body) = ask(&router, method, &target).await;
        assert_eq!(expected["status"], status.as_u16(), "{at}");
        if target == "/app/"
            || matches!(target.strip_prefix("/app/"), Some(name) if name != "index.html" && files.contains_key(name))
        {
            assert_eq!(status, StatusCode::OK, "{at}");
        }
        let header = |name| headers.get(name).map_or("", |v| v.to_str().unwrap());
        for (field, name) in [
            ("location", header::LOCATION),
            ("cache", header::CACHE_CONTROL),
            ("etag", header::ETAG),
            ("modified", header::LAST_MODIFIED),
        ] {
            assert_eq!(expected[field], header(name), "{at}");
        }
        if status == StatusCode::OK {
            assert_eq!(expected["type"], header(header::CONTENT_TYPE), "{at}");
            assert_eq!(expected["length"], header(header::CONTENT_LENGTH), "{at}");
            assert!(
                expected["body"].as_str().unwrap().as_bytes() == body.as_ref(),
                "{at}"
            );
        }
    }
}
