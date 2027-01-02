//! Requests over HTTP, answered by a search that says what the test wants.

mod files;
mod outside;
mod react;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use axum::Router;
use bitmagnet_api::{Api, Server};
use bitmagnet_db::PgPool;
use bitmagnet_service::catalog::Catalog;
use bitmagnet_service::health::{Health, HealthConfig};
use bitmagnet_service::query::{
    AggregationGroup, AggregationItem, Criteria, FacetLogic, OrderDirection, SearchResult,
    SearchResultItem, TorrentContentFacet, TorrentContentOrderField,
};
use bitmagnet_service::{Error, Missing, Reason, Result, Search, Source, TorrentQuery};
use outside::Schema;
use serde_json::{json, Value};
use tower::ServiceExt as _;

type Found = bitmagnet_service::Answer<SearchResult>;
type Answer = fn() -> Result<Found>;

/// Notes each query, and gives the same answer to all. Without one it never answers.
struct Scripted {
    answer: Option<Answer>,
    queries: Mutex<Vec<TorrentQuery>>,
}

#[async_trait]
impl Search for Scripted {
    async fn torrents(&self, query: TorrentQuery) -> Result<Found> {
        self.queries.lock().unwrap().push(query);
        match self.answer {
            Some(answer) => answer(),
            None => std::future::pending().await,
        }
    }
}

fn server(answer: Option<Answer>) -> (Router, Arc<Scripted>) {
    let torrents = Arc::new(Scripted {
        answer,
        queries: Mutex::default(),
    });
    (serve(torrents.clone()), torrents)
}

/// A server without a database.
fn serve(search: Arc<dyn Search>) -> Router {
    let nobody = PgPool::connect_lazy("postgres://127.0.0.1:1/nobody").expect("a valid address");
    Api::new().serve(Server {
        search,
        catalog: Catalog::new(nobody.clone(), Duration::from_secs(5)),
        changes: None,
        health: Health::start(nobody, HealthConfig::default()),
        version: "1.2.3".to_owned(),
        time_limit: Duration::from_secs(30),
    })
}

fn nothing(source: Source) -> Result<Found> {
    let result = SearchResult::default();
    Ok(Found { result, source })
}

fn from_postgresql() -> Result<Found> {
    nothing(Source::Other { fallback: None })
}

async fn send(router: Router, request: Request<Body>) -> (StatusCode, bool, Value) {
    let response = router.oneshot(request).await.expect("never fails");
    let status = response.status();
    let headers = response.headers();
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    let retry_after = headers.contains_key(header::RETRY_AFTER);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("a body");
    let body = serde_json::from_slice(&body).expect("JSON");
    (status, retry_after, body)
}

async fn search(router: Router, body: impl Into<Body>) -> (StatusCode, bool, Value) {
    post(router, "/api/torrents/search", body).await
}

async fn post(router: Router, path: &str, body: impl Into<Body>) -> (StatusCode, bool, Value) {
    let request = Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.into())
        .expect("a request");
    send(router, request).await
}

/// Sends `request`, and gives back what the search was asked.
async fn asked(request: Value) -> TorrentQuery {
    let (router, torrents) = server(Some(from_postgresql));
    let (status, _, answer) = search(router, request.to_string()).await;
    assert_eq!(status, StatusCode::OK, "{request}: {answer}");
    let query = torrents.queries.lock().unwrap().pop();
    query.expect("one search")
}

#[tokio::test]
async fn an_empty_request_is_for_the_newest_torrents() {
    let query = asked(json!({})).await;
    assert_eq!((query.limit.rows(), query.offset), (20, 0));
    assert!(query.total_count && query.has_next_page && !query.with_files);
    assert_eq!((query.text, query.filter), (None, None));
    assert!(query.facets.is_empty());
    let [order] = query.order[..] else {
        panic!("one order");
    };
    assert_eq!(order.field, TorrentContentOrderField::PublishedAt);
    assert_eq!(order.direction, OrderDirection::Descending);

    // Relevance has only one direction, so nobody has to name it.
    for request in [
        json!({ "query": "matrix" }),
        json!({ "query": "matrix", "order": { "by": "relevance" } }),
        json!({ "query": "matrix", "order": { "by": "relevance", "descending": true } }),
    ] {
        let query = asked(request).await;
        assert_eq!(query.order[0].field, TorrentContentOrderField::Relevance);
        assert_eq!(query.order[0].direction, OrderDirection::Descending);
    }
}

#[tokio::test]
async fn every_part_of_a_request_reaches_the_search() {
    let query = asked(json!({
        "query": "a\"\"|b",
        "page": 10_000,
        "limit": 100,
        "order": { "by": "filesCount" },
        "filters": {
            "contentType": ["tv_show", null],
            "size": { "min": 0, "max": 9_007_199_254_740_991_u64 },
            "publishedAt": "7d",
            "torrentSource": ["dht"],
            "torrentTag": ["null"],
            "torrentFileType": ["video"],
            "language": ["fr", "en"],
            "genre": ["tmdb:28"],
            "videoResolution": [null, "V1080p"],
            "videoSource": ["BluRay"],
        },
        "facets": ["genre", "contentType"],
    }))
    .await;
    assert_eq!(query.text.as_deref(), Some("a\"\"|b"));
    assert_eq!((query.limit.rows(), query.offset), (100, 999_900));
    assert_eq!(query.order[0].field, TorrentContentOrderField::FilesCount);
    assert_eq!(query.order[0].direction, OrderDirection::Ascending);
    let size = Criteria::SizeRange {
        min: Some(0),
        max: Some(9_007_199_254_740_991),
    };
    let published_at = Criteria::PublishedAt("7d".to_owned());
    assert_eq!(query.filter, Some(Criteria::And(vec![size, published_at])));

    let facets: Vec<_> = query
        .facets
        .iter()
        .map(|facet| {
            let filter: Vec<_> = facet.filter.iter().map(String::as_str).collect();
            (facet.facet, facet.aggregate, filter)
        })
        .collect();
    use TorrentContentFacet as Facet;
    assert_eq!(
        facets,
        [
            (Facet::ContentType, true, vec!["null", "tv_show"]),
            (Facet::TorrentSource, false, vec!["dht"]),
            (Facet::TorrentTag, false, vec!["null"]),
            (Facet::FileType, false, vec!["video"]),
            (Facet::Language, false, vec!["en", "fr"]),
            (Facet::ContentGenre, true, vec!["tmdb:28"]),
            (Facet::VideoResolution, false, vec!["V1080p", "null"]),
            (Facet::VideoSource, false, vec!["BluRay"]),
        ]
    );
}

/// What comes from the types of a request is in the next test. This is the rest.
#[tokio::test]
async fn a_request_that_makes_no_sense_is_refused_and_says_where() {
    for (request, field) in [
        (json!({ "querry": "a" }), Some("querry")),
        (json!({ "query": " \t" }), Some("query")),
        (json!({ "query": "a\0b" }), Some("query")),
        (json!({ "order": {} }), Some("order")),
        (
            json!({ "order": { "by": "relevance", "descending": true } }),
            Some("order.by"),
        ),
        (
            json!({ "query": "a", "order": { "by": "relevance", "descending": false } }),
            Some("order.descending"),
        ),
        (json!({ "filters": { "size": {} } }), Some("filters.size")),
        (
            json!({ "filters": { "size": { "min": 2, "max": 1 } } }),
            Some("filters.size"),
        ),
        (
            json!({ "filters": { "publishedAt": "soon" } }),
            Some("filters.publishedAt"),
        ),
        (
            json!({ "filters": { "publishedAt": "2024-02-01 to 2024-01-01" } }),
            Some("filters.publishedAt"),
        ),
        (
            json!({ "filters": { "publishedAt": "2100y" } }),
            Some("filters.publishedAt"),
        ),
        (
            json!({ "filters": { "language": ["en", "xx"] } }),
            Some("filters.language[1]"),
        ),
        (
            json!({ "filters": { "contentType": ["null"] } }),
            Some("filters.contentType[0]"),
        ),
        (
            json!({ "filters": { "releaseYear": ["1999"] } }),
            Some("filters.releaseYear"),
        ),
        (json!({ "facets": ["genre", "genre"] }), Some("facets")),
    ] {
        refused("/api/torrents/search", &request.to_string(), field).await;
    }
}

#[tokio::test]
async fn a_time_that_makes_no_sense_is_refused() {
    for path in ["/api/queue/metrics", "/api/torrents/metrics"] {
        for (request, field) in [
            (json!({}), None),
            (json!({ "bucket": "week" }), Some("bucket")),
            (
                json!({ "bucket": "day", "from": "2024-01-31" }),
                Some("from"),
            ),
            (
                json!({ "bucket": "day", "until": "2024-02-30T00:00:00Z" }),
                Some("until"),
            ),
            (
                // An hour later, though it looks earlier.
                json!({
                    "bucket": "day",
                    "from": "2024-01-31T23:00:00-02:00",
                    "until": "2024-02-01T00:00:00Z",
                }),
                Some("until"),
            ),
        ] {
            refused(path, &request.to_string(), field).await;
        }
    }
}

/// Minute and hour buckets read each row and are limited to eight days; day buckets read the
/// maintained daily rollups and accept any time span, including from the beginning.
#[tokio::test]
async fn torrents_are_not_counted_for_a_long_time() {
    let from = "2024-01-01T00:00:00Z";
    for bucket in ["minute", "hour"] {
        for (request, field) in [
            (json!({ "bucket": bucket }), Some("from")),
            (json!({ "bucket": bucket, "from": from }), Some("from")),
            (
                json!({ "bucket": bucket, "from": from, "until": "2024-01-09T00:00:00.000001Z" }),
                Some("from"),
            ),
        ] {
            refused("/api/torrents/metrics", &request.to_string(), field).await;
        }
    }
}

/// The endpoint refuses `request` because of `field`, and calls nothing.
async fn refused(path: &str, request: &str, field: Option<&str>) {
    let refusal = refusal(path, request).await;
    let named = refusal.as_ref().map(|(field, _)| field.as_deref());
    assert_eq!(named, Ok(field), "{request}: {refusal:?}");
}

/// The field and the message with which the endpoint refuses `request`, or what is wrong with that.
async fn refusal(
    path: &str,
    request: &str,
) -> std::result::Result<(Option<String>, String), String> {
    let (router, torrents) = server(Some(from_postgresql));
    let post = Request::post(path).header(header::CONTENT_TYPE, "application/json");
    let post = post.body(Body::from(request.to_owned())).unwrap();
    let (status, _, answer) = send(router, post).await;
    let error = &answer["error"];
    let is_refused = status == StatusCode::BAD_REQUEST
        && error["code"] == "invalid_request"
        && error["temporary"] == false;
    if !is_refused || !torrents.queries.lock().unwrap().is_empty() {
        return Err(format!("{status} {answer}"));
    }
    let field = error["field"].as_str().map(str::to_owned);
    Ok((field, error["message"].to_string()))
}

/// Whoever adds an endpoint gets this for nothing: it takes only what its description says.
#[tokio::test]
async fn nothing_outside_the_description_is_taken() {
    let api = Api::new();
    let description = api.description();
    let mut tried = 0;
    let mut others = Vec::new();
    for (path, operations) in description["paths"].as_object().expect("paths") {
        let body = "/post/requestBody/content/application~1json/schema";
        let Some(schema) = operations.pointer(body) else {
            continue;
        };
        let mut wrong = Vec::new();
        outside::find(
            &Schema::new(description, schema),
            "",
            &|value| value,
            &mut wrong,
        );
        for (request, fields) in wrong {
            let request = request.to_string();
            let refusal = refusal(path, &request).await;
            // An error that is about the whole request names none.
            let is_right = refusal.as_ref().is_ok_and(|(field, _)| {
                let field = field.as_deref().unwrap_or_default();
                fields.iter().any(|one| one == field)
            });
            if !is_right {
                others.push(format!(
                    "{path} {request:.300}: {refusal:?}, not {fields:?}"
                ));
            }
            tried += 1;
        }
    }
    assert!(tried > 100, "only {tried} requests");
    assert!(others.is_empty(), "{}", others.join("\n"));

    for (twice, field) in [
        (r#"{ "limit": 5, "limit": 10 }"#, "limit"),
        (
            r#"{ "filters": { "size": { "min": 1, "min": 1 } } }"#,
            "filters.size.min",
        ),
        (r#"{ "facets": [{ "a": 1, "a": 1 }] }"#, "facets[0].a"),
    ] {
        refused("/api/torrents/search", twice, Some(field)).await;
    }
}

#[tokio::test]
async fn a_request_that_is_not_one_is_refused() {
    let post = || Request::post("/api/torrents/search");
    let json = |body: &str| {
        let request = post().header(header::CONTENT_TYPE, "application/json; charset=utf-8");
        request.body(Body::from(body.to_owned())).unwrap()
    };
    let form = post().header(header::CONTENT_TYPE, "text/plain");
    for (request, status, code) in [
        (json("{"), 400, "invalid_request"),
        (json("{} {}"), 400, "invalid_request"),
        (json(""), 400, "invalid_request"),
        (json(&" ".repeat(256 * 1024 + 1)), 413, "too_large"),
        (form.body(Body::from("{}")).unwrap(), 415, "not_json"),
        (post().body(Body::from("{}")).unwrap(), 415, "not_json"),
        (
            Request::get("/api/torrents/search")
                .body(Body::empty())
                .unwrap(),
            405,
            "method_not_allowed",
        ),
        (
            Request::get("/api/torrents").body(Body::empty()).unwrap(),
            404,
            "not_found",
        ),
    ] {
        let at = format!("{} {}", request.method(), request.uri());
        let (router, torrents) = server(Some(from_postgresql));
        let (got, _, answer) = send(router, request).await;
        assert_eq!(got.as_u16(), status, "{at}: {answer}");
        assert_eq!(answer["error"]["code"], code, "{at}");
        assert!(torrents.queries.lock().unwrap().is_empty(), "{at}");
    }
}

/// The browser adds the login of the user to a request from any page, so the server has to look who
/// asks. That comes before everything else, and holds for every endpoint.
#[tokio::test]
async fn a_page_of_another_site_cannot_ask_anything() {
    let own = "bitmagnet.example";
    let with_port = "bitmagnet.example:3338";
    for (host, origins, is_ours) in [
        (own, &[] as &[&str], true),
        (own, &["https://bitmagnet.example"], true),
        (own, &["http://bitmagnet.example"], true),
        (own, &["https://BITMAGNET.example"], true),
        (with_port, &["http://bitmagnet.example:3338"], true),
        ("[::1]:3338", &["http://[::1]:3338"], true),
        (own, &["https://other.example"], false),
        (own, &["https://bitmagnet.example.other.example"], false),
        (own, &["https://other.bitmagnet.example"], false),
        (own, &["https://bitmagnet.example:8443"], false),
        (with_port, &["http://bitmagnet.example"], false),
        // A page in a sandbox, or from a file.
        (own, &["null"], false),
        (own, &[""], false),
        (own, &["bitmagnet.example"], false),
        (
            own,
            &["https://other.example", "https://bitmagnet.example"],
            false,
        ),
        (
            own,
            &["https://bitmagnet.example", "https://other.example"],
            false,
        ),
        ("", &["https://other.example"], false),
        ("", &["https://"], false),
    ] {
        let api = Api::new();
        let paths = api.description()["paths"].as_object().unwrap().clone();
        for (path, methods) in &paths {
            let method = methods.as_object().unwrap().keys().next().unwrap();
            let mut request = Request::builder()
                .method(method.to_uppercase().as_str())
                .uri(path)
                .header(header::HOST, host)
                .header(header::CONTENT_TYPE, "application/json");
            for origin in origins {
                request = request.header(header::ORIGIN, *origin);
            }
            // It isn't JSON. The upload is refused for lack of an import role.
            let (router, torrents) = server(Some(from_postgresql));
            let request = request.body(Body::from("{")).unwrap();
            let (status, _, answer) = send(router, request).await;
            let at = format!("{path} of {host:?} from {origins:?}: {answer}");
            let code = &answer["error"]["code"];
            if is_ours && path == "/import" {
                assert_eq!((status.as_u16(), code), (403, &json!("read_only")), "{at}");
            } else if is_ours {
                assert_ne!(code, "foreign_page", "{at}");
                assert!(method == "get" || status == StatusCode::BAD_REQUEST, "{at}");
            } else {
                assert_eq!(
                    (status.as_u16(), code),
                    (403, &json!("foreign_page")),
                    "{at}"
                );
            }
            assert!(torrents.queries.lock().unwrap().is_empty(), "{at}");
        }
    }
}

/// What a schema can't say of a deletion.
#[tokio::test]
async fn a_torrent_is_deleted_by_one_moment_to_the_microsecond() {
    let hash = "0123456789abcdef0123456789abcdef01234567";
    let seen = |created_at: &str| json!({ "infoHash": hash, "createdAt": created_at });
    let request = |torrents: &[Value]| json!({ "torrents": torrents }).to_string();
    let path = "/api/torrents/delete";
    for (moment, field) in [
        ("2024-01-31T12:00:00.1234567Z", "torrents[0].createdAt"),
        ("2024-01-31T12:00:00", "torrents[0].createdAt"),
        ("2024-01-31", "torrents[0].createdAt"),
        ("", "torrents[0].createdAt"),
    ] {
        refused(path, &request(&[seen(moment)]), Some(field)).await;
    }
    // Two moments for one torrent, whatever the letters of its hash.
    let mut other = seen("2024-01-31T13:00:00Z");
    other["infoHash"] = json!(hash.to_uppercase());
    let twice = [seen("2024-01-31T12:00:00Z"), other];
    refused(path, &request(&twice), Some("torrents")).await;
}

#[tokio::test]
async fn a_server_that_only_reads_refuses_every_change() {
    let hashes = json!(["0123456789abcdef0123456789abcdef01234567"]);
    for (path, request) in [
        (
            "/api/torrents/tags",
            json!({ "infoHashes": hashes, "change": { "add": ["a"] } }),
        ),
        (
            "/api/torrents/reprocess",
            json!({ "infoHashes": hashes, "search": "none" }),
        ),
        (
            "/api/torrents/delete",
            json!({ "torrents": [{ "infoHash": hashes[0], "createdAt": "2024-01-31T12:00:00Z" }] }),
        ),
        (
            "/api/queue/purge",
            json!({ "queues": null, "statuses": null }),
        ),
        (
            "/api/queue/reprocess",
            json!({
                "requestId": "f81d4fae-7dec-41d0-a765-00a0c91e6bf6",
                "torrents": "all",
                "search": "none",
            }),
        ),
    ] {
        let post = Request::post(path).header(header::CONTENT_TYPE, "application/json");
        let post = post.body(Body::from(request.to_string())).unwrap();
        let (status, _, answer) = send(server(None).0, post).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {answer}");
        assert_eq!(answer["error"]["code"], "read_only");
        assert_eq!(answer["error"]["temporary"], false);
    }
}

#[tokio::test]
async fn a_failure_is_never_an_empty_page() {
    let cases: [(Answer, u16, &str, bool); 6] = [
        (
            || Err(bitmagnet_db::BoundedError::NoConnection.into()),
            503,
            "unavailable",
            true,
        ),
        (|| Err(Error::Busy), 503, "busy", true),
        (|| Err(Error::TimedOut), 504, "timed_out", false),
        (
            || Err(Error::Unavailable("relation \"secret\"".to_owned())),
            503,
            "unavailable",
            true,
        ),
        (
            || Err(Error::NotConfigured("torrent search")),
            503,
            "unavailable",
            false,
        ),
        (
            || Err(Error::Refused("no such facet".to_owned())),
            400,
            "invalid_request",
            false,
        ),
    ];
    for (answer, status, code, temporary) in cases {
        let (got, retry_after, answer) = search(server(Some(answer)).0, "{}").await;
        assert_eq!(got.as_u16(), status, "{answer}");
        assert_eq!(answer["error"]["code"], code);
        assert_eq!(answer["error"]["temporary"], temporary);
        assert_eq!(retry_after, temporary);
        assert!(answer.get("items").is_none());
        assert!(!answer.to_string().contains("secret"), "{answer}");
    }
}

#[tokio::test(start_paused = true)]
async fn no_endpoint_can_take_longer_than_the_limit() {
    // One search never ends, and one request never comes to its own end.
    let never = Body::from_stream(futures::stream::pending::<std::io::Result<Vec<u8>>>());
    for body in [Body::from("{}"), never] {
        let since = tokio::time::Instant::now();
        let answer = search(server(None).0, body);
        let answer = tokio::time::timeout(Duration::from_secs(60), answer).await;
        let (status, _, answer) = answer.expect("an answer");
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(answer["error"]["code"], "timed_out");
        assert_eq!(since.elapsed().as_secs(), 30);
    }
}

#[tokio::test]
async fn liveness_does_not_wait_for_dependencies() {
    use futures::FutureExt as _;

    // This server has no database and searches never finish.
    let (api, search) = server(None);
    for method in ["GET", "HEAD"] {
        let request = Request::builder().method(method).uri("/livez");
        let answer = api
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .now_or_never()
            .expect("liveness must not wait for a dependency")
            .unwrap();
        assert_eq!(answer.status(), StatusCode::OK);
        assert_eq!(answer.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(answer.headers()[header::CACHE_CONTROL], "no-store");
        let body = to_bytes(answer.into_body(), 64).await.unwrap();
        if method == "HEAD" {
            assert!(body.is_empty());
        } else {
            assert_eq!(body.as_ref(), br#"{"status":"up"}"#);
        }
    }
    let (status, _, answer) = post(api, "/livez", "{}").await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(answer["error"]["code"], "method_not_allowed");
    assert!(search.queries.lock().unwrap().is_empty());
}

#[tokio::test]
async fn health_is_not_up_without_a_database() {
    let (router, _) = server(None);
    let request = Request::get("/api/health").body(Body::empty());
    let response = router.oneshot(request.expect("a request")).await;
    let response = response.expect("an answer");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await;
    let health: Value = serde_json::from_slice(&body.expect("a body")).expect("JSON");
    // Whether the first check is over by now is a matter of luck.
    let status = health["status"].as_str().expect("a status");
    assert!(["unknown", "down"].contains(&status), "{health}");
    assert_eq!(health["checks"][0]["key"], "postgres");
    assert_eq!(health["checks"][0]["status"], status);
    assert_eq!(
        health["workers"],
        json!([{ "key": "http_server", "started": true }])
    );
    assert_eq!(health["readOnly"], true);
}

#[tokio::test]
async fn local_health_shares_only_the_checks_and_workers_of_this_process() {
    let (api, search) = server(None);
    let request = Request::get("/api/health/local")
        .body(Body::empty())
        .unwrap();
    let (status, _, body) = send(api.clone(), request).await;
    assert_eq!(status, StatusCode::OK);
    let check = &body["checks"][0];
    assert!(matches!(check["status"].as_str(), Some("unknown" | "down")));
    assert_eq!(
        body,
        json!({
            "checks": [{"key":"postgres", "status":check["status"], "checkedAt":check["checkedAt"]}],
            "workers": [{"key":"http_server", "started":true}]
        })
    );
    let (status, _, error) = post(api, "/api/health/local", "{}").await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(error["error"]["code"], "method_not_allowed");
    assert!(search.queries.lock().unwrap().is_empty());
}

/// "No such torrent" and "no files" would be wrong here: nobody has looked.
#[tokio::test(start_paused = true)]
async fn a_database_that_is_away_is_no_empty_answer() {
    let one = json!({ "infoHash": "0123456789abcdef0123456789abcdef01234567" });
    let (from, until) = ("2024-01-31T00:00:00Z", "2024-02-01T00:00:00Z");
    let a_day = json!({ "bucket": "hour", "from": from, "until": until });
    for (path, body) in [
        ("/api/torrents/detail", &one),
        ("/api/torrents/files", &one),
        ("/api/torrents/tags/suggest", &json!({})),
        ("/api/queue/jobs", &json!({})),
        ("/api/queue/metrics", &json!({ "bucket": "day" })),
        ("/api/torrents/metrics", &a_day),
        ("/api/torrents/metrics", &json!({ "bucket": "day" })),
    ] {
        let since = tokio::time::Instant::now();
        let (status, retry_after, answer) = post(server(None).0, path, body.to_string()).await;
        // The wait for a connection ends at the read deadline.
        assert_eq!(since.elapsed().as_secs(), 5, "{path}");
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {answer}");
        assert_eq!(answer["error"]["code"], "unavailable", "{path}");
        assert_eq!(answer["error"]["temporary"], true, "{path}");
        assert!(retry_after, "{path}");
        assert_eq!(answer.as_object().map(serde_json::Map::len), Some(1));
    }
}

#[tokio::test]
async fn an_answer_says_what_it_lacks() {
    let answer: Answer = || {
        nothing(Source::PathIndex {
            missing: [
                Missing::Time,
                Missing::Memory,
                Missing::LargeTorrents,
                Missing::Facets,
            ]
            .into(),
        })
    };
    let (_, _, answer) = search(server(Some(answer)).0, "{}").await;
    assert_eq!(
        answer,
        json!({
            "items": [],
            "total": { "count": 0, "isEstimate": false },
            "hasNextPage": false,
            "facets": {},
            "incomplete": ["time", "memory", "large_torrents", "facets"],
            "backend": "path_index",
        })
    );

    let fallbacks: [(Answer, &str); 5] = [
        (|| fallback(Reason::IndexUnavailable), "index_unavailable"),
        (|| fallback(Reason::IndexBehind), "index_behind"),
        (|| fallback(Reason::IndexFailed), "index_failed"),
        (|| fallback(Reason::IndexTimedOut), "index_timed_out"),
        (
            || fallback(Reason::CandidatesUnreadable),
            "candidates_unreadable",
        ),
    ];
    for (answer, name) in fallbacks {
        let (_, _, answer) = search(server(Some(answer)).0, "{}").await;
        assert_eq!(answer["fallback"], name);
        assert_eq!(answer["backend"], "postgresql");
    }
    let (_, _, answer) = search(server(Some(from_postgresql)).0, "{}").await;
    assert_eq!(answer["backend"], "postgresql");
    assert!(answer.get("fallback").is_none());
}

fn fallback(reason: Reason) -> Result<Found> {
    nothing(Source::Other {
        fallback: Some(reason),
    })
}

/// A search is ordered by the content's own numbers. Those of its torrent and sources can differ.
#[tokio::test]
async fn an_item_and_its_torrent_have_their_own_numbers() {
    let answer: Answer = || {
        let info_hash = "0123456789abcdef0123456789abcdef01234567".parse().unwrap();
        let mut item = SearchResultItem::for_test(info_hash, "a film", 1);
        item.torrent_content.seeders = Some(0);
        item.torrent_content.leechers = Some(3);
        item.max_source_seeders = Some(11);
        item.max_source_leechers = Some(12);
        item.size = 20;
        item.torrent_content.size = 20;
        item.files_count = Some(4);
        item.torrent_content.files_count = Some(4);
        item.torrent.size = 21;
        item.torrent.files_count = Some(5);
        let result = SearchResult {
            items: vec![item],
            ..SearchResult::default()
        };
        let source = Source::Other { fallback: None };
        Ok(Found { result, source })
    };
    let (_, _, answer) = search(server(Some(answer)).0, "{}").await;
    let item = &answer["items"][0];
    assert_eq!([&item["seeders"], &item["leechers"]], [0, 3]);
    let torrent = &item["torrent"];
    assert_eq!([&torrent["size"], &torrent["filesCount"]], [21, 5]);
}

#[tokio::test]
async fn facets_have_the_order_of_their_labels_and_unknown_at_the_end() {
    let answer: Answer = || {
        let group = |values: &[(&str, &str)]| AggregationGroup {
            label: String::new(),
            logic: FacetLogic::Or,
            items: values
                .iter()
                .map(|(value, label)| {
                    let item = AggregationItem {
                        label: (*label).to_owned(),
                        count: 3,
                        is_estimate: false,
                    };
                    ((*value).to_owned(), item)
                })
                .collect(),
        };
        let aggregations = [
            (
                TorrentContentFacet::VideoResolution.key().to_owned(),
                group(&[("V1080p", "1080p"), ("V720p", "720p"), ("null", "Unknown")]),
            ),
            (
                TorrentContentFacet::TorrentTag.key().to_owned(),
                group(&[("null", "null"), ("a", "a"), ("z", "z")]),
            ),
        ];
        let result = SearchResult {
            aggregations: aggregations.into(),
            ..SearchResult::default()
        };
        let source = Source::Other { fallback: None };
        Ok(Found { result, source })
    };
    let (_, _, answer) = search(server(Some(answer)).0, "{}").await;
    let values = |facet: &str| {
        let values = answer["facets"][facet].as_array().expect(facet).iter();
        values
            .map(|value| value["value"].clone())
            .collect::<Vec<_>>()
    };
    let resolutions = [json!("V720p"), json!("V1080p"), Value::Null];
    assert_eq!(values("videoResolution"), resolutions);
    // This is a tag that someone calls "null".
    assert_eq!(values("torrentTag"), ["a", "null", "z"]);
}

/// PostgreSQL's planner guesses a number if counting would take too long.
#[tokio::test]
async fn a_guessed_number_does_not_look_counted() {
    let answer: Answer = || {
        let item = |label: &str, is_estimate| AggregationItem {
            label: label.to_owned(),
            count: 3,
            is_estimate,
        };
        let group = AggregationGroup {
            label: String::new(),
            logic: FacetLogic::Or,
            items: [
                ("a".to_owned(), item("a", false)),
                ("b".to_owned(), item("b", true)),
            ]
            .into(),
        };
        let result = SearchResult {
            total_count: 1_000,
            total_count_is_estimate: true,
            has_next_page: true,
            aggregations: [(TorrentContentFacet::TorrentTag.key().to_owned(), group)].into(),
            ..SearchResult::default()
        };
        let source = Source::Other { fallback: None };
        Ok(Found { result, source })
    };
    let (_, _, answer) = search(server(Some(answer)).0, "{}").await;
    assert_eq!(
        [&answer["total"], &answer["hasNextPage"], &answer["facets"]],
        [
            &json!({ "count": 1_000, "isEstimate": true }),
            &json!(true),
            &json!({ "torrentTag": [
                { "value": "a", "label": "a", "count": 3, "isEstimate": false },
                { "value": "b", "label": "b", "count": 3, "isEstimate": true },
            ] }),
        ]
    );
}

#[tokio::test]
async fn the_version_is_that_of_the_server() {
    let request = Request::get("/api/version").body(Body::empty()).unwrap();
    let (status, _, answer) = send(server(None).0, request).await;
    assert_eq!(
        (status, answer),
        (StatusCode::OK, json!({ "version": "1.2.3" }))
    );
}

#[tokio::test]
async fn import_refusals_do_not_read_any_input() {
    let (api, _) = server(Some(from_postgresql));
    for (origin, code) in [
        ("https://ours", "read_only"),
        ("https://other", "foreign_page"),
    ] {
        for _ in 0..2 {
            let never = futures::stream::poll_fn::<std::io::Result<String>, _>(|_| {
                panic!("read a refused upload")
            });
            let request = Request::post("/import")
                .header(header::HOST, "ours")
                .header(header::ORIGIN, origin)
                .header("X-Import-From-Line", "0")
                .body(Body::from_stream(never))
                .unwrap();
            let response = api.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            let body = to_bytes(response.into_body(), 4096).await.unwrap();
            let failure: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(failure["error"]["code"], code);
        }
    }
}
