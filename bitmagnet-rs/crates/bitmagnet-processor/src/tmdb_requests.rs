//! A count of the worker's TMDB requests, by endpoint and outcome.
//!
//! [`CountingTransport`] wraps the TMDB client's transport, under its retry
//! layer, so it counts every HTTP attempt: each retry of a transport error,
//! and the lazy key check as well as the resolver's calls. Both labels come
//! from fixed tables, never from the URL, whose query carries the API key.

use async_trait::async_trait;
use bitmagnet_tmdb::{HttpResponse, Transport};
use prometheus::IntCounterVec;
use reqwest::Url;

/// The label of a path or status outside the named ones.
const OTHER: &str = "other";
/// The `endpoint` labels: the key check (`/authentication`), the client's
/// five resolver calls, and `other`.
const ENDPOINTS: [&str; 7] = [
    "authentication",
    "search_movie",
    "search_tv",
    "movie_details",
    "tv_details",
    "find",
    OTHER,
];
/// The `outcome` of a request that got no HTTP response.
const TRANSPORT_ERROR: &str = "transport_error";
/// The `outcome` labels.
const OUTCOMES: [&str; 8] = [
    "ok",
    "unauthorized",
    "not_found",
    "rate_limited",
    "client_error",
    "server_error",
    TRANSPORT_ERROR,
    OTHER,
];

/// A [`Transport`] that counts each request it forwards to `inner` (see
/// [`register_tmdb_request_metrics`]).
pub struct CountingTransport<T> {
    inner: T,
    /// The base URL's path without its trailing `/`: `/3` in production.
    base_path: String,
    requests: IntCounterVec,
}

impl<T: Transport> CountingTransport<T> {
    /// Count `inner`'s requests in `requests`, naming each by its path below
    /// `base_url`, the client's `TmdbConfig::base_url`.
    #[must_use]
    pub fn new(inner: T, base_url: &str, requests: IntCounterVec) -> Self {
        // The client sends nothing under a base it cannot parse.
        let base_path = Url::parse(base_url)
            .map(|url| url.path().trim_end_matches('/').to_owned())
            .unwrap_or_default();
        Self {
            inner,
            base_path,
            requests,
        }
    }

    fn endpoint(&self, url: &Url) -> &'static str {
        let Some(path) = url.path().strip_prefix(&self.base_path) else {
            return OTHER;
        };
        let mut segments = path.split('/');
        if segments.next() != Some("") {
            return OTHER;
        }
        match (segments.next(), segments.next(), segments.next()) {
            (Some("authentication"), None, None) => "authentication",
            (Some("search"), Some("movie"), None) => "search_movie",
            (Some("search"), Some("tv"), None) => "search_tv",
            (Some("movie"), Some(id), None) if !id.is_empty() => "movie_details",
            (Some("tv"), Some(id), None) if !id.is_empty() => "tv_details",
            (Some("find"), Some(id), None) if !id.is_empty() => "find",
            _ => OTHER,
        }
    }
}

#[async_trait]
impl<T: Transport> Transport for CountingTransport<T> {
    async fn execute(&self, url: &Url) -> Result<HttpResponse, String> {
        let result = self.inner.execute(url).await;
        let outcome = match &result {
            Ok(response) => outcome(response.status),
            Err(_) => TRANSPORT_ERROR,
        };
        self.requests
            .with_label_values(&[self.endpoint(url), outcome])
            .inc();
        result
    }
}

fn outcome(status: u16) -> &'static str {
    match status {
        200..=299 => "ok",
        401 => "unauthorized",
        404 => "not_found",
        429 => "rate_limited",
        400..=499 => "client_error",
        500..=599 => "server_error",
        _ => OTHER,
    }
}

/// Register the worker's TMDB request counter in `registry`, with every
/// label pair at zero, so it is scraped before the first request.
pub fn register_tmdb_request_metrics(
    registry: &prometheus::Registry,
) -> Result<IntCounterVec, prometheus::Error> {
    let counter = IntCounterVec::new(
        prometheus::Opts::new(
            "bitmagnet_process_torrent_worker_tmdb_requests_total",
            "TMDB HTTP attempts by the Rust worker's client, each retry and the lazy key check included, by endpoint (authentication, search_movie, search_tv, movie_details, tv_details, find, other) and outcome (ok = 2xx, unauthorized = 401, not_found = 404, rate_limited = 429, client_error = other 4xx, server_error = 5xx, transport_error = no response, other)",
        ),
        &["endpoint", "outcome"],
    )?;
    for endpoint in ENDPOINTS {
        for outcome in OUTCOMES {
            counter.with_label_values(&[endpoint, outcome]);
        }
    }
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::time::Duration;

    use bitmagnet_classifier::resolver::tmdb::MovieDetailsRequest;
    use bitmagnet_tmdb::{RetryPolicy, TmdbClient, TmdbConfig};
    use reqwest::Version;

    use super::*;

    const PROD_BASE: &str = "https://api.themoviedb.org/3";
    const KEY: &str = "s3cret-key";

    /// Answers from a script, then with an empty 200.
    #[derive(Default)]
    struct ScriptedTransport {
        script: Mutex<VecDeque<Result<HttpResponse, String>>>,
    }

    impl ScriptedTransport {
        fn new(script: impl IntoIterator<Item = Result<HttpResponse, String>>) -> Self {
            Self {
                script: Mutex::new(script.into_iter().collect()),
            }
        }
    }

    #[async_trait]
    impl Transport for ScriptedTransport {
        async fn execute(&self, _url: &Url) -> Result<HttpResponse, String> {
            self.script
                .lock()
                .expect("script lock")
                .pop_front()
                .unwrap_or_else(|| Ok(status(200)))
        }
    }

    fn status(status: u16) -> HttpResponse {
        HttpResponse {
            status,
            version: Version::HTTP_11,
            reason_phrase: None,
            content_type: Some("application/json".to_owned()),
            body: b"{}".to_vec(),
        }
    }

    /// The URL the client builds for `path` under `base`, key included.
    fn url(base: &str, path: &str) -> Url {
        let base = base.trim_end_matches('/');
        Url::parse(&format!("{base}{path}?api_key={KEY}")).unwrap()
    }

    /// The counter's non-zero series, sorted, as `endpoint/outcome value`;
    /// panics unless it still has exactly the 56 pre-registered series.
    fn counted(registry: &prometheus::Registry) -> Vec<String> {
        let exposition = prometheus::TextEncoder::new()
            .encode_to_string(&registry.gather())
            .unwrap();
        let series = exposition
            .lines()
            .filter_map(|line| {
                line.strip_prefix(
                    "bitmagnet_process_torrent_worker_tmdb_requests_total{endpoint=\"",
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(series.len(), 7 * 8, "{exposition}");
        let mut counts = series
            .into_iter()
            .filter(|line| !line.ends_with(" 0"))
            .map(|line| {
                line.replacen("\",outcome=\"", "/", 1)
                    .replacen("\"} ", " ", 1)
            })
            .collect::<Vec<_>>();
        counts.sort();
        counts
    }

    #[test]
    fn every_label_pair_is_registered_at_zero() {
        let registry = prometheus::Registry::new();
        register_tmdb_request_metrics(&registry).unwrap();
        assert!(counted(&registry).is_empty());
    }

    /// Each status class gets its outcome, and a transport error counts once,
    /// as `transport_error`.
    #[tokio::test]
    async fn each_status_class_is_counted_under_its_outcome() {
        let registry = prometheus::Registry::new();
        let requests = register_tmdb_request_metrics(&registry).unwrap();
        let statuses = [
            200, 204, 299, 401, 404, 429, 400, 403, 499, 500, 503, 599, 100, 302, 600,
        ];
        let transport = CountingTransport::new(
            ScriptedTransport::new(
                statuses
                    .map(|code| Ok(status(code)))
                    .into_iter()
                    .chain([Err("connection refused".to_owned())]),
            ),
            PROD_BASE,
            requests,
        );
        let search = url(PROD_BASE, "/search/movie");
        for code in statuses {
            let response = transport.execute(&search).await.expect("answered");
            assert_eq!(response.status, code, "forwarded as is");
        }
        assert_eq!(
            transport.execute(&search).await.unwrap_err(),
            "connection refused"
        );

        assert_eq!(
            counted(&registry),
            [
                "search_movie/client_error 3",
                "search_movie/not_found 1",
                "search_movie/ok 3",
                "search_movie/other 3",
                "search_movie/rate_limited 1",
                "search_movie/server_error 3",
                "search_movie/transport_error 1",
                "search_movie/unauthorized 1",
            ]
        );
    }

    /// A fixed table names each path below the base URL; anything else is
    /// `other`, and nothing of the URL becomes a label.
    #[tokio::test]
    async fn each_path_below_the_base_is_counted_under_its_endpoint() {
        for base in [
            PROD_BASE,
            "https://api.themoviedb.org/3/",
            "http://127.0.0.1:8080",
        ] {
            let registry = prometheus::Registry::new();
            let requests = register_tmdb_request_metrics(&registry).unwrap();
            let transport = CountingTransport::new(ScriptedTransport::default(), base, requests);
            for (path, expected) in [
                ("/authentication", "authentication"),
                ("/search/movie", "search_movie"),
                ("/search/tv", "search_tv"),
                ("/movie/603", "movie_details"),
                ("/tv/1399", "tv_details"),
                ("/find/tt0042332", "find"),
                ("/search/person", OTHER),
                ("/search/movie/1", OTHER),
                ("/movie", OTHER),
                ("/movie/", OTHER),
                ("/movie/603/credits", OTHER),
                ("/tv/1399/season/1", OTHER),
                ("/find", OTHER),
                ("/authentication/token/new", OTHER),
                ("/configuration", OTHER),
                ("", OTHER),
            ] {
                let target = url(base, path);
                assert_eq!(transport.endpoint(&target), expected, "{base} {path}");
                transport.execute(&target).await.expect("answered");
            }

            assert_eq!(
                counted(&registry),
                [
                    "authentication/ok 1",
                    "find/ok 1",
                    "movie_details/ok 1",
                    "other/ok 10",
                    "search_movie/ok 1",
                    "search_tv/ok 1",
                    "tv_details/ok 1",
                ],
                "{base}"
            );
            let exposition = prometheus::TextEncoder::new()
                .encode_to_string(&registry.gather())
                .unwrap();
            assert!(!exposition.contains(KEY), "{exposition}");
            assert!(!exposition.contains("api_key"), "{exposition}");
        }

        // The base's path must match whole segments.
        let registry = prometheus::Registry::new();
        let requests = register_tmdb_request_metrics(&registry).unwrap();
        let transport = CountingTransport::new(ScriptedTransport::default(), PROD_BASE, requests);
        for foreign in [
            "https://api.themoviedb.org/search/movie",
            "https://api.themoviedb.org/30/search/movie",
            "https://api.themoviedb.org/4/search/movie",
        ] {
            assert_eq!(
                transport.endpoint(&Url::parse(foreign).unwrap()),
                OTHER,
                "{foreign}"
            );
        }
    }

    /// Under the real client every HTTP attempt counts: the lazy key check,
    /// then each of the four attempts at a call whose transport keeps failing.
    #[tokio::test]
    async fn the_client_counts_each_attempt_and_the_key_check() {
        let registry = prometheus::Registry::new();
        let requests = register_tmdb_request_metrics(&registry).unwrap();
        let config = TmdbConfig {
            rate_limit: Duration::ZERO,
            retry: RetryPolicy {
                count: 3,
                wait: Duration::ZERO,
                max_wait: Duration::ZERO,
            },
            ..TmdbConfig::new(KEY)
        };
        let failures = std::iter::repeat_with(|| Err("connection refused".to_owned())).take(4);
        let transport = CountingTransport::new(
            ScriptedTransport::new([Ok(status(200))].into_iter().chain(failures)),
            &config.base_url,
            requests,
        );
        let client = TmdbClient::with_transport(config, transport);
        client
            .movie_details(&MovieDetailsRequest {
                id: 603,
                ..Default::default()
            })
            .await
            .expect_err("retries exhausted");

        assert_eq!(
            counted(&registry),
            ["authentication/ok 1", "movie_details/transport_error 4"]
        );
    }
}
