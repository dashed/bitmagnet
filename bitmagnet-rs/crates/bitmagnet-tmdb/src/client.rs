//! The live TMDB client — Go's `internal/tmdb` requester chain.
//!
//! # The chain, in Go's order
//!
//! `factory.go` builds `NewClient(&requesterLazy{…})`, and `NewClient` wraps
//! that in the tape recorder, so a request descends:
//!
//! ```text
//! recorder            requester_recorder.go   <- NOT here; see below
//!   lazy              requester_lazy.go       once: build + ValidateAPIKey
//!     logger          requester_logger.go     debug/error with path + params
//!       fail-fast     requester_fail_fast.go  401 latch, process lifetime
//!         semaphore   requester_semaphore.go  2 concurrent requests
//!           limiter   requester_limiter.go    rate.Limiter.Wait
//!             resty   requester.go            retry(3) + 10s timeout, status -> error
//! ```
//!
//! Each layer below is a method named after its Go file, calling the next in
//! that order, so the nesting is checkable by reading rather than by inference.
//! Two places where the order is load-bearing:
//!
//! * The **limiter is inside the semaphore**, so at most two callers ever queue
//!   for a token.
//! * The **retry is inside the limiter**, so a retried attempt spends no token
//!   and can exceed the configured rate. Go gets this by putting retry inside
//!   resty; it is behaviour, not an accident of layering.
//!
//! # The recorder is deliberately absent
//!
//! Go's tape seam sits at the very top of the chain, above the lazy
//! initialisation, so a replay never builds a live requester. In Rust the replay
//! side is a *separate implementation* of the same seam
//! (`bitmagnet_classifier::resolver::tape::TapeContentResolver`), chosen at
//! construction instead of consulted per request. So this client is the live
//! branch only, and there is nothing here for a recording context to intercept.
//!
//! # 🚨 The credential
//!
//! The `api_key` is a **client-level** query parameter (Go
//! `requester_lazy.go:66`, resty's `SetQueryParam`), attached in
//! [`TmdbClient::url`] when a [`TmdbRequestSpec`] becomes a URL. It never enters
//! a request spec, is never logged, and [`ApiKey`]'s `Debug` redacts it. That is
//! why a recorded tape — which records specs — contains no secret.
//!
//! # Deliberate differences from Go, and why
//!
//! * **No fallback to the upstream default API key.** Go's `newRequester`
//!   answers a 401 by retrying with a hardcoded public key and downgrading the
//!   rate limit to 1/s burst 8 (`requester_lazy.go:84-93`). Reproducing that
//!   means embedding a credential in this source. The unauthorized error is
//!   surfaced instead; a deployment that wants the fallback configures the key
//!   and the rate limit it implies. Request fidelity is unaffected.
//! * **No `ctx` plumbing.** Go threads a `context.Context` through every layer
//!   for cancellation; Rust cancels by dropping the future, which stops the
//!   chain at its next await point. The observable difference is that Go's
//!   `limiter.Wait` and `semaphore.Acquire` return a context error where here
//!   the future simply never resumes.
//! * **HTTP/1.1 only.** The workspace builds reqwest without `http2`, while
//!   resty sets `ForceAttemptHTTP2` and so speaks HTTP/2 to a TLS server that
//!   offers it. Requests are the same either way. The one visible difference
//!   is [`TmdbError::Http`]'s text: here it is the status line the server sent
//!   (Go's `res.Status()` on HTTP/1.x, exact), but over HTTP/2 Go renders the
//!   code with its own `http.StatusText`. The two differ only where a server's
//!   HTTP/1.1 phrase is not Go's (`413 Payload Too Large` against `413 Request
//!   Entity Too Large`, say), or where Go's table has no entry (`599 `).
//! * **An optional retry of a failed key validation** ([`KeyCheckRetry`]),
//!   off by default. Go latches the first validation's result for the
//!   process, and so does this client unless a retry is configured: then a
//!   failure other than a 401 is retried after a doubling backoff, on the
//!   first call that finds it due. A worker that is the queue's only consumer
//!   sets it, since a transient error at start-up would otherwise fail every
//!   torrent that needs TMDB until a restart.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_classifier::resolver::tmdb::{
    FindByIdRequest, FindByIdResponse, MovieDetailsRequest, MovieDetailsResponse,
    SearchMovieRequest, SearchMovieResponse, SearchTvRequest, SearchTvResponse, TvDetailsRequest,
    TvDetailsResponse,
};
use bitmagnet_classifier::ResolveError;
use bitmagnet_common::backoff::doubled;
use reqwest::Url;
use serde::de::DeserializeOwned;
use tokio::sync::{Mutex, Semaphore};
use tokio::time::Instant;

use crate::error::TmdbError;
use crate::limiter::RateLimiter;
use crate::request as requests;
use crate::request::TmdbRequestSpec;
use crate::transport::{
    execute_with_retry, HttpResponse, ReqwestTransport, RetryPolicy, Transport,
};

/// Go `semaphore.NewWeighted(2)` (`requester_lazy.go:76`).
const MAX_CONCURRENT_REQUESTS: usize = 2;

/// A TMDB API key.
///
/// A newtype rather than a `String` so it cannot be printed by accident: the
/// `Debug` is redacted and there is no `Display`. Reading it back out is
/// `pub(crate)`, and its one caller is the private `TmdbClient::url`.
#[derive(Clone, PartialEq, Eq)]
pub struct ApiKey(String);

impl ApiKey {
    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for ApiKey {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for ApiKey {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(<redacted>)")
    }
}

/// Go `tmdb.Config`, plus the two resty settings Go hardcodes.
///
/// The retry policy and timeout are configurable here only because a test that
/// had to wait out a real 2s backoff would not be written; production should
/// leave them at Go's values.
#[derive(Debug, Clone)]
pub struct TmdbConfig {
    pub enabled: bool,
    pub base_url: String,
    pub api_key: ApiKey,
    /// Go `rate.Every(RateLimit)`. Zero is `rate.Inf` — no limiting.
    pub rate_limit: Duration,
    pub rate_limit_burst: u32,
    /// Go `SetTimeout`, applied per attempt.
    pub timeout: Duration,
    pub retry: RetryPolicy,
    /// Retry a failed key validation instead of latching it, as Go does, for
    /// the process. `None`, the default, is Go's latch.
    pub key_check_retry: Option<KeyCheckRetry>,
}

/// The backoff between retries of a failed key validation: `initial` after
/// the first failure, doubling after each further one, up to `max`.
///
/// A 401 is never retried: it latches as in Go, and a revoked key must not
/// become a request storm. Neither is a disabled client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyCheckRetry {
    pub initial: Duration,
    pub max: Duration,
}

impl KeyCheckRetry {
    /// The wait after `failures` failed validations in a row (at least one).
    #[must_use]
    pub fn after(self, failures: u32) -> Duration {
        let nanos = |wait: Duration| u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
        Duration::from_nanos(doubled(nanos(self.initial), failures, nanos(self.max)))
    }
}

impl TmdbConfig {
    /// Go `NewDefaultConfig`, minus its hardcoded default API key — see the
    /// module docs on the fallback.
    #[must_use]
    pub fn new(api_key: impl Into<ApiKey>) -> Self {
        Self {
            enabled: true,
            base_url: "https://api.themoviedb.org/3".to_owned(),
            api_key: api_key.into(),
            // `defaultRateLimit` / `defaultRateLimitBurst` (`config.go:25`).
            rate_limit: Duration::from_secs(1) / 20,
            rate_limit_burst: 5,
            timeout: Duration::from_secs(10),
            retry: RetryPolicy::default(),
            key_check_retry: None,
        }
    }
}

/// The live TMDB client.
///
/// Holds the five calls `bitmagnet_classifier::ContentResolver` makes, with the
/// trait's exact signatures and error type, so a composite resolver can delegate
/// without adapting anything. It deliberately does **not** implement the trait:
/// the trait's other two methods are the local PostgreSQL search, which belongs
/// to a different crate.
pub struct TmdbClient<T = ReqwestTransport> {
    inner: Arc<Inner<T>>,
}

struct Inner<T> {
    enabled: bool,
    base_url: String,
    api_key: ApiKey,
    retry: RetryPolicy,
    limiter: RateLimiter,
    semaphore: Semaphore,
    /// Go `requesterFailFast.isUnauthorized`.
    unauthorized: AtomicBool,
    /// Go `requesterLazy.once` + its latched `err`; `None` until the first
    /// validation. Without [`TmdbConfig::key_check_retry`] it is set once.
    init: Mutex<Option<KeyCheck>>,
    key_check_retry: Option<KeyCheckRetry>,
    transport: T,
}

/// The last key validation's result, and when a failed one is retried.
#[derive(Clone)]
struct KeyCheck {
    result: Result<(), TmdbError>,
    /// Failed validations in a row.
    failures: u32,
    /// `None`: latched for the process.
    retry_at: Option<Instant>,
}

impl KeyCheck {
    fn due(&self) -> bool {
        self.retry_at.is_some_and(|at| Instant::now() >= at)
    }
}

impl<T> Clone for TmdbClient<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl TmdbClient<ReqwestTransport> {
    /// Builds a client over the live HTTP transport.
    ///
    /// No request is made here, and none is made until the first call: Go defers
    /// construction *and* API-key validation to first use so that a process
    /// which never touches TMDB never fails on it.
    ///
    /// # Errors
    ///
    /// If the HTTP client cannot be built (TLS initialisation).
    pub fn new(config: TmdbConfig) -> Result<Self, TmdbError> {
        let transport = ReqwestTransport::new(config.timeout)?;
        Ok(Self::with_transport(config, transport))
    }
}

impl<T: Transport> TmdbClient<T> {
    /// Builds a client over an arbitrary transport — the seam the offline
    /// conformance tests drive.
    pub fn with_transport(config: TmdbConfig, transport: T) -> Self {
        Self {
            inner: Arc::new(Inner {
                enabled: config.enabled,
                // resty's `SetBaseURL` trims trailing slashes; paths are built
                // with a leading one.
                base_url: config.base_url.trim_end_matches('/').to_owned(),
                api_key: config.api_key,
                retry: config.retry,
                limiter: RateLimiter::new(config.rate_limit, config.rate_limit_burst),
                semaphore: Semaphore::new(MAX_CONCURRENT_REQUESTS),
                unauthorized: AtomicBool::new(false),
                init: Mutex::new(None),
                key_check_retry: config.key_check_retry,
                transport,
            }),
        }
    }

    // -- the five seam calls -------------------------------------------------
    //
    // Signatures and error type match `ContentResolver`'s TMDB half exactly.
    // Where they return `Option`, `None` is Go's `ErrNotFound` reaching a caller
    // that turns it into `ErrUnmatched` — the same split the classifier's tape
    // resolver makes, so a live run and a replayed one are interchangeable.
    // All five go through `seam`, which hands on a failed key validation as
    // `ResolveError::Tmdb`.

    /// `GET /find/{external_id}` — Go `tmdb.Client.FindByID`.
    ///
    /// Go's `FindByID` has **no** 404 special case: the error propagates, so a
    /// 404 here is a failure and not an absence.
    ///
    /// # Errors
    ///
    /// Any TMDB failure, including a 404.
    pub async fn find_by_external_id(
        &self,
        request: &FindByIdRequest,
    ) -> Result<FindByIdResponse, ResolveError> {
        Ok(self.seam(&requests::find_by_id(request)).await??)
    }

    /// `GET /movie/{id}` — Go `tmdb.Client.MovieDetails`. `Ok(None)` is
    /// `ErrNotFound`, which `tmdbGetMovieByTMDBID` maps to `ErrUnmatched`.
    ///
    /// # Errors
    ///
    /// Any TMDB failure other than a 404.
    pub async fn movie_details(
        &self,
        request: &MovieDetailsRequest,
    ) -> Result<Option<MovieDetailsResponse>, ResolveError> {
        optional(self.seam(&requests::movie_details(request)).await?)
    }

    /// `GET /tv/{series_id}` — Go `tmdb.Client.TvDetails`. `Ok(None)` is
    /// `ErrNotFound`.
    ///
    /// # Errors
    ///
    /// Any TMDB failure other than a 404.
    pub async fn tv_details(
        &self,
        request: &TvDetailsRequest,
    ) -> Result<Option<TvDetailsResponse>, ResolveError> {
        optional(self.seam(&requests::tv_details(request)).await?)
    }

    /// `GET /search/movie` — Go `tmdb.Client.SearchMovie`. Returns the raw
    /// ordered `results` array; the Levenshtein pick happens caller-side.
    ///
    /// # Errors
    ///
    /// Any TMDB failure.
    pub async fn search_movie(
        &self,
        request: &SearchMovieRequest,
    ) -> Result<SearchMovieResponse, ResolveError> {
        Ok(self.seam(&requests::search_movie(request)).await??)
    }

    /// `GET /search/tv` — Go `tmdb.Client.SearchTv`.
    ///
    /// # Errors
    ///
    /// Any TMDB failure.
    pub async fn search_tv(
        &self,
        request: &SearchTvRequest,
    ) -> Result<SearchTvResponse, ResolveError> {
        Ok(self.seam(&requests::search_tv(request)).await??)
    }

    /// [`Self::request`] for the seam calls, with a failed key validation
    /// taken out first.
    ///
    /// The lazy initialiser latches its failure for the process, and Go returns
    /// it for every later call, so a transient 500 at start-up would fail every
    /// torrent until a restart. Whatever its status, it crosses as
    /// [`ResolveError::Tmdb`], on which the worker abstains; a latched 404 is
    /// not an absence either. Once the initialiser has failed no call reaches
    /// the network, so an error seen under a failed latch is the latched one.
    ///
    /// The exception is a 401, which crosses as the answered 401 it is
    /// ([`ResolveError::TmdbStatus`]), with the same text: it latches the
    /// fail-fast gate too, and no [`TmdbConfig::key_check_retry`] retries it,
    /// so a caller can keep it apart from the failures that are retried.
    async fn seam<R: DeserializeOwned + Default>(
        &self,
        spec: &TmdbRequestSpec,
    ) -> Result<Result<R, TmdbError>, ResolveError> {
        match self.request(spec).await {
            Err(TmdbError::Unauthorized) => Err(TmdbError::Unauthorized.into()),
            Err(err) if self.key_check_failed().await => Err(ResolveError::Tmdb(err.to_string())),
            result => Ok(result),
        }
    }

    /// Whether the last key validation failed.
    async fn key_check_failed(&self) -> bool {
        matches!(
            self.inner.init.lock().await.as_ref(),
            Some(KeyCheck { result: Err(_), .. })
        )
    }

    /// Go `client.ValidateAPIKey` — `GET /authentication`.
    ///
    /// Calling this on a fresh client issues **two** requests, exactly as Go
    /// does: the lazy initialiser validates on the way through, and then this
    /// call is made.
    ///
    /// # Errors
    ///
    /// [`TmdbError::Unauthorized`] for a rejected key, or any other failure.
    pub async fn validate_api_key(&self) -> Result<(), TmdbError> {
        self.ensure_initialised().await?;
        self.logged(&requests::validate_api_key()).await.map(|_| ())
    }

    /// Issues `spec` and decodes the response.
    ///
    /// The four failure classes stay apart here — see [`TmdbError`]. Callers
    /// that need a 404 as an absence rather than a failure use the private
    /// `optional`.
    ///
    /// # Errors
    ///
    /// Any of [`TmdbError`]'s variants.
    pub async fn request<R: DeserializeOwned + Default>(
        &self,
        spec: &TmdbRequestSpec,
    ) -> Result<R, TmdbError> {
        self.ensure_initialised().await?;
        let response = self.logged(spec).await?;
        decode(&response)
    }

    // -- the chain -----------------------------------------------------------

    /// Go `requesterLazy`: build once, validate once, and **latch whatever
    /// happened** — including a failure.
    ///
    /// 🚨 The latch covers errors, not just success. Go stores `r.err` under a
    /// `sync.Once`, so a single transport failure during validation disables
    /// TMDB for the life of the process; a `get_or_try_init` here would quietly
    /// retry and be *more* available than Go. That is a divergence in the
    /// direction that looks like an improvement, which is the kind that ends up
    /// in a parity report.
    ///
    /// Only [`TmdbConfig::key_check_retry`] opts into it: a failure other than
    /// a 401 or a disabled client is validated again by the first call after
    /// its backoff. Calls before that get the failure without a request.
    /// Callers wait on the lock while one validation runs, as on Go's
    /// `sync.Once`.
    async fn ensure_initialised(&self) -> Result<(), TmdbError> {
        let mut check = self.inner.init.lock().await;
        let failures = match check.as_ref() {
            Some(last) if !last.due() => return last.result.clone(),
            Some(last) => last.failures,
            None => 0,
        };
        let result = if self.inner.enabled {
            // Validation descends the rest of the chain, so a 401 here
            // latches the fail-fast gate too.
            self.logged(&requests::validate_api_key()).await.map(|_| ())
        } else {
            Err(TmdbError::Disabled)
        };
        let next = match (&result, self.inner.key_check_retry) {
            (Ok(()), _) => KeyCheck {
                result: Ok(()),
                failures: 0,
                retry_at: None,
            },
            (Err(TmdbError::Unauthorized | TmdbError::Disabled), _) | (Err(_), None) => KeyCheck {
                result: result.clone(),
                failures: failures.saturating_add(1),
                retry_at: None,
            },
            (Err(error), Some(retry)) => {
                let failures = failures.saturating_add(1);
                let wait = retry.after(failures);
                tracing::warn!(
                    %error,
                    failures,
                    retry_in_seconds = wait.as_secs_f64(),
                    "TMDB key validation failed; it is retried after a backoff"
                );
                KeyCheck {
                    result: result.clone(),
                    failures,
                    retry_at: Instant::now().checked_add(wait),
                }
            }
        };
        *check = Some(next);
        result
    }

    /// Go `requesterLogger`.
    ///
    /// 🚨 Logs the path and parameters, never the URL: the URL carries the
    /// credential.
    async fn logged(&self, spec: &TmdbRequestSpec) -> Result<HttpResponse, TmdbError> {
        let result = self.fail_fast(spec).await;

        match &result {
            Ok(response) => tracing::debug!(
                path = %spec.path,
                query_params = ?spec.query_params,
                status = response.status,
                "request succeeded"
            ),
            Err(err) => tracing::error!(
                path = %spec.path,
                query_params = ?spec.query_params,
                error = %err,
                "request failed"
            ),
        }

        result
    }

    /// Go `requesterFailFast`: once unauthorized, every later call fails
    /// immediately without a request.
    ///
    /// The latch is process-lifetime because the requester it lives on is built
    /// once, under the lazy `sync.Once`. Its point is that a revoked key cannot
    /// produce a request storm.
    async fn fail_fast(&self, spec: &TmdbRequestSpec) -> Result<HttpResponse, TmdbError> {
        if self.inner.unauthorized.load(Ordering::Acquire) {
            return Err(TmdbError::Unauthorized);
        }

        let result = self.with_semaphore(spec).await;
        if matches!(result, Err(TmdbError::Unauthorized)) {
            self.inner.unauthorized.store(true, Ordering::Release);
        }

        result
    }

    /// Go `requesterSemaphore`: at most two requests in flight.
    async fn with_semaphore(&self, spec: &TmdbRequestSpec) -> Result<HttpResponse, TmdbError> {
        let _permit = self
            .inner
            .semaphore
            .acquire()
            .await
            .expect("semaphore is never closed");

        self.rate_limited(spec).await
    }

    /// Go `requesterLimiter`.
    async fn rate_limited(&self, spec: &TmdbRequestSpec) -> Result<HttpResponse, TmdbError> {
        self.inner.limiter.wait().await;
        self.send(spec).await
    }

    /// Go `requester` + resty: retry the transport, then map the status onto a
    /// sentinel.
    async fn send(&self, spec: &TmdbRequestSpec) -> Result<HttpResponse, TmdbError> {
        let url = self.url(spec)?;
        let response = execute_with_retry(&self.inner.transport, &url, &self.inner.retry)
            .await
            .map_err(TmdbError::Transport)?;

        match TmdbError::from_status_line(
            response.status,
            response.version,
            response.reason_phrase.as_deref(),
        ) {
            Some(err) => Err(err),
            None => Ok(response),
        }
    }

    /// Turns a spec into the URL to fetch, adding the credential.
    ///
    /// 🚨 This is the *only* place the api_key is used, mirroring resty's
    /// client-level `SetQueryParam`. Go renders the query with
    /// `url.Values.Encode()`, which sorts keys, so the credential is merged into
    /// the sorted set rather than appended — same bytes on the wire.
    ///
    /// An unparseable base URL is a [`TmdbError::Transport`], which is where
    /// resty puts it too (the error comes back from `Get`, with no response).
    /// The message cannot contain the key: `url::ParseError` does not quote its
    /// input.
    fn url(&self, spec: &TmdbRequestSpec) -> Result<Url, TmdbError> {
        let mut url = Url::parse(&format!("{}{}", self.inner.base_url, spec.path))
            .map_err(|err| TmdbError::Transport(format!("invalid TMDB URL: {err}")))?;

        let mut params: BTreeMap<&str, &str> = spec
            .query_params
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        params.insert("api_key", self.inner.api_key.expose());

        {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in params {
                pairs.append_pair(key, value);
            }
        }

        Ok(url)
    }
}

/// Go's `ErrNotFound` → `ErrUnmatched` translation, as a return type.
fn optional<R>(result: Result<R, TmdbError>) -> Result<Option<R>, ResolveError> {
    match result {
        Ok(response) => Ok(Some(response)),
        Err(TmdbError::NotFound) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

/// resty's `parseResponseBody` (`middleware.go:397`), which is stricter about
/// *when* it decodes than it looks.
///
/// 🚨 A 204, or any response whose content type is not JSON, is **not** decoded
/// and is **not** an error: Go leaves the result at its zero value and returns
/// nil. So a proxy answering `200 text/html` yields an empty response and the
/// classifier reads that as "no results" — an unmatched, not an error. Returning
/// a decode error there would turn one parity outcome into another, which is why
/// this reproduces the rule rather than doing the obvious thing.
fn decode<R: DeserializeOwned + Default>(response: &HttpResponse) -> Result<R, TmdbError> {
    let content_type = response.content_type.as_deref().unwrap_or_default();
    if response.status == 204 || !is_json_content_type(content_type) {
        return Ok(R::default());
    }

    serde_json::from_slice(&response.body).map_err(|err| TmdbError::Decode(err.to_string()))
}

/// resty's `IsJSONType`, whose regex is `(?i:(application|text)/(.*json.*)(;|$))`.
fn is_json_content_type(content_type: &str) -> bool {
    let content_type = content_type.to_ascii_lowercase();

    content_type
        .split(';')
        .next()
        .and_then(|essence| essence.trim().split_once('/'))
        .is_some_and(|(kind, subtype)| {
            matches!(kind, "application" | "text") && subtype.contains("json")
        })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use reqwest::Version;

    use super::*;
    use crate::tls_stub;

    const JSON: &str = "application/json;charset=utf-8";

    /// What a scripted transport answers with.
    #[derive(Clone)]
    enum Canned {
        Status(u16, &'static str),
        /// A status line with a non-canonical reason phrase, and an empty body.
        StatusLine(u16, &'static str),
        /// A transport failure — the only class resty retries.
        Failure,
    }

    /// A transport that answers from a script and records what it was asked.
    ///
    /// `/authentication` is answered separately so a script can be about the
    /// calls under test: every client validates its key on first use, and
    /// threading that through each script would obscure what each test pins.
    /// Its answers are consumed front to back too, the last one repeating.
    struct ScriptedTransport {
        auth: Mutex<Vec<Canned>>,
        script: Mutex<Vec<Canned>>,
        calls: Mutex<Vec<Url>>,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
    }

    impl ScriptedTransport {
        /// `script` is consumed front to back; once it runs out every call gets
        /// an empty 200, so a test spells out only the answers it cares about.
        fn new(script: Vec<Canned>) -> Arc<Self> {
            Self::with_auth(Canned::Status(200, "{}"), script)
        }

        fn with_auth(auth: Canned, script: Vec<Canned>) -> Arc<Self> {
            Self::with_auths(vec![auth], script)
        }

        fn with_auths(auths: Vec<Canned>, script: Vec<Canned>) -> Arc<Self> {
            Arc::new(Self {
                auth: Mutex::new(auths.into_iter().rev().collect()),
                script: Mutex::new(script.into_iter().rev().collect()),
                calls: Mutex::new(Vec::new()),
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
            })
        }

        fn calls(&self) -> Vec<Url> {
            self.calls.lock().expect("calls poisoned").clone()
        }

        fn call_count(&self) -> usize {
            self.calls().len()
        }

        fn paths(&self) -> Vec<String> {
            self.calls()
                .iter()
                .map(|url| url.path().to_owned())
                .collect()
        }
    }

    #[async_trait]
    impl Transport for ScriptedTransport {
        async fn execute(&self, url: &Url) -> Result<HttpResponse, String> {
            self.calls.lock().expect("calls poisoned").push(url.clone());

            let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(in_flight, Ordering::SeqCst);
            // Give the runtime a chance to start the other queued callers, so
            // the concurrency cap is exercised rather than assumed.
            tokio::task::yield_now().await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);

            let canned = if url.path().ends_with("/authentication") {
                let mut auths = self.auth.lock().expect("auth poisoned");
                if auths.len() > 1 {
                    auths.pop().expect("an auth answer")
                } else {
                    auths.last().cloned().expect("an auth answer")
                }
            } else {
                self.script
                    .lock()
                    .expect("script poisoned")
                    .pop()
                    .unwrap_or(Canned::Status(200, "{}"))
            };

            match canned {
                Canned::Status(status, body) => Ok(HttpResponse {
                    status,
                    version: Version::HTTP_11,
                    reason_phrase: None,
                    content_type: Some(JSON.to_owned()),
                    body: body.as_bytes().to_vec(),
                }),
                Canned::StatusLine(status, phrase) => Ok(HttpResponse {
                    status,
                    version: Version::HTTP_11,
                    reason_phrase: Some(phrase.as_bytes().to_vec()),
                    content_type: Some(JSON.to_owned()),
                    body: Vec::new(),
                }),
                Canned::Failure => Err("connection refused".to_owned()),
            }
        }
    }

    /// No rate limiting and no backoff: those layers have their own tests, and
    /// at Go's production values every test here would sleep.
    fn test_config() -> TmdbConfig {
        TmdbConfig {
            rate_limit: Duration::ZERO,
            retry: RetryPolicy {
                count: 3,
                wait: Duration::ZERO,
                max_wait: Duration::ZERO,
            },
            ..TmdbConfig::new("s3cret")
        }
    }

    fn client(transport: &Arc<ScriptedTransport>) -> TmdbClient<Arc<ScriptedTransport>> {
        TmdbClient::with_transport(test_config(), Arc::clone(transport))
    }

    fn movie(id: i64) -> MovieDetailsRequest {
        MovieDetailsRequest {
            id,
            ..Default::default()
        }
    }

    fn search(query: &str) -> SearchMovieRequest {
        SearchMovieRequest {
            query: query.to_owned(),
            ..Default::default()
        }
    }

    /// 🚨 The credential rides on the URL and nowhere else. If this ever fails
    /// the other way round — a key in the spec — recorded tapes start carrying
    /// secrets.
    #[tokio::test]
    async fn the_api_key_is_a_client_level_parameter_only() {
        let transport = ScriptedTransport::new(vec![]);
        let client = client(&transport);

        let request = search("Cinderella");
        let built = requests::search_movie(&request);
        client.search_movie(&request).await.expect("succeeds");

        assert!(!built.query_params.contains_key("api_key"));
        assert!(!serde_json::to_string(&built).unwrap().contains("s3cret"));

        for url in transport.calls() {
            let values: Vec<_> = url
                .query_pairs()
                .filter(|(key, _)| key == "api_key")
                .map(|(_, value)| value.into_owned())
                .collect();
            assert_eq!(values, vec!["s3cret".to_owned()], "{url}");
        }
    }

    /// Go builds the query with `url.Values.Encode()`, which sorts keys — the
    /// credential lands in sort order rather than appended at the end.
    #[tokio::test]
    async fn the_url_is_the_base_plus_the_sorted_query() {
        let transport = ScriptedTransport::new(vec![]);
        let client = client(&transport);

        client
            .search_movie(&SearchMovieRequest {
                query: "Cinderella".to_owned(),
                include_adult: true,
                year: Some(1950),
                ..Default::default()
            })
            .await
            .expect("succeeds");

        assert_eq!(
            transport.calls()[1].as_str(),
            "https://api.themoviedb.org/3/search/movie\
             ?api_key=s3cret&include_adult=true&query=Cinderella&year=1950"
        );
    }

    /// The redacted `Debug` is the last line of defence for a config that ends
    /// up in a log line or a panic message.
    #[test]
    fn the_config_debug_does_not_leak_the_key() {
        let rendered = format!("{:?}", TmdbConfig::new("s3cret"));

        assert!(!rendered.contains("s3cret"), "{rendered}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
    }

    /// A 404 on a details lookup is Go's `ErrNotFound` → `ErrUnmatched`: the
    /// classifier falls through to its next branch. As an error it would abort
    /// the classification instead, which is the whole reason the kinds are kept
    /// apart.
    #[tokio::test]
    async fn a_details_404_is_an_absence_not_a_failure() {
        let transport = ScriptedTransport::new(vec![Canned::Status(404, "{}")]);

        assert_eq!(
            client(&transport)
                .movie_details(&movie(1))
                .await
                .expect("404 is not a failure here"),
            None
        );
    }

    /// Search and find have no 404 special case in Go — the error propagates.
    #[tokio::test]
    async fn a_search_404_is_a_failure() {
        let transport = ScriptedTransport::new(vec![Canned::Status(404, "{}")]);
        let err = client(&transport)
            .search_movie(&search("x"))
            .await
            .expect_err("404 propagates");

        assert_eq!(err.to_string(), "TMDB request failed: 404 Not Found");
    }

    /// Every other non-2xx is fatal, and must stay distinguishable from both a
    /// miss and an unauthorized.
    #[tokio::test]
    async fn other_statuses_are_hard_errors() {
        let transport = ScriptedTransport::new(vec![Canned::Status(500, "")]);
        let err = client(&transport)
            .movie_details(&movie(1))
            .await
            .expect_err("500 is fatal");

        assert_eq!(
            err.to_string(),
            "TMDB request failed: 500 Internal Server Error"
        );
    }

    /// Go's error carries the status line the server sent, so a phrase from
    /// outside the canonical table reaches the error unchanged.
    #[tokio::test]
    async fn an_error_status_keeps_the_servers_reason_phrase() {
        let transport = ScriptedTransport::new(vec![
            Canned::StatusLine(599, "status code 599"),
            Canned::StatusLine(404, "Gone Fishing"),
        ]);
        let client = client(&transport);

        assert_eq!(
            client
                .search_movie(&search("x"))
                .await
                .expect_err("599")
                .to_string(),
            "TMDB request failed: 599 status code 599"
        );
        // A 404 is Go's sentinel, whose text ignores the phrase.
        assert_eq!(
            client
                .search_movie(&search("y"))
                .await
                .expect_err("404")
                .to_string(),
            "TMDB request failed: 404 Not Found"
        );
    }

    /// End to end over TLS, against a server that speaks HTTP/2 as
    /// api.themoviedb.org does: the error is Go's HTTP/2 text, the code and
    /// Go's `StatusText`, and a code Go has no text for keeps its trailing
    /// space. Go's `TestStatusTextOverHTTP2` pins the same codes through resty.
    #[tokio::test]
    async fn over_http2_the_error_is_gos_status_text() {
        let stub = tls_stub::http2().await;
        let client = TmdbClient::with_transport(
            TmdbConfig {
                base_url: stub.base_url.clone(),
                ..test_config()
            },
            ReqwestTransport::with_root_certificate(Duration::from_secs(5), stub.root.clone())
                .expect("transport"),
        );

        for (status, expected) in [
            (413, "413 Request Entity Too Large"),
            (414, "414 Request URI Too Long"),
            (416, "416 Requested Range Not Satisfiable"),
            (422, "422 Unprocessable Entity"),
            (429, "429 Too Many Requests"),
            (500, "500 Internal Server Error"),
            (520, "520 "),
            (599, "599 "),
            (999, "999 "),
            (404, "404 Not Found"),
        ] {
            let err = client
                .search_movie(&search(&status.to_string()))
                .await
                .expect_err("an error status");
            assert_eq!(
                err.to_string(),
                format!("TMDB request failed: {expected}"),
                "{status}"
            );
            assert!(
                matches!(err, ResolveError::TmdbStatus { status: s, .. } if s == status),
                "{err:?}"
            );
        }
        // Last, because it latches the client.
        let err = client.search_movie(&search("401")).await.expect_err("401");
        assert_eq!(err.to_string(), "TMDB request failed: 401 Unauthorized");
    }

    /// The control: the same client against a TLS server that offers only
    /// HTTP/1.1 keeps the status-line rule, so the protocol alone decides the
    /// text.
    #[tokio::test]
    async fn over_tls_http1_the_error_is_the_status_line() {
        let stub = tls_stub::http1(|query| match query {
            "413" => &b"HTTP/1.1 413 Payload Too Large"[..],
            "599" => b"HTTP/1.1 599 status code 599",
            _ => b"HTTP/1.1 500 ",
        })
        .await;
        let client = TmdbClient::with_transport(
            TmdbConfig {
                base_url: stub.base_url.clone(),
                ..test_config()
            },
            ReqwestTransport::with_root_certificate(Duration::from_secs(5), stub.root.clone())
                .expect("transport"),
        );

        for (query, expected) in [
            ("413", "413 Payload Too Large"),
            ("599", "599 status code 599"),
        ] {
            let err = client
                .search_movie(&search(query))
                .await
                .expect_err("an error status");
            assert_eq!(err.to_string(), format!("TMDB request failed: {expected}"));
            assert!(matches!(err, ResolveError::TmdbStatus { .. }), "{err:?}");
        }
        // `500 ` arrives as an empty phrase, which Go could have rendered two
        // ways.
        let err = client.search_movie(&search("500")).await.expect_err("500");
        assert!(matches!(err, ResolveError::Tmdb(_)), "{err:?}");
    }

    /// 🚨 The latch. Once TMDB has said 401, no further request may leave the
    /// process — a revoked key must not turn into a request storm.
    #[tokio::test]
    async fn an_unauthorized_response_latches_for_the_process() {
        // The key validates and is then revoked: that isolates the fail-fast
        // latch from the lazy initialiser's own latch, covered by the next test.
        let transport = ScriptedTransport::new(vec![Canned::Status(401, "")]);
        let client = client(&transport);

        assert_eq!(
            client
                .movie_details(&movie(1))
                .await
                .expect_err("401")
                .to_string(),
            "TMDB request failed: 401 Unauthorized"
        );
        assert_eq!(transport.paths(), vec!["/3/authentication", "/3/movie/1"]);

        for _ in 0..3 {
            assert_eq!(
                client
                    .movie_details(&movie(2))
                    .await
                    .expect_err("latched")
                    .to_string(),
                "TMDB request failed: 401 Unauthorized"
            );
        }

        assert_eq!(
            transport.call_count(),
            2,
            "a latched client must issue no further requests"
        );
    }

    /// Go latches the lazy initialiser's *error* too, so a client whose key
    /// fails validation is disabled for the process — not retried per call.
    /// A 401 crosses the seam as the answered 401 it is, with Go's text.
    #[tokio::test]
    async fn a_failed_initialisation_latches() {
        let transport = ScriptedTransport::with_auth(Canned::Status(401, ""), vec![]);
        let client = client(&transport);

        for _ in 0..3 {
            let err = client.movie_details(&movie(1)).await.expect_err("latched");
            assert!(
                matches!(err, ResolveError::TmdbStatus { status: 401, .. }),
                "{err:?}"
            );
            assert_eq!(err.to_string(), "TMDB request failed: 401 Unauthorized");
        }

        assert_eq!(transport.paths(), vec!["/3/authentication"]);
    }

    /// A failed key validation crosses the seam as an unanswered failure,
    /// whatever its status, because Go returns it for every call of the
    /// process. A validated client's same statuses stay answered ones.
    #[tokio::test]
    async fn a_failed_key_validation_crosses_the_seam_unanswered() {
        let transport = ScriptedTransport::with_auth(Canned::Status(500, ""), vec![]);
        let latched = client(&transport);
        for _ in 0..2 {
            let err = latched
                .search_movie(&search("Heat"))
                .await
                .expect_err("latched");
            assert!(
                matches!(&err, ResolveError::Tmdb(text) if text == "500 Internal Server Error"),
                "{err:?}"
            );
        }
        assert_eq!(transport.paths(), vec!["/3/authentication"]);

        // A latched 404 is not an absence.
        let transport = ScriptedTransport::with_auth(Canned::Status(404, ""), vec![]);
        let err = client(&transport)
            .movie_details(&movie(1))
            .await
            .expect_err("latched, not unmatched");
        assert!(
            matches!(&err, ResolveError::Tmdb(text) if text == "404 Not Found"),
            "{err:?}"
        );

        let transport =
            ScriptedTransport::new(vec![Canned::Status(500, ""), Canned::Status(404, "")]);
        let validated = client(&transport);
        let err = validated
            .search_movie(&search("Heat"))
            .await
            .expect_err("answered 500");
        assert!(
            matches!(err, ResolveError::TmdbStatus { status: 500, .. }),
            "{err:?}"
        );
        assert_eq!(validated.movie_details(&movie(1)).await.expect("404"), None);
    }

    fn retrying_client(
        transport: &Arc<ScriptedTransport>,
        initial: Duration,
    ) -> TmdbClient<Arc<ScriptedTransport>> {
        TmdbClient::with_transport(
            TmdbConfig {
                key_check_retry: Some(KeyCheckRetry {
                    initial,
                    max: initial * 4,
                }),
                ..test_config()
            },
            Arc::clone(transport),
        )
    }

    /// The backoff doubles from `initial` after each failure, up to `max`.
    #[test]
    fn the_key_check_backoff_doubles_up_to_its_cap() {
        let retry = KeyCheckRetry {
            initial: Duration::from_secs(15),
            max: Duration::from_secs(300),
        };
        assert_eq!(
            [0, 1, 2, 3, 4, 5, 6, u32::MAX].map(|failures| retry.after(failures).as_secs()),
            [15, 15, 30, 60, 120, 240, 300, 300]
        );
        assert_eq!(TmdbConfig::new("k").key_check_retry, None);
    }

    /// With a retry configured, a failed key validation is validated again
    /// once its backoff has passed; until then each call fails without a
    /// request, as under Go's latch, and crosses the seam unanswered. Once it
    /// validates, calls go ahead.
    #[tokio::test]
    async fn a_failed_key_check_is_retried_after_its_backoff() {
        let transport = ScriptedTransport::with_auths(
            vec![
                Canned::Status(500, ""),
                Canned::Failure,
                Canned::Failure,
                Canned::Failure,
                Canned::Failure,
                Canned::Status(200, "{}"),
            ],
            vec![],
        );
        let client = retrying_client(&transport, Duration::from_millis(300));

        for _ in 0..3 {
            let err = client
                .search_movie(&search("Heat"))
                .await
                .expect_err("in backoff");
            assert!(
                matches!(&err, ResolveError::Tmdb(text) if text == "500 Internal Server Error"),
                "{err:?}"
            );
        }
        assert_eq!(transport.paths(), vec!["/3/authentication"]);

        // The first retry fails too (each validation tries the transport
        // four times), and the second waits twice as long.
        tokio::time::sleep(Duration::from_millis(350)).await;
        let err = client
            .search_movie(&search("Heat"))
            .await
            .expect_err("retried, failed");
        assert!(
            matches!(&err, ResolveError::Tmdb(text) if text == "connection refused"),
            "{err:?}"
        );
        assert_eq!(transport.call_count(), 5);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(client.search_movie(&search("Heat")).await.is_err());
        assert_eq!(transport.call_count(), 5, "still in the doubled backoff");

        tokio::time::sleep(Duration::from_millis(400)).await;
        client
            .search_movie(&search("Heat"))
            .await
            .expect("validated");
        client.movie_details(&movie(1)).await.expect("validated");
        assert_eq!(
            transport.paths()[5..],
            ["/3/authentication", "/3/search/movie", "/3/movie/1"]
        );
    }

    /// A 401 at validation latches whatever the retry, and crosses the seam
    /// as the answered 401 it is, with Go's text. A disabled client is not
    /// retried either.
    #[tokio::test]
    async fn a_key_check_401_latches_even_with_a_retry() {
        let transport = ScriptedTransport::with_auths(
            vec![Canned::Status(401, ""), Canned::Status(200, "{}")],
            vec![],
        );
        let client = retrying_client(&transport, Duration::from_millis(10));
        for _ in 0..3 {
            let err = client
                .search_movie(&search("Heat"))
                .await
                .expect_err("latched");
            assert!(
                matches!(err, ResolveError::TmdbStatus { status: 401, .. }),
                "{err:?}"
            );
            assert_eq!(err.to_string(), "TMDB request failed: 401 Unauthorized");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(transport.paths(), vec!["/3/authentication"]);

        let transport = ScriptedTransport::new(vec![]);
        let disabled = TmdbClient::with_transport(
            TmdbConfig {
                enabled: false,
                key_check_retry: Some(KeyCheckRetry {
                    initial: Duration::ZERO,
                    max: Duration::ZERO,
                }),
                ..test_config()
            },
            Arc::clone(&transport),
        );
        for _ in 0..2 {
            assert_eq!(
                disabled
                    .search_movie(&search("Heat"))
                    .await
                    .expect_err("disabled")
                    .to_string(),
                "TMDB request failed: TMDB is disabled"
            );
        }
        assert_eq!(transport.call_count(), 0);
    }

    /// A disabled client never reaches the network, and says so — Go's
    /// `newRequester` refuses before building anything.
    #[tokio::test]
    async fn a_disabled_client_makes_no_request() {
        let transport = ScriptedTransport::new(vec![]);
        let client = TmdbClient::with_transport(
            TmdbConfig {
                enabled: false,
                ..test_config()
            },
            Arc::clone(&transport),
        );

        assert_eq!(
            client
                .movie_details(&movie(1))
                .await
                .expect_err("disabled")
                .to_string(),
            "TMDB request failed: TMDB is disabled"
        );
        assert_eq!(transport.call_count(), 0);
    }

    /// 🚨 resty retries transport failures only — bitmagnet registers no retry
    /// condition, so an HTTP error status comes back as-is. Retrying a 500 or a
    /// 429 would be the intuitive behaviour and a divergence.
    #[tokio::test]
    async fn transport_failures_retry_and_error_statuses_do_not() {
        let failing = ScriptedTransport::new(vec![Canned::Failure; 4]);
        let err = client(&failing)
            .movie_details(&movie(1))
            .await
            .expect_err("retries exhausted");

        assert_eq!(err.to_string(), "TMDB request failed: connection refused");
        // One validation + four attempts: `SetRetryCount(3)` is three RETRIES.
        assert_eq!(failing.call_count(), 5);

        let erroring = ScriptedTransport::new(vec![Canned::Status(500, "")]);
        assert!(client(&erroring).movie_details(&movie(1)).await.is_err());
        assert_eq!(erroring.call_count(), 2, "a 500 is not retried");
    }

    /// A transport failure that clears within the retry budget is invisible to
    /// the caller.
    #[tokio::test]
    async fn a_recovered_transport_failure_succeeds() {
        let transport = ScriptedTransport::new(vec![
            Canned::Failure,
            Canned::Failure,
            Canned::Status(200, r#"{"id":603,"title":"The Matrix"}"#),
        ]);

        let details = client(&transport)
            .movie_details(&movie(603))
            .await
            .expect("recovers")
            .expect("found");

        assert_eq!(details.title, "The Matrix");
    }

    /// Go bounds TMDB concurrency at two (`semaphore.NewWeighted(2)`); the
    /// worker pool above it is much wider, so this is what protects the API
    /// budget.
    #[tokio::test]
    async fn at_most_two_requests_are_in_flight() {
        let transport = ScriptedTransport::new(vec![]);
        let client = client(&transport);

        // Serialised, so the one-time initialisation is done before the fan-out
        // and cannot be what limits concurrency.
        client.movie_details(&movie(0)).await.expect("warms up");

        let calls = (1..=8).map(|id| {
            let client = client.clone();
            async move { client.movie_details(&movie(id)).await }
        });
        futures::future::join_all(calls).await;

        assert_eq!(transport.max_in_flight.load(Ordering::SeqCst), 2);
        // Validation + the warm-up + the eight fanned-out calls: the cap delays
        // requests, it never drops them.
        assert_eq!(transport.call_count(), 1 + 1 + 8);
    }

    /// TMDB sends explicit `null` for absent strings, and the DTOs decode that
    /// as Go's zero value. This proves the live path uses those DTOs unchanged
    /// rather than re-tightening them.
    #[tokio::test]
    async fn responses_decode_with_gos_json_tolerance() {
        let transport = ScriptedTransport::new(vec![Canned::Status(
            200,
            r#"{"id":603,"title":"The Matrix","poster_path":null,"overview":null}"#,
        )]);

        let details = client(&transport)
            .movie_details(&movie(603))
            .await
            .expect("decodes")
            .expect("found");

        assert_eq!(details.id, 603);
        assert_eq!(details.poster_path, "");
    }

    /// resty decodes only JSON content types, and a 204 not at all, leaving the
    /// result at its zero value in both cases — without an error. See
    /// [`decode`].
    #[test]
    fn a_non_json_body_is_gos_zero_value_not_an_error() {
        let html = HttpResponse {
            status: 200,
            version: Version::HTTP_11,
            reason_phrase: None,
            content_type: Some("text/html".to_owned()),
            body: b"<html>nope</html>".to_vec(),
        };
        assert_eq!(
            decode::<MovieDetailsResponse>(&html),
            Ok(MovieDetailsResponse::default())
        );

        let no_content = HttpResponse {
            status: 204,
            version: Version::HTTP_11,
            reason_phrase: None,
            content_type: Some(JSON.to_owned()),
            body: Vec::new(),
        };
        assert_eq!(
            decode::<SearchMovieResponse>(&no_content),
            Ok(SearchMovieResponse::default())
        );

        // A JSON content type with a broken body IS an error: Go's `Unmarshalc`
        // returns one and resty propagates it.
        let broken = HttpResponse {
            status: 200,
            version: Version::HTTP_11,
            reason_phrase: None,
            content_type: Some(JSON.to_owned()),
            body: b"{".to_vec(),
        };
        assert!(decode::<MovieDetailsResponse>(&broken).is_err());
    }

    #[test]
    fn json_content_types_match_restys_regex() {
        for json in [
            "application/json",
            "application/json; charset=utf-8",
            "APPLICATION/JSON",
            "text/json",
            "application/vnd.api+json",
        ] {
            assert!(is_json_content_type(json), "{json}");
        }

        for other in ["", "text/html", "application/xml", "text/plain"] {
            assert!(!is_json_content_type(other), "{other}");
        }
    }
}
