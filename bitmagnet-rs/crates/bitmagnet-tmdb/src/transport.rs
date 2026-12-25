//! The bottom of the chain: one HTTP round trip, and Go's retry policy around
//! it.
//!
//! Go's innermost `requester` is a resty client configured in
//! `requester_lazy.go:63-72`:
//!
//! ```text
//! resty.New().
//!     SetBaseURL(config.BaseURL).
//!     SetQueryParam("api_key", config.APIKey).
//!     SetRetryCount(3).
//!     SetRetryWaitTime(2 * time.Second).
//!     SetRetryMaxWaitTime(20 * time.Second).
//!     SetTimeout(10 * time.Second)
//! ```
//!
//! # 🚨 What resty actually retries
//!
//! bitmagnet registers **no** `RetryCondition`, and resty's default
//! (`retry.go:127`) is `needsRetry = err != nil && err == unwrapNoRetryErr(err)`
//! — a *transport* error. A 500, a 429, a 401: resty returns those with a nil
//! error and **does not retry them**. Retrying a 429 would look like the obvious
//! thing to do and would be a divergence, so the retry here is likewise keyed on
//! the transport failure alone. That is why [`Transport::execute`] returns
//! `Result<HttpResponse, String>` with the status *inside* the `Ok`: a status
//! code is not an error at this layer, and the type says so.
//!
//! `SetRetryCount(3)` is three *retries* — resty loops `attempt <= maxRetries`,
//! so up to **four** attempts. The 10s timeout is per attempt on both sides
//! (Go's `http.Client.Timeout`, reqwest's `ClientBuilder::timeout`).
//!
//! # HTTP/2
//!
//! resty's transport sets `ForceAttemptHTTP2` (`transport.go:29` in v2.17.2,
//! `:26-29` in v2.16.5), so Go offers ALPN `h2` then `http/1.1` to a TLS
//! server, and api.themoviedb.org picks HTTP/2. reqwest is built with `http2`
//! and makes the same offer in the same order, so both sides get the protocol
//! the server picks; cleartext is HTTP/1.1 on both. The protocol changes the
//! status text Go stores, which is why [`HttpResponse`] records it. Both pool
//! one multiplexed connection per host on HTTP/2, and the timeout, retries,
//! rate limit and two-request semaphore are unchanged by it.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bitmagnet_common::backoff::doubled;
use reqwest::{Url, Version};

use crate::error::TmdbError;

/// A response as the layers above it need it: a status to classify and a body
/// to decode. Deliberately not a `reqwest::Response`, so the chain above is
/// testable without a socket and cannot accidentally depend on streaming.
#[derive(Debug, Clone, Default)]
pub struct HttpResponse {
    pub status: u16,
    /// The protocol the response came over, which decides how Go renders the
    /// status: on HTTP/2 there is no reason phrase, and Go writes its own
    /// `StatusText` instead (see [`crate::TmdbError::from_status_line`]).
    ///
    /// Go's resty transport offers HTTP/2 to every TLS server
    /// (`ForceAttemptHTTP2`), and so does this one, so both sides get whatever
    /// the server picks. The default is HTTP/1.1, which every cleartext
    /// response is.
    pub version: Version,
    /// The status line's reason phrase, when it is not the canonical one for
    /// `status`; `None` means the server sent the canonical phrase, or the
    /// response came over HTTP/2, which has none.
    ///
    /// Carried because Go's `res.Status()` is the status line as the server
    /// sent it (`"500 Internal Server Error"`, or `"599 status code 599"` from
    /// a Go server), and that text ends up in the job's error. hyper keeps the
    /// phrase only when it differs from the canonical one, so the two together
    /// rebuild Go's string exactly. The exception is an empty phrase: hyper
    /// reports one for a status line with no phrase, an empty phrase, and a
    /// phrase with obs-text bytes alike, which Go renders differently.
    pub reason_phrase: Option<Vec<u8>>,
    /// The `Content-Type` header, or `None` when the server sent none.
    ///
    /// Carried because resty decodes a body *only* for a JSON (or XML) content
    /// type and silently leaves the result at its zero value otherwise — see
    /// [`crate::TmdbClient`]'s decode rule. Dropping the header would turn that
    /// into a decode error and diverge on exactly the responses (proxy error
    /// pages, captive portals) where the difference shows up.
    pub content_type: Option<String>,
    pub body: Vec<u8>,
}

/// One HTTP round trip.
///
/// `Err` is reserved for a **transport** failure — no usable HTTP response at
/// all (connection refused, TLS, timeout). An HTTP error status is an `Ok`
/// carrying that status; see the module docs for why the distinction is
/// load-bearing.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn execute(&self, url: &Url) -> Result<HttpResponse, String>;
}

/// So a shared transport can be handed to several clients — and so a test can
/// keep a handle on the one it scripted.
#[async_trait]
impl<T: Transport + ?Sized> Transport for Arc<T> {
    async fn execute(&self, url: &Url) -> Result<HttpResponse, String> {
        (**self).execute(url).await
    }
}

/// The live transport.
#[derive(Debug, Clone)]
pub struct ReqwestTransport {
    client: reqwest::Client,
}

impl ReqwestTransport {
    /// `timeout` is Go's `SetTimeout`, applied per attempt.
    ///
    /// # Errors
    ///
    /// If the TLS backend cannot be initialised.
    pub fn new(timeout: Duration) -> Result<Self, TmdbError> {
        Self::build(reqwest::Client::builder().timeout(timeout))
    }

    /// [`Self::new`], also trusting `root`: a test's local TLS server.
    #[cfg(test)]
    pub(crate) fn with_root_certificate(
        timeout: Duration,
        root: reqwest::Certificate,
    ) -> Result<Self, TmdbError> {
        Self::build(
            reqwest::Client::builder()
                .timeout(timeout)
                .add_root_certificate(root),
        )
    }

    fn build(builder: reqwest::ClientBuilder) -> Result<Self, TmdbError> {
        let client = builder
            .build()
            .map_err(|err| TmdbError::Transport(err.without_url().to_string()))?;

        Ok(Self { client })
    }
}

#[async_trait]
impl Transport for ReqwestTransport {
    async fn execute(&self, url: &Url) -> Result<HttpResponse, String> {
        // 🚨 `without_url` is not cosmetic: reqwest's `Error` renders the URL it
        // failed on, and this URL carries `api_key`. Without this the credential
        // ends up in every timeout message, in the logs, and — if a recording is
        // running — in a tape that is documented to hold no secrets.
        let response = self
            .client
            .get(url.clone())
            .send()
            .await
            .map_err(|err| err.without_url().to_string())?;

        let status = response.status().as_u16();
        let version = response.version();
        let reason_phrase = response
            .extensions()
            .get::<hyper::ext::ReasonPhrase>()
            .map(|phrase| phrase.as_bytes().to_vec());
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let body = response
            .bytes()
            .await
            .map_err(|err| err.without_url().to_string())?;

        Ok(HttpResponse {
            status,
            version,
            reason_phrase,
            content_type,
            body: body.to_vec(),
        })
    }
}

/// Go's resty retry settings.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// `SetRetryCount` — retries *after* the first attempt.
    pub count: u32,
    /// `SetRetryWaitTime`.
    pub wait: Duration,
    /// `SetRetryMaxWaitTime`.
    pub max_wait: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            count: 3,
            wait: Duration::from_secs(2),
            max_wait: Duration::from_secs(20),
        }
    }
}

impl RetryPolicy {
    /// resty's `jitterBackoff` (`retry.go:207`) for the wait *after* `attempt`, which counts from 0.
    /// The random draw comes from outside, so the schedule is assertable.
    ///
    /// `ri = min(max, wait * 2^attempt) / 2`, then a uniform draw in `[ri, 2*ri)`,
    /// then clamped up to `wait`. With bitmagnet's 2s/20s that means the first wait
    /// is *always* 2s (the draw lands below the clamp), and only later attempts
    /// spread out — a detail that is easy to get wrong by implementing the
    /// "obvious" exponential backoff instead.
    fn after(&self, attempt: u32, random: u64) -> Duration {
        let capped = doubled(
            nanos(self.wait),
            attempt.saturating_add(1),
            nanos(self.max_wait),
        );
        // resty floors the half-interval at a nanosecond so the modulo below is
        // always defined.
        let half = (capped / 2).max(1);
        Duration::from_nanos(half + random % half).max(self.wait)
    }
}

/// A wait of more than 584 years counts as 584 years.
pub(crate) fn nanos(wait: Duration) -> u64 {
    u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX)
}

/// resty keeps one package-level `math/rand` source behind a mutex (`retry.go:227`).
/// This is the same: a non-cryptographic sequence, seeded once from the clock.
fn next_random() -> u64 {
    static RNG: OnceLock<Mutex<u64>> = OnceLock::new();

    let mut state = RNG
        .get_or_init(|| {
            let seed = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
            Mutex::new(seed ^ 0x9e37_79b9_7f4a_7c15)
        })
        .lock()
        .expect("backoff rng poisoned");

    // SplitMix64.
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Go's resty retry loop, around one URL.
///
/// Cancellation differs in kind, not in effect: Go checks `ctx.Err()` before
/// each retry, while here dropping the future stops the loop at its next await.
pub(crate) async fn execute_with_retry<T: Transport + ?Sized>(
    transport: &T,
    url: &Url,
    policy: &RetryPolicy,
) -> Result<HttpResponse, String> {
    let mut attempt = 0;

    loop {
        match transport.execute(url).await {
            // Includes every HTTP error status: not retried, see module docs.
            Ok(response) => return Ok(response),
            Err(err) if attempt >= policy.count => return Err(err),
            Err(_) => {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the shared wait after a failure, with a random part"
                )]
                tokio::time::sleep(policy.after(attempt, next_random())).await;
                attempt += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tls_stub;

    /// With bitmagnet's 2s wait the clamp swallows the whole first draw, so the
    /// first retry is always exactly 2s however the dice fall. A naive
    /// `wait * 2^attempt` would give the same answer here and diverge from
    /// attempt 1 onwards, which is why the whole schedule is pinned.
    #[test]
    fn the_first_backoff_is_always_the_configured_wait() {
        let policy = RetryPolicy::default();

        for random in [0, 1, u64::MAX / 2, u64::MAX] {
            assert_eq!(policy.after(0, random), policy.wait);
        }
    }

    /// Later attempts draw uniformly from `[ri, 2*ri)` with `ri` doubling —
    /// [2s,4s) then [4s,8s) — so a retry storm spreads out instead of
    /// synchronising.
    #[test]
    fn later_backoffs_spread_within_gos_bounds() {
        let policy = RetryPolicy::default();

        for random in [0, 7, u64::MAX / 3, u64::MAX] {
            let second = policy.after(1, random);
            assert!(
                second >= Duration::from_secs(2) && second < Duration::from_secs(4),
                "attempt 1 drew {second:?}"
            );

            let third = policy.after(2, random);
            assert!(
                third >= Duration::from_secs(4) && third < Duration::from_secs(8),
                "attempt 2 drew {third:?}"
            );
        }
    }

    /// hyper reports a status line's reason phrase only when it is not the
    /// canonical one, and the live transport passes that on, so the client can
    /// rebuild Go's `res.Status()` from a real response. Three status lines Go
    /// renders differently all arrive as an empty phrase.
    #[tokio::test]
    async fn the_live_transport_keeps_a_non_canonical_reason_phrase() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for (status_line, status, expected) in [
            (
                &b"HTTP/1.1 599 status code 599"[..],
                599,
                Some(&b"status code 599"[..]),
            ),
            (b"HTTP/1.1 503 Slow Down", 503, Some(&b"Slow Down"[..])),
            (b"HTTP/1.1 500 Internal Server Error", 500, None),
            (b"HTTP/1.1 500", 500, Some(&b""[..])),
            (b"HTTP/1.1 500 ", 500, Some(&b""[..])),
            (b"HTTP/1.1 502 Bad \xe4 Gateway", 502, Some(&b""[..])),
        ] {
            let shown = String::from_utf8_lossy(status_line);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let address = listener.local_addr().expect("address");
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.expect("accept");
                let mut request = [0_u8; 1024];
                let _ = socket.read(&mut request).await.expect("read request");
                socket
                    .write_all(
                        &[
                            status_line,
                            b"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        ]
                        .concat(),
                    )
                    .await
                    .expect("write response");
            });
            let transport = ReqwestTransport::new(Duration::from_secs(5)).expect("transport");
            let url = Url::parse(&format!("http://{address}/3/search/movie")).expect("url");
            let response = transport.execute(&url).await.expect("answered");
            server.await.expect("server");

            assert_eq!(response.status, status, "{shown}");
            // Cleartext is HTTP/1.1, with `http2` built in or not.
            assert_eq!(response.version, Version::HTTP_11, "{shown}");
            assert_eq!(response.reason_phrase.as_deref(), expected, "{shown}");
        }
    }

    /// Over TLS the server picks the protocol from the same ALPN offer Go
    /// makes (`h2`, then `http/1.1`), and the response records which it was.
    /// HTTP/2 carries no reason phrase; HTTP/1.1 keeps hyper's rule.
    #[tokio::test]
    async fn the_live_transport_records_the_negotiated_protocol() {
        let http2 = tls_stub::http2().await;
        let transport =
            ReqwestTransport::with_root_certificate(Duration::from_secs(5), http2.root.clone())
                .expect("transport");
        let url = Url::parse(&format!("{}/search/movie?query=413", http2.base_url)).expect("url");
        let response = transport.execute(&url).await.expect("answered");
        assert_eq!(response.status, 413);
        assert_eq!(response.version, Version::HTTP_2);
        assert_eq!(response.reason_phrase, None);

        let http1 = tls_stub::http1(|_| b"HTTP/1.1 413 Request Entity Too Large").await;
        let transport =
            ReqwestTransport::with_root_certificate(Duration::from_secs(5), http1.root.clone())
                .expect("transport");
        let url = Url::parse(&format!("{}/search/movie?query=413", http1.base_url)).expect("url");
        let response = transport.execute(&url).await.expect("answered");
        assert_eq!(response.status, 413);
        assert_eq!(response.version, Version::HTTP_11);
        assert_eq!(
            response.reason_phrase.as_deref(),
            Some(&b"Request Entity Too Large"[..])
        );
    }

    /// The cap binds beyond the attempts bitmagnet configures, but a change to
    /// `SetRetryCount` must not let the wait run away.
    #[test]
    fn the_max_wait_caps_the_growth() {
        let (nanosecond, two_seconds) = (Duration::from_nanos(1), Duration::from_secs(2));
        for (wait, attempt) in [
            (two_seconds, 30),
            (two_seconds, u32::MAX),
            (nanosecond, 35),
            (nanosecond, 64),
            (nanosecond, u32::MAX),
        ] {
            let policy = RetryPolicy {
                wait,
                ..RetryPolicy::default()
            };
            let after = policy.after(attempt, u64::MAX);

            assert!(
                after >= Duration::from_secs(10) && after < Duration::from_secs(20),
                "after attempt {attempt}, {wait:?} grew to {after:?}"
            );
        }
    }
}
