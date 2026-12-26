//! Process-wide Prometheus metrics registration and optional HTTP exposition.

use std::env;
use std::fmt::Display;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use prometheus::Encoder as _;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

use crate::accept::Connections;

const METRICS_ADDR_ENV: &str = "BITMAGNET_METRICS_ADDR";
const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4";
const REQUEST_BUFFER_SIZE: usize = 8 * 1024;
/// A connection has 5 s to send its request, or it is closed unanswered, and
/// 10 s to take its answer, or it is abandoned. A scrape waits 5 s at most
/// for the asynchronous metrics, so it answers inside Prometheus' default
/// 10 s scrape timeout.
const TIMEOUTS: Timeouts = Timeouts {
    read: Duration::from_secs(5),
    gather: Duration::from_secs(5),
    write: Duration::from_secs(10),
};
/// Where [`maybe_spawn_metrics_server_with_liveness`] serves its check.
pub const LIVENESS_PATH: &str = "/livez";
const LIVENESS_CONTENT_TYPE: &str = "text/plain; charset=utf-8";

/// A liveness check served at [`LIVENESS_PATH`]: `Ok(body)` answers 200 and
/// `Err(body)` 503, each body as plain text. It runs on the connection's task
/// for every request, so it must be fast and must not block.
type LivenessCheck = dyn Fn() -> Result<String, String> + Send + Sync;

static REGISTRY: OnceLock<prometheus::Registry> = OnceLock::new();

struct ComputedGauge<F> {
    gauge: prometheus::Gauge,
    value: F,
}

impl<F> prometheus::core::Collector for ComputedGauge<F>
where
    F: Fn() -> f64 + Send + Sync,
{
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        prometheus::core::Collector::desc(&self.gauge)
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.gauge.set((self.value)());
        prometheus::core::Collector::collect(&self.gauge)
    }
}

struct ComputedCounter<F> {
    /// For its description only.
    empty: prometheus::IntCounter,
    opts: prometheus::Opts,
    count: F,
}

impl<F> prometheus::core::Collector for ComputedCounter<F>
where
    F: Fn() -> u64 + Send + Sync,
{
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        prometheus::core::Collector::desc(&self.empty)
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        // A new one for each scrape, so that two scrapes at a time don't add up.
        let Ok(counter) = prometheus::IntCounter::with_opts(self.opts.clone()) else {
            unreachable!("`empty` was made in the same way");
        };
        counter.inc_by((self.count)());
        prometheus::core::Collector::collect(&counter)
    }
}

/// Counts that somebody else keeps, as one metric.
struct ComputedCounters<F, const LABELS: usize> {
    /// For its description only.
    empty: prometheus::IntCounterVec,
    opts: prometheus::Opts,
    labels: [&'static str; LABELS],
    counts: F,
}

impl<F, C, const LABELS: usize> prometheus::core::Collector for ComputedCounters<F, LABELS>
where
    F: Fn() -> C + Send + Sync,
    C: IntoIterator<Item = ([&'static str; LABELS], u64)>,
{
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        prometheus::core::Collector::desc(&self.empty)
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        // New ones for each scrape, so that two scrapes at a time don't add up.
        let Ok(counters) = prometheus::IntCounterVec::new(self.opts.clone(), &self.labels) else {
            unreachable!("`empty` was made in the same way");
        };
        for (values, count) in (self.counts)() {
            counters.with_label_values(&values).inc_by(count);
        }
        prometheus::core::Collector::collect(&counters)
    }
}

/// One metric of a group that is read at once, see [`register_computed_gauges`].
pub struct GaugeOf<T> {
    pub name: &'static str,
    pub help: &'static str,
    pub value: fn(&T) -> f64,
}

impl<T> GaugeOf<T> {
    fn gauges(&self, label: &str) -> prometheus::Result<prometheus::GaugeVec> {
        prometheus::GaugeVec::new(prometheus::Opts::new(self.name, self.help), &[label])
    }
}

/// Values that somebody else keeps, as metrics that fit together.
struct ComputedGauges<F, T> {
    /// For their descriptions only.
    empty: Vec<prometheus::GaugeVec>,
    metrics: Vec<GaugeOf<T>>,
    label: &'static str,
    read: F,
}

impl<F, V, T> prometheus::core::Collector for ComputedGauges<F, T>
where
    F: Fn() -> V + Send + Sync,
    V: IntoIterator<Item = (&'static str, T)>,
{
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        let descs = self.empty.iter().map(prometheus::core::Collector::desc);
        descs.flatten().collect()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        // Once, and not for each metric: in between, the values could change.
        let read: Vec<_> = (self.read)().into_iter().collect();
        let families = self.metrics.iter().map(|metric| {
            // New ones for each scrape, so that two scrapes at a time don't mix.
            let Ok(gauges) = metric.gauges(self.label) else {
                unreachable!("`empty` was made in the same way");
            };
            for (name, values) in &read {
                let gauge = gauges.with_label_values(&[name]);
                gauge.set((metric.value)(values));
            }
            prometheus::core::Collector::collect(&gauges)
        });
        families.flatten().collect()
    }
}

/// Return the process-wide Prometheus registry.
///
/// On Linux, the registry includes the current process collector.
#[must_use]
pub fn registry() -> &'static prometheus::Registry {
    REGISTRY.get_or_init(|| {
        let registry = prometheus::Registry::new();

        #[cfg(target_os = "linux")]
        match registry.register(Box::new(
            prometheus::process_collector::ProcessCollector::for_self(),
        )) {
            Ok(()) | Err(prometheus::Error::AlreadyReg) => {}
            Err(error) => panic!("failed to register Prometheus process collector: {error}"),
        }

        registry
    })
}

/// Create and register an integer gauge in the process-wide registry.
///
/// # Panics
///
/// Panics when the metric is invalid or conflicts with a registered collector.
#[must_use]
pub fn register_int_gauge(name: &str, help: &str) -> prometheus::IntGauge {
    let metric = prometheus::IntGauge::new(name, help).unwrap_or_else(|error| {
        panic!("failed to construct Prometheus integer gauge {name}: {error}")
    });
    registry()
        .register(Box::new(metric.clone()))
        .unwrap_or_else(|error| {
            panic!("failed to register Prometheus integer gauge {name}: {error}")
        });
    metric
}

/// Create and register a floating-point gauge in the process-wide registry.
///
/// # Panics
///
/// Panics when the metric is invalid or conflicts with a registered collector.
#[must_use]
pub fn register_gauge(name: &str, help: &str) -> prometheus::Gauge {
    let metric = prometheus::Gauge::new(name, help).unwrap_or_else(|error| {
        panic!("failed to construct Prometheus floating-point gauge {name}: {error}")
    });
    registry()
        .register(Box::new(metric.clone()))
        .unwrap_or_else(|error| {
            panic!("failed to register Prometheus floating-point gauge {name}: {error}")
        });
    metric
}

/// Register a floating-point gauge whose value is computed whenever metrics
/// are gathered.
///
/// This keeps gauges derived from shared runtime state current without a
/// background polling task. The callback runs synchronously during a scrape
/// and should therefore be fast and non-blocking.
///
/// # Panics
///
/// Panics when the metric is invalid or conflicts with a registered collector.
pub fn register_computed_gauge<F>(name: &str, help: &str, value: F)
where
    F: Fn() -> f64 + Send + Sync + 'static,
{
    let gauge = prometheus::Gauge::new(name, help).unwrap_or_else(|error| {
        panic!("failed to construct Prometheus computed gauge {name}: {error}")
    });
    registry()
        .register(Box::new(ComputedGauge { gauge, value }))
        .unwrap_or_else(|error| {
            panic!("failed to register Prometheus computed gauge {name}: {error}")
        });
}

/// Create and register a counter for a count that somebody else keeps. `count` is called for each
/// scrape, and may never fall.
///
/// # Panics
///
/// Panics when the metric is invalid or conflicts with a registered collector.
pub fn register_computed_counter<F>(name: &str, help: &str, count: F)
where
    F: Fn() -> u64 + Send + Sync + 'static,
{
    let opts = prometheus::Opts::new(name, help);
    let empty = prometheus::IntCounter::with_opts(opts.clone()).unwrap_or_else(|error| {
        panic!("failed to construct Prometheus computed counter {name}: {error}")
    });
    registry()
        .register(Box::new(ComputedCounter { empty, opts, count }))
        .unwrap_or_else(|error| {
            panic!("failed to register Prometheus computed counter {name}: {error}")
        });
}

/// Create and register one counter for each count that `counts` returns, with a value for each of
/// `labels`. `counts` is called for each scrape, and no count may ever fall.
///
/// # Panics
///
/// Panics when the metric is invalid or conflicts with a registered collector.
pub fn register_computed_counters<F, C, const LABELS: usize>(
    name: &str,
    help: &str,
    labels: [&'static str; LABELS],
    counts: F,
) where
    F: Fn() -> C + Send + Sync + 'static,
    C: IntoIterator<Item = ([&'static str; LABELS], u64)>,
{
    let opts = prometheus::Opts::new(name, help);
    let empty = prometheus::IntCounterVec::new(opts.clone(), &labels).unwrap_or_else(|error| {
        panic!("failed to construct Prometheus computed counters {name}: {error}")
    });
    registry()
        .register(Box::new(ComputedCounters {
            empty,
            opts,
            labels,
            counts,
        }))
        .unwrap_or_else(|error| {
            panic!("failed to register Prometheus computed counters {name}: {error}")
        });
}

/// Create and register these metrics, each with one gauge for each entry that `read` returns, with
/// its name as the value of `label`. `read` is called once for each scrape. So if numbers of an entry
/// add up, their metrics do too.
///
/// # Panics
///
/// Panics when a metric is invalid or conflicts with a registered collector.
pub fn register_computed_gauges<F, V, T>(metrics: Vec<GaugeOf<T>>, label: &'static str, read: F)
where
    F: Fn() -> V + Send + Sync + 'static,
    V: IntoIterator<Item = (&'static str, T)>,
    T: 'static,
{
    let empty = metrics.iter().map(|metric| {
        metric.gauges(label).unwrap_or_else(|error| {
            let name = metric.name;
            panic!("failed to construct Prometheus computed gauges {name}: {error}")
        })
    });
    let gauges = ComputedGauges {
        empty: empty.collect(),
        metrics,
        label,
        read,
    };
    registry()
        .register(Box::new(gauges))
        .unwrap_or_else(|error| panic!("failed to register Prometheus computed gauges: {error}"));
}

/// Create and register an integer counter in the process-wide registry.
///
/// # Panics
///
/// Panics when the metric is invalid or conflicts with a registered collector.
#[must_use]
pub fn register_int_counter(name: &str, help: &str) -> prometheus::IntCounter {
    let metric = prometheus::IntCounter::new(name, help).unwrap_or_else(|error| {
        panic!("failed to construct Prometheus integer counter {name}: {error}")
    });
    registry()
        .register(Box::new(metric.clone()))
        .unwrap_or_else(|error| {
            panic!("failed to register Prometheus integer counter {name}: {error}")
        });
    metric
}

/// Create and register a histogram with explicit buckets in the process-wide registry.
///
/// # Panics
///
/// Panics when the metric is invalid or conflicts with a registered collector.
#[must_use]
pub fn register_histogram(name: &str, help: &str, buckets: Vec<f64>) -> prometheus::Histogram {
    let opts = prometheus::HistogramOpts::new(name, help).buckets(buckets);
    let metric = prometheus::Histogram::with_opts(opts)
        .unwrap_or_else(|error| panic!("failed to construct Prometheus histogram {name}: {error}"));
    registry()
        .register(Box::new(metric.clone()))
        .unwrap_or_else(|error| panic!("failed to register Prometheus histogram {name}: {error}"));
    metric
}

/// Gather the process-wide registry in Prometheus text exposition format.
#[must_use]
pub fn gather_text() -> String {
    encode_metric_families(registry().gather())
}

fn gather_text_with(mut extra: Vec<prometheus::proto::MetricFamily>) -> String {
    let mut metric_families = registry().gather();
    metric_families.append(&mut extra);
    metric_families.sort_by(|left, right| left.name().cmp(right.name()));
    encode_metric_families(metric_families)
}

fn encode_metric_families(metric_families: Vec<prometheus::proto::MetricFamily>) -> String {
    let mut buffer = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&metric_families, &mut buffer)
        .expect("encoding Prometheus metrics into memory must succeed");
    String::from_utf8(buffer).expect("Prometheus text exposition must be valid UTF-8")
}

/// If `BITMAGNET_METRICS_ADDR` is a non-empty `HOST:PORT`, spawn a background
/// task serving `GET /metrics` and return its join handle and bound address.
/// Each connection is served on a task of its own. It is closed unanswered if
/// it sends no request within 5 s, and abandoned if it does not take its
/// answer within 10 s.
///
/// An unset or empty variable returns `Ok(None)` without binding a socket.
pub async fn maybe_spawn_metrics_server(
) -> crate::Result<Option<(tokio::task::JoinHandle<()>, SocketAddr)>> {
    maybe_spawn_metrics_server_with_async_gatherer(|| async {
        Ok::<_, std::convert::Infallible>(Vec::new())
    })
    .await
}

/// Start the optional metrics server with metric families freshly awaited for
/// every successful scrape.
///
/// Gatherer errors omit only the async families and still return the normal
/// process registry with HTTP 200, matching Prometheus custom-collector
/// failure semantics without caching stale data.
///
/// Scrapes run the gatherer one at a time. A scrape waits 5 s at most for the
/// families, including any wait behind another scrape's gather; past that it
/// answers as on a gatherer error, and drops its gather if it had started
/// one. Dropping a gather cancels it in this process only: a database query
/// it ran may go on in the server, holding its connection, until it ends.
pub async fn maybe_spawn_metrics_server_with_async_gatherer<G, Fut, E>(
    gatherer: G,
) -> crate::Result<Option<(tokio::task::JoinHandle<()>, SocketAddr)>>
where
    G: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<prometheus::proto::MetricFamily>, E>> + Send,
    E: Display,
{
    maybe_spawn_metrics_server_with(gatherer, None).await
}

/// [`maybe_spawn_metrics_server`], also serving `liveness` at
/// `GET` [`LIVENESS_PATH`]: 200 with its `Ok` body, 503 with its `Err` body,
/// both as plain text.
///
/// Only a binary that opts in through this function serves the path; every
/// other listener still answers it 404.
pub async fn maybe_spawn_metrics_server_with_liveness<L>(
    liveness: L,
) -> crate::Result<Option<(tokio::task::JoinHandle<()>, SocketAddr)>>
where
    L: Fn() -> Result<String, String> + Send + Sync + 'static,
{
    maybe_spawn_metrics_server_with(
        || async { Ok::<_, std::convert::Infallible>(Vec::new()) },
        Some(Arc::new(liveness)),
    )
    .await
}

async fn maybe_spawn_metrics_server_with<G, Fut, E>(
    gatherer: G,
    liveness: Option<Arc<LivenessCheck>>,
) -> crate::Result<Option<(tokio::task::JoinHandle<()>, SocketAddr)>>
where
    G: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<prometheus::proto::MetricFamily>, E>> + Send,
    E: Display,
{
    let configured_addr = match env::var(METRICS_ADDR_ENV) {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => return Ok(None),
        Err(env::VarError::NotUnicode(_)) => {
            return Err(crate::Error::Config(format!(
                "{METRICS_ADDR_ENV} must contain valid Unicode"
            )));
        }
    };
    let configured_addr = configured_addr.trim();
    if configured_addr.is_empty() {
        return Ok(None);
    }

    let requested_addr = configured_addr.parse::<SocketAddr>().map_err(|error| {
        crate::Error::Config(format!(
            "invalid {METRICS_ADDR_ENV} value {configured_addr:?}: {error}"
        ))
    })?;
    let listener = tokio::net::TcpListener::bind(requested_addr).await?;
    let bound_addr = listener.local_addr()?;
    let handle = spawn_metrics_listener(listener, gatherer, liveness, TIMEOUTS);

    Ok(Some((handle, bound_addr)))
}

/// How long a connection may take to send its request, a scrape may wait for
/// the asynchronous metrics, and a client may take to read its answer.
#[derive(Debug, Clone, Copy)]
struct Timeouts {
    read: Duration,
    gather: Duration,
    write: Duration,
}

/// What every connection of one listener is served with.
struct Served<G> {
    gatherer: G,
    /// Held while the gatherer runs, so scrapes gather one at a time. A
    /// scrape waits on it within its gather timeout; the liveness check never
    /// waits on it.
    gathering: tokio::sync::Mutex<()>,
    liveness: Option<Arc<LivenessCheck>>,
    timeouts: Timeouts,
}

/// Accept connections on `listener` until the returned task is aborted, and
/// serve each on a task of its own: a client that never sends its request,
/// or never takes its answer, holds up only its own connection, and only for
/// its timeout.
fn spawn_metrics_listener<G, Fut, E>(
    listener: tokio::net::TcpListener,
    gatherer: G,
    liveness: Option<Arc<LivenessCheck>>,
    timeouts: Timeouts,
) -> tokio::task::JoinHandle<()>
where
    G: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<prometheus::proto::MetricFamily>, E>> + Send,
    E: Display,
{
    let served = Arc::new(Served {
        gatherer,
        gathering: tokio::sync::Mutex::new(()),
        liveness,
        timeouts,
    });
    tokio::spawn(async move {
        let mut connections = Connections::new("metrics", listener);
        loop {
            let (stream, _peer_addr) = connections.next().await;
            let served = Arc::clone(&served);
            tokio::spawn(async move {
                if let Err(error) = serve_metrics_connection(stream, &served).await {
                    tracing::warn!(%error, "failed to serve metrics connection");
                }
            });
        }
    })
}

async fn serve_metrics_connection<S, G, Fut, E>(
    mut stream: S,
    served: &Served<G>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
    G: Fn() -> Fut,
    Fut: Future<Output = Result<Vec<prometheus::proto::MetricFamily>, E>>,
    E: Display,
{
    let Timeouts {
        read,
        gather,
        write,
    } = served.timeouts;
    let mut request = [0_u8; REQUEST_BUFFER_SIZE];
    let bytes_read = tokio::time::timeout(read, stream.read(&mut request))
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("no request within {read:?}"),
            )
        })??;
    let target = request_target(&request[..bytes_read]);

    let (status_line, content_type, body) = match (target, served.liveness.as_deref()) {
        (Some("/" | "/metrics"), _) => {
            let gathered = tokio::time::timeout(gather, async {
                let _gathering = served.gathering.lock().await;
                (served.gatherer)().await
            })
            .await;
            let extra = match gathered {
                Ok(Ok(families)) => families,
                Ok(Err(error)) => {
                    tracing::warn!(%error, "failed to gather asynchronous metrics");
                    Vec::new()
                }
                Err(_) => {
                    tracing::warn!(
                        error = %format_args!("not gathered within {gather:?}"),
                        "failed to gather asynchronous metrics"
                    );
                    Vec::new()
                }
            };
            (
                "HTTP/1.1 200 OK",
                PROMETHEUS_CONTENT_TYPE,
                gather_text_with(extra).into_bytes(),
            )
        }
        (Some(LIVENESS_PATH), Some(check)) => match check() {
            Ok(body) => ("HTTP/1.1 200 OK", LIVENESS_CONTENT_TYPE, body.into_bytes()),
            Err(body) => (
                "HTTP/1.1 503 Service Unavailable",
                LIVENESS_CONTENT_TYPE,
                body.into_bytes(),
            ),
        },
        _ => (
            "HTTP/1.1 404 Not Found",
            PROMETHEUS_CONTENT_TYPE,
            Vec::new(),
        ),
    };
    let response = build_http_response(status_line, content_type, &body);

    let answer = async {
        stream.write_all(&response).await?;
        stream.shutdown().await
    };
    tokio::time::timeout(write, answer).await.map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("answer not taken within {write:?}"),
        )
    })?
}

fn request_target(request: &[u8]) -> Option<&str> {
    std::str::from_utf8(request)
        .ok()?
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)
}

fn build_http_response(status_line: &str, content_type: &str, body: &[u8]) -> Vec<u8> {
    let headers = format!(
        "{status_line}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut response = Vec::with_capacity(headers.len() + body.len());
    response.extend_from_slice(headers.as_bytes());
    response.extend_from_slice(body);
    response
}

#[cfg(test)]
mod tests {
    use super::{
        build_http_response, gather_text, maybe_spawn_metrics_server,
        maybe_spawn_metrics_server_with_async_gatherer, maybe_spawn_metrics_server_with_liveness,
        register_computed_gauge, register_computed_gauges, register_int_gauge,
        serve_metrics_connection, spawn_metrics_listener, GaugeOf, Served, Timeouts,
        LIVENESS_CONTENT_TYPE, LIVENESS_PATH, METRICS_ADDR_ENV, PROMETHEUS_CONTENT_TYPE, TIMEOUTS,
    };
    use prometheus::core::Collector as _;
    use std::ffi::OsString;
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct MetricsAddrRestore(Option<OsString>);

    impl MetricsAddrRestore {
        fn clear() -> Self {
            let original = std::env::var_os(METRICS_ADDR_ENV);
            std::env::remove_var(METRICS_ADDR_ENV);
            Self(original)
        }

        fn set(value: &str) -> Self {
            let original = std::env::var_os(METRICS_ADDR_ENV);
            std::env::set_var(METRICS_ADDR_ENV, value);
            Self(original)
        }
    }

    impl Drop for MetricsAddrRestore {
        fn drop(&mut self) {
            match self.0.take() {
                Some(value) => std::env::set_var(METRICS_ADDR_ENV, value),
                None => std::env::remove_var(METRICS_ADDR_ENV),
            }
        }
    }

    fn test_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test Tokio runtime builds")
    }

    async fn request(addr: std::net::SocketAddr, target: &str) -> String {
        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("metrics listener accepts TCP connections");
        stream
            .write_all(
                format!("GET {target} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
            )
            .await
            .expect("metrics request writes");
        let mut response = Vec::new();
        stream
            .read_to_end(&mut response)
            .await
            .expect("metrics response reads to connection close");
        String::from_utf8(response).expect("HTTP response is valid UTF-8")
    }

    #[test]
    fn metrics_server_is_disabled_by_default() {
        let _env_lock = ENV_LOCK.lock().expect("metrics env lock is not poisoned");
        let _restore = MetricsAddrRestore::clear();

        let server = test_runtime()
            .block_on(maybe_spawn_metrics_server())
            .expect("unset metrics address is valid");

        assert!(
            server.is_none(),
            "an unset address must not create a listener"
        );
    }

    #[test]
    fn metrics_server_exposes_registered_metrics() {
        const METRIC_NAME: &str = "bitmagnet_common_metrics_exposure_test_gauge";

        let _env_lock = ENV_LOCK.lock().expect("metrics env lock is not poisoned");
        let _restore = MetricsAddrRestore::set("127.0.0.1:0");
        let gauge = register_int_gauge(METRIC_NAME, "Metrics exposure test gauge.");
        gauge.set(37);

        test_runtime().block_on(async {
            let (handle, addr) = maybe_spawn_metrics_server()
                .await
                .expect("ephemeral metrics listener binds")
                .expect("configured metrics listener is enabled");
            let mut stream = tokio::net::TcpStream::connect(addr)
                .await
                .expect("metrics listener accepts TCP connections");
            stream
                .write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                .await
                .expect("metrics request writes");

            let mut response = Vec::new();
            stream
                .read_to_end(&mut response)
                .await
                .expect("metrics response reads to connection close");
            let response = String::from_utf8(response).expect("HTTP response is valid UTF-8");

            assert!(response.starts_with("HTTP/1.1 200 OK\r\n"));
            assert!(response.contains(&format!("\r\nContent-Type: {PROMETHEUS_CONTENT_TYPE}\r\n")));
            let (_, body) = response
                .split_once("\r\n\r\n")
                .expect("HTTP response separates headers and body");
            let expected_sample = format!("{METRIC_NAME} 37");
            assert!(body.lines().any(|line| line == expected_sample.as_str()));

            handle.abort();
            let error = handle.await.expect_err("aborted metrics server stops");
            assert!(error.is_cancelled());
        });
    }

    #[test]
    fn async_metrics_are_fresh_per_scrape_and_skipped_for_404() {
        const METRIC_NAME: &str = "bitmagnet_common_metrics_async_test_gauge";

        let _env_lock = ENV_LOCK.lock().expect("metrics env lock is not poisoned");
        let _restore = MetricsAddrRestore::set("127.0.0.1:0");
        let calls = Arc::new(AtomicI64::new(0));

        test_runtime().block_on(async {
            let gather_calls = Arc::clone(&calls);
            let (handle, addr) = maybe_spawn_metrics_server_with_async_gatherer(move || {
                let gather_calls = Arc::clone(&gather_calls);
                async move {
                    let value = gather_calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let gauge = prometheus::Gauge::new(METRIC_NAME, "Async test gauge.")
                        .expect("valid async test gauge");
                    gauge.set(value as f64);
                    Ok::<_, &'static str>(gauge.collect())
                }
            })
            .await
            .expect("ephemeral async metrics listener binds")
            .expect("configured async metrics listener is enabled");

            let not_found = request(addr, "/nope").await;
            assert!(not_found.starts_with("HTTP/1.1 404 Not Found\r\n"));
            assert_eq!(calls.load(Ordering::SeqCst), 0);

            let first = request(addr, "/metrics").await;
            assert!(first.lines().any(|line| line == format!("{METRIC_NAME} 1")));
            let second = request(addr, "/metrics").await;
            assert!(second
                .lines()
                .any(|line| line == format!("{METRIC_NAME} 2")));
            assert_eq!(calls.load(Ordering::SeqCst), 2);

            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        });
    }

    #[test]
    fn async_metrics_failure_omits_only_async_families() {
        const BASE_NAME: &str = "bitmagnet_common_metrics_async_failure_base";
        const OMITTED_NAME: &str = "bitmagnet_common_metrics_async_failure_omitted";

        let _env_lock = ENV_LOCK.lock().expect("metrics env lock is not poisoned");
        let _restore = MetricsAddrRestore::set("127.0.0.1:0");
        register_int_gauge(BASE_NAME, "Async failure base gauge.").set(5);

        test_runtime().block_on(async {
            let (handle, addr) = maybe_spawn_metrics_server_with_async_gatherer(|| async {
                Err::<Vec<prometheus::proto::MetricFamily>, _>("database unavailable")
            })
            .await
            .expect("ephemeral failing metrics listener binds")
            .expect("configured failing metrics listener is enabled");

            let response = request(addr, "/metrics").await;
            assert!(response.starts_with("HTTP/1.1 200 OK\r\n"));
            assert!(response
                .lines()
                .any(|line| line == format!("{BASE_NAME} 5")));
            assert!(!response.contains(OMITTED_NAME));

            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        });
    }

    /// Opting in serves the check at `/livez`, 200 or 503 with its body, beside
    /// the unchanged metrics; any other path is still 404.
    #[test]
    fn the_liveness_check_is_served_beside_the_metrics() {
        const METRIC_NAME: &str = "bitmagnet_common_metrics_liveness_test_gauge";

        let _env_lock = ENV_LOCK.lock().expect("metrics env lock is not poisoned");
        let _restore = MetricsAddrRestore::set("127.0.0.1:0");
        register_int_gauge(METRIC_NAME, "Liveness listener test gauge.").set(3);
        let live = Arc::new(AtomicBool::new(true));

        test_runtime().block_on(async {
            let check = Arc::clone(&live);
            let (handle, addr) = maybe_spawn_metrics_server_with_liveness(move || {
                if check.load(Ordering::SeqCst) {
                    Ok("ok: idle\n".to_owned())
                } else {
                    Err("stale: job overdue by 5s\n".to_owned())
                }
            })
            .await
            .expect("ephemeral liveness listener binds")
            .expect("configured liveness listener is enabled");

            let ok = request(addr, LIVENESS_PATH).await;
            assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
            assert!(ok.contains(&format!("\r\nContent-Type: {LIVENESS_CONTENT_TYPE}\r\n")));
            assert!(ok.contains("\r\nContent-Length: 9\r\n"), "{ok}");
            assert!(ok.ends_with("\r\n\r\nok: idle\n"), "{ok}");

            live.store(false, Ordering::SeqCst);
            let stale = request(addr, LIVENESS_PATH).await;
            assert!(
                stale.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
                "{stale}"
            );
            assert!(
                stale.ends_with("\r\n\r\nstale: job overdue by 5s\n"),
                "{stale}"
            );

            // The metrics answer as before, whatever the check says.
            let metrics = request(addr, "/metrics").await;
            assert!(metrics.starts_with("HTTP/1.1 200 OK\r\n"));
            assert!(metrics
                .lines()
                .any(|line| line == format!("{METRIC_NAME} 3")));
            for other in ["/livez/", "/livez?verbose", "/healthz"] {
                let response = request(addr, other).await;
                assert!(
                    response.starts_with("HTTP/1.1 404 Not Found\r\n"),
                    "{other}: {response}"
                );
            }

            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        });
    }

    /// A listener that did not opt in answers `/livez` 404, as before.
    #[test]
    fn the_liveness_path_is_not_found_without_a_check() {
        let _env_lock = ENV_LOCK.lock().expect("metrics env lock is not poisoned");
        let _restore = MetricsAddrRestore::set("127.0.0.1:0");

        test_runtime().block_on(async {
            let (handle, addr) = maybe_spawn_metrics_server()
                .await
                .expect("ephemeral metrics listener binds")
                .expect("configured metrics listener is enabled");
            let response = request(addr, LIVENESS_PATH).await;
            assert!(
                response.starts_with("HTTP/1.1 404 Not Found\r\n"),
                "{response}"
            );
            assert!(response.contains(&format!("\r\nContent-Type: {PROMETHEUS_CONTENT_TYPE}\r\n")));
            assert!(response.ends_with("\r\n\r\n"), "{response}");

            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        });
    }

    /// A client that connects and never sends its request holds up only its
    /// own connection, and only for the read timeout: the check still answers
    /// at once beside it.
    #[test]
    fn a_silent_connection_does_not_hold_up_the_liveness_check() {
        let _env_lock = ENV_LOCK.lock().expect("metrics env lock is not poisoned");
        let _restore = MetricsAddrRestore::set("127.0.0.1:0");

        test_runtime().block_on(async {
            let (handle, addr) =
                maybe_spawn_metrics_server_with_liveness(|| Ok("ok: idle\n".to_owned()))
                    .await
                    .expect("ephemeral liveness listener binds")
                    .expect("configured liveness listener is enabled");
            // Connected first, so accepted first.
            let mut silent = tokio::net::TcpStream::connect(addr)
                .await
                .expect("metrics listener accepts TCP connections");

            let ok = tokio::time::timeout(Duration::from_secs(1), request(addr, LIVENESS_PATH))
                .await
                .expect("the check answers within 1 s beside a silent connection");
            assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
            assert!(ok.ends_with("\r\n\r\nok: idle\n"), "{ok}");

            let mut response = Vec::new();
            tokio::time::timeout(
                TIMEOUTS.read + Duration::from_secs(1),
                silent.read_to_end(&mut response),
            )
            .await
            .expect("the listener closes a silent connection after the read timeout")
            .expect("the close reads as the end of the stream");
            assert!(response.is_empty(), "{response:?}");

            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        });
    }

    #[test]
    fn computed_counters_are_fresh_for_each_scrape_and_never_add_up() {
        let scrapes = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&scrapes);
        super::register_computed_counters(
            "bitmagnet_common_computed_counters_test_total",
            "Computed counters test.",
            ["outcome"],
            move || {
                let scrape = counted.fetch_add(1, Ordering::Relaxed);
                [(["good"], 10 + scrape), (["bad"], 0)]
            },
        );
        for _ in 0..3 {
            // Other tests of this process may scrape the same registry in the meantime.
            let first = 10 + scrapes.load(Ordering::Relaxed);
            let text = gather_text();
            let next = 10 + scrapes.load(Ordering::Relaxed);
            let found = text
                .lines()
                .filter(|line| line.starts_with("bitmagnet_common_computed_counters_test_total"))
                .collect::<Vec<_>>();
            let shows = |good| {
                found
                    == [
                        "bitmagnet_common_computed_counters_test_total{outcome=\"bad\"} 0"
                            .to_owned(),
                        format!(
                            "bitmagnet_common_computed_counters_test_total{{outcome=\"good\"}} {good}"
                        ),
                    ]
            };
            assert!((first..next).any(shows), "{first}..{next}: {found:?}");
        }
    }

    /// A connection that sends nothing within the read timeout is closed
    /// unanswered.
    #[test]
    fn a_silent_connection_is_closed_after_the_read_timeout() {
        let read_timeout = Duration::from_millis(100);

        test_runtime().block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("ephemeral listener binds");
            let addr = listener
                .local_addr()
                .expect("bound listener has an address");
            let handle = spawn_metrics_listener(
                listener,
                || async { Ok::<_, std::convert::Infallible>(Vec::new()) },
                None,
                Timeouts {
                    read: read_timeout,
                    ..TIMEOUTS
                },
            );
            let started = tokio::time::Instant::now();
            let mut silent = tokio::net::TcpStream::connect(addr)
                .await
                .expect("metrics listener accepts TCP connections");

            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(2), silent.read_to_end(&mut response))
                .await
                .expect("the listener closes a silent connection")
                .expect("the close reads as the end of the stream");
            assert!(response.is_empty(), "{response:?}");
            assert!(started.elapsed() >= read_timeout);

            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        });
    }

    /// For a while the process has no file descriptor for a connection. The
    /// listener warns once, and answers as soon as there is one again.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_listener_outlasts_a_shortage_of_file_descriptors() {
        use std::io::Write as _;

        const NAME: &str = "metrics::tests::the_listener_outlasts_a_shortage_of_file_descriptors";
        let Some(log) = crate::shortage::with_few_descriptors(NAME, || async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("ephemeral listener binds");
            let addr = listener
                .local_addr()
                .expect("bound listener has an address");
            let _server = spawn_metrics_listener(
                listener,
                || async { Ok::<_, std::convert::Infallible>(Vec::new()) },
                None,
                TIMEOUTS,
            );
            // Without an `await`, so the listener has not run yet. The kernel
            // keeps the connection for it.
            let mut client = std::net::TcpStream::connect(addr).expect("the kernel connects");
            client
                .write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n")
                .expect("the kernel takes the request");
            let hoard = crate::shortage::all_descriptors();
            tokio::time::sleep(Duration::from_secs(1)).await;
            drop(hoard);

            client
                .set_nonblocking(true)
                .expect("the client has no blocking mode");
            let mut client = tokio::net::TcpStream::from_std(client).expect("tokio takes it");
            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(10), client.read_to_end(&mut response))
                .await
                .expect("the listener answers when it can again")
                .expect("the response reads to its end");
            assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
        }) else {
            return;
        };
        assert_eq!(log.matches("failed to accept").count(), 1);
    }

    /// Overlapping scrapes run the gatherer one at a time, and the check
    /// answers while a gather is blocked.
    #[test]
    fn scrapes_gather_one_at_a_time_and_the_check_answers_meanwhile() {
        struct Gathers {
            calls: AtomicI64,
            running: AtomicI64,
            most: AtomicI64,
            started: tokio::sync::Notify,
            release: tokio::sync::Semaphore,
        }

        test_runtime().block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("ephemeral listener binds");
            let addr = listener
                .local_addr()
                .expect("bound listener has an address");
            let gathers = Arc::new(Gathers {
                calls: AtomicI64::new(0),
                running: AtomicI64::new(0),
                most: AtomicI64::new(0),
                started: tokio::sync::Notify::new(),
                release: tokio::sync::Semaphore::new(0),
            });
            let state = Arc::clone(&gathers);
            let handle = spawn_metrics_listener(
                listener,
                move || {
                    let state = Arc::clone(&state);
                    async move {
                        state.calls.fetch_add(1, Ordering::SeqCst);
                        let running = state.running.fetch_add(1, Ordering::SeqCst) + 1;
                        state.most.fetch_max(running, Ordering::SeqCst);
                        state.started.notify_one();
                        state
                            .release
                            .acquire()
                            .await
                            .expect("the release semaphore stays open")
                            .forget();
                        state.running.fetch_sub(1, Ordering::SeqCst);
                        Ok::<_, std::convert::Infallible>(Vec::new())
                    }
                },
                Some(Arc::new(|| Ok("ok: idle\n".to_owned()))),
                TIMEOUTS,
            );

            let first = tokio::spawn(request(addr, "/metrics"));
            gathers.started.notified().await;
            let second = tokio::spawn(request(addr, "/metrics"));
            let ok = tokio::time::timeout(Duration::from_secs(1), request(addr, LIVENESS_PATH))
                .await
                .expect("the check answers within 1 s while a gather is blocked");
            assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
            assert!(ok.ends_with("\r\n\r\nok: idle\n"), "{ok}");
            // The second scrape waits for the first one's gather.
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(gathers.calls.load(Ordering::SeqCst), 1);

            gathers.release.add_permits(1);
            gathers.started.notified().await;
            gathers.release.add_permits(1);
            for scrape in [first, second] {
                let response = scrape.await.expect("the scrape completes");
                assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
            }
            assert_eq!(gathers.calls.load(Ordering::SeqCst), 2);
            assert_eq!(gathers.most.load(Ordering::SeqCst), 1);

            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        });
    }

    /// Scrapes behind a gather that never ends each answer within their
    /// gather timeout, with the process registry alone, and the check
    /// answers meanwhile.
    #[test]
    fn scrapes_behind_a_gather_that_never_ends_answer_within_the_gather_timeout() {
        const METRIC_NAME: &str = "bitmagnet_common_metrics_gather_timeout_test_gauge";

        register_int_gauge(METRIC_NAME, "Gather timeout test gauge.").set(13);
        test_runtime().block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("ephemeral listener binds");
            let addr = listener
                .local_addr()
                .expect("bound listener has an address");
            let started = Arc::new(tokio::sync::Notify::new());
            let gathers = Arc::clone(&started);
            let handle = spawn_metrics_listener(
                listener,
                move || {
                    let started = Arc::clone(&gathers);
                    async move {
                        started.notify_one();
                        std::future::pending::<
                            Result<Vec<prometheus::proto::MetricFamily>, std::convert::Infallible>,
                        >()
                        .await
                    }
                },
                Some(Arc::new(|| Ok("ok: idle\n".to_owned()))),
                Timeouts {
                    gather: Duration::from_millis(200),
                    ..TIMEOUTS
                },
            );

            let first = tokio::spawn(request(addr, "/metrics"));
            started.notified().await;
            // Eight more queue behind it. Each waits within its own bound, so
            // the last answers as soon as the first.
            let queued = tokio::time::Instant::now();
            let scrapes: Vec<_> = (0..8)
                .map(|_| tokio::spawn(request(addr, "/metrics")))
                .collect();
            let ok = tokio::time::timeout(Duration::from_secs(1), request(addr, LIVENESS_PATH))
                .await
                .expect("the check answers within 1 s while a gather never ends");
            assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
            assert!(ok.ends_with("\r\n\r\nok: idle\n"), "{ok}");
            for scrape in std::iter::once(first).chain(scrapes) {
                let response = tokio::time::timeout_at(queued + Duration::from_secs(1), scrape)
                    .await
                    .expect("every scrape answers within 1 s, five gather timeouts")
                    .expect("the scrape completes");
                assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
                assert!(
                    response
                        .lines()
                        .any(|line| line == format!("{METRIC_NAME} 13")),
                    "{response}"
                );
            }

            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        });
    }

    /// The listener's own bound: a scrape whose gather never ends answers
    /// after 5 s, inside Prometheus' default 10 s scrape timeout, with the
    /// process registry alone.
    #[test]
    fn a_scrape_whose_gather_never_ends_answers_after_5_s() {
        const METRIC_NAME: &str = "bitmagnet_common_metrics_gather_bound_test_gauge";

        let _env_lock = ENV_LOCK.lock().expect("metrics env lock is not poisoned");
        let _restore = MetricsAddrRestore::set("127.0.0.1:0");
        register_int_gauge(METRIC_NAME, "Gather bound test gauge.").set(17);

        test_runtime().block_on(async {
            let (handle, addr) = maybe_spawn_metrics_server_with_async_gatherer(|| {
                std::future::pending::<
                    Result<Vec<prometheus::proto::MetricFamily>, std::convert::Infallible>,
                >()
            })
            .await
            .expect("ephemeral metrics listener binds")
            .expect("configured metrics listener is enabled");

            let started = tokio::time::Instant::now();
            let response = tokio::time::timeout(Duration::from_secs(6), request(addr, "/metrics"))
                .await
                .expect("the scrape answers within 6 s");
            let elapsed = started.elapsed();
            assert!(elapsed >= Duration::from_secs(5), "{elapsed:?}");
            assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
            assert!(response
                .lines()
                .any(|line| line == format!("{METRIC_NAME} 17")));

            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        });
    }

    /// An answer the client does not take within the write timeout is
    /// abandoned, with an error the listener logs.
    #[test]
    fn an_answer_not_taken_within_the_write_timeout_is_abandoned() {
        test_runtime().block_on(async {
            // 64 bytes of buffer, and a client that never reads.
            let (mut client, server) = tokio::io::duplex(64);
            client
                .write_all(b"GET /livez HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .expect("the request fits the buffer");
            let served = Served {
                gatherer: || async { Ok::<_, std::convert::Infallible>(Vec::new()) },
                gathering: tokio::sync::Mutex::new(()),
                liveness: Some(Arc::new(|| Ok("ok: idle\n".repeat(512)))),
                timeouts: Timeouts {
                    write: Duration::from_millis(100),
                    ..TIMEOUTS
                },
            };

            let started = tokio::time::Instant::now();
            let error = tokio::time::timeout(
                Duration::from_secs(2),
                serve_metrics_connection(server, &served),
            )
            .await
            .expect("the answer is abandoned within the write timeout")
            .expect_err("an answer the client never takes is not written");
            assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
            assert_eq!(error.to_string(), "answer not taken within 100ms");
            assert!(started.elapsed() >= Duration::from_millis(100));
            drop(client);
        });
    }

    #[test]
    fn gather_text_contains_registered_metric() {
        const METRIC_NAME: &str = "bitmagnet_common_metrics_gather_test_gauge";

        let gauge = register_int_gauge(METRIC_NAME, "Metrics gathering test gauge.");
        gauge.set(11);

        let text = gather_text();
        assert!(!text.is_empty());
        assert!(text.contains(METRIC_NAME));
    }

    #[test]
    fn gauges_that_add_up_do_so_in_every_scrape() {
        // The stage changes between any two readings.
        let readings = AtomicU64::new(0);
        let free = GaugeOf {
            name: "bitmagnet_common_free_test_places",
            help: "Free places.",
            value: |places: &(f64, f64)| places.0,
        };
        let taken = GaugeOf {
            name: "bitmagnet_common_taken_test_places",
            help: "The others.",
            value: |places: &(f64, f64)| places.1,
        };
        register_computed_gauges(vec![free, taken], "stage", move || {
            let places = match readings.fetch_add(1, Ordering::Relaxed) % 2 {
                0 => (3.0, 1.0),
                _ => (1.0, 3.0),
            };
            [("one", places)]
        });
        for _ in 0..4 {
            let text = gather_text();
            let value = |name: &str| -> f64 {
                let mut lines = text.lines();
                let line = lines.find_map(|line| line.strip_prefix(name));
                line.and_then(|line| line.strip_prefix("{stage=\"one\"} "))
                    .and_then(|value| value.parse().ok())
                    .unwrap_or_else(|| panic!("no {name} in {text}"))
            };
            let free = value("bitmagnet_common_free_test_places");
            let taken = value("bitmagnet_common_taken_test_places");
            assert!((free + taken - 4.0).abs() < 0.1, "{free} and {taken}");
        }
    }

    #[test]
    fn computed_gauge_reads_shared_state_at_gather_time() {
        const METRIC_NAME: &str = "bitmagnet_common_metrics_computed_test_gauge";

        let value = Arc::new(AtomicI64::new(7));
        let shared_value = value.clone();
        register_computed_gauge(METRIC_NAME, "Computed metrics test gauge.", move || {
            shared_value.load(Ordering::Relaxed) as f64
        });

        let first = gather_text();
        assert!(first.lines().any(|line| line == format!("{METRIC_NAME} 7")));

        value.store(19, Ordering::Relaxed);
        let second = gather_text();
        assert!(second
            .lines()
            .any(|line| line == format!("{METRIC_NAME} 19")));
    }

    #[test]
    fn response_builder_sets_matching_content_length() {
        let response = build_http_response("HTTP/1.1 200 OK", PROMETHEUS_CONTENT_TYPE, b"hello");
        let response = String::from_utf8(response).expect("sample response is valid UTF-8");

        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(response.contains("\r\nContent-Length: 5\r\n"));
        assert!(response.ends_with("\r\n\r\nhello"));
    }
}
