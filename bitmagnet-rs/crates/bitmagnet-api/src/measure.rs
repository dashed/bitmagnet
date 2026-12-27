//! How many requests there were, how each ended, and how long it took.

use std::sync::LazyLock;
use std::time::Instant;

use axum::http::StatusCode;
use axum::response::Response;
use prometheus::{HistogramOpts, HistogramVec};

/// In seconds. A search may take 20.
const BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0,
];

/// The status of a request whose client has gone before there was an answer.
const GONE: &str = "gone";

static REQUESTS: LazyLock<HistogramVec> = LazyLock::new(|| {
    let options = HistogramOpts::new(
        "bitmagnet_api_request_duration_seconds",
        "How long requests to the JSON API took, by their path and the status of the answer.",
    );
    let requests = HistogramVec::new(options.buckets(BUCKETS.to_vec()), &["path", "status"])
        .expect("the names are valid");
    bitmagnet_common::metrics::registry()
        .register(Box::new(requests.clone()))
        .expect("nothing else has this name");
    requests
});

/// One request. It counts when it is over, also if its client has gone.
pub(crate) struct Measured {
    /// Of the endpoint, so that nobody outside can make up another one.
    path: &'static str,
    since: Instant,
    status: Option<StatusCode>,
}

impl Measured {
    pub(crate) fn begins(path: &'static str) -> Self {
        Self {
            path,
            since: Instant::now(),
            status: None,
        }
    }

    pub(crate) fn sent(mut self, status: StatusCode) {
        self.status = Some(status);
    }

    pub(crate) fn ends_with(self, answer: Response) -> Response {
        self.sent(answer.status());
        answer
    }
}

impl Drop for Measured {
    fn drop(&mut self) {
        let status = self.status.as_ref().map_or(GONE, StatusCode::as_str);
        REQUESTS
            .with_label_values(&[self.path, status])
            .observe(self.since.elapsed().as_secs_f64());
    }
}

#[cfg(test)]
mod tests {
    use axum::response::IntoResponse as _;

    use super::*;

    fn count(path: &str, status: &str) -> u64 {
        REQUESTS
            .with_label_values(&[path, status])
            .get_sample_count()
    }

    #[test]
    fn each_request_counts_once_by_how_it_ended() {
        let path = "/api/only-in-this-test";
        let answer = StatusCode::GATEWAY_TIMEOUT.into_response();
        let answer = Measured::begins(path).ends_with(answer);
        assert_eq!(answer.status(), StatusCode::GATEWAY_TIMEOUT);
        drop(Measured::begins(path));
        assert_eq!((count(path, "504"), count(path, "gone")), (1, 1));
        let page = bitmagnet_common::metrics::gather_text();
        let line = "bitmagnet_api_request_duration_seconds_count\
                    {path=\"/api/only-in-this-test\",status=\"gone\"} 1";
        assert!(page.contains(line), "{page}");
    }
}
