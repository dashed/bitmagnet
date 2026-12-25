//! What the work shows beside the metrics of the process.

use std::sync::Arc;

use prometheus::proto::MetricFamily;
use tokio::sync::watch;

use crate::task::BoxFuture;

type Gather = Arc<dyn Fn() -> BoxFuture<anyhow::Result<Vec<MetricFamily>>> + Send + Sync>;

/// The metrics server is there before the work's part, and after it.
#[derive(Clone, Default)]
pub(crate) struct Measures(watch::Sender<Option<Gather>>);

impl Measures {
    pub(crate) fn begin(&self, gather: Gather) {
        self.0.send_replace(Some(gather));
    }

    /// Drops what runs. It may use what the program closes next.
    pub(crate) fn end(&self) {
        self.0.send_replace(None);
    }

    pub(crate) fn gather(&self) -> BoxFuture<anyhow::Result<Vec<MetricFamily>>> {
        let mut now = self.0.subscribe();
        let gather = now.borrow_and_update().clone();
        Box::pin(async move {
            let Some(gather) = gather else {
                return Ok(Vec::new());
            };
            tokio::select! {
                biased;
                _ = now.changed() => Ok(Vec::new()),
                families = gather() => families,
            }
        })
    }
}
