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

    /// Tells what runs to end, as it may use what the program closes next. This doesn't wait until it
    /// has let go of that. A pool that is closed waits itself for the connections that are in use.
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_end_drops_what_is_being_gathered() {
        let measures = Measures::default();
        assert!(measures.gather().await.unwrap().is_empty(), "nothing yet");
        let used = Arc::new(());
        let uses = Arc::clone(&used);
        measures.begin(Arc::new(move || {
            let used = Arc::clone(&uses);
            Box::pin(async move {
                let _used = used;
                std::future::pending().await
            })
        }));
        let page = tokio::spawn(measures.gather());
        while Arc::strong_count(&used) < 3 {
            tokio::task::yield_now().await;
        }
        measures.end();
        let page = tokio::time::timeout(Duration::from_secs(1), page).await;
        let page = page.expect("nobody waits for it any more");
        assert!(page.unwrap().unwrap().is_empty());
        assert_eq!(Arc::strong_count(&used), 1);
    }
}
