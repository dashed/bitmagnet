//! Admission and shutdown share the one place that can start a writer.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use futures::FutureExt as _;
use tokio::task::{JoinError, JoinSet};

use super::Notice;

pub(super) struct Owner(Mutex<Option<Open>>);

struct Open {
    writer: JoinSet<()>,
    // A slow reader can retain one bounded answer even after the writer is done.
    reader: Weak<()>,
}

fn joined(result: Result<(), JoinError>) {
    if let Err(error) = result {
        tracing::error!(%error, "an import ended without its verdict");
    }
}

impl Owner {
    pub(super) fn new() -> Self {
        Self(Mutex::new(Some(Open {
            writer: JoinSet::new(),
            reader: Weak::new(),
        })))
    }

    /// The caller holds its place until it takes or drops the final answer.
    pub(super) fn admit(
        &self,
        asked: Notice,
        writer: impl Future<Output = ()> + Send + 'static,
    ) -> Option<Arc<()>> {
        let mut lock = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let open = lock.as_mut()?;
        if let Some(ended) = open.writer.try_join_next() {
            joined(ended);
        }
        if !open.writer.is_empty()
            || open.reader.upgrade().is_some()
            || asked.now_or_never().is_some()
        {
            return None;
        }
        let reader = Arc::new(());
        open.reader = Arc::downgrade(&reader);
        open.writer.spawn(writer);
        Some(reader)
    }

    /// Close admission before waiting. A writer can still be accounting for an accepted group.
    pub(super) async fn drain(&self) {
        let open = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(mut open) = open {
            while let Some(ended) = open.writer.join_next().await {
                joined(ended);
            }
        }
    }
}
