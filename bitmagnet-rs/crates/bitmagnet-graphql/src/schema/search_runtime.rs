//! The searches that the resolvers find in the context of a request.

use std::sync::Arc;

use async_trait::async_trait;
use bitmagnet_service::files::SearchRuntime;
use bitmagnet_service::{Error, Result, TorrentAnswer, TorrentQuery, TorrentSearch};

/// Cloneable async-graphql data wrapper around the runtime trait object.
#[derive(Clone)]
pub struct SearchRuntimeData(Arc<dyn SearchRuntime>);

impl SearchRuntimeData {
    /// Wrap a composed search runtime.
    #[must_use]
    pub fn new(runtime: Arc<dyn SearchRuntime>) -> Self {
        Self(runtime)
    }

    /// Safe dark default used by schemas without the final composition root.
    #[must_use]
    pub fn disabled() -> Self {
        Self(Arc::new(DisabledSearchRuntime))
    }

    /// Clone the shared runtime handle for async resolver use.
    #[must_use]
    pub fn shared(&self) -> Arc<dyn SearchRuntime> {
        Arc::clone(&self.0)
    }
}

struct DisabledSearchRuntime;

#[async_trait]
impl TorrentSearch for DisabledSearchRuntime {
    async fn search(&self, _query: TorrentQuery) -> Result<TorrentAnswer> {
        Err(Error::NotConfigured("torrent search"))
    }
}

impl SearchRuntime for DisabledSearchRuntime {}
