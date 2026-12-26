//! The searches that the resolvers find in the context of a request.

use std::sync::Arc;

use bitmagnet_service::Search;

/// The searches of the server, or none.
#[derive(Clone)]
pub struct SearchRuntimeData(Arc<dyn Search>);

impl SearchRuntimeData {
    /// These searches.
    #[must_use]
    pub fn new(search: Arc<dyn Search>) -> Self {
        Self(search)
    }

    /// For a server without any.
    #[must_use]
    pub fn disabled() -> Self {
        struct Nothing;
        impl Search for Nothing {}
        Self(Arc::new(Nothing))
    }

    /// Clone the shared runtime handle for async resolver use.
    #[must_use]
    pub fn shared(&self) -> Arc<dyn Search> {
        Arc::clone(&self.0)
    }
}
