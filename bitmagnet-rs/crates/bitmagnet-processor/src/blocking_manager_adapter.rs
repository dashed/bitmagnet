//! Processor projection for the persistent blocking manager.
//!
//! The processor owns its narrow pre-transaction [`BlockingManager`] trait. The
//! concrete persistent manager implements that trait directly so an application
//! can share one manager with the crawler adapter now and with later API and
//! shutdown wiring without another processor-specific wrapper.

use bitmagnet_blocking::{BlockingManager as PersistentBlockingManager, DeleteTarget};
use futures::future::BoxFuture;

use crate::{BlockingManager, BoxError};

impl BlockingManager for PersistentBlockingManager {
    fn block<'a>(&'a self, targets: &'a [DeleteTarget]) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            PersistentBlockingManager::delete(self, targets)
                .await
                .map_err(|error| Box::new(error) as BoxError)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bitmagnet_blocking::{BlockingError, InputVersion};
    use sqlx::postgres::PgPoolOptions;

    use super::*;

    #[tokio::test]
    async fn a_shared_manager_keeps_the_type_of_its_error() {
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(50))
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .unwrap();
        let manager: Arc<dyn BlockingManager> = Arc::new(PersistentBlockingManager::new(pool));
        let target = DeleteTarget {
            info_hash: "1111111111111111111111111111111111111111".parse().unwrap(),
            version: InputVersion::default(),
        };

        let error = manager.block(&[target]).await.unwrap_err();

        assert!(error.downcast::<BlockingError>().is_ok());
    }
}
