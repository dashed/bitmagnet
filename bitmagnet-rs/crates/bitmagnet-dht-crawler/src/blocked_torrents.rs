//! The blocked torrents of [`bitmagnet_blocking`], as the crawler's stages see them.

use async_trait::async_trait;
use bitmagnet_blocking::{blocked, delete_and_block, Doomed};
use bitmagnet_db::{PgPool, Reader};
use bitmagnet_dht::Id20;
use bitmagnet_model::InfoHash;

use tokio::time::{Duration, Instant};

use crate::questions::ANSWER_WITHIN;
use crate::{
    DhtInfoHashBlockFilter, DhtInfoHashBlocker, DhtLookupError, RequestMetaInfoCollaboratorError,
};

/// Asks the database each time, so it knows what another process has just blocked,
/// and a block is committed when the call returns.
#[derive(Clone, Debug)]
pub struct PgBlockedTorrents {
    pool: PgPool,
    answer_within: Duration,
}

impl PgBlockedTorrents {
    #[must_use]
    pub const fn new(pool: PgPool) -> Self {
        Self {
            pool,
            answer_within: ANSWER_WITHIN,
        }
    }

    /// The database has less time for an answer.
    #[must_use]
    pub fn with_answer_within(self, answer_within: Duration) -> Self {
        Self {
            answer_within,
            ..self
        }
    }
}

#[async_trait]
impl DhtInfoHashBlockFilter for PgBlockedTorrents {
    async fn filter(&self, info_hashes: &[Id20]) -> Result<Vec<Id20>, DhtLookupError> {
        let hashes: Vec<_> = info_hashes.iter().copied().map(info_hash).collect();
        let reader = Reader::until(&self.pool, Instant::now() + self.answer_within);
        // Also while the filter is damaged, nobody can say which hashes are blocked.
        let blocked = blocked(reader, &hashes)
            .await
            .map_err(DhtLookupError::no_answer)?;
        Ok(info_hashes
            .iter()
            .copied()
            .filter(|id| !blocked.contains(&info_hash(*id)))
            .collect())
    }
}

#[async_trait]
impl DhtInfoHashBlocker for PgBlockedTorrents {
    async fn block(&self, id: Id20) -> Result<(), RequestMetaInfoCollaboratorError> {
        Ok(delete_and_block(&self.pool, Doomed::CrawlerBlock(&[info_hash(id)])).await?)
    }
}

fn info_hash(id: Id20) -> InfoHash {
    InfoHash::new(*id.as_bytes())
}
