//! The blocked torrents of [`bitmagnet_blocking`], as the crawler's stages see them.

use async_trait::async_trait;
use bitmagnet_blocking::{blocked, delete_and_block, Doomed};
use bitmagnet_db::PgPool;
use bitmagnet_dht::Id20;
use bitmagnet_model::InfoHash;

use crate::{
    DhtInfoHashBlockFilter, DhtInfoHashBlocker, RequestMetaInfoCollaboratorError,
    TriageCollaboratorError,
};

/// Asks the database each time, so it knows what another process has just blocked,
/// and a block is committed when the call returns.
#[derive(Clone, Debug)]
pub struct PgBlockedTorrents {
    pool: PgPool,
}

impl PgBlockedTorrents {
    #[must_use]
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl DhtInfoHashBlockFilter for PgBlockedTorrents {
    async fn filter(&self, info_hashes: &[Id20]) -> Result<Vec<Id20>, TriageCollaboratorError> {
        let mut connection = self.pool.acquire().await?;
        let hashes: Vec<_> = info_hashes.iter().copied().map(info_hash).collect();
        let blocked = blocked(&mut connection, &hashes).await?;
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
        Ok(delete_and_block(&self.pool, Doomed::Banned(&[info_hash(id)])).await?)
    }
}

fn info_hash(id: Id20) -> InfoHash {
    InfoHash::new(*id.as_bytes())
}
