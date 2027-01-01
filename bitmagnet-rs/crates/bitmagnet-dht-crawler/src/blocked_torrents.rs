//! The blocked torrents of [`bitmagnet_blocking`], as the crawler's stages see them.

use async_trait::async_trait;
use bitmagnet_blocking::{block_other_name, blocked, delete_and_block, Doomed};
use bitmagnet_db::{Commit, CommitError, PgPool, Reader, Write};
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

    fn deadline(&self) -> Instant {
        Instant::now() + self.answer_within
    }

    pub(crate) fn reader(&self) -> Reader<'_> {
        Reader::until(&self.pool, self.deadline())
    }
}

#[async_trait]
impl DhtInfoHashBlockFilter for PgBlockedTorrents {
    async fn filter(&self, info_hashes: &[InfoHash]) -> Result<Vec<InfoHash>, DhtLookupError> {
        let hashes: Vec<_> = info_hashes.iter().copied().map(info_hash).collect();
        let reader = Reader::until(&self.pool, self.deadline());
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
    async fn block(&self, id: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError> {
        Ok(delete_and_block(&self.pool, Doomed::CrawlerBlock(&[info_hash(id)])).await?)
    }
}

/// A refusal of a save can warrant a second mark, never a deletion.
#[async_trait]
pub trait DhtOtherNameMarker: Send + Sync {
    /// True if this call added the requested name and committed the change.
    async fn mark_if_absent(
        &self,
        requested: InfoHash,
        other: InfoHash,
    ) -> Result<bool, RequestMetaInfoCollaboratorError>;
}

#[async_trait]
impl DhtOtherNameMarker for PgBlockedTorrents {
    async fn mark_if_absent(
        &self,
        requested: InfoHash,
        other: InfoHash,
    ) -> Result<bool, RequestMetaInfoCollaboratorError> {
        let write = Write::begin(&self.pool, self.deadline()).await?;
        let mark = block_other_name(write, info_hash(requested), info_hash(other)).await?;
        match mark.commit().await {
            Commit::Done(added) => Ok(added),
            Commit::RolledBack(error) => Err(CommitError::RolledBack(error).into()),
            Commit::Unknown(error) => Err(CommitError::Unknown(error).into()),
        }
    }
}

fn info_hash(id: InfoHash) -> InfoHash {
    InfoHash::new(*id.as_bytes())
}
