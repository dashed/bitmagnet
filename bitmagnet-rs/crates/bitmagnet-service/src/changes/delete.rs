//! The deletion of torrents.

use std::collections::BTreeMap;

use bitmagnet_blocking::{delete_seen, BlockError, NotDeleted};
use bitmagnet_db::{place::Filter, Write};
use bitmagnet_model::InfoHash;
use chrono::{DateTime, Utc};

use super::{ChangeError, Other, Steps, Stopped};

/// Deletes torrents, and keeps the crawler from bringing them back. The answer is how many it deleted.
///
/// If one of them was deleted and imported again since the user saw it, none is deleted. One that is
/// gone is as good.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteTorrents {
    /// Which torrents, with the time that each was created.
    pub seen: BTreeMap<InfoHash, DateTime<Utc>>,
}

impl Steps for DeleteTorrents {
    type Told = usize;
    type End = Filter;

    async fn take(&self, write: Write) -> Result<Write<Filter, usize>, Stopped> {
        Ok(delete_seen(write, &self.seen).await?)
    }
}

impl From<NotDeleted> for Stopped {
    fn from(error: NotDeleted) -> Self {
        match error {
            NotDeleted::Replaced(torrents) => Self::For(ChangeError::Replaced(torrents)),
            NotDeleted::Busy(_) => Self::By(Other::Scrape),
            NotDeleted::Failed(error) => match error {
                BlockError::Begin(source)
                | BlockError::Hold(source)
                | BlockError::Delete(source)
                | BlockError::Commit(source)
                | BlockError::Locked { source, .. }
                | BlockError::Filter { source, .. } => source.into(),
                BlockError::UnknownCommit(error) => Self::For(ChangeError::Unknown(error)),
                BlockError::TimedOut(_) | BlockError::SavedAgain => {
                    Self::For(ChangeError::TimedOut)
                }
                BlockError::Damaged(error) => sqlx::Error::Decode(error.into()).into(),
            },
        }
    }
}
