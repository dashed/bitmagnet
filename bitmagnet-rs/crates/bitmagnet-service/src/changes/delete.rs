//! The deletion of torrents.

use std::collections::BTreeMap;

use bitmagnet_blocking::{delete_seen, BlockError, DeletedSeen};
use bitmagnet_db::BoundedTransaction;
use bitmagnet_model::InfoHash;
use chrono::{DateTime, Utc};

use super::{Change, ChangeError};

/// Deletes torrents, and keeps the crawler from bringing them back. The answer is how many it deleted.
///
/// If one of them was deleted and imported again since the user saw it, none is deleted. One that is
/// gone is as good.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteTorrents {
    /// Which torrents, with the time that each was created.
    pub seen: BTreeMap<InfoHash, DateTime<Utc>>,
}

impl Change for DeleteTorrents {
    type Answer = usize;

    async fn take(
        &self,
        transaction: BoundedTransaction,
    ) -> Result<BoundedTransaction<usize>, ChangeError> {
        let seen = self.seen.clone();
        transaction
            .work::<DeletedSeen, ChangeError>(move |transaction| {
                Box::pin(async move { Ok(delete_seen(transaction, &seen).await?) })
            })
            .await?
            .check(|deleted| match deleted {
                DeletedSeen::Gone(torrents) => Ok(torrents),
                DeletedSeen::Replaced(torrents) => Err(ChangeError::Replaced(torrents)),
            })
            .await
    }
}

/// `lock_not_available`, for a wait that was too long, and `query_canceled`, for the time limit.
const TOO_LATE: [&str; 2] = ["55P03", "57014"];

impl From<BlockError> for ChangeError {
    fn from(error: BlockError) -> Self {
        let source = match error {
            BlockError::Begin(source)
            | BlockError::Hold(source)
            | BlockError::Delete(source)
            | BlockError::Commit(source)
            | BlockError::Locked { source, .. }
            | BlockError::Filter { source, .. } => source,
            BlockError::Damaged(error) => sqlx::Error::Decode(error.into()),
            BlockError::TimedOut(_) | BlockError::SavedAgain => return Self::TimedOut,
        };
        let code = source.as_database_error().and_then(|error| error.code());
        if code.is_some_and(|code| TOO_LATE.contains(&&*code)) {
            Self::TimedOut
        } else {
            Self::Failed(source)
        }
    }
}
