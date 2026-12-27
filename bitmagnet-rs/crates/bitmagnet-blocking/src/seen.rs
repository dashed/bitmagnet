//! Deletes the torrents that a user has seen, and no others.
//!
//! Between the page that the user looks at and the request, somebody may have deleted a torrent and
//! imported it again. A request that is sent twice can meet one like that too. It has the same hash and
//! is another torrent, which shows in the time that it was created.

use std::collections::BTreeMap;

use bitmagnet_db::place::{Deletions, Filter, Torrents};
use bitmagnet_db::{BoundedError, OpenTransaction, Write};
use bitmagnet_model::InfoHash;
use chrono::{DateTime, Utc};
use sqlx::Row as _;

use crate::filter::{block, BlockError};
use crate::versions::{delete_held, lock_sources};

/// Why torrents that a user has seen were not deleted. Nothing was written, for the others neither.
#[derive(Debug, thiserror::Error)]
pub enum NotDeleted {
    /// These are there, and are not the ones that the user saw.
    #[error("{} torrents are not those that were seen", .0.len())]
    Replaced(Vec<InfoHash>),
    /// Somebody is writing a source of these. That doesn't take long, so another try can delete them.
    #[error("a source of {} torrents is being written", .0.len())]
    Busy(Vec<InfoHash>),
    /// PostgreSQL, or the way to it, failed.
    #[error(transparent)]
    Failed(#[from] BlockError),
}

impl From<BoundedError> for NotDeleted {
    fn from(error: BoundedError) -> Self {
        Self::Failed(error.into())
    }
}

/// A time can be infinite in PostgreSQL, and then nobody can have seen it.
const LOCK_AND_COMPARE_SQL: &str = "SELECT t.info_hash, t.created_at = seen.created_at AS is_same \
     FROM public.torrents t \
     JOIN unnest($1::bytea[], $2::timestamptz[]) AS seen(info_hash, created_at) USING (info_hash) \
     ORDER BY t.info_hash FOR UPDATE OF t";

/// Deletes these torrents if each is still the one that was created at its time, and blocks their
/// hashes. Whoever commits gets the number of those that went. The others were gone before, and to
/// block them was for whoever deleted them.
///
/// This waits for whoever writes one of the torrents: a user wants it gone, whatever it is. From then
/// on nobody else can write what hangs on it, but for its sources, for which it does not wait.
///
/// The role needs the rights of a deletion, see [`crate::BlockStep`].
///
/// # Errors
///
/// The transaction is rolled back.
pub async fn delete_seen(
    write: Write,
    seen: &BTreeMap<InfoHash, DateTime<Utc>>,
) -> Result<Write<Filter, usize>, NotDeleted> {
    let held = write.without_a_job(Torrents, async |transaction, ()| {
        lock_and_compare(transaction, seen).await
    });
    let deleted = held
        .await?
        .step(Deletions, async |mut transaction, held: Vec<InfoHash>| {
            let busy = lock_sources(&mut transaction, &held)
                .await
                .map_err(BlockError::Hold)?;
            if !busy.is_empty() {
                return Err(NotDeleted::Busy(busy.into_iter().collect()));
            }
            delete_held(&mut transaction, &held).await?;
            Ok(held)
        });
    let blocked = deleted
        .await?
        .step(Filter, async |transaction, deleted: Vec<InfoHash>| {
            if !deleted.is_empty() {
                block(transaction, &deleted.iter().copied().collect()).await?;
            }
            Ok::<_, NotDeleted>(deleted.len())
        });
    blocked.await
}

/// Locks those of these torrents that are there, if each is the one that was seen.
async fn lock_and_compare(
    mut transaction: OpenTransaction<'_>,
    seen: &BTreeMap<InfoHash, DateTime<Utc>>,
) -> Result<Vec<InfoHash>, NotDeleted> {
    let (hashes, created_at): (Vec<&[u8]>, Vec<_>) = seen
        .iter()
        .map(|(hash, created_at)| (hash.as_slice(), *created_at))
        .unzip();
    let rows = sqlx::query(LOCK_AND_COMPARE_SQL)
        .bind(&hashes)
        .bind(created_at)
        .fetch_all(&mut *transaction)
        .await
        .map_err(BlockError::Hold)?;
    let (mut same, mut replaced) = (Vec::new(), Vec::new());
    for row in rows {
        let hash = InfoHash::from_slice(row.get("info_hash")).expect("a hash that we asked for");
        if row.get("is_same") {
            same.push(hash);
        } else {
            replaced.push(hash);
        }
    }
    if replaced.is_empty() {
        Ok(same)
    } else {
        Err(NotDeleted::Replaced(replaced))
    }
}
