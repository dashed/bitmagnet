//! Deletes the torrents that a user has seen, and no others.
//!
//! Between the page that the user looks at and the request, somebody may have deleted a torrent and
//! imported it again. A request that is sent twice can meet one like that too. It has the same hash and
//! is another torrent, which shows in the time that it was created.

use std::collections::BTreeMap;

use bitmagnet_db::OpenTransaction;
use bitmagnet_model::InfoHash;
use chrono::{DateTime, Utc};
use sqlx::Row as _;

use crate::filter::{block, BlockError, DELETE_SQL};

/// What became of torrents that a user has seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeletedSeen {
    /// None of those that the user saw is there any more. This many went with this transaction, and their hashes
    /// are blocked. The others were gone before, and that was for whoever deleted them.
    Gone(usize),
    /// These are there, and are not the ones that the user saw. Nothing was written, for the others
    /// neither.
    Replaced(Vec<InfoHash>),
}

/// The torrent comes last, as in [`crate::UnchangedTorrents`]. This waits for whoever writes one: a
/// user wants it gone, whatever it is.
const LOCK_SQL: [&str; 2] = [
    "SELECT FROM public.torrent_contents WHERE info_hash = ANY($1::bytea[]) \
     ORDER BY info_hash, id FOR UPDATE",
    "SELECT FROM public.torrent_hints WHERE info_hash = ANY($1::bytea[]) \
     ORDER BY info_hash FOR UPDATE",
];
/// A time can be infinite in PostgreSQL, and then nobody can have seen it.
const LOCK_AND_COMPARE_SQL: &str = "SELECT t.info_hash, t.created_at = seen.created_at AS is_same \
     FROM public.torrents t \
     JOIN unnest($1::bytea[], $2::timestamptz[]) AS seen(info_hash, created_at) USING (info_hash) \
     ORDER BY t.info_hash FOR UPDATE OF t";

/// Deletes these torrents if each is still the one that was created at its time, and blocks their
/// hashes. It is the last step of `transaction`: whoever has that only commits it, or rolls it back if
/// a torrent was replaced.
///
/// The transaction must be `READ COMMITTED`. The role needs the rights of a deletion, see
/// [`crate::BlockStep`].
///
/// # Errors
///
/// Nothing may be committed after one.
pub async fn delete_seen(
    mut transaction: OpenTransaction<'_>,
    seen: &BTreeMap<InfoHash, DateTime<Utc>>,
) -> Result<DeletedSeen, BlockError> {
    let (hashes, created_at): (Vec<&[u8]>, Vec<_>) = seen
        .iter()
        .map(|(hash, created_at)| (hash.as_slice(), *created_at))
        .unzip();
    for lock in LOCK_SQL {
        sqlx::query(lock)
            .bind(&hashes)
            .execute(&mut *transaction)
            .await
            .map_err(BlockError::delete)?;
    }
    let rows = sqlx::query(LOCK_AND_COMPARE_SQL)
        .bind(&hashes)
        .bind(created_at)
        .fetch_all(&mut *transaction)
        .await
        .map_err(BlockError::delete)?;
    let mut same = Vec::new();
    let mut replaced = Vec::new();
    for row in rows {
        let hash = InfoHash::from_slice(row.get("info_hash")).expect("a hash that we asked for");
        if row.get("is_same") {
            same.push(hash);
        } else {
            replaced.push(hash);
        }
    }
    if !replaced.is_empty() {
        return Ok(DeletedSeen::Replaced(replaced));
    }
    // Only what is locked. Another one with the same hash can be there since.
    for hash in &same {
        sqlx::query(DELETE_SQL)
            .bind(hash.as_slice())
            .execute(&mut *transaction)
            .await
            .map_err(BlockError::delete)?;
    }
    let gone = same.len();
    if gone > 0 {
        block(transaction, &same.into_iter().collect()).await?;
    }
    Ok(DeletedSeen::Gone(gone))
}
