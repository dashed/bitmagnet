//! The one statement that deletes torrents, and who may ask for it.

use std::collections::BTreeSet;

use bitmagnet_db::OpenTransaction;
use bitmagnet_model::InfoHash;
use sqlx::{PgConnection, PgPool, PgTransaction};

use crate::filter::{block, BlockError, LIMITS_SQL};

/// Here each statement sees what was committed before it. The one that reads the
/// filter must see what others wrote while we waited for its lock.
const BEGIN_SQL: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
const DELETE_SQL: &str = "DELETE FROM public.torrents WHERE info_hash = ANY($1::bytea[])";
/// One that this transaction has not deleted: nobody had committed it at that time.
const IS_THERE_SQL: &str =
    "SELECT EXISTS (SELECT FROM public.torrents WHERE info_hash = ANY($1::bytea[]))";

/// How often a deletion may begin. It begins anew if somebody has saved one of its torrents meanwhile, and
/// then it finds that one. So it takes a new one each time to get further than the second.
const ROUNDS: usize = 4;

/// A direct request to block hashes and remove any matching torrents.
///
/// A classifier's decision is not among these. It is about what the classifier has read, so it
/// needs the version of that, and [`UnchangedTorrents`](crate::UnchangedTorrents) asks for it. Hashes
/// alone don't compile:
///
/// ```compile_fail,E0308
/// # async fn wrong(pool: &sqlx::PgPool, classified: &[bitmagnet_model::InfoHash]) {
/// let _ = bitmagnet_blocking::delete_and_block(pool, classified).await;
/// # }
/// ```
#[derive(Clone, Copy, Debug)]
pub enum Doomed<'a> {
    /// A user has named these hashes.
    AskedFor(&'a [InfoHash]),
    /// The crawler has requested a block. This covers both a metadata decision
    /// and a second hash of a torrent the crawler has already filtered out.
    CrawlerBlock(&'a [InfoHash]),
}

impl Doomed<'_> {
    /// Each once, and sorted.
    fn info_hashes(self) -> BTreeSet<InfoHash> {
        let (Self::AskedFor(info_hashes) | Self::CrawlerBlock(info_hashes)) = self;
        info_hashes.iter().copied().collect()
    }
}

/// Deletes these torrents, if they are there, and blocks their hashes. All of it is committed at
/// once.
///
/// `DELETE` doesn't see a torrent that somebody has written and not committed. So once nobody can save
/// one of them any more, this looks whether there is one, and starts anew if there is.
pub async fn delete_and_block(pool: &PgPool, doomed: Doomed<'_>) -> Result<(), BlockError> {
    let info_hashes = doomed.info_hashes();
    for _ in 0..ROUNDS {
        let transaction = pool
            .begin_with(BEGIN_SQL)
            .await
            .map_err(BlockError::Begin)?;
        if delete_and_block_what_is_there(transaction, &info_hashes).await? {
            return Ok(());
        }
    }
    Err(BlockError::SavedAgain)
}

/// `false` if one of the torrents was saved meanwhile. Then nothing is deleted or blocked.
async fn delete_and_block_what_is_there(
    mut transaction: PgTransaction<'_>,
    info_hashes: &BTreeSet<InfoHash>,
) -> Result<bool, BlockError> {
    sqlx::query(LIMITS_SQL)
        .execute(&mut *transaction)
        .await
        .map_err(BlockError::Begin)?;
    // One after the other, since one statement for all would lock them in an order
    // that PostgreSQL chooses. Two of us would then be able to wait for each other.
    for info_hash in info_hashes {
        delete(&mut transaction, std::slice::from_ref(info_hash)).await?;
    }
    if !info_hashes.is_empty() {
        block(OpenTransaction::from(&mut transaction), info_hashes).await?;
        // Whoever saves one of them from now on waits for the filter, and then sees that it is blocked.
        let is_there: bool = sqlx::query_scalar(IS_THERE_SQL)
            .bind(bytes(info_hashes))
            .fetch_one(&mut *transaction)
            .await
            .map_err(BlockError::delete)?;
        if is_there {
            transaction.rollback().await.map_err(BlockError::Begin)?;
            return Ok(false);
        }
    }
    transaction.commit().await.map_err(BlockError::Commit)?;
    Ok(true)
}

fn bytes<'a>(info_hashes: impl IntoIterator<Item = &'a InfoHash>) -> Vec<&'a [u8]> {
    info_hashes.into_iter().map(InfoHash::as_slice).collect()
}

/// Deletes these torrents. If there are several, the transaction must hold them all.
///
/// Its callers block the hashes before committing the same transaction.
pub(crate) async fn delete(
    transaction: &mut PgConnection,
    info_hashes: &[InfoHash],
) -> Result<(), BlockError> {
    sqlx::query(DELETE_SQL)
        .bind(bytes(info_hashes))
        .execute(transaction)
        .await
        .map(drop)
        .map_err(BlockError::delete)
}
