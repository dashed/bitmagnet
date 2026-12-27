//! The one statement that deletes torrents, and who may ask for it.

use std::collections::BTreeSet;

use bitmagnet_db::OpenTransaction;
use bitmagnet_model::InfoHash;
use sqlx::{PgConnection, PgPool};

use crate::filter::{block, BlockError, LIMITS_SQL};

/// Here each statement sees what was committed before it. The one that reads the
/// filter must see what others wrote while we waited for its lock.
const BEGIN_SQL: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
const DELETE_SQL: &str = "DELETE FROM public.torrents WHERE info_hash = ANY($1::bytea[])";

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
pub async fn delete_and_block(pool: &PgPool, doomed: Doomed<'_>) -> Result<(), BlockError> {
    let info_hashes = doomed.info_hashes();
    let mut transaction = pool
        .begin_with(BEGIN_SQL)
        .await
        .map_err(BlockError::Begin)?;
    sqlx::query(LIMITS_SQL)
        .execute(&mut *transaction)
        .await
        .map_err(BlockError::Begin)?;
    // One after the other, since one statement for all would lock them in an order
    // that PostgreSQL chooses. Two of us would then be able to wait for each other.
    for info_hash in &info_hashes {
        delete(&mut transaction, std::slice::from_ref(info_hash)).await?;
    }
    if !info_hashes.is_empty() {
        block(OpenTransaction::from(&mut transaction), &info_hashes).await?;
    }
    transaction.commit().await.map_err(BlockError::Commit)
}

/// Deletes these torrents. If there are several, the transaction must hold them all.
///
/// Its callers block the hashes before committing the same transaction.
pub(crate) async fn delete(
    transaction: &mut PgConnection,
    info_hashes: &[InfoHash],
) -> Result<(), BlockError> {
    let info_hashes: Vec<_> = info_hashes.iter().map(InfoHash::as_slice).collect();
    sqlx::query(DELETE_SQL)
        .bind(info_hashes)
        .execute(transaction)
        .await
        .map(drop)
        .map_err(BlockError::delete)
}
