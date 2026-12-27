//! The one statement that deletes torrents, and who may ask for it.

use std::collections::BTreeSet;

use bitmagnet_model::InfoHash;
use sqlx::{PgPool, PgTransaction};

use crate::filter::{has_torrent, BlockError, LIMITS_SQL};

/// Here each statement sees what was committed before it. The one that reads the
/// filter must see what others wrote while we waited for its lock.
const BEGIN_SQL: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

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
    /// The crawler has rejected the metadata itself. A second name uses
    /// [`crate::block_other_name`] and carries no authority to delete.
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
    let deleted = statement::delete_in_order(transaction, info_hashes).await?;
    let mut transaction = deleted.block().await?;
    if !info_hashes.is_empty() {
        // Whoever saves one of them from now on waits for the filter, and then sees that it is blocked.
        let is_there = has_torrent(&mut transaction, bytes(info_hashes))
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

/// Only these two operations can run the statement. Neither returns a transaction that can commit.
pub(crate) mod statement {
    use std::collections::BTreeSet;

    use bitmagnet_db::place::{After, Deletions, Place};
    use bitmagnet_db::{BoundedError, Write};
    use bitmagnet_model::InfoHash;
    use sqlx::{PgConnection, PgTransaction};

    use super::bytes;
    use crate::filter::{BlockError, Deleted};

    const DELETE_SQL: &str = "DELETE FROM public.torrents WHERE info_hash = ANY($1::bytea[])";

    pub(super) async fn delete_in_order<'a, 'h>(
        mut transaction: PgTransaction<'a>,
        info_hashes: &'h BTreeSet<InfoHash>,
    ) -> Result<Deleted<(PgTransaction<'a>, &'h BTreeSet<InfoHash>)>, BlockError> {
        // One after the other, since one statement for all would lock them in an order
        // that PostgreSQL chooses. Two of us would then be able to wait for each other.
        for info_hash in info_hashes {
            delete(&mut transaction, std::slice::from_ref(info_hash)).await?;
        }
        Ok(Deleted::new((transaction, info_hashes)))
    }

    /// Whoever has set a limit for the session keeps it.
    const LOCK_LIMIT_SQL: &str = "SELECT pg_catalog.set_config('lock_timeout', '5s', true) \
     WHERE pg_catalog.current_setting('lock_timeout') = '0'";

    /// The caller checks the held rows and sources. Only that selection is deleted, and the same set
    /// must go to the filter before the caller can get its answer or commit.
    pub(crate) async fn delete_held<At: Place, T, U, E>(
        write: Write<At, T>,
        choose: impl AsyncFnOnce(&mut PgConnection, T) -> Result<(BTreeSet<InfoHash>, U), E>,
    ) -> Result<Deleted<Write<Deletions, (BTreeSet<InfoHash>, U)>>, E>
    where
        Deletions: After<At>,
        E: From<BoundedError> + From<BlockError>,
    {
        let deleted = write.step(Deletions, async |mut transaction, held| {
            let (hashes, answer) = choose(&mut transaction, held).await?;
            if !hashes.is_empty() {
                sqlx::query(LOCK_LIMIT_SQL)
                    .execute(&mut *transaction)
                    .await
                    .map_err(BlockError::delete)?;
                delete(&mut transaction, &hashes).await?;
            }
            Ok::<_, E>((hashes, answer))
        });
        Ok(Deleted::new(deleted.await?))
    }

    /// Deletes these torrents. If there are several, the transaction must hold them all.
    ///
    /// Neither caller gives back the transaction until these hashes have been blocked.
    async fn delete<'a>(
        transaction: &mut PgConnection,
        info_hashes: impl IntoIterator<Item = &'a InfoHash>,
    ) -> Result<(), BlockError> {
        sqlx::query(DELETE_SQL)
            .bind(bytes(info_hashes))
            .execute(transaction)
            .await
            .map(drop)
            .map_err(BlockError::delete)
    }
}
