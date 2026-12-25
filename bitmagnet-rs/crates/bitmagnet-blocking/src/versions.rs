//! Writes what was worked out for a torrent only as long as the torrent is still
//! what was read.
//!
//! A torrent is classified from rows that were read earlier: the answers of TMDB
//! take a while. By then someone may have written the torrent, or brought it back.
//! So whoever saves or deletes a classified torrent names the version that was
//! read, and [`UnchangedTorrents`] compares it once nobody else can write the
//! torrent.

use std::collections::BTreeMap;

use bitmagnet_model::InfoHash;
use sqlx::{Connection as _, PgConnection, PgPool, Postgres, Row, Transaction};

use crate::filter::{block_and_commit, BlockError};

/// Which committed rows a torrent was classified from: its own, its hint's and
/// its associations'. Two are equal only if none of these was written, removed,
/// or removed and created again in between.
///
/// The default is the version of no torrent, so it equals none that is read.
// PostgreSQL gives a row another `xmin` each time it is written, whoever writes
// it and whether or not a timestamp column changes. A lock leaves it as it is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InputVersion {
    torrent: String,
    hint: String,
    contents: String,
}

/// What the locks of [`hold_unchanged`] are for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hold {
    /// To write the torrent's associations. This lets in whoever adds a hint or
    /// a source, as a crawler does each time it finds the torrent again. A hint
    /// that comes in like this was written after the comparison.
    Save,
    /// To delete the torrent. Nobody else can write it, its associations or its
    /// hint, or add any row that refers to it. A row that refers to it already
    /// and is not compared, such as a source, a file or a tag, can still be
    /// written until the delete reaches it. It goes with the torrent.
    Delete,
}

/// The torrents that a transaction holds until it ends, and those that were
/// written since they were read, or that someone is writing. It does not hold
/// the latter. Those that are gone are in neither list.
#[derive(Debug, Default)]
struct Held {
    unchanged: Vec<InfoHash>,
    changed: Vec<InfoHash>,
}

/// A transaction that writes classified torrents, as long as they are still what
/// was read.
///
/// Every job that saves or deletes a classification does it through this. It is
/// [begun](Self::begin) with the versions that were read, and leaves out the
/// torrents that have changed. [`Self::commit`] returns those. Without it nothing
/// is written.
#[derive(Debug)]
#[must_use = "nothing is written until it is committed"]
pub struct UnchangedTorrents {
    transaction: Transaction<'static, Postgres>,
    saves: Vec<InfoHash>,
    deletes: Vec<InfoHash>,
    changed: Vec<InfoHash>,
}

impl UnchangedTorrents {
    /// Locks those of these torrents that are still the version that was read. It
    /// waits for nobody: a torrent that someone is writing counts as changed.
    ///
    /// The role needs `SELECT`, and `UPDATE` on at least one column, which
    /// PostgreSQL asks for to lock a row: on `torrents` and `torrent_contents`,
    /// and to delete also on `torrent_hints`.
    pub async fn begin(
        pool: &PgPool,
        save: &BTreeMap<InfoHash, InputVersion>,
        delete: &BTreeMap<InfoHash, InputVersion>,
    ) -> Result<Self, BlockError> {
        let mut transaction = pool
            .begin_with(BEGIN_SQL)
            .await
            .map_err(BlockError::Begin)?;
        let saves = hold_unchanged(&mut transaction, save, Hold::Save)
            .await
            .map_err(BlockError::Hold)?;
        let deletes = hold_unchanged(&mut transaction, delete, Hold::Delete)
            .await
            .map_err(BlockError::Hold)?;
        Ok(Self {
            transaction,
            saves: saves.unchanged,
            deletes: deletes.unchanged,
            changed: [saves.changed, deletes.changed].concat(),
        })
    }

    /// The torrents to save that have not changed. Nothing may be written for
    /// another one.
    #[must_use]
    pub fn to_save(&self) -> &[InfoHash] {
        &self.saves
    }

    /// Where [these torrents](Self::to_save) are written.
    pub fn transaction(&mut self) -> &mut Transaction<'static, Postgres> {
        &mut self.transaction
    }

    /// Deletes the torrents to delete that have not changed, blocks their hashes,
    /// and commits.
    ///
    /// Returns the torrents that were left out because they had changed. They have
    /// to be classified again. One that was gone already is neither deleted nor blocked
    /// here: that was for whoever removed it.
    #[must_use = "a torrent that changed must be classified again"]
    pub async fn commit(mut self) -> Result<Vec<InfoHash>, BlockError> {
        if !self.deletes.is_empty() {
            // Its sources, for example, go with the torrent, and nobody looked
            // whether someone is writing one of them.
            sqlx::query(LOCK_LIMIT_SQL)
                .execute(&mut *self.transaction)
                .await
                .map_err(BlockError::delete)?;
            sqlx::query(DELETE_SQL)
                .bind(raw(&self.deletes))
                .execute(&mut *self.transaction)
                .await
                .map_err(BlockError::delete)?;
        }
        block_and_commit(self.transaction, self.deletes.into_iter().collect()).await?;
        Ok(self.changed)
    }
}

/// [`hold_unchanged`] needs it.
const BEGIN_SQL: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

const INPUT_VERSIONS_SQL: &str = "SELECT t.info_hash, t.xmin::text AS torrent, \
     coalesce((SELECT h.xmin::text FROM public.torrent_hints h \
     WHERE h.info_hash = t.info_hash), '') AS hint, \
     coalesce((SELECT string_agg(concat(c.id, '=', c.xmin), ' ' ORDER BY c.id) \
     FROM public.torrent_contents c WHERE c.info_hash = t.info_hash), '') AS contents \
     FROM public.torrents t WHERE t.info_hash = ANY($1::bytea[])";

macro_rules! lock_contents {
    ($how:literal) => {
        concat!(
            "SELECT info_hash, concat(id, '=', xmin) AS version FROM public.torrent_contents \
             WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash, id ",
            $how
        )
    };
}

macro_rules! lock_rows_of {
    ($table:literal, $how:literal) => {
        concat!(
            "SELECT info_hash, xmin::text AS version FROM public.",
            $table,
            " WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash ",
            $how
        )
    };
}

struct LockSql {
    contents: &'static str,
    hints: Option<&'static str>,
    torrents: &'static str,
}

impl Hold {
    // The torrent comes last. A worker has written its associations, and an
    // importer its hint, when a foreign key makes them wait for the torrent.
    // The other way round, one of the two would be a deadlock's victim.
    //
    // A job does not wait at all. An importer and a crawler lock torrents in
    // an order of their own, and the job would be the victim.
    const fn lock_sql(self) -> LockSql {
        match self {
            Self::Save => LockSql {
                contents: lock_contents!("FOR UPDATE SKIP LOCKED"),
                hints: None,
                torrents: lock_rows_of!("torrents", "FOR NO KEY UPDATE SKIP LOCKED"),
            },
            Self::Delete => LockSql {
                contents: lock_contents!("FOR UPDATE SKIP LOCKED"),
                hints: Some(lock_rows_of!("torrent_hints", "FOR UPDATE SKIP LOCKED")),
                torrents: lock_rows_of!("torrents", "FOR UPDATE SKIP LOCKED"),
            },
        }
    }
}

/// Whoever has set a limit for the session keeps it.
const LOCK_LIMIT_SQL: &str = "SELECT pg_catalog.set_config('lock_timeout', '5s', true) \
     WHERE pg_catalog.current_setting('lock_timeout') = '0'";
const DELETE_SQL: &str = "DELETE FROM public.torrents WHERE info_hash = ANY($1::bytea[])";

/// The current version of each of these torrents that exists.
pub async fn input_versions(
    connection: &mut PgConnection,
    info_hashes: &[InfoHash],
) -> Result<BTreeMap<InfoHash, InputVersion>, sqlx::Error> {
    sqlx::query(INPUT_VERSIONS_SQL)
        .bind(raw(info_hashes))
        .fetch_all(connection)
        .await?
        .iter()
        .map(|row| {
            let version = InputVersion {
                torrent: row.try_get("torrent")?,
                hint: row.try_get("hint")?,
                contents: row.try_get("contents")?,
            };
            Ok((info_hash(row)?, version))
        })
        .collect()
}

/// Locks those of these torrents that are still the version that was read, and
/// no others.
///
/// The transaction must be `READ COMMITTED`.
async fn hold_unchanged(
    transaction: &mut Transaction<'_, Postgres>,
    read: &BTreeMap<InfoHash, InputVersion>,
    hold: Hold,
) -> Result<Held, sqlx::Error> {
    let mut held = Held::default();
    let mut left = read.clone();
    while !left.is_empty() {
        let mut attempt = transaction.begin().await?;
        let (unchanged, changed) = lock_and_compare(&mut attempt, &left, hold.lock_sql()).await?;
        if changed.is_empty() {
            attempt.commit().await?;
            held.unchanged = unchanged;
            break;
        }
        // This gives up its locks as well. Nobody is to wait for this transaction
        // because of a torrent that it leaves alone.
        attempt.rollback().await?;
        left.retain(|info_hash, _| unchanged.contains(info_hash));
        held.changed.extend(changed);
    }
    Ok(held)
}

/// Locks these torrents, and says which are what was read, and which are not.
async fn lock_and_compare(
    transaction: &mut Transaction<'_, Postgres>,
    read: &BTreeMap<InfoHash, InputVersion>,
    sql: LockSql,
) -> Result<(Vec<InfoHash>, Vec<InfoHash>), sqlx::Error> {
    let info_hashes: Vec<_> = read.keys().copied().collect();
    let mut locked = BTreeMap::<InfoHash, InputVersion>::new();
    for (info_hash, row) in lock(transaction, sql.contents, &info_hashes).await? {
        let contents = &mut locked.entry(info_hash).or_default().contents;
        if !contents.is_empty() {
            contents.push(' ');
        }
        contents.push_str(&row);
    }
    if let Some(hints) = sql.hints {
        for (info_hash, row) in lock(transaction, hints, &info_hashes).await? {
            locked.entry(info_hash).or_default().hint = row;
        }
    }
    for (info_hash, row) in lock(transaction, sql.torrents, &info_hashes).await? {
        locked.entry(info_hash).or_default().torrent = row;
    }
    // A statement sees nothing that was committed after it started. So what
    // came in between two locks shows only here.
    let mut current = input_versions(transaction, &info_hashes).await?;
    let (mut unchanged, mut changed) = (Vec::new(), Vec::new());
    for (info_hash, read) in read {
        let Some(current) = current.remove(info_hash) else {
            continue;
        };
        let mut locked = locked.remove(info_hash).unwrap_or_default();
        if sql.hints.is_none() {
            locked.hint.clone_from(&current.hint);
        }
        if current == *read && current == locked {
            unchanged.push(*info_hash);
        } else {
            changed.push(*info_hash);
        }
    }
    Ok((unchanged, changed))
}

async fn lock(
    transaction: &mut Transaction<'_, Postgres>,
    sql: &'static str,
    info_hashes: &[InfoHash],
) -> Result<Vec<(InfoHash, String)>, sqlx::Error> {
    sqlx::query(sql)
        .bind(raw(info_hashes))
        .fetch_all(&mut **transaction)
        .await?
        .iter()
        .map(|row| Ok((info_hash(row)?, row.try_get("version")?)))
        .collect()
}

fn raw(info_hashes: &[InfoHash]) -> Vec<&[u8]> {
    info_hashes.iter().map(InfoHash::as_slice).collect()
}

fn info_hash(row: &sqlx::postgres::PgRow) -> Result<InfoHash, sqlx::Error> {
    InfoHash::from_slice(row.try_get("info_hash")?).map_err(|error| sqlx::Error::ColumnDecode {
        index: "info_hash".to_owned(),
        source: Box::new(error),
    })
}

#[cfg(test)]
mod beside_lean;
