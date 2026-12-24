//! Writes what was worked out for a torrent only as long as the torrent is still
//! what was read.
//!
//! A torrent is classified from rows that were read earlier: the answers of TMDB
//! take a while, and a hash to delete can wait for a flush long after that. By
//! then someone may have written the torrent, or brought it back. So whoever
//! saves or deletes a classified torrent names the version that was read, and it
//! is compared once nobody else can write the torrent. [`UnchangedTorrents`] does
//! that for a job, and a flush of the blocking manager for itself.

use std::collections::BTreeMap;

use bitmagnet_model::InfoHash;
use sqlx::{Connection as _, PgConnection, PgPool, Postgres, Row, Transaction};

/// Which committed rows a torrent was classified from: its own, its hint's and
/// its associations'. Two are equal only if none of these was written, removed,
/// or removed and created again in between.
///
/// The default is the version of no torrent, so it equals none that is read.
// PostgreSQL gives a row another `xmin` each time it is written, whoever writes
// it and whether or not a timestamp column changes. A lock leaves it as it is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InputVersion {
    pub(crate) torrent: String,
    pub(crate) hint: String,
    pub(crate) contents: String,
}

impl InputVersion {
    /// Whether the torrent and its hint are the same in both. The associations
    /// do not count: a worker writes those of the torrents that it saves.
    #[must_use]
    pub fn is_same_source(&self, other: &Self) -> bool {
        self.torrent == other.torrent && self.hint == other.hint
    }
}

/// A torrent to delete, and the version that was classified for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteTarget {
    pub info_hash: InfoHash,
    pub version: InputVersion,
}

/// What the locks of [`hold_unchanged`] are for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Hold {
    /// To write the torrent's associations. This lets in whoever adds a hint or
    /// a source, as a crawler does each time it finds the torrent again. A hint
    /// that comes in like this was written after the comparison.
    ToSave,
    /// To delete the torrent. Nobody else can write it or anything that refers
    /// to it.
    ToDelete,
    /// As [`Self::ToDelete`], but wait for whoever is writing the torrent. Only
    /// for a transaction that nobody waits for in turn.
    ToDeleteOnceFree,
}

/// The torrents that a transaction holds until it ends, and those that were
/// written since they were read, or that someone is writing. It does not hold
/// the latter. Those that are gone are in neither list.
#[derive(Debug, Default)]
pub(crate) struct Held {
    pub(crate) unchanged: Vec<InfoHash>,
    pub(crate) changed: Vec<InfoHash>,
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
    ) -> Result<Self, sqlx::Error> {
        let mut transaction = pool.begin_with(BEGIN_SQL).await?;
        let saves = hold_unchanged(&mut transaction, save, Hold::ToSave).await?;
        let deletes = hold_unchanged(&mut transaction, delete, Hold::ToDelete).await?;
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

    /// Deletes the torrents to delete that have not changed, and commits.
    ///
    /// Returns the torrents that were left out because they had changed. They have
    /// to be classified again.
    #[must_use = "a torrent that changed must be classified again"]
    pub async fn commit(mut self) -> Result<Vec<InfoHash>, sqlx::Error> {
        delete(&mut self.transaction, &self.deletes).await?;
        self.transaction.commit().await?;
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
            Self::ToSave => LockSql {
                contents: lock_contents!("FOR UPDATE SKIP LOCKED"),
                hints: None,
                torrents: lock_rows_of!("torrents", "FOR NO KEY UPDATE SKIP LOCKED"),
            },
            Self::ToDelete => LockSql {
                contents: lock_contents!("FOR UPDATE SKIP LOCKED"),
                hints: Some(lock_rows_of!("torrent_hints", "FOR UPDATE SKIP LOCKED")),
                torrents: lock_rows_of!("torrents", "FOR UPDATE SKIP LOCKED"),
            },
            Self::ToDeleteOnceFree => LockSql {
                contents: lock_contents!("FOR UPDATE"),
                hints: Some(lock_rows_of!("torrent_hints", "FOR UPDATE")),
                torrents: lock_rows_of!("torrents", "FOR UPDATE"),
            },
        }
    }
}

const DELETE_SQL: &str = "DELETE FROM public.torrents WHERE info_hash = ANY($1::bytea[])";

const STILL_THERE_SQL: &str =
    "SELECT info_hash FROM public.torrents WHERE info_hash = ANY($1::bytea[])";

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
pub(crate) async fn hold_unchanged(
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

/// Deletes these torrents. The transaction has to hold them.
pub(crate) async fn delete(
    transaction: &mut Transaction<'_, Postgres>,
    info_hashes: &[InfoHash],
) -> Result<(), sqlx::Error> {
    if info_hashes.is_empty() {
        return Ok(());
    }
    sqlx::query(DELETE_SQL)
        .bind(raw(info_hashes))
        .execute(&mut **transaction)
        .await
        .map(drop)
}

/// Which of these torrents exist, in whatever version.
pub(crate) async fn still_there(
    connection: &mut PgConnection,
    targets: &[DeleteTarget],
) -> Result<Vec<InfoHash>, sqlx::Error> {
    sqlx::query(STILL_THERE_SQL)
        .bind(raw(&hashes(targets)))
        .fetch_all(connection)
        .await?
        .iter()
        .map(info_hash)
        .collect()
}

fn hashes(targets: &[DeleteTarget]) -> Vec<InfoHash> {
    targets.iter().map(|target| target.info_hash).collect()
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
