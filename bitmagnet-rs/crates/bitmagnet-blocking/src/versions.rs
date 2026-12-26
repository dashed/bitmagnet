//! Writes what was worked out for a torrent only as long as the torrent is still
//! what was read.
//!
//! A torrent is classified from rows that were read earlier: the answers of TMDB
//! take a while. By then someone may have written the torrent, or brought it back.
//! So whoever saves or deletes a classified torrent names the version that was
//! read, and [`UnchangedTorrents`] compares it once nobody else can write the
//! torrent.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bitmagnet_db::place::{After, Claim, Deletions, Films, Filter, Hints, Place};
use bitmagnet_db::{BoundedError, Commit, OpenTransaction, Write};
use bitmagnet_model::InfoHash;
use sqlx::{PgConnection, PgPool, Row};
use tokio::time::Instant;

use crate::filter::{block, BlockError};

/// Nothing that is written here takes nearly as long. It ends a transaction whose program is stuck,
/// or whose connection is.
const LIMIT: Duration = Duration::from_secs(300);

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

/// The torrents that a transaction holds until it ends, and others that it does not
/// hold. Each torrent that it was asked for is in one of the lists.
#[derive(Debug, Default)]
struct Held {
    unchanged: Vec<InfoHash>,
    /// Written since they were read, or someone is writing them.
    changed: Vec<InfoHash>,
    gone: Vec<InfoHash>,
}

/// What became of the torrents of a job. Each one is in one of the lists.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[must_use = "a torrent that changed must be classified again"]
pub struct Written {
    /// Nobody had written these, so their classification is saved.
    pub saved: Vec<InfoHash>,
    /// These are deleted, and their hashes blocked.
    pub deleted: Vec<InfoHash>,
    /// These were written since they were read, or somebody was writing them.
    /// Nothing was done with them, and they have to be classified again.
    pub changed: Vec<InfoHash>,
    /// These were no longer there, so there was nothing to do. They are neither deleted
    /// nor blocked here: that was for whoever removed them.
    pub gone: Vec<InfoHash>,
    /// How many of `changed` were as they had been read, but were to be deleted while
    /// somebody was writing one of their sources.
    pub scraped: usize,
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
pub struct UnchangedTorrents<At = Hints>(Write<At, Written>);

impl UnchangedTorrents {
    /// Locks those of these torrents that are still the version that was read. It
    /// waits for nobody: a torrent that someone is writing counts as changed.
    ///
    /// The role needs `SELECT`, and `UPDATE` on at least one column, which
    /// PostgreSQL asks for to lock a row: on `torrents` and `torrent_contents`,
    /// and to delete also on `torrent_hints` and `torrents_torrent_sources`.
    pub async fn begin(
        pool: &PgPool,
        save: &BTreeMap<InfoHash, InputVersion>,
        delete: &BTreeMap<InfoHash, InputVersion>,
    ) -> Result<Self, BlockError> {
        // The job that it is for is claimed on another connection.
        let write = Write::beside(Claim, pool, Instant::now() + LIMIT)
            .await
            .map_err(|error| BlockError::Begin(error.into()))?;
        // It holds torrents and their contents too, and the hints come last in the order.
        let hold = write.without_a_job(Hints, async |mut transaction, ()| {
            let saves = hold_unchanged(&mut transaction, save, Hold::Save)
                .await
                .map_err(BlockError::Hold)?;
            let deletes = hold_unchanged(&mut transaction, delete, Hold::Delete)
                .await
                .map_err(BlockError::Hold)?;
            Ok::<_, BlockError>(Written {
                saved: saves.unchanged,
                deleted: deletes.unchanged,
                changed: [saves.changed, deletes.changed].concat(),
                gone: [saves.gone, deletes.gone].concat(),
                scraped: 0,
            })
        });
        Ok(Self(hold.await?))
    }

    /// Has `write` save the torrents to save that have not changed. Nothing may be
    /// written for another one.
    pub async fn save<E: From<BoundedError>>(
        self,
        write: impl AsyncFnOnce(OpenTransaction<'_>, &[InfoHash]) -> Result<(), E>,
    ) -> Result<UnchangedTorrents<Films>, E> {
        let saved = self.0.step(Films, async |transaction, held: Written| {
            write(transaction, &held.saved).await?;
            Ok::<_, E>(held)
        });
        Ok(UnchangedTorrents(saved.await?))
    }
}

impl<At: Place> UnchangedTorrents<At>
where
    Deletions: After<At>,
{
    /// Deletes the torrents to delete that have not changed, blocks their hashes,
    /// and commits. A torrent of which someone is writing a source right now counts
    /// as changed.
    pub async fn commit(self) -> Result<Written, BlockError> {
        let deleted = self
            .0
            .step(Deletions, async |mut transaction, mut held: Written| {
                let busy = lock_sources(&mut transaction, &held.deleted)
                    .await
                    .map_err(BlockError::Hold)?;
                held.deleted.retain(|info_hash| !busy.contains(info_hash));
                held.scraped = busy.len();
                held.changed.extend(busy);
                delete_held(&mut transaction, &held.deleted).await?;
                Ok::<_, BlockError>(held)
            });
        let blocked = deleted.await?.step(Filter, async |mut transaction, held| {
            if !held.deleted.is_empty() {
                sqlx::raw_sql(NO_LIMITS_SQL)
                    .execute(&mut *transaction)
                    .await
                    .map_err(BlockError::delete)?;
                block(transaction, &held.deleted.iter().copied().collect()).await?;
            }
            Ok::<_, BlockError>(held)
        });
        match blocked.await?.commit().await {
            Commit::Done(written) => Ok(written),
            // Whoever tries again compares the versions again, so it needs no answer to which of
            // the two it was.
            Commit::RolledBack(error) | Commit::Unknown(error) => {
                Err(BlockError::Commit(error.into()))
            }
        }
    }
}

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
const LOCK_SOURCES_SQL: &str = "SELECT info_hash, source FROM public.torrents_torrent_sources \
     WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash, source FOR UPDATE SKIP LOCKED";
const OTHER_SOURCES_SQL: &str = "SELECT DISTINCT info_hash FROM public.torrents_torrent_sources \
     WHERE info_hash = ANY($1::bytea[]) \
     AND (info_hash, source) NOT IN (SELECT * FROM unnest($2::bytea[], $3::text[]))";
/// [`Write`] gives a statement, and the wait for the next one, all the time that is left. That is too
/// long for whoever has the filter's lock. Without limits, [`block`] sets its own, also if the session
/// has others.
const NO_LIMITS_SQL: &str =
    "SET LOCAL statement_timeout = 0; SET LOCAL idle_in_transaction_session_timeout = 0";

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
    transaction: &mut OpenTransaction<'_>,
    read: &BTreeMap<InfoHash, InputVersion>,
    hold: Hold,
) -> Result<Held, sqlx::Error> {
    let mut held = Held::default();
    let mut left = read.clone();
    while !left.is_empty() {
        let mut attempt = transaction.begin().await?;
        let now = lock_and_compare(&mut attempt, &left, hold.lock_sql()).await?;
        held.gone.extend(now.gone);
        if now.changed.is_empty() {
            attempt.commit().await?;
            held.unchanged = now.unchanged;
            break;
        }
        // This gives up its locks as well. Nobody is to wait for this transaction
        // because of a torrent that it leaves alone.
        attempt.rollback().await?;
        left.retain(|info_hash, _| now.unchanged.contains(info_hash));
        held.changed.extend(now.changed);
    }
    Ok(held)
}

/// Locks the sources of these torrents, which go with them, and returns the torrents of
/// which somebody else has one.
///
/// A crawler updates the seeders without a lock on the torrent, and Go's in the order in
/// which they arrived. Whoever waits for one of its rows can be waited for, in any order.
/// So this waits for none. Nobody adds a source to a torrent that is held to delete it.
pub(crate) async fn lock_sources(
    transaction: &mut PgConnection,
    info_hashes: &[InfoHash],
) -> Result<BTreeSet<InfoHash>, sqlx::Error> {
    if info_hashes.is_empty() {
        return Ok(BTreeSet::new());
    }
    let locked = sqlx::query_as::<_, (Vec<u8>, String)>(LOCK_SOURCES_SQL)
        .bind(raw(info_hashes))
        .fetch_all(&mut *transaction)
        .await?;
    let (torrents, sources): (Vec<_>, Vec<_>) = locked.into_iter().unzip();
    sqlx::query(OTHER_SOURCES_SQL)
        .bind(raw(info_hashes))
        .bind(torrents)
        .bind(sources)
        .fetch_all(transaction)
        .await?
        .iter()
        .map(info_hash)
        .collect()
}

/// Deletes torrents that are locked `FOR UPDATE`, and their sources by [`lock_sources`].
pub(crate) async fn delete_held(
    transaction: &mut PgConnection,
    info_hashes: &[InfoHash],
) -> Result<(), BlockError> {
    if info_hashes.is_empty() {
        return Ok(());
    }
    // Nobody has anything that goes with these torrents. If that is ever wrong, it doesn't wait for
    // long.
    sqlx::query(LOCK_LIMIT_SQL)
        .execute(&mut *transaction)
        .await
        .map_err(BlockError::delete)?;
    sqlx::query(DELETE_SQL)
        .bind(raw(info_hashes))
        .execute(transaction)
        .await
        .map(drop)
        .map_err(BlockError::delete)
}

/// Locks these torrents, and says which are what was read, which are not, and which
/// are gone.
async fn lock_and_compare(
    transaction: &mut PgConnection,
    read: &BTreeMap<InfoHash, InputVersion>,
    sql: LockSql,
) -> Result<Held, sqlx::Error> {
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
    let mut held = Held::default();
    for (info_hash, read) in read {
        let Some(current) = current.remove(info_hash) else {
            held.gone.push(*info_hash);
            continue;
        };
        let mut locked = locked.remove(info_hash).unwrap_or_default();
        if sql.hints.is_none() {
            locked.hint.clone_from(&current.hint);
        }
        if current == *read && current == locked {
            held.unchanged.push(*info_hash);
        } else {
            held.changed.push(*info_hash);
        }
    }
    Ok(held)
}

async fn lock(
    transaction: &mut PgConnection,
    sql: &'static str,
    info_hashes: &[InfoHash],
) -> Result<Vec<(InfoHash, String)>, sqlx::Error> {
    sqlx::query(sql)
        .bind(raw(info_hashes))
        .fetch_all(transaction)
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
