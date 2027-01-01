//! The filter of blocked torrents, which Go and Rust share.
//!
//! It is one large object of 25 MB in PostgreSQL. A hash touches about six of the
//! pages that it is kept in, so only those are read and written.
//!
//! Go and Rust take the same advisory lock before they read the filter to change
//! it. Go rewrites all of it, so whoever does not hold the lock can lose hashes to
//! it. The filter lock comes after the torrents since Go deletes its torrents
//! first. Taking these locks in the other order could make the two wait for each
//! other. The Rust crawler writes the jobs after checking the filter.
//!
//! **A torrent that is deleted and blocked must not come back**, also if somebody saves it at that
//! moment. In `docs/dev/rust-rewrite/spec/blocked_while_saving.spock` the Rust crawler
//! asks [`blocked_until_the_end`] once the torrents are written, and
//! [`delete_and_block`](crate::delete_and_block) looks for the torrents once more when it has the lock.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bitmagnet_bloom::{
    Addition, PartLayout, PartialStableBloomFilter, RandomDecrementStartSource,
    StableBloomCodecError, StableBloomFilter, StableBloomGeometry,
};
use bitmagnet_db::place::{Deletions, Filter};
use bitmagnet_db::{BoundedError, OpenTransaction, Reader, Write};
use bitmagnet_model::InfoHash;
use sqlx::postgres::types::Oid;
use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::{PgConnection, Postgres, Row};
use thiserror::Error;

const KEY: &str = "blocked_torrents";
/// PostgreSQL keeps a large object in rows of this length.
const PAGE_BYTES: usize = 2_048;
/// Enough for the header of the filter. To ask about a hash takes one byte for
/// each of its five cells.
const SMALL_PART_BYTES: usize = 128;

/// Go's flush waits for whoever has the filter's lock, and so do we. The server
/// ends a statement that waits or runs for too long, and a transaction whose client
/// is stuck. That is shorter than what a whole transaction may take: there is one lock for
/// all, and everybody who blocks a torrent waits for it. Whoever has set a limit for the
/// session keeps it, unless the transaction has lifted it before.
const LIMITS_SQL: &str = "SELECT pg_catalog.set_config(l.name, l.value, true) FROM (VALUES \
     ('lock_timeout', '5s'), ('statement_timeout', '10s'), \
     ('idle_in_transaction_session_timeout', '10s')) AS l(name, value) \
     WHERE pg_catalog.current_setting(l.name) = '0'";
/// Byte for byte what Go's `blockedTorrentsBloomFilterLockSQL` is.
const LOCK_SQL: &str = "SELECT pg_catalog.pg_advisory_xact_lock(\
     pg_catalog.hashtextextended('bloom_filters:blocked_torrents', 0))";
/// The same lock, for those who only read. Many can have it at once, and nobody beside them who writes.
const SHARE_SQL: &str = "SELECT pg_catalog.pg_advisory_xact_lock_shared(\
     pg_catalog.hashtextextended('bloom_filters:blocked_torrents', 0))";
/// A plain read. Never take a torrent row lock after the filter lock.
const IS_THERE_SQL: &str =
    "SELECT EXISTS (SELECT FROM public.torrents WHERE info_hash = ANY($1::bytea[]))";
const READ_SQL: &str = "SELECT f.oid, p.part, \
     pg_catalog.lo_get(f.oid, p.part * $2::bigint, $2::integer) AS bytes \
     FROM public.bloom_filters f CROSS JOIN unnest($3::bigint[]) AS p(part) \
     WHERE f.key = $1::text";
const READ_WHOLE_SQL: &str = "SELECT f.oid, \
     CASE WHEN f.oid IS NULL THEN NULL ELSE pg_catalog.lo_get(f.oid) END AS bytes \
     FROM public.bloom_filters f WHERE f.key = $1::text";
const CREATE_SQL: &str = "SELECT pg_catalog.lo_create(0::oid)";
const WRITE_SQL: &str = "SELECT pg_catalog.lo_put($1::oid, p.part * $2::bigint, p.bytes) \
     FROM unnest($3::bigint[], $4::bytea[]) AS p(part, bytes)";
const INSERT_SQL: &str = "INSERT INTO public.bloom_filters (key, oid, created_at, updated_at) \
     VALUES ($1::text, $2::oid, now(), now())";
const UPDATE_SQL: &str = "UPDATE public.bloom_filters SET oid = $2::oid, updated_at = now() \
     WHERE key = $1::text";

/// `lock_not_available`: the wait for a lock ran out.
const LOCK_NOT_AVAILABLE: &str = "55P03";

/// The part of a deletion that failed.
///
/// A role needs other rights for each. The delete fires the `deleted_torrents` audit
/// trigger as the role that deletes, and the filter is a large object, which has
/// rights of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockStep {
    /// Beginning or committing the transaction.
    Transaction,
    /// Locking the torrents and deleting them, with the audit trigger. To lock them
    /// takes `UPDATE` on at least one column of `torrents`, `torrent_hints`,
    /// `torrent_contents` and `torrents_torrent_sources`.
    DeleteTorrents,
    /// Locking, reading or writing the filter: its `bloom_filters` row and its large
    /// object.
    BloomFilter,
}

impl BlockStep {
    pub const ALL: [Self; 3] = [Self::Transaction, Self::DeleteTorrents, Self::BloomFilter];

    /// The step in logs and metrics.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Transaction => "transaction",
            Self::DeleteTorrents => "delete_torrents",
            Self::BloomFilter => "bloom_filter",
        }
    }
}

/// Why a block was refused or its commit could not be confirmed.
#[derive(Debug, Error)]
pub enum BlockError {
    #[error("failed to begin the transaction that blocks torrents")]
    Begin(#[source] sqlx::Error),
    #[error("failed to lock the torrents")]
    Hold(#[source] sqlx::Error),
    #[error("failed to delete blocked torrents")]
    Delete(#[source] sqlx::Error),
    /// One of the torrents was saved again each time. It is worth another try.
    #[error("a torrent is saved again and again while it is deleted")]
    SavedAgain,
    /// Someone has held a torrent, or the filter, for too long. It is worth another try.
    #[error("a torrent or the filter of blocked torrents stays locked")]
    Locked {
        step: BlockStep,
        source: sqlx::Error,
    },
    #[error("failed to {step} the filter of blocked torrents")]
    Filter {
        step: &'static str,
        source: sqlx::Error,
    },
    #[error("the filter of blocked torrents is damaged")]
    Damaged(#[source] StableBloomCodecError),
    /// PostgreSQL refused a direct deletion. The classifier also uses this
    /// error when it cannot tell whether its write committed.
    #[error("failed to commit blocked torrents")]
    Commit(#[source] sqlx::Error),
    /// The deletion and the change to the filter may both be durable.
    #[error("unknown whether PostgreSQL committed the deletion and block")]
    UnknownCommit(#[source] BoundedError),
    /// The whole transaction has a limit too. Nothing was written.
    #[error("the transaction that blocks torrents took too long")]
    TimedOut(#[source] sqlx::Error),
}

impl From<BoundedError> for BlockError {
    fn from(error: BoundedError) -> Self {
        Self::TimedOut(error.into())
    }
}

impl BlockError {
    #[must_use]
    pub const fn step(&self) -> BlockStep {
        match self {
            Self::Begin(_) | Self::Commit(_) | Self::UnknownCommit(_) | Self::TimedOut(_) => {
                BlockStep::Transaction
            }
            Self::Hold(_) | Self::Delete(_) | Self::SavedAgain => BlockStep::DeleteTorrents,
            Self::Filter { .. } | Self::Damaged(_) => BlockStep::BloomFilter,
            Self::Locked { step, .. } => *step,
        }
    }

    pub(crate) fn delete(source: sqlx::Error) -> Self {
        if is_locked(&source) {
            let step = BlockStep::DeleteTorrents;
            return Self::Locked { step, source };
        }
        Self::Delete(source)
    }

    fn filter(step: &'static str) -> impl FnOnce(sqlx::Error) -> Self {
        move |source| {
            if is_locked(&source) {
                let step = BlockStep::BloomFilter;
                return Self::Locked { step, source };
            }
            Self::Filter { step, source }
        }
    }
}

fn is_locked(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .is_some_and(|code| code == LOCK_NOT_AVAILABLE)
}

/// Which of these hashes are blocked, now. The reader says how long that may take.
///
/// The filter can take a hash for blocked that is not, though seldom. It also ages:
/// a hash can be forgotten after very many others.
///
/// By the time that the caller has the answer, somebody may have blocked one more. Whoever saves
/// torrents asks [`blocked_until_the_end`].
pub async fn blocked(
    reader: Reader<'_>,
    info_hashes: &[InfoHash],
) -> Result<BTreeSet<InfoHash>, BlockError> {
    if info_hashes.is_empty() {
        return Ok(BTreeSet::new());
    }
    let question = Question::about(info_hashes);
    let rows = reader.fetch_all(question.query()).await;
    question.answer(&rows.map_err(|error| BlockError::filter("read")(error.into()))?)
}

/// Reads the entire filter of blocked torrents in one query, for a caller that keeps a
/// read-only snapshot in memory between refreshes.
///
/// Returns `Ok(None)` when no filter row exists yet or its large object is `NULL`.
/// Fails closed with [`BlockError::Damaged`] if the stored bytes are not a valid filter
/// of the expected geometry, or [`BlockError::Filter`] on database or timeout errors.
///
/// Uses only `SELECT (key, oid)` on `public.bloom_filters` and `SELECT` on the large
/// object. Whoever saves torrents still asks [`blocked_until_the_end`] directly against
/// PostgreSQL.
pub async fn read_filter(reader: Reader<'_>) -> Result<Option<StableBloomFilter>, BlockError> {
    let query = sqlx::query(READ_WHOLE_SQL).bind(KEY);
    let rows = reader
        .fetch_all(query)
        .await
        .map_err(|error| BlockError::filter("read")(error.into()))?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let oid = row
        .try_get::<Option<Oid>, _>("oid")
        .map_err(BlockError::filter("read"))?;
    if oid.is_none() {
        return Ok(None);
    }
    let bytes = row
        .try_get::<Vec<u8>, _>("bytes")
        .map_err(BlockError::filter("read"))?;
    let filter = StableBloomFilter::from_bytes(&bytes, geometry()).map_err(BlockError::Damaged)?;
    Ok(Some(filter))
}

/// Which of these hashes are blocked, while nobody can block one more until `transaction` ends.
///
/// It is for a transaction that saves torrents, `READ COMMITTED`, and once it has written them. Then a
/// deletion that comes before this is in the answer. One that comes later waits, and finds the torrents.
/// Asked before they are written, the two could wait for each other.
///
/// Its limits are those of the transaction. Whoever blocks a hash waits for its end, so there should be
/// little left to do.
pub async fn blocked_until_the_end(
    mut transaction: OpenTransaction<'_>,
    info_hashes: &[InfoHash],
) -> Result<BTreeSet<InfoHash>, BlockError> {
    if info_hashes.is_empty() {
        return Ok(BTreeSet::new());
    }
    let connection: &mut PgConnection = &mut transaction;
    sqlx::query(SHARE_SQL)
        .execute(&mut *connection)
        .await
        .map_err(BlockError::filter("lock"))?;
    // Not in the statement that waits for the lock, for the same reason as in `block`.
    ask_after_lock(connection, info_hashes).await
}

async fn ask_after_lock(
    connection: &mut PgConnection,
    info_hashes: &[InfoHash],
) -> Result<BTreeSet<InfoHash>, BlockError> {
    let question = Question::about(info_hashes);
    let rows = question.query().fetch_all(connection).await;
    question.answer(&rows.map_err(BlockError::filter("read"))?)
}

/// Whether these hashes are blocked.
struct Question<'a> {
    info_hashes: &'a [InfoHash],
    layout: PartLayout,
}

impl<'a> Question<'a> {
    fn about(info_hashes: &'a [InfoHash]) -> Self {
        let layout = PartLayout::new(geometry(), SMALL_PART_BYTES);
        Self {
            info_hashes,
            layout,
        }
    }

    fn query(&self) -> Query<'static, Postgres, PgArguments> {
        let hashes = self.info_hashes.iter().map(InfoHash::as_slice);
        parts_of_filter(SMALL_PART_BYTES, &self.layout.parts_to_test(hashes))
    }

    fn answer(self, rows: &[PgRow]) -> Result<BTreeSet<InfoHash>, BlockError> {
        let Stored::Object(_, parts) = Stored::from_rows(rows)? else {
            return Ok(BTreeSet::new());
        };
        let filter = PartialStableBloomFilter::from_parts(self.layout, parts)
            .map_err(BlockError::Damaged)?;
        let is_blocked = |info_hash: &&InfoHash| filter.test(info_hash.as_slice());
        Ok(self
            .info_hashes
            .iter()
            .filter(is_blocked)
            .copied()
            .collect())
    }
}

/// What was committed before this statement, including during a wait for the filter.
async fn has_torrent(
    connection: &mut PgConnection,
    names: Vec<&[u8]>,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(IS_THERE_SQL)
        .bind(names)
        .fetch_one(connection)
        .await
}

/// Adds a name of a blocked torrent if neither name has a saved row. The caller
/// supplies the two names of the same metadata. Only the filter can be changed.
/// A committed `true` means that the requested name was added.
pub async fn block_other_name(
    write: Write,
    requested: InfoHash,
    other: InfoHash,
) -> Result<Write<Filter, bool>, BlockError> {
    write
        .step(Filter, async |mut transaction, ()| {
            if requested == other {
                return Ok(false);
            }
            let locked = lock_for_update(&mut transaction).await?;
            let names = [requested, other];
            let marked = ask_after_lock(locked.0, &names).await?;
            if !marked.contains(&other) || marked.contains(&requested) {
                return Ok(false);
            }
            // A participating save that got the shared lock first has finished.
            // A later one will see our mark before it can commit.
            let bytes = names.iter().map(InfoHash::as_slice).collect();
            if has_torrent(locked.0, bytes)
                .await
                .map_err(BlockError::filter("check saved names before changing"))?
            {
                return Ok(false);
            }
            write_locked(locked, &BTreeSet::from([requested])).await?;
            Ok::<_, BlockError>(true)
        })
        .await
}

/// A deletion keeps the whole transaction here. Dropping it rolls the deletion back.
/// Only blocking the selected hashes returns a transaction that can commit.
#[must_use = "a deletion cannot commit until its hashes have been blocked"]
pub(crate) struct Deleted<T>(T);

impl<T> Deleted<T> {
    pub(crate) fn new(transaction: T) -> Self {
        Self(transaction)
    }
}

impl Deleted<Write<Deletions, Arc<BTreeSet<InfoHash>>>> {
    /// A concurrent save could have committed after the delete began. Only a
    /// fresh read while holding the filter lock can release the write for commit.
    pub(crate) async fn block_and_check(self) -> Result<Write<Filter>, BlockError> {
        self.0
            .step(Filter, async |mut transaction, requested| {
                if requested.is_empty() {
                    return Ok(());
                }
                block(&mut transaction, &requested).await?;
                let names = requested.iter().map(InfoHash::as_slice).collect();
                let is_there = has_torrent(&mut transaction, names)
                    .await
                    .map_err(BlockError::delete)?;
                if is_there {
                    return Err(BlockError::SavedAgain);
                }
                Ok(())
            })
            .await
    }
}

/// [`Write`] gives a statement, and the wait for the next one, all the time that is left. That is too
/// long for whoever has the filter's lock. Without limits, [`block`] sets its own, also if the session
/// has others.
const NO_LIMITS_SQL: &str =
    "SET LOCAL statement_timeout = 0; SET LOCAL idle_in_transaction_session_timeout = 0";

/// Respect the request deadline. The classifier instead uses the filter writer's limits.
pub(crate) enum Limits {
    Request,
    Filter,
}

impl<T> Deleted<Write<Deletions, (BTreeSet<InfoHash>, T)>> {
    pub(crate) async fn block(self, limits: Limits) -> Result<Write<Filter, T>, BlockError> {
        let blocked = self
            .0
            .step(Filter, async |mut transaction, (deleted, answer)| {
                if !deleted.is_empty() {
                    if matches!(limits, Limits::Filter) {
                        sqlx::raw_sql(NO_LIMITS_SQL)
                            .execute(&mut *transaction)
                            .await
                            .map_err(BlockError::delete)?;
                    }
                    block(&mut transaction, &deleted).await?;
                }
                Ok::<_, BlockError>(answer)
            });
        blocked.await
    }
}

/// Blocks these hashes in the transaction that deletes them.
///
/// The transaction must be `READ COMMITTED`.
async fn block(
    connection: &mut OpenTransaction<'_>,
    info_hashes: &BTreeSet<InfoHash>,
) -> Result<(), BlockError> {
    let locked = lock_for_update(connection).await?;
    write_locked(locked, info_hashes).await
}

struct Locked<'a>(&'a mut PgConnection);

async fn lock_for_update<'a>(
    transaction: &'a mut OpenTransaction<'_>,
) -> Result<Locked<'a>, BlockError> {
    let connection: &mut PgConnection = transaction;
    sqlx::query(LIMITS_SQL)
        .execute(&mut *connection)
        .await
        .map_err(BlockError::filter("limit the wait for"))?;
    sqlx::query(LOCK_SQL)
        .execute(&mut *connection)
        .await
        .map_err(BlockError::filter("lock"))?;
    Ok(Locked(connection))
}

async fn write_locked(
    Locked(connection): Locked<'_>,
    info_hashes: &BTreeSet<InfoHash>,
) -> Result<(), BlockError> {
    let layout = PartLayout::new(geometry(), PAGE_BYTES);
    let mut starts = RandomDecrementStartSource::new();
    let additions: Vec<Addition> = info_hashes
        .iter()
        .map(|info_hash| Addition::new(info_hash.as_slice(), geometry(), &mut starts))
        .collect();
    let pages = layout.parts_to_add(&additions);
    // Not in the statement that waits for the lock. That one sees the filter as it
    // was before the wait.
    let rows = parts_of_filter(PAGE_BYTES, &pages)
        .fetch_all(&mut *connection)
        .await
        .map_err(BlockError::filter("read"))?;
    let (oid, mut filter) = match Stored::from_rows(&rows)? {
        Stored::Object(oid, parts) => (
            oid,
            PartialStableBloomFilter::from_parts(layout, parts).map_err(BlockError::Damaged)?,
        ),
        // The pages that are not written read as zeros, as in an empty filter. The
        // last one is written, so the object has its full length.
        Stored::NoObject { has_row } => (
            create(&mut *connection, has_row).await?,
            PartialStableBloomFilter::empty(layout, &pages),
        ),
    };
    for addition in &additions {
        filter.add(addition);
    }
    let (parts, bytes): (Vec<i64>, Vec<Vec<u8>>) = filter
        .into_parts()
        .into_iter()
        .map(|(part, bytes)| (number(part), bytes))
        .unzip();
    sqlx::query(WRITE_SQL)
        .bind(oid)
        .bind(number(PAGE_BYTES))
        .bind(parts)
        .bind(bytes)
        .execute(connection)
        .await
        .map(drop)
        .map_err(BlockError::filter("write"))
}

enum Stored {
    /// A row without an object, or no row at all.
    NoObject {
        has_row: bool,
    },
    Object(Oid, BTreeMap<usize, Vec<u8>>),
}

/// Asks for these parts of the filter. All of them are as they were at one time.
fn parts_of_filter(
    part_bytes: usize,
    parts: &BTreeSet<usize>,
) -> Query<'static, Postgres, PgArguments> {
    let numbers: Vec<i64> = parts.iter().map(|&part| number(part)).collect();
    sqlx::query(READ_SQL)
        .bind(KEY)
        .bind(i32::try_from(part_bytes).expect("a part is short"))
        .bind(numbers)
}

impl Stored {
    fn from_rows(rows: &[PgRow]) -> Result<Self, BlockError> {
        Self::decode(rows).map_err(BlockError::filter("read"))
    }

    fn decode(rows: &[PgRow]) -> Result<Self, sqlx::Error> {
        let mut read = BTreeMap::new();
        let mut object = None;
        for row in rows {
            let Some(oid) = row.try_get::<Option<Oid>, _>("oid")? else {
                return Ok(Self::NoObject { has_row: true });
            };
            object = Some(oid);
            let part =
                usize::try_from(row.try_get::<i64, _>("part")?).expect("a part we asked for");
            read.insert(part, row.try_get("bytes")?);
        }
        Ok(match object {
            Some(oid) => Self::Object(oid, read),
            None => Self::NoObject { has_row: false },
        })
    }
}

/// Makes an empty object, and the row that names it.
async fn create(connection: &mut PgConnection, has_row: bool) -> Result<Oid, BlockError> {
    let oid: Oid = sqlx::query_scalar(CREATE_SQL)
        .fetch_one(&mut *connection)
        .await
        .map_err(BlockError::filter("create"))?;
    sqlx::query(if has_row { UPDATE_SQL } else { INSERT_SQL })
        .bind(KEY)
        .bind(oid)
        .execute(connection)
        .await
        .map_err(BlockError::filter("create"))?;
    Ok(oid)
}

/// Whether these are the bytes of a whole filter of blocked torrents.
pub fn check_filter(bytes: &[u8]) -> Result<(), StableBloomCodecError> {
    StableBloomFilter::from_bytes(bytes, geometry()).map(drop)
}

/// Go's.
fn geometry() -> StableBloomGeometry {
    StableBloomGeometry::new(100_000_000, 2, 5, 49).expect("a valid geometry")
}

fn number(value: usize) -> i64 {
    i64::try_from(value).expect("the filter is not that long")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lock_is_the_one_that_go_takes() {
        let go = include_str!("../../../../internal/blocking/manager.go");
        let (_, declared) = go
            .split_once("const blockedTorrentsBloomFilterLockSQL = ")
            .expect("Go declares the statement");
        let declared = declared.split("\n\n").next().expect("its end");
        let go_sql: String = declared.split('"').skip(1).step_by(2).collect();
        assert_eq!(go_sql, LOCK_SQL);
    }

    #[test]
    fn whoever_saves_shares_the_same_lock() {
        assert_eq!(SHARE_SQL, LOCK_SQL.replace("_lock(", "_lock_shared("));
    }
}
