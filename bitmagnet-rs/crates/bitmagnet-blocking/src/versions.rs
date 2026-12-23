//! Deletes a torrent for what it was, only as long as it is still that.
//!
//! A torrent is classified for deletion from rows that were read earlier, and
//! the hash can wait for a flush long after that. By then someone may have
//! written the torrent, or brought it back. So whoever deletes a classified
//! torrent names the version that was read, and [`delete_unchanged`] compares
//! it in the statement that deletes. A bare hash is not enough to call it.

use std::collections::BTreeMap;

use bitmagnet_model::InfoHash;
use sqlx::{PgConnection, Row};

/// Which committed rows a torrent was classified from: its own, its hint's and
/// its associations'. Two are equal only if none of these was written, removed,
/// or removed and created again in between.
///
/// The default is the version of no torrent, so it equals none that is read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InputVersion(pub(crate) String);

/// A torrent to delete, and the version that was classified for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteTarget {
    pub info_hash: InfoHash,
    pub version: InputVersion,
}

// PostgreSQL gives a row another `xmin` each time it is written, whoever writes
// it and whether or not a timestamp column changes.
macro_rules! version_of_t {
    () => {
        "concat('torrent ', t.xmin, \
         ' hint ', (SELECT h.xmin FROM public.torrent_hints h WHERE h.info_hash = t.info_hash), \
         ' contents ', (SELECT string_agg(concat(c.id, '=', c.xmin), ' ' ORDER BY c.id) \
         FROM public.torrent_contents c WHERE c.info_hash = t.info_hash))"
    };
}

const INPUT_VERSIONS_SQL: &str = concat!(
    "SELECT t.info_hash, ",
    version_of_t!(),
    " AS version FROM public.torrents t WHERE t.info_hash = ANY($1::bytea[])"
);

// If another transaction holds the torrent's row, this waits for it, and then
// compares the `xmin` that it left.
//
// Not a join with the two arrays: PostgreSQL then hashes the whole table, and
// works out the version of every torrent in it.
const DELETE_UNCHANGED_SQL: &str = concat!(
    "DELETE FROM public.torrents t WHERE t.info_hash = ANY($1::bytea[]) \
     AND ($2::text[])[array_position($1::bytea[], t.info_hash)] = ",
    version_of_t!()
);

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
        .map(|row| Ok((info_hash(row)?, InputVersion(row.try_get("version")?))))
        .collect()
}

/// Deletes those of these torrents that are still the version that was read.
///
/// It leaves the others alone and does not say which: ask [`still_there`],
/// which also sees one that came back in the meantime. It needs `READ
/// COMMITTED`, `SELECT` on the rows of a version, and `DELETE` on `torrents`.
pub async fn delete_unchanged(
    connection: &mut PgConnection,
    targets: &[DeleteTarget],
) -> Result<(), sqlx::Error> {
    let versions = targets.iter().map(|target| target.version.0.as_str());
    sqlx::query(DELETE_UNCHANGED_SQL)
        .bind(raw(&hashes(targets)))
        .bind(versions.collect::<Vec<_>>())
        .execute(connection)
        .await
        .map(drop)
}

/// Which of these torrents exist, in whatever version.
pub async fn still_there(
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
