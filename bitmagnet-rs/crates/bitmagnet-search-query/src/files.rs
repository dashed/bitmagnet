//! How many files a torrent has. Three places know something about it, so this is the one that decides.
//!
//! The crawler counts the files, and saves the number with the torrent. That number is right where
//! another one differs from it: older lists were cut at a limit, and lost a path that came twice. A
//! torrent with more files than the limit has a number and no list. An imported torrent can have a list
//! and no number.

use std::collections::HashMap;

use bitmagnet_db::Snapshot;
use bitmagnet_model::{length_of_list, InfoHash, START_OF_LIST};
use sqlx::postgres::PgRow;
use sqlx::Row as _;

use crate::decode::{decode_info_hash, decode_optional_u32, Result};

/// How many files a torrent has, or nothing if nobody knows: the number that is saved with it, else the
/// one of its summary, else the length of its list. No torrent has 0 files, so a 0 says nothing.
#[must_use]
pub fn number_of_files(
    saved: Option<u32>,
    in_summary: Option<u32>,
    in_list: Option<u32>,
) -> Option<u32> {
    [saved, in_summary, in_list]
        .into_iter()
        .flatten()
        .find(|number| *number > 0)
}

/// The columns that [`of_row`] reads, for a row of `torrents`. What [`number_of_files`] doesn't need is
/// not read: the summary of a torrent with a number, and the list of one with either. Of a list, only
/// the start is read.
pub(crate) fn columns() -> String {
    let summary = "FROM torrent_file_summary s WHERE s.info_hash = torrents.info_hash";
    let unknown = "COALESCE(torrents.files_count, 0) = 0";
    format!(
        "torrents.files_count::bigint AS files_saved,
       CASE WHEN {unknown} THEN (SELECT s.file_count::bigint {summary}) END AS files_in_summary,
       CASE WHEN {unknown} AND NOT EXISTS (SELECT 1 {summary} AND s.file_count > 0)
            THEN substring(torrents.files_data FROM 1 FOR {START_OF_LIST}) END AS start_of_files"
    )
}

/// [`number_of_files`], from the [`columns`].
pub(crate) fn of_row(row: &PgRow, info_hash: InfoHash) -> Result<Option<u32>> {
    let number = |column| decode_optional_u32(column, row.try_get(column)?);
    let start: Option<&[u8]> = row.try_get("start_of_files")?;
    let start = start.filter(|start| !start.is_empty());
    debug_assert!(
        start.is_none_or(|start| start.len() <= START_OF_LIST),
        "more of a list is read than its start"
    );
    let in_list = start.and_then(|start| match length_of_list(start) {
        Ok(length) => Some(length),
        Err(error) => {
            tracing::warn!(%info_hash, %error, "the list of files is damaged");
            None
        }
    });
    let (saved, in_summary) = (number("files_saved")?, number("files_in_summary")?);
    Ok(number_of_files(saved, in_summary, in_list))
}

/// How many files each of these torrents has. One that is not there, or of which nobody knows it, is
/// left out. This is the last read in the caller's snapshot, so a change between
/// finding a torrent and counting its files cannot change the answer.
///
/// # Errors
///
/// If PostgreSQL fails or the snapshot reaches its time limit.
pub async fn numbers_of_files(
    snapshot: Snapshot,
    info_hashes: &[InfoHash],
) -> Result<HashMap<InfoHash, u32>> {
    let columns = columns();
    let sql = format!(
        "SELECT torrents.info_hash, {columns} FROM torrents WHERE info_hash = ANY($1::bytea[])"
    );
    let hashes: Vec<&[u8]> = info_hashes.iter().map(InfoHash::as_slice).collect();
    let query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(hashes);
    let (rows, snapshot) = snapshot.fetch_all(query).await?;
    snapshot.end().await?;
    let mut numbers = HashMap::new();
    for row in rows {
        let info_hash = decode_info_hash(row.try_get("info_hash")?)?;
        if let Some(number) = of_row(&row, info_hash)? {
            numbers.insert(info_hash, number);
        }
    }
    Ok(numbers)
}

#[cfg(test)]
mod tests {
    use super::number_of_files;

    #[test]
    fn the_saved_number_counts_first_and_no_zero_does() {
        for (saved, in_summary, in_list, number) in [
            (Some(35), Some(30), Some(30), Some(35)),
            // More files than the limit: no list, and no summary.
            (Some(12_000), None, None, Some(12_000)),
            (None, Some(3), None, Some(3)),
            (None, None, Some(4), Some(4)),
            (Some(0), None, Some(4), Some(4)),
            (Some(0), Some(0), Some(4), Some(4)),
            (None, None, None, None),
            (Some(0), Some(0), Some(0), None),
        ] {
            let found = number_of_files(saved, in_summary, in_list);
            assert_eq!(found, number, "{saved:?}, {in_summary:?}, {in_list:?}");
        }
    }
}
