//! The changes that a follower reads: which torrents changed, and when.
//!
//! Three tables name changed torrents, and each follower reads those that can
//! change its documents. All of them are read alike: a half-open window
//! `(since, until]` of epoch seconds, in pages, in the order `(time, info_hash)`.
//! The hash breaks ties, because one transaction can give any number of rows the
//! same time.

use bitmagnet_model::InfoHash;
use sqlx::{PgPool, Row};

use crate::error::{DbError, Result};

/// A table whose rows name changed torrents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeSource {
    /// `deleted_torrents`, which a trigger on `torrents` fills (migration 00024).
    /// A row stays when its torrent comes back, so it says that the torrent
    /// changed, not that it is gone.
    Deleted,
    /// `torrents`, which the crawler and the importer write.
    Torrents,
    /// `torrent_contents`. The processor writes a classification here and leaves
    /// `torrents` as it is.
    Contents,
}

/// One row of a [`ChangeSource`], and the cursor for the page after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangedTorrentKey {
    pub info_hash: InfoHash,
    /// The row's time as PostgreSQL prints it, with every digit.
    changed_at: String,
}

/// The time stays a plain column in the `WHERE` tuple and in `ORDER BY`, so its
/// index applies. The first page starts after `('-infinity', '')`: a condition
/// that a `NULL` cursor turns off would keep a generic plan from using the index.
///
/// Only v1 hashes are read. No index holds the others, whose 32 bytes are not an
/// [`InfoHash`], and one such row must not stop a follower.
macro_rules! changed_keys_sql {
    ($table:literal, $time:literal) => {
        concat!(
            "SELECT info_hash, ",
            $time,
            "::text AS changed_at FROM ",
            $table,
            " WHERE ",
            $time,
            " > to_timestamp($1) AND ",
            $time,
            " <= to_timestamp($2) AND (",
            $time,
            ", info_hash) > ($3::timestamptz, $4::bytea) \
             AND octet_length(info_hash) = 20 ORDER BY ",
            $time,
            " ASC, info_hash ASC LIMIT $5"
        )
    };
}

const DELETED_SQL: &str = changed_keys_sql!("deleted_torrents", "deleted_at");
const TORRENTS_SQL: &str = changed_keys_sql!("torrents", "updated_at");
const CONTENTS_SQL: &str = changed_keys_sql!("torrent_contents", "updated_at");

/// Reads up to `limit` rows of `source` whose time is in `(since_epoch,
/// until_epoch]`, after the row `after`. An empty page is the end of the window, so a
/// `limit` below one counts as one.
///
/// `until_epoch` must lie behind the present by more than any transaction takes
/// to commit: rows take their time when their transaction begins, so a later
/// commit adds rows to a window that has been read.
///
/// A torrent can be named more than once, by several sources and by several rows
/// of [`ChangeSource::Contents`].
///
/// Old rows of [`ChangeSource::Deleted`] get pruned, and a page does not say whether some
/// are gone. Ask [`deletions_after`](crate::deletions_after) once the last page is read.
pub async fn read_changed_torrent_keys(
    pool: &PgPool,
    source: ChangeSource,
    since_epoch: i64,
    until_epoch: i64,
    after: Option<&ChangedTorrentKey>,
    limit: i64,
) -> Result<Vec<ChangedTorrentKey>> {
    let sql = match source {
        ChangeSource::Deleted => DELETED_SQL,
        ChangeSource::Torrents => TORRENTS_SQL,
        ChangeSource::Contents => CONTENTS_SQL,
    };
    let (after_time, after_hash) = match after {
        Some(key) => (key.changed_at.as_str(), key.info_hash.as_slice()),
        None => ("-infinity", &[][..]),
    };
    let until = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    let rows = crate::Reader::until(pool, until)
        .fetch_all(
            sqlx::query(sql)
                .bind(since_epoch)
                .bind(until_epoch)
                .bind(after_time)
                .bind(after_hash)
                .bind(limit.max(1)),
        )
        .await?;

    rows.iter()
        .map(|row| {
            let raw: Vec<u8> = row.try_get("info_hash")?;
            Ok(ChangedTorrentKey {
                info_hash: InfoHash::from_slice(&raw)
                    .map_err(|e| DbError::Decode(format!("info_hash: {e}")))?,
                changed_at: row.try_get("changed_at")?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The time must stay a plain column, or its index does not apply.
    #[test]
    fn the_window_and_the_order_use_the_plain_time_column() {
        for (sql, table, time) in [
            (DELETED_SQL, "deleted_torrents", "deleted_at"),
            (TORRENTS_SQL, "torrents", "updated_at"),
            (CONTENTS_SQL, "torrent_contents", "updated_at"),
        ] {
            assert_eq!(
                sql,
                format!(
                    "SELECT info_hash, {time}::text AS changed_at FROM {table} \
                     WHERE {time} > to_timestamp($1) AND {time} <= to_timestamp($2) \
                     AND ({time}, info_hash) > ($3::timestamptz, $4::bytea) \
                     AND octet_length(info_hash) = 20 \
                     ORDER BY {time} ASC, info_hash ASC LIMIT $5"
                )
            );
        }
    }
}
