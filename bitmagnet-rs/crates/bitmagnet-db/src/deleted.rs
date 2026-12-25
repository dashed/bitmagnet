//! The L2 deletion-audit reader.
//!
//! Hard-deleted torrents vanish from `torrents`, so the delta carve cannot see
//! them — the audit table `deleted_torrents` (a tiny `AFTER DELETE` trigger
//! target on `torrents`; source-owned DDL ships in
//! `migrations/00024_l1_l2_l3_follow_contract.sql`, while homelab keeps an
//! idempotent adoption playbook for already-deployed clusters) records each
//! deletion:
//!
//! ```sql
//! CREATE TABLE deleted_torrents (
//!     info_hash  bytea PRIMARY KEY,
//!     deleted_at timestamptz NOT NULL DEFAULT now()
//! );
//! ```
//!
//! The delta job reads the same half-open `(since, until]` window it carves
//! changes with (both bounds commit-visibility-lagged) and tombstones the
//! result — the read-time anti-join makes a pure-tombstone torrent vanish.
//! Re-added-then-redeleted torrents upsert `deleted_at`, so a hash can appear
//! in a later window again; tombstoning an already-absent hash is harmless.

use bitmagnet_model::InfoHash;
use sqlx::PgPool;

use crate::changes::{read_changed_torrent_keys, ChangeSource};
use crate::error::Result;

/// SQL for [`prune_deleted_torrents`]. A merge-base cut is inclusive: every
/// deletion at or before it has been folded into the new base.
///
/// Whoever deletes such a torrent again writes the same rows, in an order of its own. A prune that
/// waits for them can deadlock with it. So it leaves out every row that is locked: that one gets
/// the time of the new deletion, or is still there for the next prune.
const PRUNE_DELETED_SQL: &str = "\
WITH old AS (\
  SELECT info_hash FROM deleted_torrents \
  WHERE deleted_at <= to_timestamp($1) \
  FOR UPDATE SKIP LOCKED\
) \
DELETE FROM deleted_torrents USING old \
WHERE deleted_torrents.info_hash = old.info_hash";

/// Reads the info hashes of all torrents hard-deleted in the half-open window
/// `(since_epoch, until_epoch]` from the `deleted_torrents` audit table, in pages
/// of `page_size`. The result is never cut short: a caller moves its watermark to
/// `until_epoch`, and would not see the missing rows again.
///
/// A caller that need not hold them all at once reads the pages itself, with
/// [`read_changed_torrent_keys`].
pub async fn read_deleted_torrents(
    pool: &PgPool,
    since_epoch: i64,
    until_epoch: i64,
    page_size: i64,
) -> Result<Vec<InfoHash>> {
    let mut out = Vec::new();
    let mut after = None;
    loop {
        let page = read_changed_torrent_keys(
            pool,
            ChangeSource::Deleted,
            since_epoch,
            until_epoch,
            after.as_ref(),
            page_size,
        )
        .await?;
        if page.is_empty() {
            return Ok(out);
        }
        out.extend(page.iter().map(|key| key.info_hash));
        after = page.into_iter().last();
    }
}

/// Delete audit tombstones at or before `cutoff_epoch`, returning the number of
/// rows removed. Callers must derive the cutoff from a successfully published
/// merge-base cut (normally with an additional safety margin).
///
/// It waits for nobody, and leaves out the rows that somebody else is writing. The role needs
/// `SELECT`, `DELETE`, and `UPDATE` on one of the columns, which PostgreSQL wants for the lock.
pub async fn prune_deleted_torrents(pool: &PgPool, cutoff_epoch: i64) -> Result<u64> {
    let result = sqlx::query(PRUNE_DELETED_SQL)
        .bind(cutoff_epoch)
        .execute(pool)
        .await?;
    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prune_deleted_sql_shape() {
        assert!(PRUNE_DELETED_SQL.contains("DELETE FROM deleted_torrents"));
        assert!(PRUNE_DELETED_SQL.contains("deleted_at <= to_timestamp($1)"));
    }

    /// End-to-end prune semantics against a live PostgreSQL. A single-connection
    /// pool plus a TEMP table shadows the real audit table, so this test cannot
    /// prune production tombstones. Ignored by default:
    ///
    /// ```sh
    /// BITMAGNET_POSTGRES_DSN=postgres://postgres@localhost/bitmagnet \
    ///   cargo test -p bitmagnet-db deleted::tests -- --ignored
    /// ```
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
    async fn prune_keeps_newer_rows_and_a_read_returns_all_of_them() {
        let mut config = crate::DbConfig::from_env().expect("postgres config from env");
        config.max_connections = 1;
        let pool = crate::connect(&config).await.expect("connect to postgres");
        sqlx::query(
            "CREATE TEMP TABLE deleted_torrents (\
             info_hash bytea PRIMARY KEY, \
             deleted_at timestamptz NOT NULL)",
        )
        .execute(&pool)
        .await
        .expect("create temporary deleted_torrents table");

        let cutoff = 1_700_000_000_i64;
        for (byte, deleted_at) in [(1_u8, cutoff - 20), (2, cutoff - 10), (3, cutoff + 10)] {
            sqlx::query(
                "INSERT INTO deleted_torrents (info_hash, deleted_at) \
                 VALUES ($1, to_timestamp($2))",
            )
            .bind(vec![byte; 20])
            .bind(deleted_at)
            .execute(&pool)
            .await
            .expect("seed deleted torrent");
        }

        let rows_deleted = prune_deleted_torrents(&pool, cutoff)
            .await
            .expect("prune deleted torrents");
        assert_eq!(rows_deleted, 2);

        let newer = read_deleted_torrents(&pool, cutoff, cutoff + 20, 10)
            .await
            .expect("read retained tombstones");
        assert_eq!(newer, vec![InfoHash::from_slice(&[3; 20]).unwrap()]);

        // Three more at one time, and a v2 hash, which no index has.
        for hash in [vec![6_u8; 20], vec![5; 20], vec![4; 20], vec![9; 32]] {
            sqlx::query("INSERT INTO deleted_torrents VALUES ($1, to_timestamp($2))")
                .bind(hash)
                .bind(cutoff + 10)
                .execute(&pool)
                .await
                .expect("seed deleted torrent");
        }
        for page_size in [0, 1, 2, 3, 4, 10] {
            let all = read_deleted_torrents(&pool, cutoff, cutoff + 20, page_size)
                .await
                .expect("read the whole window");
            let bytes: Vec<u8> = all.iter().map(|hash| hash.as_slice()[0]).collect();
            assert_eq!(bytes, [3, 4, 5, 6], "pages of {page_size}");
        }
    }
}
