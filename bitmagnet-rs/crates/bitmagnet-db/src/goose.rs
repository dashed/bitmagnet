//! Read-only admission checks for the migration history owned by Goose.
//!
//! Goose identifies history rows by the monotonically increasing `id`, not by
//! timestamp. Historical Goose versions recorded rollback rows with
//! `is_applied = false`, and a later reapply can add another row for the same
//! migration version. Admission must therefore use only the newest row for
//! each version before selecting the first currently-applied row in descending
//! identity order, exactly as `goose.EnsureDBVersionContext` does.

use std::collections::HashSet;

use sqlx::{PgPool, Row};

use crate::error::{DbError, Result};

/// The exact read-only query used to obtain Goose's ordered version history.
///
/// `id DESC` matches Goose's own PostgreSQL `ListMigrations` contract. The
/// newest-row-per-version projection remains explicit Rust logic so rollback
/// and reapply histories can be tested without a database.
const GOOSE_VERSION_HISTORY_SQL: &str = "SELECT id, version_id, is_applied\
\nFROM goose_db_version\
\nORDER BY id DESC";

/// The newest migration in the repository's `migrations/`. A test here fails when
/// a migration is added without changing it, so other tests need no number of
/// their own.
///
/// It is not a requirement: each program states the version it needs.
pub const NEWEST_MIGRATION: i64 = 49;

/// The migration version Goose considers to be the current applied head.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GooseAppliedHead {
    /// Goose migration version, such as `33` for `00033_*.sql`.
    pub version: i64,
}

/// A typed failure from an exact migration-head admission assertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum GooseHeadMismatch {
    /// The version table contained no currently-applied migration row.
    #[error("no applied Goose migration; required version {required}")]
    Missing {
        /// Version required by the caller.
        required: i64,
    },
    /// The database is at a different migration head than the caller requires.
    #[error("Goose migration head is {actual}; required version {required}")]
    Unexpected {
        /// Version required by the caller.
        required: i64,
        /// Version observed in the database.
        actual: i64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GooseHistoryRow {
    id: i32,
    version: i64,
    is_applied: bool,
}

/// Reads the effective applied migration head from `goose_db_version`.
///
/// This does not create the Goose table and never applies or rolls back a
/// migration. A missing table is therefore returned as the underlying SQLx
/// error, which keeps application admission fail-closed.
pub async fn read_goose_applied_head(pool: &PgPool) -> Result<Option<GooseAppliedHead>> {
    let until = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let rows = crate::Reader::until(pool, until)
        .fetch_all(sqlx::query(GOOSE_VERSION_HISTORY_SQL))
        .await?;
    let history = rows
        .into_iter()
        .map(|row| {
            Ok(GooseHistoryRow {
                id: row.try_get("id")?,
                version: row.try_get("version_id")?,
                is_applied: row.try_get("is_applied")?,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(project_applied_head(history))
}

/// Requires an exact Goose applied head for fail-closed application admission.
pub fn assert_goose_applied_head(
    actual: Option<GooseAppliedHead>,
    required: i64,
) -> std::result::Result<GooseAppliedHead, GooseHeadMismatch> {
    match actual {
        Some(head) if head.version == required => Ok(head),
        Some(head) => Err(GooseHeadMismatch::Unexpected {
            required,
            actual: head.version,
        }),
        None => Err(GooseHeadMismatch::Missing { required }),
    }
}

/// Why a program can't work with a database.
#[derive(Debug, thiserror::Error)]
pub enum PgAdmissionError {
    /// The required migration version is not meaningful.
    #[error("required Goose migration version must be positive, got {required}")]
    InvalidRequiredVersion {
        /// Version required by the caller.
        required: i64,
    },
    /// Reading Goose's effective applied head failed.
    #[error("could not read the applied Goose migration head: {0}")]
    Read(#[source] DbError),
    /// The effective applied head is absent or different.
    #[error("database failed the exact Goose migration-head assertion: {0}")]
    Head(#[source] GooseHeadMismatch),
}

/// Lets a program start only if its database has exactly the migration that its deployment names.
///
/// This never creates the Goose table and never applies or rolls back a migration.
pub async fn admit_pg(
    pool: &PgPool,
    required: i64,
) -> std::result::Result<GooseAppliedHead, PgAdmissionError> {
    if required <= 0 {
        return Err(PgAdmissionError::InvalidRequiredVersion { required });
    }
    let actual = read_goose_applied_head(pool)
        .await
        .map_err(PgAdmissionError::Read)?;
    assert_goose_applied_head(actual, required).map_err(PgAdmissionError::Head)
}

fn project_applied_head(
    history: impl IntoIterator<Item = GooseHistoryRow>,
) -> Option<GooseAppliedHead> {
    let mut history = history.into_iter().collect::<Vec<_>>();
    history.sort_unstable_by_key(|row| std::cmp::Reverse(row.id));

    let mut seen_versions = HashSet::new();
    history
        .into_iter()
        .filter(|row| seen_versions.insert(row.version))
        .find(|row| row.is_applied)
        .map(|row| GooseAppliedHead {
            version: row.version,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: i32, version: i64, is_applied: bool) -> GooseHistoryRow {
        GooseHistoryRow {
            id,
            version,
            is_applied,
        }
    }

    #[test]
    fn newest_migration_is_the_last_file_in_migrations() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../migrations");
        let newest = std::fs::read_dir(dir)
            .expect("read migrations/")
            .filter_map(|entry| {
                let name = entry.expect("list migrations/").file_name();
                let (number, rest) = name.to_str()?.split_once('_')?;
                rest.ends_with(".sql").then(|| number.parse::<i64>().ok())?
            })
            .max();
        assert_eq!(newest, Some(NEWEST_MIGRATION));
    }

    #[test]
    fn sql_shape_orders_by_goose_row_identity() {
        assert_eq!(
            GOOSE_VERSION_HISTORY_SQL,
            "SELECT id, version_id, is_applied\nFROM goose_db_version\nORDER BY id DESC"
        );
        assert!(!GOOSE_VERSION_HISTORY_SQL.contains("MAX(version_id)"));
        assert!(!GOOSE_VERSION_HISTORY_SQL.contains("tstamp"));
    }

    #[test]
    fn projection_uses_only_the_newest_state_for_each_version() {
        let head = project_applied_head([
            row(1, 0, true),
            row(2, 1, true),
            row(3, 2, true),
            row(4, 3, true),
            row(5, 3, false),
        ]);

        assert_eq!(head, Some(GooseAppliedHead { version: 2 }));
    }

    #[test]
    fn projection_recognizes_a_reapply_after_rollback() {
        let head = project_applied_head([
            row(9, 3, true),
            row(2, 1, true),
            row(8, 3, false),
            row(7, 2, false),
            row(3, 2, true),
            row(4, 3, true),
            row(1, 0, true),
        ]);

        assert_eq!(head, Some(GooseAppliedHead { version: 3 }));
    }

    #[test]
    fn projection_matches_goose_first_applied_not_numeric_max() {
        let head = project_applied_head([row(12, 2, true), row(11, 3, true), row(1, 0, true)]);

        assert_eq!(head, Some(GooseAppliedHead { version: 2 }));
    }

    #[test]
    fn projection_is_independent_of_query_iteration_order() {
        let ascending = [
            row(1, 0, true),
            row(2, 1, true),
            row(3, 2, true),
            row(4, 2, false),
        ];
        let descending = ascending.into_iter().rev().collect::<Vec<_>>();

        assert_eq!(
            project_applied_head(ascending),
            project_applied_head(descending)
        );
        assert_eq!(
            project_applied_head(ascending),
            Some(GooseAppliedHead { version: 1 })
        );
    }

    #[test]
    fn assertion_is_exact_and_typed() {
        let head = GooseAppliedHead { version: 33 };
        assert_eq!(assert_goose_applied_head(Some(head), 33), Ok(head));
        assert_eq!(
            assert_goose_applied_head(Some(head), 34),
            Err(GooseHeadMismatch::Unexpected {
                required: 34,
                actual: 33,
            })
        );
        assert_eq!(
            assert_goose_applied_head(None, 33),
            Err(GooseHeadMismatch::Missing { required: 33 })
        );
    }

    #[tokio::test]
    async fn invalid_required_version_fails_before_database_access() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/bitmagnet")
            .expect("lazy PostgreSQL pool");
        assert!(matches!(
            admit_pg(&pool, 0).await,
            Err(PgAdmissionError::InvalidRequiredVersion { required: 0 })
        ));
    }
}
