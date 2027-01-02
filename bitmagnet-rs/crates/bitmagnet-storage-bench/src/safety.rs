//! Fail-closed disposable-database safety guard for benchmark & smoke runs.
//!
//! Command 2 (`benchmark` / `smoke`) mutates or queries a disposable restore.
//! It must NEVER run against a non-disposable or production database by accident.

use url::Url;

/// Minimum Goose migration head required for the storage benchmark schema
/// (`files_data`, `file_extensions`, `torrent_file_summary`, `info_hash_v1`,
/// `info_hash_v2`, `budgeted_count`).
pub(crate) const MIN_REQUIRED_GOOSE_MIGRATION: i64 = 26;

/// Core tables required to execute the 12-class benchmark workload.
pub(crate) const REQUIRED_BENCHMARK_TABLES: &[&str] = &[
    "torrents",
    "torrent_contents",
    "torrents_torrent_sources",
    "torrent_file_summary",
];

/// Tokens in a PostgreSQL database name that identify it as disposable.
const DISPOSABLE_NAME_MARKERS: &[&str] = &[
    "disposable",
    "bench",
    "smoke",
    "scratch",
    "ephemeral",
    "restore",
    "test",
    "replay",
    "tmp",
];

/// Marker substring recognized inside `pg_shdescription` (`COMMENT ON DATABASE ...`).
pub(crate) const DISPOSABLE_COMMENT_MARKER: &str = "bitmagnet:disposable";

/// Caller-supplied safety policy for Command 2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DisposableGuardConfig {
    /// Explicit CLI flag `--allow-disposable-dsn`. Required before any DB access.
    pub(crate) allow_disposable_dsn: bool,
    /// Optional explicit confirmation matching `current_database()` exactly.
    pub(crate) confirm_disposable_db: Option<String>,
    /// Optional exact Goose head assertion (if omitted, requires `>= MIN_REQUIRED_GOOSE_MIGRATION`).
    pub(crate) expected_goose_version: Option<i64>,
}

/// Runtime facts inspected on the target PostgreSQL database before running benchmarks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TargetDatabaseFacts {
    pub(crate) database_name: String,
    pub(crate) database_comment: Option<String>,
    pub(crate) has_disposable_marker_table: bool,
    pub(crate) applied_goose_head: Option<i64>,
    pub(crate) present_tables: Vec<String>,
}

/// Typed refusal reasons for [`DisposableGuardConfig`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum DisposableGuardError {
    #[error(
        "refusing to run benchmark against a database without --allow-disposable-dsn; pass --allow-disposable-dsn only for a disposable restore or scratch database"
    )]
    MissingAllowFlag,
    #[error(
        "refusing to run benchmark against database {database_name:?}: database name does not contain a disposable marker ({markers:?}), lacks a '{comment_marker}' database comment or bitmagnet_disposable_marker table, and does not match --confirm-disposable-db"
    )]
    NotMarkedDisposable {
        database_name: String,
        markers: &'static [&'static str],
        comment_marker: &'static str,
    },
    #[error(
        "refusing to run benchmark: --confirm-disposable-db={confirmed:?} does not match connected database {actual:?}"
    )]
    ConfirmationMismatch { confirmed: String, actual: String },
    #[error(
        "refusing to run benchmark: incompatible Goose migration head {actual:?} (expected {expected})"
    )]
    IncompatibleGooseHead {
        actual: Option<i64>,
        expected: String,
    },
    #[error("refusing to run benchmark: required tables missing from schema: {missing:?}")]
    MissingRequiredTables { missing: Vec<String> },
    #[error("refusing to run benchmark: database name looks like production ({database_name:?})")]
    ProductionNameRejected { database_name: String },
}

/// Fast pre-connect check that runs before opening a database socket.
pub(crate) fn check_pre_connect(
    config: &DisposableGuardConfig,
    dsn_or_dbname: Option<&str>,
) -> Result<(), DisposableGuardError> {
    if !config.allow_disposable_dsn {
        return Err(DisposableGuardError::MissingAllowFlag);
    }
    if let Some(raw) = dsn_or_dbname {
        let name = extract_db_name(raw);
        if looks_like_production_name(&name)
            && config.confirm_disposable_db.as_deref() != Some(&name)
        {
            return Err(DisposableGuardError::ProductionNameRejected {
                database_name: name,
            });
        }
    }
    Ok(())
}

/// Authoritative post-connect safety and schema-compatibility verification.
pub(crate) fn verify_disposable_target(
    config: &DisposableGuardConfig,
    facts: &TargetDatabaseFacts,
) -> Result<(), DisposableGuardError> {
    if !config.allow_disposable_dsn {
        return Err(DisposableGuardError::MissingAllowFlag);
    }

    if let Some(confirmed) = &config.confirm_disposable_db {
        if confirmed != &facts.database_name {
            return Err(DisposableGuardError::ConfirmationMismatch {
                confirmed: confirmed.clone(),
                actual: facts.database_name.clone(),
            });
        }
    } else {
        if looks_like_production_name(&facts.database_name) {
            return Err(DisposableGuardError::ProductionNameRejected {
                database_name: facts.database_name.clone(),
            });
        }
        let has_name_marker = has_disposable_name_marker(&facts.database_name);
        let has_comment_marker = facts
            .database_comment
            .as_deref()
            .is_some_and(|c| c.to_ascii_lowercase().contains(DISPOSABLE_COMMENT_MARKER));
        if !has_name_marker && !has_comment_marker && !facts.has_disposable_marker_table {
            return Err(DisposableGuardError::NotMarkedDisposable {
                database_name: facts.database_name.clone(),
                markers: DISPOSABLE_NAME_MARKERS,
                comment_marker: DISPOSABLE_COMMENT_MARKER,
            });
        }
    }

    match (config.expected_goose_version, facts.applied_goose_head) {
        (Some(expected), Some(actual)) if actual == expected => {}
        (Some(expected), actual) => {
            return Err(DisposableGuardError::IncompatibleGooseHead {
                actual,
                expected: format!("exact version {expected}"),
            });
        }
        (None, Some(actual)) if actual >= MIN_REQUIRED_GOOSE_MIGRATION => {}
        (None, actual) => {
            return Err(DisposableGuardError::IncompatibleGooseHead {
                actual,
                expected: format!(">= {MIN_REQUIRED_GOOSE_MIGRATION}"),
            });
        }
    }

    let missing: Vec<String> = REQUIRED_BENCHMARK_TABLES
        .iter()
        .filter(|required| !facts.present_tables.iter().any(|t| t == *required))
        .map(|name| (*name).to_owned())
        .collect();
    if !missing.is_empty() {
        return Err(DisposableGuardError::MissingRequiredTables { missing });
    }

    Ok(())
}

fn has_disposable_name_marker(db_name: &str) -> bool {
    let lower = db_name.to_ascii_lowercase();
    DISPOSABLE_NAME_MARKERS
        .iter()
        .any(|marker| lower.contains(marker))
}

fn looks_like_production_name(db_name: &str) -> bool {
    let lower = db_name.to_ascii_lowercase();
    lower.contains("prod") || lower.contains("live") || lower.contains("primary")
}

fn extract_db_name(raw: &str) -> String {
    if let Ok(url) = Url::parse(raw) {
        let trimmed = url.path().trim_start_matches('/');
        if !trimmed.is_empty() {
            return trimmed.to_owned();
        }
    }
    raw.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_facts(database_name: &str) -> TargetDatabaseFacts {
        TargetDatabaseFacts {
            database_name: database_name.to_owned(),
            database_comment: None,
            has_disposable_marker_table: false,
            applied_goose_head: Some(48),
            present_tables: REQUIRED_BENCHMARK_TABLES
                .iter()
                .map(|t| (*t).to_owned())
                .collect(),
        }
    }

    #[test]
    fn refuses_without_allow_flag() {
        let cfg = DisposableGuardConfig {
            allow_disposable_dsn: false,
            confirm_disposable_db: None,
            expected_goose_version: None,
        };
        assert_eq!(
            check_pre_connect(&cfg, Some("postgres://localhost/bitmagnet_bench")),
            Err(DisposableGuardError::MissingAllowFlag)
        );
        assert_eq!(
            verify_disposable_target(&cfg, &valid_facts("bitmagnet_bench")),
            Err(DisposableGuardError::MissingAllowFlag)
        );
    }

    #[test]
    fn refuses_unmarked_or_production_db_names() {
        let cfg = DisposableGuardConfig {
            allow_disposable_dsn: true,
            confirm_disposable_db: None,
            expected_goose_version: None,
        };
        assert!(matches!(
            verify_disposable_target(&cfg, &valid_facts("bitmagnet")),
            Err(DisposableGuardError::NotMarkedDisposable { .. })
        ));
        assert!(matches!(
            verify_disposable_target(&cfg, &valid_facts("bitmagnet_prod")),
            Err(DisposableGuardError::ProductionNameRejected { .. })
        ));
    }

    #[test]
    fn accepts_disposable_markers_or_exact_confirmation() {
        let cfg = DisposableGuardConfig {
            allow_disposable_dsn: true,
            confirm_disposable_db: None,
            expected_goose_version: None,
        };
        assert_eq!(
            verify_disposable_target(&cfg, &valid_facts("bitmagnet_restore_bench")),
            Ok(())
        );

        let mut commented = valid_facts("bitmagnet");
        commented.database_comment = Some("throwaway bitmagnet:disposable snapshot".to_owned());
        assert_eq!(verify_disposable_target(&cfg, &commented), Ok(()));

        let confirmed_cfg = DisposableGuardConfig {
            allow_disposable_dsn: true,
            confirm_disposable_db: Some("bitmagnet".to_owned()),
            expected_goose_version: Some(48),
        };
        assert_eq!(
            verify_disposable_target(&confirmed_cfg, &valid_facts("bitmagnet")),
            Ok(())
        );
    }

    #[test]
    fn refuses_mismatched_confirmation_or_incompatible_schema() {
        let cfg = DisposableGuardConfig {
            allow_disposable_dsn: true,
            confirm_disposable_db: Some("other_db".to_owned()),
            expected_goose_version: None,
        };
        assert!(matches!(
            verify_disposable_target(&cfg, &valid_facts("bitmagnet")),
            Err(DisposableGuardError::ConfirmationMismatch { .. })
        ));

        let old_cfg = DisposableGuardConfig {
            allow_disposable_dsn: true,
            confirm_disposable_db: None,
            expected_goose_version: None,
        };
        let mut old_facts = valid_facts("bitmagnet_smoke");
        old_facts.applied_goose_head = Some(20);
        assert!(matches!(
            verify_disposable_target(&old_cfg, &old_facts),
            Err(DisposableGuardError::IncompatibleGooseHead { .. })
        ));

        let mut missing_table_facts = valid_facts("bitmagnet_smoke");
        missing_table_facts
            .present_tables
            .retain(|t| t != "torrent_file_summary");
        assert!(matches!(
            verify_disposable_target(&old_cfg, &missing_table_facts),
            Err(DisposableGuardError::MissingRequiredTables { .. })
        ));
    }
}
