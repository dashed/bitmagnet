//! Database-visible compatibility generation contract for `torrent_files` retirement (#801).
//!
//! Mirrors `internal/blobmigration/consistency/compatibility_generation.go` in Go so
//! Go and Rust binaries enforce one authoritative contract at startup and mutation
//! boundaries:
//!
//! * Stored in `public.key_values` under [`COMPATIBILITY_GENERATION_KV_KEY`].
//! * Paired with physical presence of `public.torrent_files` (`to_regclass`).
//! * Local process flags alone CANNOT authorize retirement or bypass a newer DB
//!   compatibility generation.
//! * Older binary generations refuse to start or mutate against a newer DB
//!   compatibility generation (fail closed).
//! * Cleanly handles both legacy upgrades (no KV row, table exists -> Gen 1) and
//!   deployments that already lack `torrent_files` (no KV row, table absent -> Gen 3).

use std::fmt;
use std::time::Duration;

use sqlx::types::JsonValue;
use sqlx::{PgPool, Row};
use tokio::time::Instant;

use crate::bounded::BoundedError;
use crate::place::Filter;
use crate::reader::Reader;
use crate::write::{Commit, Write};

/// `public.key_values` key holding the JSON-encoded [`CompatibilityRecord`].
pub const COMPATIBILITY_GENERATION_KV_KEY: &str = "schema_compatibility:torrent_files_generation";

/// JSON schema version for [`CompatibilityRecord`].
pub const COMPATIBILITY_RECORD_VERSION: u32 = 1;

/// Generation 1: legacy dual-write (`dual_write` -> `backfill` -> `full_comparison` -> `shadow_reads`).
pub const GENERATION_LEGACY_DUAL_WRITE: u32 = 1;

/// Generation 2: blob-only fence before the rollback boundary (`blob_only` -> `final_validation`).
/// Legacy `torrent_files` reads and writes are forbidden; Gen 1 binaries are refused.
pub const GENERATION_BLOB_ONLY_FENCE: u32 = 2;

/// Generation 3: `torrent_files` physically retired past the rollback boundary (`retired`).
/// Gen 1 and Gen 2 binaries are refused; rollback requires restoring from a verified backup.
pub const GENERATION_RETIRED: u32 = 3;

const COMPAT_PATIENCE: Duration = Duration::from_secs(30);

const READ_OBSERVED_STATE_SQL: &str = "\
SELECT \
  (SELECT value FROM key_values WHERE key = $1 LIMIT 1) AS compat_value, \
  to_regclass('public.torrent_files') IS NOT NULL AS torrent_files_exists";

const UPSERT_COMPAT_RECORD_SQL: &str = "\
INSERT INTO key_values (key, value, created_at, updated_at) \
VALUES ($1, $2, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) \
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = CURRENT_TIMESTAMP";

/// The 7 stages of the `torrent_files` retirement lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetirementStage {
    DualWrite,
    Backfill,
    FullComparison,
    ShadowReads,
    BlobOnly,
    FinalValidation,
    Retired,
}

impl RetirementStage {
    /// Canonical lowercase wire name shared with Go.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DualWrite => "dual_write",
            Self::Backfill => "backfill",
            Self::FullComparison => "full_comparison",
            Self::ShadowReads => "shadow_reads",
            Self::BlobOnly => "blob_only",
            Self::FinalValidation => "final_validation",
            Self::Retired => "retired",
        }
    }

    /// Parse a canonical wire stage name.
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "dual_write" => Some(Self::DualWrite),
            "backfill" => Some(Self::Backfill),
            "full_comparison" => Some(Self::FullComparison),
            "shadow_reads" => Some(Self::ShadowReads),
            "blob_only" => Some(Self::BlobOnly),
            "final_validation" => Some(Self::FinalValidation),
            "retired" => Some(Self::Retired),
            _ => None,
        }
    }

    /// Authoritative compatibility generation required by this stage.
    #[must_use]
    pub const fn generation(self) -> u32 {
        match self {
            Self::DualWrite | Self::Backfill | Self::FullComparison | Self::ShadowReads => {
                GENERATION_LEGACY_DUAL_WRITE
            }
            Self::BlobOnly | Self::FinalValidation => GENERATION_BLOB_ONLY_FENCE,
            Self::Retired => GENERATION_RETIRED,
        }
    }
}

impl fmt::Display for RetirementStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Durable database-visible compatibility generation record stored in `public.key_values`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibilityRecord {
    pub record_version: u32,
    pub generation: u32,
    pub stage: RetirementStage,
    pub writers_drained: bool,
    pub peak_overlap_checked: bool,
    pub backup_verified: bool,
}

impl CompatibilityRecord {
    /// Construct a validated record for `stage`.
    #[must_use]
    pub const fn of_stage(
        stage: RetirementStage,
        writers_drained: bool,
        peak_overlap_checked: bool,
        backup_verified: bool,
    ) -> Self {
        Self {
            record_version: COMPATIBILITY_RECORD_VERSION,
            generation: stage.generation(),
            stage,
            writers_drained,
            peak_overlap_checked,
            backup_verified,
        }
    }

    /// Serialize to canonical JSON matching Go's `CompatibilityRecord`.
    #[must_use]
    pub fn to_json_string(&self) -> String {
        format!(
            "{{\"record_version\":{},\"generation\":{},\"stage\":\"{}\",\"writers_drained\":{},\"peak_overlap_checked\":{},\"backup_verified\":{}}}",
            self.record_version,
            self.generation,
            self.stage.as_str(),
            self.writers_drained,
            self.peak_overlap_checked,
            self.backup_verified,
        )
    }

    /// Strictly decode a JSON compatibility record.
    pub fn parse_json(raw: &str) -> Result<Self, CompatibilityError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(CompatibilityError::InconsistentState(
                "empty compatibility record".to_owned(),
            ));
        }
        let value: JsonValue = serde_json_parse(trimmed)?;
        if !value.is_object() {
            return Err(CompatibilityError::InconsistentState(
                "compatibility record must be a JSON object".to_owned(),
            ));
        }
        let record_version = read_u32_field(&value, "record_version")?;
        if record_version != COMPATIBILITY_RECORD_VERSION {
            return Err(CompatibilityError::InconsistentState(format!(
                "unsupported compatibility record version {record_version} (expected {COMPATIBILITY_RECORD_VERSION})"
            )));
        }
        let stage_raw = value
            .get("stage")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| {
                CompatibilityError::InconsistentState("missing string field 'stage'".to_owned())
            })?;
        let stage = RetirementStage::parse(stage_raw).ok_or_else(|| {
            CompatibilityError::InconsistentState(format!("unknown retirement stage {stage_raw:?}"))
        })?;
        let generation = read_u32_field(&value, "generation")?;
        if generation != stage.generation() {
            return Err(CompatibilityError::InconsistentState(format!(
                "stage '{stage}' requires generation {}, got {generation}",
                stage.generation()
            )));
        }
        let writers_drained = value
            .get("writers_drained")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        let peak_overlap_checked = value
            .get("peak_overlap_checked")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        let backup_verified = value
            .get("backup_verified")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);

        Ok(Self {
            record_version,
            generation,
            stage,
            writers_drained,
            peak_overlap_checked,
            backup_verified,
        })
    }
}

fn serde_json_parse(raw: &str) -> Result<JsonValue, CompatibilityError> {
    // `sqlx::types::JsonValue` implements `FromStr` via `serde_json`.
    raw.parse::<JsonValue>().map_err(|err| {
        CompatibilityError::InconsistentState(format!("invalid compatibility JSON: {err}"))
    })
}

fn read_u32_field(obj: &sqlx::types::JsonValue, field: &str) -> Result<u32, CompatibilityError> {
    let raw = obj.get(field).and_then(JsonValue::as_u64).ok_or_else(|| {
        CompatibilityError::InconsistentState(format!("missing integer field '{field}'"))
    })?;
    u32::try_from(raw).map_err(|_| {
        CompatibilityError::InconsistentState(format!("field '{field}' out of u32 range: {raw}"))
    })
}

/// What PostgreSQL currently reports for compatibility generation and physical table presence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedDatabaseState {
    pub record: Option<CompatibilityRecord>,
    pub torrent_files_exists: bool,
}

/// Capabilities and local configuration of a binary checked at startup and mutation boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryCompatibility {
    pub name: String,
    pub min_generation: u32,
    pub max_generation: u32,
    pub drop_compatible_reads: bool,
    pub legacy_writes_disabled: bool,
}

impl BinaryCompatibility {
    /// Retired-ready Gen 3 binary supporting Gen 1..=3 with drop-compatible reads and no legacy writes.
    #[must_use]
    pub fn retired_ready(
        name: impl Into<String>,
        drop_compatible_reads: bool,
        legacy_writes_disabled: bool,
    ) -> Self {
        Self {
            name: name.into(),
            min_generation: GENERATION_LEGACY_DUAL_WRITE,
            max_generation: GENERATION_RETIRED,
            drop_compatible_reads,
            legacy_writes_disabled,
        }
    }
}

/// Database-verified prerequisites required to transition along the 7-stage retirement lifecycle.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransitionPrereqs {
    pub backfill_complete: bool,
    pub full_parity_verified: bool,
    pub shadow_reads_passed: bool,
    pub writers_drained: bool,
    pub peak_overlap_checked: bool,
    pub backup_verified: bool,
}

/// Typed fail-closed errors returned by compatibility-generation admission, mutation, and transition checks.
#[derive(Debug, thiserror::Error)]
pub enum CompatibilityError {
    #[error("binary {binary:?} supports generations [{min_gen}..={max_gen}], but database requires generation {db_gen} (stage={stage})")]
    IncompatibleBinary {
        binary: String,
        min_gen: u32,
        max_gen: u32,
        db_gen: u32,
        stage: RetirementStage,
    },
    #[error("legacy torrent_files access forbidden at database generation {db_gen} (stage={stage}): {detail}")]
    LegacyAccessForbidden {
        db_gen: u32,
        stage: RetirementStage,
        detail: String,
    },
    #[error("inconsistent database retirement state: {0}")]
    InconsistentState(String),
    #[error("cannot roll back stage past physical retirement boundary ({from} -> {to}); restore from verified backup")]
    PastRollbackBoundary {
        from: RetirementStage,
        to: RetirementStage,
    },
    #[error("invalid retirement stage transition ({from} -> {to}): {reason}")]
    InvalidTransition {
        from: RetirementStage,
        to: RetirementStage,
        reason: &'static str,
    },
    #[error("database error while checking compatibility generation: {0}")]
    Database(#[from] BoundedError),
}

/// Resolve the effective database compatibility state from `key_values` and table presence.
///
/// * Legacy upgrade (no KV row, `torrent_files` exists) -> implicit Gen 1 (`dual_write`).
/// * Already-retired deployment (no KV row, `torrent_files` absent) -> implicit Gen 3 (`retired`).
/// * Disagreeing KV row and physical table presence -> [`CompatibilityError::InconsistentState`].
pub fn resolve_effective_state(
    observed: &ObservedDatabaseState,
) -> Result<CompatibilityRecord, CompatibilityError> {
    let Some(record) = &observed.record else {
        return Ok(if observed.torrent_files_exists {
            CompatibilityRecord::of_stage(RetirementStage::DualWrite, false, false, false)
        } else {
            CompatibilityRecord::of_stage(RetirementStage::Retired, true, false, false)
        });
    };

    if record.record_version != COMPATIBILITY_RECORD_VERSION {
        return Err(CompatibilityError::InconsistentState(format!(
            "unsupported record_version {}",
            record.record_version
        )));
    }
    if record.generation != record.stage.generation() {
        return Err(CompatibilityError::InconsistentState(format!(
            "stage '{}' requires generation {}, got {}",
            record.stage,
            record.stage.generation(),
            record.generation
        )));
    }
    if record.generation == GENERATION_RETIRED && observed.torrent_files_exists {
        return Err(CompatibilityError::InconsistentState(
            "database records generation 3 (retired) but public.torrent_files still exists"
                .to_owned(),
        ));
    }
    if record.generation < GENERATION_RETIRED && !observed.torrent_files_exists {
        return Err(CompatibilityError::InconsistentState(format!(
            "database records generation {} (stage={}) but public.torrent_files is missing",
            record.generation, record.stage
        )));
    }

    Ok(record.clone())
}

/// Enforce the database-visible compatibility generation contract at startup.
pub fn check_binary_compatibility(
    binary: &BinaryCompatibility,
    observed: &ObservedDatabaseState,
) -> Result<CompatibilityRecord, CompatibilityError> {
    let effective = resolve_effective_state(observed)?;
    if binary.min_generation < GENERATION_LEGACY_DUAL_WRITE
        || binary.max_generation < binary.min_generation
        || effective.generation < binary.min_generation
        || effective.generation > binary.max_generation
    {
        return Err(CompatibilityError::IncompatibleBinary {
            binary: binary.name.clone(),
            min_gen: binary.min_generation,
            max_gen: binary.max_generation,
            db_gen: effective.generation,
            stage: effective.stage,
        });
    }

    if effective.generation >= GENERATION_BLOB_ONLY_FENCE {
        if !binary.drop_compatible_reads {
            return Err(CompatibilityError::LegacyAccessForbidden {
                db_gen: effective.generation,
                stage: effective.stage,
                detail: format!(
                    "binary {:?} has local drop_compatible_reads=false, which cannot bypass database generation {}",
                    binary.name, effective.generation
                ),
            });
        }
        if !binary.legacy_writes_disabled {
            return Err(CompatibilityError::LegacyAccessForbidden {
                db_gen: effective.generation,
                stage: effective.stage,
                detail: format!(
                    "binary {:?} still permits legacy torrent_files writes",
                    binary.name
                ),
            });
        }
    }

    Ok(effective)
}

/// Revalidate compatibility at a mutation boundary.
pub fn check_mutation_compatibility(
    binary: &BinaryCompatibility,
    observed: &ObservedDatabaseState,
    touches_legacy_torrent_files: bool,
) -> Result<CompatibilityRecord, CompatibilityError> {
    let effective = check_binary_compatibility(binary, observed)?;
    if touches_legacy_torrent_files && effective.generation >= GENERATION_BLOB_ONLY_FENCE {
        return Err(CompatibilityError::LegacyAccessForbidden {
            db_gen: effective.generation,
            stage: effective.stage,
            detail: "mutation attempted legacy torrent_files access".to_owned(),
        });
    }
    Ok(effective)
}

/// Validate a transition along the 7-stage retirement lifecycle.
pub fn check_stage_transition(
    current: &CompatibilityRecord,
    target: RetirementStage,
    prereqs: TransitionPrereqs,
) -> Result<CompatibilityRecord, CompatibilityError> {
    use RetirementStage::{
        Backfill, BlobOnly, DualWrite, FinalValidation, FullComparison, Retired, ShadowReads,
    };

    if current.stage == Retired && target != Retired {
        return Err(CompatibilityError::PastRollbackBoundary {
            from: current.stage,
            to: target,
        });
    }

    // Explicit pre-boundary rollback while `torrent_files` still exists.
    if matches!(current.stage, BlobOnly | FinalValidation)
        && matches!(target, ShadowReads | DualWrite)
    {
        return Ok(CompatibilityRecord::of_stage(
            target,
            false,
            current.peak_overlap_checked,
            current.backup_verified,
        ));
    }

    match (current.stage, target) {
        (DualWrite, Backfill) => {
            if !prereqs.backfill_complete {
                return Err(CompatibilityError::InvalidTransition {
                    from: current.stage,
                    to: target,
                    reason: "backfill must complete first",
                });
            }
        }
        (Backfill, FullComparison) => {
            if !prereqs.backfill_complete || !prereqs.full_parity_verified {
                return Err(CompatibilityError::InvalidTransition {
                    from: current.stage,
                    to: target,
                    reason: "full parity comparison must pass",
                });
            }
        }
        (FullComparison, ShadowReads) => {
            if !prereqs.full_parity_verified || !prereqs.shadow_reads_passed {
                return Err(CompatibilityError::InvalidTransition {
                    from: current.stage,
                    to: target,
                    reason: "shadow reads must pass after full comparison",
                });
            }
        }
        (ShadowReads, BlobOnly) => {
            if !prereqs.full_parity_verified
                || !prereqs.shadow_reads_passed
                || !prereqs.writers_drained
            {
                return Err(CompatibilityError::InvalidTransition {
                    from: current.stage,
                    to: target,
                    reason: "entering blob_only requires full parity, shadow reads, and drained legacy writers",
                });
            }
        }
        (BlobOnly, FinalValidation) => {
            if !prereqs.full_parity_verified || !prereqs.writers_drained {
                return Err(CompatibilityError::InvalidTransition {
                    from: current.stage,
                    to: target,
                    reason:
                        "final_validation requires drained legacy writers and current full parity",
                });
            }
        }
        (FinalValidation, Retired) => {
            if !prereqs.full_parity_verified
                || !prereqs.writers_drained
                || !prereqs.peak_overlap_checked
                || !prereqs.backup_verified
            {
                return Err(CompatibilityError::InvalidTransition {
                    from: current.stage,
                    to: target,
                    reason: "retirement requires final validation, drained writers, peak-overlap capacity check, and verified backup",
                });
            }
        }
        _ => {
            return Err(CompatibilityError::InvalidTransition {
                from: current.stage,
                to: target,
                reason: "stage transition is not permitted (local flags alone cannot skip stages)",
            });
        }
    }

    Ok(CompatibilityRecord::of_stage(
        target,
        prereqs.writers_drained,
        prereqs.peak_overlap_checked,
        prereqs.backup_verified,
    ))
}

/// Read the database-visible compatibility generation and physical presence of `public.torrent_files`.
pub async fn read_observed_database_state(
    pool: &PgPool,
) -> Result<ObservedDatabaseState, CompatibilityError> {
    let until = Instant::now() + COMPAT_PATIENCE;
    let query = sqlx::query(READ_OBSERVED_STATE_SQL).bind(COMPATIBILITY_GENERATION_KV_KEY);
    let rows = Reader::until(pool, until).fetch_all(query).await?;
    let row = rows.into_iter().next().ok_or_else(|| {
        CompatibilityError::InconsistentState("compatibility query returned no row".to_owned())
    })?;
    let raw_val: Option<String> = row.try_get("compat_value").map_err(BoundedError::in_step)?;
    let torrent_files_exists: bool = row
        .try_get("torrent_files_exists")
        .map_err(BoundedError::in_step)?;
    let record = match raw_val {
        Some(raw) if !raw.trim().is_empty() => Some(CompatibilityRecord::parse_json(&raw)?),
        _ => None,
    };
    Ok(ObservedDatabaseState {
        record,
        torrent_files_exists,
    })
}

/// Startup admission check against PostgreSQL using the database-visible compatibility generation.
pub async fn admit_compatibility_generation(
    pool: &PgPool,
    binary: &BinaryCompatibility,
) -> Result<CompatibilityRecord, CompatibilityError> {
    let observed = read_observed_database_state(pool).await?;
    check_binary_compatibility(binary, &observed)
}

/// Persist a validated [`CompatibilityRecord`] into `public.key_values`.
pub async fn write_compatibility_record(
    pool: &PgPool,
    record: &CompatibilityRecord,
) -> Result<(), CompatibilityError> {
    if record.generation != record.stage.generation() {
        return Err(CompatibilityError::InconsistentState(format!(
            "stage '{}' requires generation {}, got {}",
            record.stage,
            record.stage.generation(),
            record.generation
        )));
    }
    let encoded = record.to_json_string();
    let until = Instant::now() + COMPAT_PATIENCE;
    let write = Write::begin(pool, until)
        .await?
        .step(Filter, async move |mut open, ()| {
            sqlx::query(UPSERT_COMPAT_RECORD_SQL)
                .bind(COMPATIBILITY_GENERATION_KV_KEY)
                .bind(encoded)
                .execute(&mut *open)
                .await
                .map_err(BoundedError::in_step)?;
            Ok::<_, BoundedError>(())
        })
        .await?;
    match write.commit().await {
        Commit::Done(()) => Ok(()),
        Commit::RolledBack(err) | Commit::Unknown(err) => Err(err.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_round_trip_and_strict_parsing() {
        let rec = CompatibilityRecord::of_stage(RetirementStage::FinalValidation, true, true, true);
        let json = rec.to_json_string();
        assert_eq!(CompatibilityRecord::parse_json(&json).unwrap(), rec);

        // Mismatched generation vs stage fails closed.
        let bad = r#"{"record_version":1,"generation":1,"stage":"retired"}"#;
        assert!(matches!(
            CompatibilityRecord::parse_json(bad),
            Err(CompatibilityError::InconsistentState(_))
        ));
    }

    #[test]
    fn handles_legacy_and_already_retired_databases() {
        let legacy = resolve_effective_state(&ObservedDatabaseState {
            record: None,
            torrent_files_exists: true,
        })
        .unwrap();
        assert_eq!(legacy.generation, GENERATION_LEGACY_DUAL_WRITE);
        assert_eq!(legacy.stage, RetirementStage::DualWrite);

        let already_retired = resolve_effective_state(&ObservedDatabaseState {
            record: None,
            torrent_files_exists: false,
        })
        .unwrap();
        assert_eq!(already_retired.generation, GENERATION_RETIRED);
        assert_eq!(already_retired.stage, RetirementStage::Retired);
    }

    #[test]
    fn old_binaries_and_local_flag_bypass_are_refused() {
        let v1 = BinaryCompatibility {
            name: "v1".to_owned(),
            min_generation: 1,
            max_generation: 1,
            drop_compatible_reads: false,
            legacy_writes_disabled: false,
        };
        let v2 = BinaryCompatibility {
            name: "v2".to_owned(),
            min_generation: 1,
            max_generation: 2,
            drop_compatible_reads: true,
            legacy_writes_disabled: true,
        };
        let v3_flag_off = BinaryCompatibility::retired_ready("v3-flag-off", false, true);
        let v3 = BinaryCompatibility::retired_ready("v3", true, true);

        let gen2 = ObservedDatabaseState {
            record: Some(CompatibilityRecord::of_stage(
                RetirementStage::BlobOnly,
                true,
                false,
                false,
            )),
            torrent_files_exists: true,
        };
        let gen3 = ObservedDatabaseState {
            record: Some(CompatibilityRecord::of_stage(
                RetirementStage::Retired,
                true,
                true,
                true,
            )),
            torrent_files_exists: false,
        };

        assert!(matches!(
            check_binary_compatibility(&v1, &gen2),
            Err(CompatibilityError::IncompatibleBinary { .. })
        ));
        assert!(matches!(
            check_binary_compatibility(&v2, &gen3),
            Err(CompatibilityError::IncompatibleBinary { .. })
        ));
        assert!(matches!(
            check_binary_compatibility(&v3_flag_off, &gen2),
            Err(CompatibilityError::LegacyAccessForbidden { .. })
        ));
        assert!(check_binary_compatibility(&v3, &gen2).is_ok());
        assert!(check_binary_compatibility(&v3, &gen3).is_ok());
        assert!(matches!(
            check_mutation_compatibility(&v3, &gen2, true),
            Err(CompatibilityError::LegacyAccessForbidden { .. })
        ));
    }

    #[test]
    fn rollback_boundary_enforced() {
        let final_val =
            CompatibilityRecord::of_stage(RetirementStage::FinalValidation, true, true, true);
        let rolled_back = check_stage_transition(
            &final_val,
            RetirementStage::ShadowReads,
            TransitionPrereqs::default(),
        )
        .unwrap();
        assert_eq!(rolled_back.stage, RetirementStage::ShadowReads);
        assert_eq!(rolled_back.generation, GENERATION_LEGACY_DUAL_WRITE);

        let retired = CompatibilityRecord::of_stage(RetirementStage::Retired, true, true, true);
        assert!(matches!(
            check_stage_transition(
                &retired,
                RetirementStage::BlobOnly,
                TransitionPrereqs::default()
            ),
            Err(CompatibilityError::PastRollbackBoundary { .. })
        ));
    }
}
