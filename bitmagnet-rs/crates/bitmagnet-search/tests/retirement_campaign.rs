//! Ephyra randomized history tests and planted negative-control mutations for the
//! `torrent_files` 7-stage retirement lifecycle and database-visible compatibility
//! generation contract (#801).

use std::time::Duration;

use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, run_for, Refusal, Seen};
use bitmagnet_db::{
    check_binary_compatibility, check_mutation_compatibility, check_stage_transition,
    resolve_effective_state, BinaryCompatibility, CompatibilityError, CompatibilityRecord,
    ObservedDatabaseState, RetirementStage, TransitionPrereqs, COMPATIBILITY_GENERATION_KV_KEY,
    COMPATIBILITY_RECORD_VERSION, GENERATION_BLOB_ONLY_FENCE, GENERATION_LEGACY_DUAL_WRITE,
    GENERATION_RETIRED,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    LocalFlagBypass,
    IgnoresDbGeneration,
    SkipsWriterDrain,
    SkipsPeakOverlap,
    RollbackPastBoundary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    AdvanceNextStage,
    Backfill,
    FullComparison,
    ShadowReads,
    CheckPeakOverlap,
    VerifyBackup,
    DrainWriters,
    ToggleLocalFlag(bool),
    EnterBlobOnly,
    FinalValidation,
    Retire,
    ConcurrentWrite,
    LiveRepair,
    RollbackBeforeBoundary,
    AttemptIllegalRollback,
    RestoreFromBackup,
    ProbeOldBinary(u32),
    ProbeLegacyMutation,
    LocalFlagShortcutRetire,
}

#[derive(Debug, Clone)]
struct Harness {
    record: CompatibilityRecord,
    table_exists: bool,
    local_flag_drop_compatible: bool,
    backfill_complete: bool,
    full_parity_verified: bool,
    shadow_reads_passed: bool,
    writers_drained: bool,
    peak_overlap_checked: bool,
    backup_verified: bool,
    fault: Fault,
}

impl Harness {
    fn new(fault: Fault) -> Self {
        Self {
            record: CompatibilityRecord::of_stage(RetirementStage::DualWrite, false, false, false),
            table_exists: true,
            local_flag_drop_compatible: false,
            backfill_complete: false,
            full_parity_verified: false,
            shadow_reads_passed: false,
            writers_drained: false,
            peak_overlap_checked: false,
            backup_verified: false,
            fault,
        }
    }

    fn prereqs(&self) -> TransitionPrereqs {
        TransitionPrereqs {
            backfill_complete: self.backfill_complete,
            full_parity_verified: self.full_parity_verified,
            shadow_reads_passed: self.shadow_reads_passed,
            writers_drained: self.writers_drained,
            peak_overlap_checked: self.peak_overlap_checked,
            backup_verified: self.backup_verified,
        }
    }

    fn observed(&self) -> ObservedDatabaseState {
        ObservedDatabaseState {
            record: Some(self.record.clone()),
            torrent_files_exists: self.table_exists,
        }
    }

    fn truly_safe_to_retire(&self) -> bool {
        self.record.stage == RetirementStage::FinalValidation
            && self.record.generation == GENERATION_BLOB_ONLY_FENCE
            && self.table_exists
            && self.backfill_complete
            && self.full_parity_verified
            && self.shadow_reads_passed
            && self.writers_drained
            && self.peak_overlap_checked
            && self.backup_verified
    }

    fn apply(&mut self, step: Step, seen: &mut Seen) -> Result<(), Refusal> {
        use RetirementStage::{
            Backfill, BlobOnly, DualWrite, FinalValidation, FullComparison, Retired, ShadowReads,
        };

        // Round-trip wire JSON check on every step.
        let wire = self.record.to_json_string();
        let parsed = CompatibilityRecord::parse_json(&wire).map_err(|e| {
            Refusal::new(
                "compatibility record json round-trip failed",
                format!("{e} ({wire})"),
            )
        })?;
        if parsed != self.record || parsed.record_version != COMPATIBILITY_RECORD_VERSION {
            return Err(Refusal::new(
                "compatibility record json diverged",
                format!("expected {:?}, got {parsed:?}", self.record),
            ));
        }

        match step {
            Step::AdvanceNextStage => {
                let next_step = match self.record.stage {
                    DualWrite => Step::Backfill,
                    Backfill => Step::FullComparison,
                    FullComparison => Step::ShadowReads,
                    ShadowReads => {
                        if !self.writers_drained {
                            Step::DrainWriters
                        } else {
                            Step::EnterBlobOnly
                        }
                    }
                    BlobOnly => Step::FinalValidation,
                    FinalValidation => {
                        if !self.peak_overlap_checked {
                            Step::CheckPeakOverlap
                        } else if !self.backup_verified {
                            Step::VerifyBackup
                        } else {
                            Step::Retire
                        }
                    }
                    Retired => Step::AttemptIllegalRollback,
                };
                return self.apply(next_step, seen);
            }
            Step::Backfill => {
                if self.record.stage == DualWrite && self.table_exists {
                    self.backfill_complete = true;
                    let next =
                        check_stage_transition(&self.record, Backfill, self.prereqs()).unwrap();
                    self.record = next;
                    seen.mark(true, "completed backfill");
                }
            }
            Step::FullComparison => {
                if self.record.stage == Backfill && self.backfill_complete && self.table_exists {
                    self.full_parity_verified = true;
                    let next = check_stage_transition(&self.record, FullComparison, self.prereqs())
                        .unwrap();
                    self.record = next;
                    seen.mark(true, "completed full comparison");
                }
            }
            Step::ShadowReads => {
                if self.record.stage == FullComparison
                    && self.full_parity_verified
                    && self.table_exists
                {
                    self.shadow_reads_passed = true;
                    let next =
                        check_stage_transition(&self.record, ShadowReads, self.prereqs()).unwrap();
                    self.record = next;
                    seen.mark(true, "completed shadow reads");
                }
            }
            Step::CheckPeakOverlap => {
                if self.record.stage != Retired {
                    self.peak_overlap_checked = true;
                    self.record.peak_overlap_checked = true;
                }
            }
            Step::VerifyBackup => {
                if self.record.stage != Retired {
                    self.backup_verified = true;
                    self.record.backup_verified = true;
                }
            }
            Step::DrainWriters => {
                if matches!(self.record.stage, ShadowReads | BlobOnly) {
                    self.writers_drained = true;
                    self.record.writers_drained = true;
                }
            }
            Step::ToggleLocalFlag(enabled) => {
                self.local_flag_drop_compatible = enabled;
            }
            Step::EnterBlobOnly => {
                let mut prereqs = self.prereqs();
                if self.fault == Fault::SkipsWriterDrain {
                    prereqs.writers_drained = true;
                }
                if let Ok(next) = check_stage_transition(&self.record, BlobOnly, prereqs) {
                    self.record = next;
                    seen.mark(true, "entered blob_only fence");
                }
            }
            Step::FinalValidation => {
                let mut prereqs = self.prereqs();
                if self.fault == Fault::SkipsWriterDrain {
                    prereqs.writers_drained = true;
                }
                if self.record.stage == BlobOnly && self.table_exists {
                    self.full_parity_verified = true;
                    prereqs.full_parity_verified = true;
                }
                if let Ok(next) = check_stage_transition(&self.record, FinalValidation, prereqs) {
                    self.record = next;
                    seen.mark(true, "passed final validation");
                }
            }
            Step::Retire => {
                let mut prereqs = self.prereqs();
                if self.fault == Fault::SkipsWriterDrain {
                    prereqs.writers_drained = true;
                }
                if self.fault == Fault::SkipsPeakOverlap {
                    prereqs.peak_overlap_checked = true;
                }
                let safe_before = self.truly_safe_to_retire();
                if let Ok(next) = check_stage_transition(&self.record, Retired, prereqs) {
                    if !safe_before {
                        return Err(Refusal::new(
                            "retired torrent_files without all safety prerequisites",
                            format!("state={self:?}"),
                        ));
                    }
                    self.record = next;
                    self.table_exists = false;
                    seen.mark(true, "retired safely");
                }
            }
            Step::LocalFlagShortcutRetire => {
                if self.local_flag_drop_compatible && self.table_exists {
                    let safe_before = self.truly_safe_to_retire();
                    if self.fault == Fault::LocalFlagBypass {
                        self.record = CompatibilityRecord::of_stage(Retired, false, false, false);
                        self.table_exists = false;
                        if !safe_before {
                            return Err(Refusal::new(
                                "local flag bypassed database compatibility generation",
                                format!("state={self:?}"),
                            ));
                        }
                    } else if self.record.stage != FinalValidation {
                        let res = check_stage_transition(&self.record, Retired, self.prereqs());
                        if res.is_ok() {
                            return Err(Refusal::new(
                                "local flag bypassed database compatibility generation",
                                format!("unexpected ok: {self:?}"),
                            ));
                        }
                        seen.mark(true, "refused local-flag-only retirement");
                    }
                }
            }
            Step::ConcurrentWrite => {
                if self.record.stage != Retired {
                    self.full_parity_verified = false;
                    if self.record.stage == FinalValidation {
                        self.record = CompatibilityRecord::of_stage(
                            BlobOnly,
                            self.writers_drained,
                            self.peak_overlap_checked,
                            self.backup_verified,
                        );
                    }
                }
            }
            Step::LiveRepair => {
                if matches!(self.record.stage, Backfill | FullComparison | ShadowReads) {
                    self.record = CompatibilityRecord::of_stage(
                        DualWrite,
                        false,
                        self.peak_overlap_checked,
                        self.backup_verified,
                    );
                    self.backfill_complete = false;
                    self.full_parity_verified = false;
                    self.shadow_reads_passed = false;
                    self.writers_drained = false;
                }
            }
            Step::RollbackBeforeBoundary => {
                if self.table_exists && matches!(self.record.stage, BlobOnly | FinalValidation) {
                    let next = check_stage_transition(
                        &self.record,
                        ShadowReads,
                        TransitionPrereqs::default(),
                    )
                    .map_err(|e| {
                        Refusal::new("pre-boundary rollback was unexpectedly refused", e)
                    })?;
                    self.record = next;
                    self.writers_drained = false;
                    self.full_parity_verified = false;
                    seen.mark(true, "rolled back before boundary");
                }
            }
            Step::AttemptIllegalRollback => {
                if self.record.stage == Retired && !self.table_exists {
                    if self.fault == Fault::RollbackPastBoundary {
                        self.record = CompatibilityRecord::of_stage(BlobOnly, false, false, false);
                        return Err(Refusal::new(
                            "rolled back stage past physical retirement boundary",
                            format!("state={self:?}"),
                        ));
                    }
                    match check_stage_transition(&self.record, BlobOnly, self.prereqs()) {
                        Err(CompatibilityError::PastRollbackBoundary { .. }) => {
                            seen.mark(true, "refused rollback past boundary");
                        }
                        other => {
                            return Err(Refusal::new(
                                "rolled back stage past physical retirement boundary",
                                format!("unexpected result: {other:?}"),
                            ));
                        }
                    }
                }
            }
            Step::RestoreFromBackup => {
                if self.record.stage == Retired && !self.table_exists && self.backup_verified {
                    self.table_exists = true;
                    self.record = CompatibilityRecord::of_stage(
                        ShadowReads,
                        false,
                        self.peak_overlap_checked,
                        self.backup_verified,
                    );
                    self.writers_drained = false;
                    self.full_parity_verified = false;
                    seen.mark(true, "restored from backup after boundary");
                }
            }
            Step::ProbeOldBinary(max_gen) => {
                let bin = BinaryCompatibility {
                    name: format!("old-gen-{max_gen}"),
                    min_generation: GENERATION_LEGACY_DUAL_WRITE,
                    max_generation: max_gen,
                    drop_compatible_reads: max_gen >= GENERATION_BLOB_ONLY_FENCE,
                    legacy_writes_disabled: max_gen >= GENERATION_BLOB_ONLY_FENCE,
                };
                let obs = self.observed();
                if self.record.generation > max_gen {
                    if self.fault == Fault::IgnoresDbGeneration {
                        return Err(Refusal::new(
                            "old binary admitted past database generation fence",
                            format!("bin={bin:?} obs={obs:?}"),
                        ));
                    }
                    match check_binary_compatibility(&bin, &obs) {
                        Err(CompatibilityError::IncompatibleBinary { .. }) => {
                            seen.mark(true, "refused old binary generation");
                        }
                        other => {
                            return Err(Refusal::new(
                                "old binary admitted past database generation fence",
                                format!("unexpected result: {other:?}"),
                            ));
                        }
                    }
                }
            }
            Step::ProbeLegacyMutation => {
                let obs = self.observed();
                let v3 = BinaryCompatibility::retired_ready("bitmagnet-v3", true, true);
                if self.record.generation >= GENERATION_BLOB_ONLY_FENCE {
                    match check_mutation_compatibility(&v3, &obs, true) {
                        Err(CompatibilityError::LegacyAccessForbidden { .. }) => {
                            seen.mark(true, "refused legacy mutation after fence");
                        }
                        other => {
                            return Err(Refusal::new(
                                "legacy mutation allowed after fence",
                                format!("unexpected result: {other:?}"),
                            ));
                        }
                    }
                }
            }
        }

        // Core structural invariants checked after EVERY step.
        let eff = resolve_effective_state(&self.observed()).map_err(|e| {
            Refusal::new(
                "effective database state became inconsistent",
                format!("{e} state={self:?}"),
            )
        })?;
        if (eff.stage == Retired) != !self.table_exists {
            return Err(Refusal::new(
                "table existence disagreed with retired stage",
                format!("state={self:?}"),
            ));
        }
        if eff.generation != eff.stage.generation() {
            return Err(Refusal::new(
                "generation disagreed with stage",
                format!("state={self:?}"),
            ));
        }
        if eff.stage == Retired && eff.generation != GENERATION_RETIRED {
            return Err(Refusal::new(
                "retired stage did not have generation 3",
                format!("state={self:?}"),
            ));
        }

        Ok(())
    }
}

fn step_gen() -> impl Gen<Value = Step> {
    gens::frequency(vec![
        (10, BoxGen::new(gens::constant(Step::AdvanceNextStage))),
        (2, BoxGen::new(gens::constant(Step::Backfill))),
        (2, BoxGen::new(gens::constant(Step::FullComparison))),
        (2, BoxGen::new(gens::constant(Step::ShadowReads))),
        (2, BoxGen::new(gens::constant(Step::CheckPeakOverlap))),
        (2, BoxGen::new(gens::constant(Step::VerifyBackup))),
        (2, BoxGen::new(gens::constant(Step::DrainWriters))),
        (2, BoxGen::new(gens::constant(Step::ToggleLocalFlag(true)))),
        (2, BoxGen::new(gens::constant(Step::ToggleLocalFlag(false)))),
        (2, BoxGen::new(gens::constant(Step::EnterBlobOnly))),
        (2, BoxGen::new(gens::constant(Step::FinalValidation))),
        (2, BoxGen::new(gens::constant(Step::Retire))),
        (1, BoxGen::new(gens::constant(Step::ConcurrentWrite))),
        (1, BoxGen::new(gens::constant(Step::LiveRepair))),
        (2, BoxGen::new(gens::constant(Step::RollbackBeforeBoundary))),
        (2, BoxGen::new(gens::constant(Step::AttemptIllegalRollback))),
        (2, BoxGen::new(gens::constant(Step::RestoreFromBackup))),
        (3, BoxGen::new(gens::constant(Step::ProbeOldBinary(1)))),
        (3, BoxGen::new(gens::constant(Step::ProbeOldBinary(2)))),
        (3, BoxGen::new(gens::constant(Step::ProbeLegacyMutation))),
        (
            2,
            BoxGen::new(gens::constant(Step::LocalFlagShortcutRetire)),
        ),
    ])
}

fn history_gen() -> impl Gen<Value = Vec<Step>> {
    gens::vec(step_gen()).len(6..=48)
}

fn judge_history(fault: Fault, steps: &[Step]) -> Result<Seen, Refusal> {
    let mut harness = Harness::new(fault);
    let mut seen = Seen::nothing();
    for &step in steps {
        harness.apply(step, &mut seen)?;
    }
    Ok(seen)
}

#[test]
fn ephyra_retirement_lifecycle_and_generation_histories() {
    assert_eq!(
        COMPATIBILITY_GENERATION_KV_KEY,
        "schema_compatibility:torrent_files_generation"
    );

    // Also exercise already-retired deployments that lack `torrent_files` with no KV row.
    let implicit_retired = ObservedDatabaseState {
        record: None,
        torrent_files_exists: false,
    };
    let eff = resolve_effective_state(&implicit_retired).expect("implicit retired state");
    assert_eq!(eff.stage, RetirementStage::Retired);
    assert_eq!(eff.generation, GENERATION_RETIRED);
    assert_eq!(eff.stage.as_str(), "retired");
    assert_eq!(RetirementStage::parse(eff.stage.as_str()), Some(eff.stage));
    assert_eq!(eff.stage.generation(), GENERATION_RETIRED);

    let config = Config::default()
        .name("torrent_files_retirement_histories")
        .seed(20_270_102)
        .tests(300)
        .timeout(Duration::from_secs(30))
        .no_regressions();

    let report = run(&config, history_gen(), |steps| {
        judge_history(Fault::None, &steps)
    });

    assert_seen(
        &report,
        [
            ("completed backfill", 10),
            ("completed full comparison", 10),
            ("completed shadow reads", 10),
            ("entered blob_only fence", 10),
            ("passed final validation", 5),
            ("retired safely", 3),
            ("refused local-flag-only retirement", 10),
            ("rolled back before boundary", 5),
            ("refused rollback past boundary", 2),
            ("restored from backup after boundary", 2),
            ("refused old binary generation", 10),
            ("refused legacy mutation after fence", 10),
        ],
    );
}

#[test]
fn ephyra_planted_negative_controls_fail_for_intended_reason() {
    let cases = [
        (
            "local_flag_bypass",
            Fault::LocalFlagBypass,
            "local flag bypassed database compatibility generation",
        ),
        (
            "ignores_db_generation",
            Fault::IgnoresDbGeneration,
            "old binary admitted past database generation fence",
        ),
        (
            "skips_writer_drain",
            Fault::SkipsWriterDrain,
            "retired torrent_files without all safety prerequisites",
        ),
        (
            "skips_peak_overlap",
            Fault::SkipsPeakOverlap,
            "retired torrent_files without all safety prerequisites",
        ),
        (
            "rollback_past_boundary",
            Fault::RollbackPastBoundary,
            "rolled back stage past physical retirement boundary",
        ),
    ];

    for (name, fault, expected_reason) in cases {
        let config = Config::default()
            .name(format!("retirement_control_{name}"))
            .seed(20_270_102)
            .tests(500)
            .timeout(Duration::from_secs(30))
            .no_regressions();
        let report = run_for(expected_reason, &config, history_gen(), |steps| {
            judge_history(fault, &steps)
        });
        assert_eq!(
            bitmagnet_campaign::reason_of(&report),
            Some(expected_reason),
            "planted control {name} did not fail for expected reason {expected_reason:?}: {report}"
        );
    }
}

#[tokio::test]
async fn follower_admit_compatibility_fails_closed_when_db_unreachable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = bitmagnet_search::SearchServer::in_ram().expect("search server");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(200))
        .connect_lazy("postgres://127.0.0.1:1/unreachable")
        .expect("lazy pool");
    let config = bitmagnet_search::follow::FollowConfig {
        watermark_file: dir.path().join("watermark"),
        ..bitmagnet_search::follow::FollowConfig::default()
    };
    let follower = bitmagnet_search::follow::Follower::new(pool, server, config).expect("follower");
    assert!(
        follower.admit_compatibility().await.is_err(),
        "Follower::admit_compatibility must fail closed when PostgreSQL cannot be reached"
    );
}
