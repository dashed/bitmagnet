package consistency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
)

const (
	// CompatibilityGenerationKVKey is the database-visible key_values entry
	// recording the current torrent_files retirement compatibility generation
	// and lifecycle stage. Local process flags alone cannot override or bypass
	// this database-visible contract.
	CompatibilityGenerationKVKey = "schema_compatibility:torrent_files_generation"

	// CompatibilityRecordVersion is the JSON schema version for CompatibilityRecord.
	CompatibilityRecordVersion = 1

	// GenerationLegacyDualWrite allows legacy readers and dual-write writers
	// while torrent_files exists (dual_write -> backfill -> full_comparison -> shadow_reads).
	GenerationLegacyDualWrite = 1

	// GenerationBlobOnlyFence forbids all legacy torrent_files reads and writes
	// while torrent_files still exists before the rollback boundary
	// (blob_only -> final_validation). Generation-1 binaries are refused.
	GenerationBlobOnlyFence = 2

	// GenerationRetired marks physical removal of torrent_files past the
	// rollback boundary (retired). Only generation-3-capable binaries are admitted,
	// and rollback requires restoring from a verified backup.
	GenerationRetired = 3
)

// RetirementStage enumerates the 7-stage torrent_files retirement lifecycle.
type RetirementStage string

const (
	StageDualWrite       RetirementStage = "dual_write"
	StageBackfill        RetirementStage = "backfill"
	StageFullComparison  RetirementStage = "full_comparison"
	StageShadowReads     RetirementStage = "shadow_reads"
	StageBlobOnly        RetirementStage = "blob_only"
	StageFinalValidation RetirementStage = "final_validation"
	StageRetired         RetirementStage = "retired"
)

var (
	// ErrIncompatibleBinaryGeneration indicates a binary cannot safely run
	// against the database's current compatibility generation.
	ErrIncompatibleBinaryGeneration = errors.New("binary incompatible with database compatibility generation")

	// ErrLegacyAccessForbidden indicates a legacy read or write against
	// torrent_files is forbidden in blob-only or retired generations.
	ErrLegacyAccessForbidden = errors.New("legacy torrent_files access forbidden by database compatibility generation")

	// ErrInconsistentDatabaseState indicates key_values and physical table
	// presence disagree (fail closed).
	ErrInconsistentDatabaseState = errors.New("inconsistent database retirement state")

	// ErrPastRollbackBoundary indicates an attempted stage downgrade after
	// physical removal of torrent_files; recovery requires backup restore.
	ErrPastRollbackBoundary = errors.New("cannot roll back stage past physical retirement boundary; restore from verified backup")

	// ErrInvalidStageTransition indicates a skipped prerequisite or illegal
	// transition in the 7-stage retirement lifecycle.
	ErrInvalidStageTransition = errors.New("invalid retirement stage transition")
)

// CompatibilityRecord is the durable database-visible generation record stored
// in public.key_values under CompatibilityGenerationKVKey.
type CompatibilityRecord struct {
	RecordVersion      int              `json:"record_version"`
	Generation         int              `json:"generation"`
	Stage              RetirementStage  `json:"stage"`
	WritersDrained     bool             `json:"writers_drained"`
	PeakOverlapChecked bool             `json:"peak_overlap_checked"`
	BackupVerified     bool             `json:"backup_verified"`
	UpdatedAt          time.Time        `json:"updated_at"`
	SchemaVersion      int64            `json:"schema_version,omitempty"`
	Database           DatabaseIdentity `json:"database,omitempty"`
}

// ObservedDatabaseState pairs the optional key_values record with the physical
// existence of public.torrent_files.
type ObservedDatabaseState struct {
	Record             *CompatibilityRecord
	TorrentFilesExists bool
}

// BinaryCompatibility declares the compatibility generation range and runtime
// mode of a Go or Rust binary at startup and mutation boundaries.
type BinaryCompatibility struct {
	Name                 string
	MinGeneration        int
	MaxGeneration        int
	DropCompatibleReads  bool
	LegacyWritesDisabled bool
}

// TransitionPrereqs captures the database-verified prerequisites required to
// advance or roll back the retirement stage. Local flags alone are insufficient.
type TransitionPrereqs struct {
	BackfillComplete   bool
	FullParityVerified bool
	ShadowReadsPassed  bool
	WritersDrained     bool
	PeakOverlapChecked bool
	BackupVerified     bool
}

// GenerationForStage returns the authoritative compatibility generation for a
// lifecycle stage.
func GenerationForStage(stage RetirementStage) (int, error) {
	switch stage {
	case StageDualWrite, StageBackfill, StageFullComparison, StageShadowReads:
		return GenerationLegacyDualWrite, nil
	case StageBlobOnly, StageFinalValidation:
		return GenerationBlobOnlyFence, nil
	case StageRetired:
		return GenerationRetired, nil
	default:
		return 0, fmt.Errorf("%w: unknown stage %q", ErrInvalidStageTransition, stage)
	}
}

// Marshal serializes CompatibilityRecord as JSON.
func (r CompatibilityRecord) Marshal() (string, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return "", err
	}

	return string(b), nil
}

// ParseCompatibilityRecord decodes and validates a stored CompatibilityRecord.
func ParseCompatibilityRecord(raw string) (CompatibilityRecord, error) {
	if strings.TrimSpace(raw) == "" {
		return CompatibilityRecord{}, fmt.Errorf("%w: empty compatibility record", ErrInconsistentDatabaseState)
	}

	var rec CompatibilityRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return CompatibilityRecord{}, fmt.Errorf("%w: parsing compatibility record: %w", ErrInconsistentDatabaseState, err)
	}

	if rec.RecordVersion != CompatibilityRecordVersion {
		return CompatibilityRecord{}, fmt.Errorf(
			"%w: unsupported compatibility record version %d (expected %d)",
			ErrInconsistentDatabaseState,
			rec.RecordVersion,
			CompatibilityRecordVersion,
		)
	}

	expectedGen, err := GenerationForStage(rec.Stage)
	if err != nil {
		return CompatibilityRecord{}, fmt.Errorf("%w: %w", ErrInconsistentDatabaseState, err)
	}

	if rec.Generation != expectedGen {
		return CompatibilityRecord{}, fmt.Errorf(
			"%w: stage %q requires generation %d, got %d",
			ErrInconsistentDatabaseState,
			rec.Stage,
			expectedGen,
			rec.Generation,
		)
	}

	return rec, nil
}

// ResolveEffectiveDatabaseState computes the authoritative compatibility state
// from key_values plus physical presence of public.torrent_files.
//
// It cleanly handles:
//   - legacy upgrades (no key_values row, torrent_files exists -> implicit Gen 1 dual_write)
//   - deployments that already lack torrent_files (no key_values row, table absent -> implicit Gen 3 retired)
//   - inconsistent states (Gen 1/2 recorded while table absent, or Gen 3 recorded while table exists -> fail closed)
func ResolveEffectiveDatabaseState(obs ObservedDatabaseState) (CompatibilityRecord, error) {
	if obs.Record == nil {
		if obs.TorrentFilesExists {
			return CompatibilityRecord{
				RecordVersion: CompatibilityRecordVersion,
				Generation:    GenerationLegacyDualWrite,
				Stage:         StageDualWrite,
			}, nil
		}

		return CompatibilityRecord{
			RecordVersion:  CompatibilityRecordVersion,
			Generation:     GenerationRetired,
			Stage:          StageRetired,
			WritersDrained: true,
		}, nil
	}

	rec := *obs.Record
	expectedGen, err := GenerationForStage(rec.Stage)
	if err != nil {
		return CompatibilityRecord{}, fmt.Errorf("%w: %w", ErrInconsistentDatabaseState, err)
	}

	if rec.Generation != expectedGen {
		return CompatibilityRecord{}, fmt.Errorf(
			"%w: stage %q requires generation %d, got %d",
			ErrInconsistentDatabaseState,
			rec.Stage,
			expectedGen,
			rec.Generation,
		)
	}

	if rec.Generation == GenerationRetired && obs.TorrentFilesExists {
		return CompatibilityRecord{}, fmt.Errorf(
			"%w: database records generation %d (retired) but public.torrent_files still exists",
			ErrInconsistentDatabaseState,
			rec.Generation,
		)
	}

	if rec.Generation < GenerationRetired && !obs.TorrentFilesExists {
		return CompatibilityRecord{}, fmt.Errorf(
			"%w: database records generation %d (stage=%s) but public.torrent_files is missing",
			ErrInconsistentDatabaseState,
			rec.Generation,
			rec.Stage,
		)
	}

	return rec, nil
}

// CheckBinaryCompatibility enforces the database-visible compatibility
// generation contract at startup.
func CheckBinaryCompatibility(bin BinaryCompatibility, obs ObservedDatabaseState) error {
	if bin.MinGeneration < GenerationLegacyDualWrite || bin.MaxGeneration < bin.MinGeneration {
		return fmt.Errorf(
			"%w: invalid binary generation bounds [%d, %d] for %s",
			ErrIncompatibleBinaryGeneration,
			bin.MinGeneration,
			bin.MaxGeneration,
			bin.Name,
		)
	}

	eff, err := ResolveEffectiveDatabaseState(obs)
	if err != nil {
		return err
	}

	if eff.Generation < bin.MinGeneration || eff.Generation > bin.MaxGeneration {
		return fmt.Errorf(
			"%w: binary %q supports generations [%d..%d], but database requires generation %d (stage=%s)",
			ErrIncompatibleBinaryGeneration,
			bin.Name,
			bin.MinGeneration,
			bin.MaxGeneration,
			eff.Generation,
			eff.Stage,
		)
	}

	if eff.Generation >= GenerationBlobOnlyFence {
		if !bin.DropCompatibleReads {
			return fmt.Errorf(
				"%w: binary %q has local drop_compatible_reads=false, which cannot bypass database generation %d (stage=%s)",
				ErrLegacyAccessForbidden,
				bin.Name,
				eff.Generation,
				eff.Stage,
			)
		}

		if !bin.LegacyWritesDisabled {
			return fmt.Errorf(
				"%w: binary %q still permits legacy torrent_files writes, forbidden at database generation %d (stage=%s)",
				ErrLegacyAccessForbidden,
				bin.Name,
				eff.Generation,
				eff.Stage,
			)
		}
	}

	return nil
}

// CheckMutationCompatibility revalidates binary and database compatibility at a
// mutation boundary.
func CheckMutationCompatibility(
	bin BinaryCompatibility,
	obs ObservedDatabaseState,
	touchesLegacyTorrentFiles bool,
) error {
	if err := CheckBinaryCompatibility(bin, obs); err != nil {
		return err
	}

	eff, err := ResolveEffectiveDatabaseState(obs)
	if err != nil {
		return err
	}

	if touchesLegacyTorrentFiles && eff.Generation >= GenerationBlobOnlyFence {
		return fmt.Errorf(
			"%w: mutation attempted legacy torrent_files access at database generation %d (stage=%s)",
			ErrLegacyAccessForbidden,
			eff.Generation,
			eff.Stage,
		)
	}

	return nil
}

// CanTransitionStage validates a transition along the 7-stage retirement
// lifecycle, enforcing writer drain, peak-overlap check, verified backup,
// and the explicit rollback boundary at StageRetired.
func CanTransitionStage(
	current CompatibilityRecord,
	target RetirementStage,
	prereqs TransitionPrereqs,
) error {
	if _, err := GenerationForStage(current.Stage); err != nil {
		return err
	}

	if _, err := GenerationForStage(target); err != nil {
		return err
	}

	// Past the rollback boundary: direct stage downgrade is forbidden.
	if current.Stage == StageRetired && target != StageRetired {
		return fmt.Errorf(
			"%w: cannot transition directly from %q to %q",
			ErrPastRollbackBoundary,
			current.Stage,
			target,
		)
	}

	// Explicit pre-boundary rollback from Gen 2 (blob_only / final_validation)
	// back to shadow_reads or dual_write while torrent_files still exists.
	if (current.Stage == StageBlobOnly || current.Stage == StageFinalValidation) &&
		(target == StageShadowReads || target == StageDualWrite) {
		return nil
	}

	switch {
	case current.Stage == StageDualWrite && target == StageBackfill:
		if !prereqs.BackfillComplete {
			return fmt.Errorf("%w: backfill must complete before entering backfill stage", ErrInvalidStageTransition)
		}
		return nil
	case current.Stage == StageBackfill && target == StageFullComparison:
		if !prereqs.BackfillComplete || !prereqs.FullParityVerified {
			return fmt.Errorf("%w: full parity comparison must pass before entering full_comparison", ErrInvalidStageTransition)
		}
		return nil
	case current.Stage == StageFullComparison && target == StageShadowReads:
		if !prereqs.FullParityVerified || !prereqs.ShadowReadsPassed {
			return fmt.Errorf("%w: shadow reads must pass after full comparison", ErrInvalidStageTransition)
		}
		return nil
	case current.Stage == StageShadowReads && target == StageBlobOnly:
		if !prereqs.FullParityVerified || !prereqs.ShadowReadsPassed || !prereqs.WritersDrained {
			return fmt.Errorf("%w: entering blob_only requires full parity, shadow reads, and drained legacy writers", ErrInvalidStageTransition)
		}
		return nil
	case current.Stage == StageBlobOnly && target == StageFinalValidation:
		if !prereqs.FullParityVerified || !prereqs.WritersDrained {
			return fmt.Errorf("%w: final_validation requires drained legacy writers and full parity verification", ErrInvalidStageTransition)
		}
		return nil
	case current.Stage == StageFinalValidation && target == StageRetired:
		if !prereqs.FullParityVerified || !prereqs.WritersDrained || !prereqs.PeakOverlapChecked || !prereqs.BackupVerified {
			return fmt.Errorf(
				"%w: retirement requires final validation, drained writers, peak-overlap capacity check, and verified backup",
				ErrInvalidStageTransition,
			)
		}
		return nil
	default:
		return fmt.Errorf(
			"%w: cannot transition from %q to %q",
			ErrInvalidStageTransition,
			current.Stage,
			target,
		)
	}
}

// ReadObservedDatabaseState reads the compatibility generation record from
// public.key_values and checks physical existence of public.torrent_files.
func ReadObservedDatabaseState(ctx context.Context, db *gorm.DB) (ObservedDatabaseState, error) {
	var (
		rawVal  *string
		regName *string
	)

	if err := db.WithContext(ctx).Raw(`
		SELECT
			(SELECT value FROM key_values WHERE key = ? LIMIT 1) AS compat_value,
			to_regclass('public.torrent_files')::text AS tf_regclass
	`, CompatibilityGenerationKVKey).Row().Scan(&rawVal, &regName); err != nil {
		return ObservedDatabaseState{}, fmt.Errorf("reading database compatibility generation: %w", err)
	}

	obs := ObservedDatabaseState{
		TorrentFilesExists: regName != nil && *regName != "",
	}

	if rawVal != nil && strings.TrimSpace(*rawVal) != "" {
		rec, err := ParseCompatibilityRecord(*rawVal)
		if err != nil {
			return ObservedDatabaseState{}, err
		}

		obs.Record = &rec
	}

	return obs, nil
}

// WriteCompatibilityRecord persists a validated CompatibilityRecord into
// public.key_values. Callers must validate transition rules before writing.
func WriteCompatibilityRecord(ctx context.Context, db *gorm.DB, rec CompatibilityRecord) error {
	expectedGen, err := GenerationForStage(rec.Stage)
	if err != nil {
		return err
	}

	if rec.RecordVersion == 0 {
		rec.RecordVersion = CompatibilityRecordVersion
	}

	if rec.Generation == 0 {
		rec.Generation = expectedGen
	}

	if rec.Generation != expectedGen {
		return fmt.Errorf(
			"%w: stage %q requires generation %d, got %d",
			ErrInconsistentDatabaseState,
			rec.Stage,
			expectedGen,
			rec.Generation,
		)
	}

	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = time.Now().UTC()
	}

	encoded, err := rec.Marshal()
	if err != nil {
		return fmt.Errorf("marshaling compatibility record: %w", err)
	}

	if err := db.WithContext(ctx).Exec(`
		INSERT INTO key_values (key, value, created_at, updated_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
	`, CompatibilityGenerationKVKey, encoded, rec.UpdatedAt, rec.UpdatedAt).Error; err != nil {
		return fmt.Errorf("writing compatibility generation record: %w", err)
	}

	return nil
}
