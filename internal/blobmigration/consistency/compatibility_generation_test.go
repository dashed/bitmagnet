package consistency

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolveEffectiveDatabaseState(t *testing.T) {
	t.Parallel()

	t.Run("legacy database without kv row resolves to generation 1 dual_write", func(t *testing.T) {
		t.Parallel()

		eff, err := ResolveEffectiveDatabaseState(ObservedDatabaseState{
			Record:             nil,
			TorrentFilesExists: true,
		})
		require.NoError(t, err)
		assert.Equal(t, GenerationLegacyDualWrite, eff.Generation)
		assert.Equal(t, StageDualWrite, eff.Stage)
	})

	t.Run("already-retired database lacking torrent_files resolves cleanly to generation 3", func(t *testing.T) {
		t.Parallel()

		eff, err := ResolveEffectiveDatabaseState(ObservedDatabaseState{
			Record:             nil,
			TorrentFilesExists: false,
		})
		require.NoError(t, err)
		assert.Equal(t, GenerationRetired, eff.Generation)
		assert.Equal(t, StageRetired, eff.Stage)
		assert.True(t, eff.WritersDrained)
	})

	t.Run("missing table under gen 1 or gen 2 fails closed", func(t *testing.T) {
		t.Parallel()

		_, err := ResolveEffectiveDatabaseState(ObservedDatabaseState{
			Record: &CompatibilityRecord{
				RecordVersion: CompatibilityRecordVersion,
				Generation:    GenerationBlobOnlyFence,
				Stage:         StageFinalValidation,
			},
			TorrentFilesExists: false,
		})
		require.ErrorIs(t, err, ErrInconsistentDatabaseState)
	})

	t.Run("present table under gen 3 fails closed", func(t *testing.T) {
		t.Parallel()

		_, err := ResolveEffectiveDatabaseState(ObservedDatabaseState{
			Record: &CompatibilityRecord{
				RecordVersion: CompatibilityRecordVersion,
				Generation:    GenerationRetired,
				Stage:         StageRetired,
			},
			TorrentFilesExists: true,
		})
		require.ErrorIs(t, err, ErrInconsistentDatabaseState)
	})
}

func TestCheckBinaryAndMutationCompatibility(t *testing.T) {
	t.Parallel()

	legacyV1 := BinaryCompatibility{
		Name:                 "bitmagnet-v1-legacy",
		MinGeneration:        1,
		MaxGeneration:        1,
		DropCompatibleReads:  false,
		LegacyWritesDisabled: false,
	}
	transitionV2 := BinaryCompatibility{
		Name:                 "bitmagnet-v2-transition",
		MinGeneration:        1,
		MaxGeneration:        2,
		DropCompatibleReads:  true,
		LegacyWritesDisabled: true,
	}
	retiredReadyV3 := BinaryCompatibility{
		Name:                 "bitmagnet-v3-retired-ready",
		MinGeneration:        1,
		MaxGeneration:        3,
		DropCompatibleReads:  true,
		LegacyWritesDisabled: true,
	}
	misconfiguredLocalFlagOff := BinaryCompatibility{
		Name:                 "bitmagnet-v3-local-flag-off",
		MinGeneration:        1,
		MaxGeneration:        3,
		DropCompatibleReads:  false,
		LegacyWritesDisabled: true,
	}

	gen2Obs := ObservedDatabaseState{
		Record: &CompatibilityRecord{
			RecordVersion:  CompatibilityRecordVersion,
			Generation:     GenerationBlobOnlyFence,
			Stage:          StageBlobOnly,
			WritersDrained: true,
			UpdatedAt:      time.Now().UTC(),
		},
		TorrentFilesExists: true,
	}
	gen3Obs := ObservedDatabaseState{
		Record: &CompatibilityRecord{
			RecordVersion:      CompatibilityRecordVersion,
			Generation:         GenerationRetired,
			Stage:              StageRetired,
			WritersDrained:     true,
			PeakOverlapChecked: true,
			BackupVerified:     true,
			UpdatedAt:          time.Now().UTC(),
		},
		TorrentFilesExists: false,
	}

	// Gen 1 binary MUST be refused against Gen 2 and Gen 3 DBs.
	require.ErrorIs(t, CheckBinaryCompatibility(legacyV1, gen2Obs), ErrIncompatibleBinaryGeneration)
	require.ErrorIs(t, CheckBinaryCompatibility(legacyV1, gen3Obs), ErrIncompatibleBinaryGeneration)

	// Gen 2 binary works against Gen 2 DB, MUST be refused against Gen 3 (retired) DB.
	require.NoError(t, CheckBinaryCompatibility(transitionV2, gen2Obs))
	require.ErrorIs(t, CheckBinaryCompatibility(transitionV2, gen3Obs), ErrIncompatibleBinaryGeneration)

	// Gen 3 binary works against Gen 1, Gen 2, Gen 3, and implicit already-retired DBs.
	require.NoError(t, CheckBinaryCompatibility(retiredReadyV3, ObservedDatabaseState{TorrentFilesExists: true}))
	require.NoError(t, CheckBinaryCompatibility(retiredReadyV3, gen2Obs))
	require.NoError(t, CheckBinaryCompatibility(retiredReadyV3, gen3Obs))
	require.NoError(t, CheckBinaryCompatibility(retiredReadyV3, ObservedDatabaseState{TorrentFilesExists: false}))

	// Ignored/false local flag CANNOT bypass Gen 2 or Gen 3 DB generation.
	require.ErrorIs(t, CheckBinaryCompatibility(misconfiguredLocalFlagOff, gen2Obs), ErrLegacyAccessForbidden)
	require.ErrorIs(t, CheckBinaryCompatibility(misconfiguredLocalFlagOff, gen3Obs), ErrLegacyAccessForbidden)

	// Mutation boundary refuses legacy torrent_files writes at Gen 2 and Gen 3.
	require.NoError(t, CheckMutationCompatibility(retiredReadyV3, gen2Obs, false))
	require.ErrorIs(t, CheckMutationCompatibility(retiredReadyV3, gen2Obs, true), ErrLegacyAccessForbidden)
	require.ErrorIs(t, CheckMutationCompatibility(retiredReadyV3, gen3Obs, true), ErrLegacyAccessForbidden)
}

func TestCanTransitionStageLifecycleAndRollbackBoundary(t *testing.T) {
	t.Parallel()

	allPrereqs := TransitionPrereqs{
		BackfillComplete:   true,
		FullParityVerified: true,
		ShadowReadsPassed:  true,
		WritersDrained:     true,
		PeakOverlapChecked: true,
		BackupVerified:     true,
	}

	// Full 7-stage happy path.
	stages := []RetirementStage{
		StageDualWrite,
		StageBackfill,
		StageFullComparison,
		StageShadowReads,
		StageBlobOnly,
		StageFinalValidation,
		StageRetired,
	}
	for i := range len(stages) - 1 {
		gen, err := GenerationForStage(stages[i])
		require.NoError(t, err)
		err = CanTransitionStage(CompatibilityRecord{
			RecordVersion: CompatibilityRecordVersion,
			Generation:    gen,
			Stage:         stages[i],
		}, stages[i+1], allPrereqs)
		require.NoError(t, err, "transition %s -> %s", stages[i], stages[i+1])
	}

	// Skipping stages (e.g., dual_write -> retired via local flag) MUST fail.
	require.ErrorIs(t, CanTransitionStage(CompatibilityRecord{
		RecordVersion: CompatibilityRecordVersion,
		Generation:    GenerationLegacyDualWrite,
		Stage:         StageDualWrite,
	}, StageRetired, allPrereqs), ErrInvalidStageTransition)

	// Retiring without peak-overlap check or backup verification MUST fail.
	noPeak := allPrereqs
	noPeak.PeakOverlapChecked = false
	require.ErrorIs(t, CanTransitionStage(CompatibilityRecord{
		RecordVersion: CompatibilityRecordVersion,
		Generation:    GenerationBlobOnlyFence,
		Stage:         StageFinalValidation,
	}, StageRetired, noPeak), ErrInvalidStageTransition)

	// Rollback BEFORE the boundary (blob_only / final_validation -> shadow_reads) is permitted.
	require.NoError(t, CanTransitionStage(CompatibilityRecord{
		RecordVersion: CompatibilityRecordVersion,
		Generation:    GenerationBlobOnlyFence,
		Stage:         StageFinalValidation,
	}, StageShadowReads, TransitionPrereqs{}))

	// Rollback PAST the boundary (retired -> blob_only / shadow_reads) is FORBIDDEN.
	require.ErrorIs(t, CanTransitionStage(CompatibilityRecord{
		RecordVersion: CompatibilityRecordVersion,
		Generation:    GenerationRetired,
		Stage:         StageRetired,
	}, StageBlobOnly, allPrereqs), ErrPastRollbackBoundary)
	require.ErrorIs(t, CanTransitionStage(CompatibilityRecord{
		RecordVersion: CompatibilityRecordVersion,
		Generation:    GenerationRetired,
		Stage:         StageRetired,
	}, StageShadowReads, allPrereqs), ErrPastRollbackBoundary)
}
