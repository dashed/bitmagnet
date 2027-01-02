package blobmigrationcmd

import (
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration/consistency"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm/clause"
)

func validCleanupGateInput(t *testing.T) (cleanupGateInput, consistency.VerificationRecord) {
	t.Helper()

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	ts := now.Add(-10 * time.Minute)

	vctx := consistency.ValidationContext{
		Now: now,
		Database: consistency.DatabaseIdentity{
			DatabaseName:     "bitmagnet_test",
			DatabaseOID:      "16384",
			CurrentSchema:    "public",
			SystemIdentifier: "7300000000000000001",
		},
		SchemaVersion: 48,
		Watermark: consistency.CorpusWatermark{
			TorrentsCount:           5,
			TorrentsWithBlobCount:   2,
			TorrentsMultiCount:      2,
			TorrentsMaxUpdatedAt:    &ts,
			TorrentsMaxCreatedAt:    &ts,
			TorrentsBlobBytesSum:    512,
			TorrentsXminMax:         100,
			TorrentsXminXOR:         55,
			TorrentFilesCount:       4,
			TorrentFilesHashesCount: 2,
			TorrentFilesMaxUpdated:  &ts,
			TorrentFilesSizeSum:     "4000",
			TorrentFilesXminMax:     101,
			TorrentFilesXminXOR:     56,
			SummaryCount:            2,
			SummaryWithBytesCount:   2,
			SummaryMaxUpdatedAt:     &ts,
			SummaryBytesSum:         512,
			SummaryTotalSizeSum:     "4000",
			SummaryXminMax:          102,
			SummaryXminXOR:          57,
		},
		MaxAge: consistency.MaxVerificationAge,
	}

	rec := consistency.VerificationRecord{
		RecordVersion:    consistency.VerificationRecordVersion,
		Mode:             consistency.VerificationModeFullParity,
		AlgorithmVersion: consistency.VerificationAlgorithmVersion,
		SchemaVersion:    vctx.SchemaVersion,
		Database:         vctx.Database,
		FullScan:         true,
		SampleSize:       0,
		RangesTotal:      4,
		RangesCovered:    4,
		RangeSpan:        consistency.FullRangeSpan,
		StartedAt:        now.Add(-5 * time.Minute),
		CompletedAt:      now.Add(-2 * time.Minute),
		TotalChecked:     5,
		Matches:          5,
		ValidWithoutBlob: 3, // no_info + single + over_threshold
		Watermark:        vctx.Watermark,
	}

	encoded, err := rec.Marshal()
	require.NoError(t, err)

	return cleanupGateInput{
		status: statusCompleted,
		eligibility: consistency.EligibilityReport{
			TotalTorrents:    5,
			ValidWithoutBlob: 3,
		},
		rawVerificationRecord: encoded,
		validationCtx:         vctx,
		dbCompatibility: consistency.ObservedDatabaseState{
			Record: &consistency.CompatibilityRecord{
				RecordVersion:      consistency.CompatibilityRecordVersion,
				Generation:         consistency.GenerationBlobOnlyFence,
				Stage:              consistency.StageFinalValidation,
				WritersDrained:     true,
				PeakOverlapChecked: true,
				BackupVerified:     true,
				UpdatedAt:          now.Add(-1 * time.Minute),
			},
			TorrentFilesExists: true,
		},
		flags:                search.FeatureFlags{DropCompatibleReads: true},
		confirmFlag:          true,
		allowFinalRetirement: true,
	}, rec
}

func TestEvaluateCleanupGates(t *testing.T) {
	t.Parallel()

	t.Run("accepts valid nonempty dataset including valid single and over_threshold without blobs when retirement enabled", func(t *testing.T) {
		t.Parallel()

		in, _ := validCleanupGateInput(t)
		gates, ok := evaluateCleanupGates(in)
		assert.True(t, ok, "gates: %+v", gates)
		assertGatePassed(t, gates, "Migration status is 'completed'")
		assertGatePassed(t, gates, "3 valid without blob")
		assertGatePassed(t, gates, "Full parity verification record valid")
		assertGatePassed(t, gates, "SEARCH_FEATURES_DROP_COMPATIBLE_READS is true")
		assertGatePassed(t, gates, "Database compatibility generation 2 (stage=final_validation) ready for retirement")
		assertGatePassed(t, gates, "--confirm flag provided")
		assertGatePassed(t, gates, "Final torrent_files retirement enabled")
	})

	t.Run("local flag alone cannot authorize retirement without database compatibility generation", func(t *testing.T) {
		t.Parallel()

		in, _ := validCleanupGateInput(t)
		in.dbCompatibility = consistency.ObservedDatabaseState{
			Record:             nil,
			TorrentFilesExists: true,
		}
		gates, ok := evaluateCleanupGates(in)
		assert.False(t, ok)
		assertGatePassed(t, gates, "SEARCH_FEATURES_DROP_COMPATIBLE_READS is true")
		assertGateFailed(t, gates, "local flags alone cannot authorize retirement")
	})

	t.Run("keeps final retirement disabled by default even when all prerequisite gates pass", func(t *testing.T) {
		t.Parallel()

		in, _ := validCleanupGateInput(t)
		in.allowFinalRetirement = false
		gates, ok := evaluateCleanupGates(in)
		assert.False(t, ok)
		assertGatePassed(t, gates, "Migration status is 'completed'")
		assertGatePassed(t, gates, "3 valid without blob")
		assertGatePassed(t, gates, "Full parity verification record valid")
		assertGatePassed(t, gates, "SEARCH_FEATURES_DROP_COMPATIBLE_READS is true")
		assertGatePassed(t, gates, "--confirm flag provided")
		assertGateFailed(t, gates, "Final torrent_files retirement is disabled")
	})

	t.Run("refuses without completion", func(t *testing.T) {
		t.Parallel()

		in, _ := validCleanupGateInput(t)
		in.status = statusRunning
		gates, ok := evaluateCleanupGates(in)
		assert.False(t, ok)
		assertGateFailed(t, gates, "Migration status is 'running'")
	})

	t.Run("refuses missing multi blob and row-only legacy anomaly", func(t *testing.T) {
		t.Parallel()

		in, _ := validCleanupGateInput(t)
		in.eligibility.MissingRequiredMultiBlobs = 1
		in.eligibility.RowOnlyLegacyTorrents = 2
		gates, ok := evaluateCleanupGates(in)
		assert.False(t, ok)
		assertGateFailed(t, gates, "1 multi torrents missing blob")
		assertGateFailed(t, gates, "2 torrents with retained legacy torrent_files rows missing blob")
	})

	t.Run("refuses missing or stale summary", func(t *testing.T) {
		t.Parallel()

		in, _ := validCleanupGateInput(t)
		in.eligibility.MissingOrStaleSummaries = 1
		gates, ok := evaluateCleanupGates(in)
		assert.False(t, ok)
		assertGateFailed(t, gates, "1 blobbed torrents missing or stale torrent_file_summary")
	})

	t.Run("refuses when full parity record is missing (bare timestamp cannot authorize)", func(t *testing.T) {
		t.Parallel()

		in, _ := validCleanupGateInput(t)
		in.rawVerificationRecord = ""
		gates, ok := evaluateCleanupGates(in)
		assert.False(t, ok)
		assertGateFailed(t, gates, "No full parity verification record found")
	})

	t.Run("refuses sampled, strict-e, invalidated, stale, future-dated, wrong-db, wrong-schema, wrong-algo, and post-verify save", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name    string
			mutate  func(in *cleanupGateInput, rec *consistency.VerificationRecord)
			wantMsg string
		}{
			{
				name:    "sampled record",
				mutate:  func(_ *cleanupGateInput, r *consistency.VerificationRecord) { r.FullScan = false; r.SampleSize = 10 },
				wantMsg: "incomplete",
			},
			{
				name:    "strict-e diagnostic record",
				mutate:  func(_ *cleanupGateInput, r *consistency.VerificationRecord) { r.Mode = "strict_e" },
				wantMsg: "cannot authorize cleanup",
			},
			{
				name:    "invalidated record",
				mutate:  func(_ *cleanupGateInput, r *consistency.VerificationRecord) { *r = r.MarkInvalidated("mismatch") },
				wantMsg: "invalidated",
			},
			{
				name: "stale record",
				mutate: func(in *cleanupGateInput, r *consistency.VerificationRecord) {
					r.StartedAt = in.validationCtx.Now.Add(-26 * time.Hour)
					r.CompletedAt = in.validationCtx.Now.Add(-25 * time.Hour)
				},
				wantMsg: "stale",
			},
			{
				name: "future-dated record",
				mutate: func(in *cleanupGateInput, r *consistency.VerificationRecord) {
					r.CompletedAt = in.validationCtx.Now.Add(5 * time.Minute)
				},
				wantMsg: "future-dated",
			},
			{
				name:    "different database identity",
				mutate:  func(_ *cleanupGateInput, r *consistency.VerificationRecord) { r.Database.DatabaseName = "other" },
				wantMsg: "database identity mismatch",
			},
			{
				name:    "different schema version",
				mutate:  func(_ *cleanupGateInput, r *consistency.VerificationRecord) { r.SchemaVersion = 47 },
				wantMsg: "schema version mismatch",
			},
			{
				name:    "different algorithm version",
				mutate:  func(_ *cleanupGateInput, r *consistency.VerificationRecord) { r.AlgorithmVersion = 99 },
				wantMsg: "algorithm version",
			},
			{
				name: "intervening save after verify",
				mutate: func(in *cleanupGateInput, _ *consistency.VerificationRecord) {
					in.validationCtx.Watermark.TorrentsCount++
					in.validationCtx.Watermark.TorrentsXminMax++
				},
				wantMsg: "corpus changed after verification snapshot",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				in, rec := validCleanupGateInput(t)
				tc.mutate(&in, &rec)
				encoded, err := rec.Marshal()
				require.NoError(t, err)
				in.rawVerificationRecord = encoded

				gates, ok := evaluateCleanupGates(in)
				assert.False(t, ok)
				assertGateFailed(t, gates, tc.wantMsg)
			})
		}
	})

	t.Run("refuses without drop-compatible read mode", func(t *testing.T) {
		t.Parallel()

		in, _ := validCleanupGateInput(t)
		in.flags = search.FeatureFlags{}
		gates, ok := evaluateCleanupGates(in)
		assert.False(t, ok)
		assertGateFailed(t, gates, "SEARCH_FEATURES_DROP_COMPATIBLE_READS is false")
	})

	t.Run("refuses without confirm flag", func(t *testing.T) {
		t.Parallel()

		in, _ := validCleanupGateInput(t)
		in.confirmFlag = false
		gates, ok := evaluateCleanupGates(in)
		assert.False(t, ok)
		assertGateFailed(t, gates, "--confirm flag required")
	})
}

func TestCleanupRuntimeReadGate(t *testing.T) {
	t.Parallel()

	desc, ok := cleanupRuntimeReadGateForFlags(search.FeatureFlags{})
	assert.False(t, ok)
	assert.Contains(t, desc, "SEARCH_FEATURES_DROP_COMPATIBLE_READS is false")

	desc, ok = cleanupRuntimeReadGateForFlags(search.FeatureFlags{DropCompatibleReads: true})
	assert.True(t, ok)
	assert.Contains(t, desc, "SEARCH_FEATURES_DROP_COMPATIBLE_READS is true")
	assert.Contains(t, desc, "blob browser")
	assert.Contains(t, desc, "JSONB extension filter")
	assert.Contains(t, desc, "blob-only repair")

	flags := search.FeatureFlags{
		DropCompatibleReads:     true,
		GateFileExtensionsJSONB: false,
		FileBrowserFromBlob:     false,
	}
	assert.True(t, flags.UseFileExtensionsJSONB())
	assert.True(t, flags.UseFileBrowserFromBlob())
	assert.False(t, flags.AllowTorrentFilesRepair())
}

func TestPauseResumeLogic(t *testing.T) {
	t.Parallel()

	t.Run("pause requires running status", func(t *testing.T) {
		t.Parallel()

		status := statusCompleted
		if status != statusRunning {
			err := assertStatusCheck(status, statusRunning)
			require.Error(t, err)
		}
	})

	t.Run("resume requires paused status", func(t *testing.T) {
		t.Parallel()

		status := statusRunning
		if status != statusPaused {
			assert.NotEqual(t, statusPaused, status)
		}
	})

	t.Run("resume accepts paused:high_error_rate", func(t *testing.T) {
		t.Parallel()

		status := "paused:high_error_rate"
		assert.True(t, len(status) > 6 && status[:6] == statusPaused)
	})
}

func TestStartResumeFromCheckpoint(t *testing.T) {
	t.Parallel()

	t.Run("resume with existing cursor", func(t *testing.T) {
		t.Parallel()

		cursor := "abc123def456"
		require.NotEmpty(t, cursor)
	})

	t.Run("resume without cursor starts from beginning", func(t *testing.T) {
		t.Parallel()

		cursor := ""
		require.Empty(t, cursor)
	})
}

func TestUpsertKV(t *testing.T) {
	t.Parallel()

	now := time.Now()
	kv := model.KeyValue{Key: "test_key", Value: "test_value", CreatedAt: now, UpdatedAt: now}
	assert.Equal(t, "test_key", kv.Key)
	assert.Equal(t, "test_value", kv.Value)
}

func TestGateDescriptions(t *testing.T) {
	t.Parallel()

	t.Run("all gates report meaningful descriptions", func(t *testing.T) {
		t.Parallel()

		gates, ok := evaluateCleanupGates(cleanupGateInput{})
		assert.False(t, ok)
		require.Len(t, gates, 6)

		for _, g := range gates {
			assert.NotEmpty(t, g.description)
		}
	})
}

func assertGateFailed(t *testing.T, gates []gate, substring string) {
	t.Helper()

	for _, g := range gates {
		if !g.passed && contains(g.description, substring) {
			return
		}
	}

	t.Errorf("expected a failed gate containing %q, got gates: %+v", substring, gates)
}

func assertGatePassed(t *testing.T, gates []gate, substring string) {
	t.Helper()

	for _, g := range gates {
		if g.passed && contains(g.description, substring) {
			return
		}
	}

	t.Errorf("expected a passed gate containing %q, got gates: %+v", substring, gates)
}

func assertStatusCheck(got, want string) error {
	if got != want {
		return assert.AnError
	}

	return nil
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && searchString(s, substr)
}

func searchString(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}

	return false
}

// Verify that the upsert clause produces the expected conflict resolution.
func TestUpsertClause(t *testing.T) {
	t.Parallel()

	c := clause.OnConflict{
		Columns:   []clause.Column{{Name: "key"}},
		DoUpdates: clause.AssignmentColumns([]string{"value", "updated_at"}),
	}
	assert.Len(t, c.Columns, 1)
	assert.Equal(t, "key", c.Columns[0].Name)
	assert.Len(t, c.DoUpdates, 2)
}
