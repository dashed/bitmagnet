package consistency

import (
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sampleValidContext(now time.Time) ValidationContext {
	ts := now.Add(-5 * time.Minute).UTC().Truncate(time.Microsecond)

	return ValidationContext{
		Now: now.UTC().Truncate(time.Microsecond),
		Database: DatabaseIdentity{
			DatabaseName:     "bitmagnet_test",
			DatabaseOID:      "16384",
			CurrentSchema:    "public",
			SystemIdentifier: "7300000000000000001",
		},
		SchemaVersion: 48,
		Watermark: CorpusWatermark{
			TorrentsCount:           5,
			TorrentsWithBlobCount:   2,
			TorrentsMultiCount:      2,
			TorrentsMaxUpdatedAt:    &ts,
			TorrentsMaxCreatedAt:    &ts,
			TorrentsBlobBytesSum:    256,
			TorrentsXminMax:         900,
			TorrentsXminXOR:         42,
			TorrentFilesCount:       4,
			TorrentFilesHashesCount: 2,
			TorrentFilesMaxUpdated:  &ts,
			TorrentFilesSizeSum:     "4000",
			TorrentFilesXminMax:     901,
			TorrentFilesXminXOR:     43,
			SummaryCount:            2,
			SummaryWithBytesCount:   2,
			SummaryMaxUpdatedAt:     &ts,
			SummaryBytesSum:         256,
			SummaryTotalSizeSum:     "4000",
			SummaryXminMax:          902,
			SummaryXminXOR:          44,
			DeletedTorrentsCount:    0,
		},
		MaxAge: MaxVerificationAge,
	}
}

func sampleValidRecord(vctx ValidationContext) VerificationRecord {
	started := vctx.Now.Add(-2 * time.Minute)
	completed := vctx.Now.Add(-1 * time.Minute)

	return VerificationRecord{
		RecordVersion:               VerificationRecordVersion,
		Mode:                        VerificationModeFullParity,
		AlgorithmVersion:            VerificationAlgorithmVersion,
		SchemaVersion:               vctx.SchemaVersion,
		Database:                    vctx.Database,
		FullScan:                    true,
		SampleSize:                  0,
		RangesTotal:                 4,
		RangesCovered:               4,
		RangeSpan:                   FullRangeSpan,
		StartedAt:                   started,
		CompletedAt:                 completed,
		TotalChecked:                int(vctx.Watermark.TorrentsCount),
		Matches:                     int(vctx.Watermark.TorrentsCount),
		ValidWithoutBlob:            3, // no_info + single + over_threshold
		Mismatches:                  0,
		Errors:                      0,
		EligibilityViolations:       0,
		LegacyDuplicatePathTorrents: 1,
		LegacyDuplicatePathFiles:    2,
		Watermark:                   vctx.Watermark,
		ConcurrentChangesDetected:   false,
		Invalidated:                 false,
	}
}

func TestRequiresBlobMatrix(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		status    model.FilesStatus
		rowCount  int
		wantNeeds bool
	}{
		{"no_info without rows", model.FilesStatusNoInfo, 0, false},
		{"single without rows", model.FilesStatusSingle, 0, false},
		{"over_threshold without rows", model.FilesStatusOverThreshold, 0, false},
		{"multi without rows still requires blob", model.FilesStatusMulti, 0, true},
		{"multi with rows requires blob", model.FilesStatusMulti, 3, true},
		{"historical anomaly: single with legacy rows requires blob", model.FilesStatusSingle, 1, true},
		{"historical anomaly: over_threshold with legacy rows requires blob", model.FilesStatusOverThreshold, 2, true},
		{"historical anomaly: no_info with legacy rows requires blob", model.FilesStatusNoInfo, 1, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.wantNeeds, RequiresBlob(tc.status, tc.rowCount))
		})
	}
}

func TestValidateVerificationRecord_AcceptsValidAndRejectsInvalid(t *testing.T) {
	t.Parallel()

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	baseCtx := sampleValidContext(now)
	baseRec := sampleValidRecord(baseCtx)

	t.Run("accepts complete current record after JSON roundtrip", func(t *testing.T) {
		t.Parallel()

		raw, err := baseRec.Marshal()
		require.NoError(t, err)

		parsed, err := ParseVerificationRecord(raw)
		require.NoError(t, err)
		require.NoError(t, ValidateVerificationRecord(parsed, baseCtx))
	})

	rejectCases := []struct {
		name    string
		mutate  func(r *VerificationRecord, c *ValidationContext)
		wantErr string
	}{
		{
			name:    "invalidated record",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { *r = r.MarkInvalidated("later verify failed") },
			wantErr: "invalidated",
		},
		{
			name:    "wrong record version",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.RecordVersion = 99 },
			wantErr: "record version",
		},
		{
			name:    "strict_e diagnostic mode",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.Mode = "strict_e" },
			wantErr: "cannot authorize cleanup",
		},
		{
			name:    "sampled diagnostic mode",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.Mode = "sampled" },
			wantErr: "cannot authorize cleanup",
		},
		{
			name: "wrong algorithm version",
			mutate: func(r *VerificationRecord, _ *ValidationContext) {
				r.AlgorithmVersion = VerificationAlgorithmVersion + 1
			},
			wantErr: "algorithm version",
		},
		{
			name:    "not full scan",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.FullScan = false },
			wantErr: "incomplete",
		},
		{
			name:    "nonzero sample size",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.SampleSize = 10 },
			wantErr: "incomplete",
		},
		{
			name:    "missing covered ranges",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.RangesCovered = 3 },
			wantErr: "range coverage",
		},
		{
			name:    "partial range span",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.RangeSpan = "(-inf,80]" },
			wantErr: "range coverage",
		},
		{
			name:    "concurrent changes during scan",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.ConcurrentChangesDetected = true },
			wantErr: "concurrent corpus changes",
		},
		{
			name:    "nonzero mismatches",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.Mismatches = 1 },
			wantErr: "not clean",
		},
		{
			name:    "nonzero errors",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.Errors = 1 },
			wantErr: "not clean",
		},
		{
			name:    "nonzero eligibility violations",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.EligibilityViolations = 1 },
			wantErr: "not clean",
		},
		{
			name:    "checked count smaller than corpus",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.TotalChecked = 4; r.Matches = 4 },
			wantErr: "coverage mismatch",
		},
		{
			name:    "different database name",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.Database.DatabaseName = "other_db" },
			wantErr: "database identity mismatch",
		},
		{
			name:    "different database OID",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.Database.DatabaseOID = "99999" },
			wantErr: "database identity mismatch",
		},
		{
			name:    "different system identifier",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.Database.SystemIdentifier = "other-cluster" },
			wantErr: "database identity mismatch",
		},
		{
			name:    "wrong schema version",
			mutate:  func(r *VerificationRecord, _ *ValidationContext) { r.SchemaVersion = 47 },
			wantErr: "schema version mismatch",
		},
		{
			name:    "future-dated completed_at",
			mutate:  func(r *VerificationRecord, c *ValidationContext) { r.CompletedAt = c.Now.Add(time.Second) },
			wantErr: "future-dated",
		},
		{
			name: "future-dated started_at",
			mutate: func(r *VerificationRecord, c *ValidationContext) {
				r.StartedAt = c.Now.Add(time.Second)
				r.CompletedAt = c.Now.Add(2 * time.Second)
			},
			wantErr: "future-dated",
		},
		{
			name: "stale beyond 24h",
			mutate: func(r *VerificationRecord, c *ValidationContext) {
				r.StartedAt = c.Now.Add(-26 * time.Hour)
				r.CompletedAt = c.Now.Add(-25 * time.Hour)
			},
			wantErr: "stale",
		},
		{
			name:    "intervening torrent save (count changed)",
			mutate:  func(_ *VerificationRecord, c *ValidationContext) { c.Watermark.TorrentsCount++ },
			wantErr: "torrents_count",
		},
		{
			name: "intervening live repair (blob cleared without updated_at change)",
			mutate: func(_ *VerificationRecord, c *ValidationContext) {
				c.Watermark.TorrentsWithBlobCount--
				c.Watermark.SummaryWithBytesCount--
			},
			wantErr: "torrents_with_blob_count",
		},
		{
			name: "intervening in-place blob rewrite (xmin changed without updated_at change)",
			mutate: func(_ *VerificationRecord, c *ValidationContext) {
				c.Watermark.TorrentsXminMax = 999
				c.Watermark.TorrentsXminXOR = 999
			},
			wantErr: "torrents_xmin",
		},
		{
			name:    "intervening torrent_files mutation",
			mutate:  func(_ *VerificationRecord, c *ValidationContext) { c.Watermark.TorrentFilesXminMax = 999 },
			wantErr: "torrent_files_xmin",
		},
		{
			name:    "intervening summary mutation",
			mutate:  func(_ *VerificationRecord, c *ValidationContext) { c.Watermark.SummaryBytesSum += 12 },
			wantErr: "summary_bytes_sum",
		},
		{
			name:    "intervening hard delete",
			mutate:  func(_ *VerificationRecord, c *ValidationContext) { c.Watermark.DeletedTorrentsCount = 1 },
			wantErr: "deleted_torrents_count",
		},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			rec := baseRec
			ctx := baseCtx
			tc.mutate(&rec, &ctx)

			err := ValidateVerificationRecord(rec, ctx)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestCompareFullParityChunk_MixedStatusesAndNegativeControls(t *testing.T) {
	t.Parallel()

	mkHash := func(b byte) protocol.ID {
		var h protocol.ID
		h[0] = b
		return h
	}

	// Valid multi torrent with canonical blob + projections.
	hMulti := mkHash(0x10)
	multiFiles := []model.TorrentFile{
		{InfoHash: hMulti, Index: 0, Path: "movie/video.mkv", Size: 5000},
		{InfoHash: hMulti, Index: 1, Path: "movie/subs.srt", Size: 120},
	}
	multiBlob, err := blobmigration.SerializeFiles(multiFiles)
	require.NoError(t, err)
	multiSummary := blobmigration.BuildFileSummary(hMulti, multiFiles, len(multiBlob))

	// Historical duplicate-path torrent (collapses in torrent_files, preserves all 3 in blob).
	hDup := mkHash(0x20)
	dupBlobFiles := []model.TorrentFile{
		{InfoHash: hDup, Index: 0, Path: " ", Size: 10},
		{InfoHash: hDup, Index: 1, Path: " ", Size: 20},
		{InfoHash: hDup, Index: 2, Path: "clip.mkv", Size: 300},
	}
	dupRowFiles := []model.TorrentFile{
		{InfoHash: hDup, Index: 0, Path: " ", Size: 10},
		{InfoHash: hDup, Index: 2, Path: "clip.mkv", Size: 300},
	}
	dupBlob, err := blobmigration.SerializeFiles(dupBlobFiles)
	require.NoError(t, err)
	dupSummary := blobmigration.BuildFileSummary(hDup, dupBlobFiles, len(dupBlob))

	// Valid no_info, single, over_threshold without blobs or legacy rows.
	hNoInfo := mkHash(0x30)
	hSingle := mkHash(0x40)
	hOver := mkHash(0x50)

	t.Run("fully valid nonempty dataset with mixed statuses passes", func(t *testing.T) {
		t.Parallel()

		var s Summary
		compareFullParityChunk(
			&s,
			[]fullParityTorrentRow{
				{InfoHash: hMulti, FilesStatus: model.FilesStatusMulti, FilesData: multiBlob, FileExtensionsRaw: `["mkv","srt"]`},
				{InfoHash: hDup, FilesStatus: model.FilesStatusMulti, FilesData: dupBlob, FileExtensionsRaw: `["mkv"]`},
				{InfoHash: hNoInfo, FilesStatus: model.FilesStatusNoInfo},
				{InfoHash: hSingle, FilesStatus: model.FilesStatusSingle},
				{InfoHash: hOver, FilesStatus: model.FilesStatusOverThreshold},
			},
			map[protocol.ID][]model.TorrentFile{
				hMulti: multiFiles,
				hDup:   dupRowFiles,
			},
			map[protocol.ID]*model.TorrentFileSummary{
				hMulti: &multiSummary,
				hDup:   &dupSummary,
			},
		)

		assert.Equal(t, 5, s.TotalChecked)
		assert.Equal(t, 5, s.Matches)
		assert.Equal(t, 3, s.ValidWithoutBlob)
		assert.Zero(t, s.Mismatches)
		assert.Zero(t, s.Errors)
		assert.Zero(t, s.EligibilityViolations)
		assert.Equal(t, 1, s.LegacyDuplicatePathTorrents)
		assert.Equal(t, 1, s.LegacyDuplicatePathFiles)
	})

	t.Run("catches right-extension wrong-size, row-only anomaly, corrupted blob, and stale projections", func(t *testing.T) {
		t.Parallel()

		hWrongSize := mkHash(0x60)
		wrongSizeBlob, sErr := blobmigration.SerializeFiles([]model.TorrentFile{
			{InfoHash: hWrongSize, Index: 0, Path: "movie/video.mkv", Size: 99999},
		})
		require.NoError(t, sErr)
		wrongSizeSummary := blobmigration.BuildFileSummary(hWrongSize, []model.TorrentFile{
			{InfoHash: hWrongSize, Index: 0, Path: "movie/video.mkv", Size: 99999},
		}, len(wrongSizeBlob))

		// Verify strict-e WOULD pass on wrongSizeBlob (reproducing Defect 1).
		decoded, dErr := blobmigration.DeserializeFiles(wrongSizeBlob)
		require.NoError(t, dErr)
		assert.True(t, compareStrictE(decoded).Match, "strict-e passes right-extension/wrong-size blob")

		hRowOnlySingle := mkHash(0x70)
		hCorrupt := mkHash(0x80)
		hStaleProj := mkHash(0x90)
		staleProjSummary := multiSummary
		staleProjSummary.TotalSize = 1 // wrong

		var s Summary
		compareFullParityChunk(
			&s,
			[]fullParityTorrentRow{
				{InfoHash: hWrongSize, FilesStatus: model.FilesStatusMulti, FilesData: wrongSizeBlob, FileExtensionsRaw: `["mkv"]`},
				{InfoHash: hRowOnlySingle, FilesStatus: model.FilesStatusSingle, FilesData: nil},
				{InfoHash: hCorrupt, FilesStatus: model.FilesStatusMulti, FilesData: []byte("not-a-valid-zstd-blob")},
				{InfoHash: hStaleProj, FilesStatus: model.FilesStatusMulti, FilesData: multiBlob, FileExtensionsRaw: `["mkv"]`},
			},
			map[protocol.ID][]model.TorrentFile{
				hWrongSize:     {{InfoHash: hWrongSize, Index: 0, Path: "movie/video.mkv", Size: 5000}},
				hRowOnlySingle: {{InfoHash: hRowOnlySingle, Index: 0, Path: "legacy.bin", Size: 42}},
				hCorrupt:       {{InfoHash: hCorrupt, Index: 0, Path: "c.mkv", Size: 100}},
				hStaleProj:     multiFiles,
			},
			map[protocol.ID]*model.TorrentFileSummary{
				hWrongSize: &wrongSizeSummary,
				hStaleProj: &staleProjSummary,
			},
		)

		assert.Equal(t, 4, s.TotalChecked)
		assert.Zero(t, s.Matches)
		assert.Equal(t, 3, s.Mismatches)
		assert.Equal(t, 1, s.Errors)
		assert.Equal(t, 1, s.EligibilityViolations)
	})

	t.Run("negative control: permanent-refusal mutation fails valid single/over_threshold dataset", func(t *testing.T) {
		t.Parallel()

		// Simulate the legacy buggy SQL predicate `files_data IS NULL AND files_status != 'no_info'`.
		buggyRequiresBlob := func(status model.FilesStatus, _ int) bool {
			return status != model.FilesStatusNoInfo
		}

		assert.False(t, RequiresBlob(model.FilesStatusSingle, 0), "authoritative rule permits valid single without blob")
		assert.False(t, RequiresBlob(model.FilesStatusOverThreshold, 0), "authoritative rule permits valid over_threshold without blob")
		assert.True(t, buggyRequiresBlob(model.FilesStatusSingle, 0), "legacy buggy rule falsely blocks valid single")
		assert.True(t, buggyRequiresBlob(model.FilesStatusOverThreshold, 0), "legacy buggy rule falsely blocks valid over_threshold")
	})

	t.Run("negative control: false-success mutation ignoring watermark or mode would accept unsafe state", func(t *testing.T) {
		t.Parallel()

		now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
		vctx := sampleValidContext(now)
		rec := sampleValidRecord(vctx)

		// Mutate corpus watermark (intervening save) and verify authoritative validator rejects it,
		// whereas a timestamp-only check (legacy bug) would falsely accept it.
		vctx.Watermark.TorrentsCount++
		vctx.Watermark.TorrentsXminMax++

		legacyTimestampOnlyOK := now.Sub(rec.CompletedAt) <= MaxVerificationAge
		assert.True(t, legacyTimestampOnlyOK, "legacy timestamp-only gate would falsely accept stale corpus")
		require.Error(t, ValidateVerificationRecord(rec, vctx), "authoritative validator must reject intervening save")
	})
}
