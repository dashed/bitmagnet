//go:build integration

package blobmigrationcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration/consistency"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	dbsearch "github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	flagFull                  = "--full"
	flagConfirm               = "--confirm"
	msgVerifyFailed           = "Verification FAILED"
	msgCorpusChangedAfterSnap = "corpus changed after verification snapshot"
	sampleMoviePath           = "movie/video.mkv"
)

func runCleanupCommandWithRetirement(
	t *testing.T,
	db *gorm.DB,
	allowFinalRetirement bool,
	args ...string,
) (string, error) {
	t.Helper()

	d := dao.Use(db)
	p := Params{
		Config: blobmigration.Config{Parallelism: 2, ChunkSize: 4},
		Dao: lazy.New(func() (*dao.Query, error) {
			return d, nil
		}),
	}

	app := cli.NewApp()
	var out bytes.Buffer
	app.Writer = &out

	cmd := p.cleanupCmd()
	if allowFinalRetirement {
		cmd = p.cleanupCmdWithOptions(true)
	}
	app.Commands = []*cli.Command{cmd}

	runArgs := append([]string{"bitmagnet", "cleanup"}, args...)
	err := app.Run(runArgs)

	return out.String(), err
}

func torrentFilesTableExists(t *testing.T, db *gorm.DB) bool {
	t.Helper()

	var regclass *string
	require.NoError(t, db.Raw(`SELECT to_regclass('public.torrent_files')::text`).Scan(&regclass).Error)

	return regclass != nil && *regclass != ""
}

func seedValidWithoutBlobTorrent(
	t *testing.T,
	db *gorm.DB,
	infoHash protocol.ID,
	name string,
	status model.FilesStatus,
) {
	t.Helper()

	now := time.Now().UTC()
	torrent := model.Torrent{
		InfoHash:    infoHash,
		Name:        name,
		Size:        12345,
		FilesStatus: status,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	require.NoError(t, db.Clauses(clause.OnConflict{DoNothing: true}).
		Omit("Extension", "FilesCount", "Hint", "Contents", "Sources", "Files", "Pieces", "Tags", "FilesData", "FileExts").
		Create(&torrent).Error)
}

func seedValidMixedCorpus(t *testing.T, db *gorm.DB) {
	t.Helper()

	seedValidWithoutBlobTorrent(t, db, commandHashFromBytes(0x05), "unknown-no-info", model.FilesStatusNoInfo)
	seedValidWithoutBlobTorrent(t, db, commandHashFromBytes(0x15), "single-movie.mkv", model.FilesStatusSingle)
	seedValidWithoutBlobTorrent(t, db, commandHashFromBytes(0x25), "giant-pack-over-threshold", model.FilesStatusOverThreshold)
	seedCommandMigratedTorrent(t, db, commandHashFromBytes(0x35), []string{sampleMoviePath, "movie/subs.srt"})
	// Historical duplicate-path torrent: collapses under PRIMARY KEY (info_hash, path).
	seedCommandMigratedTorrent(t, db, commandHashFromBytes(0x45), []string{" ", " ", "dup/clip.mkv", " "})
}

func setMigrationCompleted(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.NoError(t, upsertKV(
		&cli.Context{Context: context.Background()},
		dao.Use(db),
		kvKeyStatus,
		statusCompleted,
		time.Now().UTC(),
	))
}

func setFinalValidationCompatibilityGeneration(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.NoError(t, consistency.WriteCompatibilityRecord(
		context.Background(),
		db,
		consistency.CompatibilityRecord{
			RecordVersion:      consistency.CompatibilityRecordVersion,
			Generation:         consistency.GenerationBlobOnlyFence,
			Stage:              consistency.StageFinalValidation,
			WritersDrained:     true,
			PeakOverlapChecked: true,
			BackupVerified:     true,
			UpdatedAt:          time.Now().UTC(),
		},
	))
}

// TestBlobMigrationParityDiagnosticsCannotAuthorizeCleanup_PG reproduces Defect 1
// through the real CLI on a disposable migrated PostgreSQL database:
//   - right-extension / wrong-size passes `--strict-e`, MUST NOT authorize cleanup;
//   - unsampled mismatch passes `--sample-rate 0.1`, MUST NOT authorize cleanup;
//   - full parity verification catches both.
func TestBlobMigrationParityDiagnosticsCannotAuthorizeCleanup_PG(t *testing.T) {
	t.Cleanup(func() { dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{}) })
	dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{DropCompatibleReads: true})

	t.Run("right-extension wrong-size passes strict-e but cannot authorize cleanup", func(t *testing.T) {
		dsn := databasetest.New(t, "blob_strict_e_repro")
		db := databasetest.Open(t, dsn)

		h := commandHashFromBytes(0x10)
		seedCommandMigratedTorrent(t, db, h, []string{sampleMoviePath})
		// Rewrite the blob with the SAME path/extension (.mkv) but WRONG size (99999 vs 1000).
		wrongSizeFiles := []model.TorrentFile{{InfoHash: h, Index: 0, Path: sampleMoviePath, Size: 99999}}
		wrongBlob, err := blobmigration.SerializeFiles(wrongSizeFiles)
		require.NoError(t, err)
		require.NoError(t, db.Exec(
			"UPDATE torrents SET files_data = ? WHERE info_hash = ?",
			wrongBlob, h,
		).Error)
		require.NoError(t, db.Exec(
			"UPDATE torrent_file_summary SET compressed_bytes = ?, total_size = 99999, largest_file_size = 99999 WHERE info_hash = ?",
			len(wrongBlob), h,
		).Error)
		setMigrationCompleted(t, db)

		outStrict, err := runVerifyCommand(t, db, flagFull, "--strict-e")
		require.NoError(t, err, outStrict)
		assert.Contains(t, outStrict, "Diagnostic verification PASSED")
		assert.Empty(t, getCommandKV(t, db, kvKeyVerificationRecord), "strict-e must never write parity record")
		assert.Empty(t, getCommandKV(t, db, kvKeyVerifiedAt), "strict-e must never stamp verified_at")

		outCleanup, err := runCleanupCommandWithRetirement(t, db, true, flagConfirm)
		require.Error(t, err, outCleanup)
		assert.Contains(t, outCleanup, "No full parity verification record found")
		assert.True(t, torrentFilesTableExists(t, db), "torrent_files must remain intact")

		outFull, err := runVerifyCommand(t, db, flagFull)
		require.Error(t, err, outFull)
		assert.Contains(t, outFull, msgVerifyFailed)
		assert.Empty(t, getCommandKV(t, db, kvKeyVerificationRecord))
	})

	t.Run("unsampled mismatch passes sample-rate diagnostic but cannot authorize cleanup", func(t *testing.T) {
		dsn := databasetest.New(t, "blob_sample_repro")
		db := databasetest.Open(t, dsn)

		// Seed 12 valid torrents in the low keyspace and 1 mismatched torrent at the tail (0xf0).
		for i := range 12 {
			seedCommandMigratedTorrent(t, db, commandHashFromBytes(byte(i+1)), []string{"ok/a.mkv"})
		}
		badHash := commandHashFromBytes(0xf0)
		seedCommandMigratedTorrent(t, db, badHash, []string{"tail/original.mkv"})
		wrongBlob, err := blobmigration.SerializeFiles([]model.TorrentFile{
			{InfoHash: badHash, Index: 0, Path: "tail/corrupted.mkv", Size: 4242},
		})
		require.NoError(t, err)
		require.NoError(t, db.Exec("UPDATE torrents SET files_data = ? WHERE info_hash = ?", wrongBlob, badHash).Error)
		require.NoError(t, db.Exec("UPDATE torrent_file_summary SET compressed_bytes = ? WHERE info_hash = ?", len(wrongBlob), badHash).Error)
		setMigrationCompleted(t, db)

		// Sampled check (Parallelism=1 in runVerifyCommand) inspects only the low-hash prefix and passes.
		outSample, err := runVerifyCommand(t, db, "--sample-rate", "0.1")
		require.NoError(t, err, outSample)
		assert.Contains(t, outSample, "Diagnostic verification PASSED")
		assert.Empty(t, getCommandKV(t, db, kvKeyVerificationRecord), "sampled verify must never write parity record")
		assert.Empty(t, getCommandKV(t, db, kvKeyVerifiedAt), "sampled verify must never stamp verified_at")

		outCleanup, err := runCleanupCommandWithRetirement(t, db, true, flagConfirm)
		require.Error(t, err, outCleanup)
		assert.Contains(t, outCleanup, "No full parity verification record found")
		assert.True(t, torrentFilesTableExists(t, db))

		outFull, err := runVerifyCommand(t, db, flagFull)
		require.Error(t, err, outFull)
		assert.Contains(t, outFull, msgVerifyFailed)
	})
}

// TestBlobMigrationEligibilityAndAnomalyMatrix_PG verifies that:
//   - legitimate no_info, single, and over_threshold torrents without blobs are allowed;
//   - row-only legacy lists (including historical single/over_threshold anomalies), missing multi blobs,
//     corrupted blobs, unexplained blob-only indexes, and stale searchable projections are all rejected.
func TestBlobMigrationEligibilityAndAnomalyMatrix_PG(t *testing.T) {
	t.Cleanup(func() { dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{}) })
	dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{DropCompatibleReads: true})

	t.Run("row-only legacy list on single torrent is rejected", func(t *testing.T) {
		dsn := databasetest.New(t, "blob_row_only")
		db := databasetest.Open(t, dsn)

		seedValidMixedCorpus(t, db)
		anomalyHash := commandHashFromBytes(0x60)
		seedValidWithoutBlobTorrent(t, db, anomalyHash, "anomaly-single.mkv", model.FilesStatusSingle)
		now := time.Now().UTC()
		require.NoError(t, db.Exec(
			`INSERT INTO torrent_files (info_hash, "index", path, size, created_at, updated_at) VALUES (?, 0, 'legacy.mkv', 500, ?, ?)`,
			anomalyHash, now, now,
		).Error)
		setMigrationCompleted(t, db)

		elig, err := consistency.CheckEligibility(context.Background(), db)
		require.NoError(t, err)
		assert.False(t, elig.Eligible())
		assert.Equal(t, int64(1), elig.RowOnlyLegacyTorrents)

		outVerify, err := runVerifyCommand(t, db, flagFull)
		require.Error(t, err, outVerify)
		assert.Contains(t, outVerify, msgVerifyFailed)

		outCleanup, err := runCleanupCommandWithRetirement(t, db, true, flagConfirm)
		require.Error(t, err, outCleanup)
		assert.Contains(t, outCleanup, "retained legacy torrent_files rows missing blob")
		assert.True(t, torrentFilesTableExists(t, db))
	})

	t.Run("corrupted undecodable blob fails full verify and invalidates prior record", func(t *testing.T) {
		dsn := databasetest.New(t, "blob_corrupt")
		db := databasetest.Open(t, dsn)

		seedValidMixedCorpus(t, db)
		setMigrationCompleted(t, db)

		// First establish a valid full parity record.
		outOK, err := runVerifyCommand(t, db, flagFull)
		require.NoError(t, err, outOK)

		// Corrupt one blob in place.
		corruptHash := commandHashFromBytes(0x35)
		badBytes := []byte("corrupted-not-zstd-msgpack")
		require.NoError(t, db.Exec("UPDATE torrents SET files_data = ? WHERE info_hash = ?", badBytes, corruptHash).Error)
		require.NoError(t, db.Exec("UPDATE torrent_file_summary SET compressed_bytes = ? WHERE info_hash = ?", len(badBytes), corruptHash).Error)

		outFail, err := runVerifyCommand(t, db, flagFull)
		require.Error(t, err, outFail)
		assert.Contains(t, outFail, msgVerifyFailed)

		rec, err := consistency.ParseVerificationRecord(getCommandKV(t, db, kvKeyVerificationRecord))
		require.NoError(t, err)
		assert.True(t, rec.Invalidated, "failed verify must invalidate prior record")

		outCleanup, err := runCleanupCommandWithRetirement(t, db, true, flagConfirm)
		require.Error(t, err, outCleanup)
		assert.Contains(t, outCleanup, "invalidated")
		assert.True(t, torrentFilesTableExists(t, db))
	})

	t.Run("stale searchable projections (file_extensions and summary) fail full verify", func(t *testing.T) {
		dsn := databasetest.New(t, "blob_proj_stale")
		db := databasetest.Open(t, dsn)

		seedValidMixedCorpus(t, db)
		h := commandHashFromBytes(0x35)
		require.NoError(t, db.Exec(`UPDATE torrents SET file_extensions = '["mkv"]'::jsonb WHERE info_hash = ?`, h).Error)

		outFail, err := runVerifyCommand(t, db, flagFull)
		require.Error(t, err, outFail)
		assert.Contains(t, outFail, msgVerifyFailed)

		// Restore file_extensions, then break torrent_file_summary.total_size.
		require.NoError(t, db.Exec(`UPDATE torrents SET file_extensions = '["mkv","srt"]'::jsonb WHERE info_hash = ?`, h).Error)
		require.NoError(t, db.Exec(`UPDATE torrent_file_summary SET total_size = 1 WHERE info_hash = ?`, h).Error)

		outFail2, err := runVerifyCommand(t, db, flagFull)
		require.Error(t, err, outFail2)
		assert.Contains(t, outFail2, msgVerifyFailed)
	})

	t.Run("unexplained extra blob index is rejected while duplicate-path collapse is preserved", func(t *testing.T) {
		dsn := databasetest.New(t, "blob_extra_index")
		db := databasetest.Open(t, dsn)

		seedValidMixedCorpus(t, db)
		// Add an unexplained extra blob index (distinct path not in torrent_files) on 0x35.
		h := commandHashFromBytes(0x35)
		extraFiles := []model.TorrentFile{
			{InfoHash: h, Index: 0, Path: sampleMoviePath, Size: 1000},
			{InfoHash: h, Index: 1, Path: "movie/subs.srt", Size: 2000},
			{InfoHash: h, Index: 2, Path: "movie/orphan.nfo", Size: 50},
		}
		blob, err := blobmigration.SerializeFiles(extraFiles)
		require.NoError(t, err)
		extsJSON, err := json.Marshal(blobmigration.ExtractUniqueExtensions(extraFiles))
		require.NoError(t, err)
		summary := blobmigration.BuildFileSummary(h, extraFiles, len(blob))
		require.NoError(t, db.Exec("UPDATE torrents SET files_data = ?, file_extensions = ?::jsonb WHERE info_hash = ?", blob, string(extsJSON), h).Error)
		require.NoError(t, db.Exec(
			"UPDATE torrent_file_summary SET file_count = ?, total_size = ?, largest_file_size = ?, extensions = ?::jsonb, compressed_bytes = ? WHERE info_hash = ?",
			summary.FileCount, summary.TotalSize, summary.LargestFileSize, string(extsJSON), len(blob), h,
		).Error)

		outFail, err := runVerifyCommand(t, db, flagFull)
		require.Error(t, err, outFail)
		assert.Contains(t, outFail, msgVerifyFailed)
	})
}

// TestBlobMigrationLifecycleReplay_PG replays permitted and refused histories
// (verify -> restart / intervening save / intervening live repair / tampered record -> cleanup)
// against a real disposable PostgreSQL database.
func TestBlobMigrationLifecycleReplay_PG(t *testing.T) {
	t.Cleanup(func() { dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{}) })
	dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{DropCompatibleReads: true})

	dsn := databasetest.New(t, "blob_lifecycle")
	db := databasetest.Open(t, dsn)

	seedValidMixedCorpus(t, db)
	setMigrationCompleted(t, db)

	// 1. Full parity verification passes on valid nonempty mixed-status corpus
	// (including valid no_info, single, over_threshold without blobs + duplicate-path).
	outVerify, err := runVerifyCommand(t, db, flagFull)
	require.NoError(t, err, outVerify)
	assert.Contains(t, outVerify, "Verification PASSED (full parity record saved).")

	// 2. Simulate restart (brand-new DB connection).
	restartedDB := databasetest.Open(t, dsn)

	// Local flag + --confirm alone MUST NOT authorize retirement before DB-visible
	// compatibility generation reaches Gen 2 (final_validation).
	outLocalFlagOnly, err := runCleanupCommandWithRetirement(t, restartedDB, true, flagConfirm)
	require.Error(t, err, outLocalFlagOnly)
	assert.Contains(t, outLocalFlagOnly, "local flags alone cannot authorize retirement")
	assert.True(t, torrentFilesTableExists(t, restartedDB))

	// Advance DB-visible compatibility generation to Gen 2 (final_validation).
	setFinalValidationCompatibilityGeneration(t, restartedDB)

	// Missing --confirm flag MUST be refused even with valid record and retirement enabled.
	outNoConfirm, err := runCleanupCommandWithRetirement(t, restartedDB, true)
	require.Error(t, err, outNoConfirm)
	assert.Contains(t, outNoConfirm, "--confirm flag required")
	assert.True(t, torrentFilesTableExists(t, restartedDB))

	// Production default cleanupCmd() passes ALL prerequisite gates (status, eligibility allowing
	// single/over_threshold, full parity record, runtime read compatibility, --confirm) and stops
	// ONLY at the disabled final retirement gate so torrent_files stays intact.
	outDefault, err := runCleanupCommandWithRetirement(t, restartedDB, false, flagConfirm)
	require.Error(t, err, outDefault)
	assert.Contains(t, outDefault, "[PASS] Migration status is 'completed'")
	assert.Contains(t, outDefault, "3 valid without blob")
	assert.Contains(t, outDefault, "[PASS] Full parity verification record valid")
	assert.Contains(t, outDefault, "[PASS] SEARCH_FEATURES_DROP_COMPATIBLE_READS is true")
	assert.Contains(t, outDefault, "[PASS] --confirm flag provided")
	assert.Contains(t, outDefault, "[FAIL] Final torrent_files retirement is disabled")
	assert.True(t, torrentFilesTableExists(t, restartedDB), "default CLI must keep final retirement disabled")

	// 3. Intervening save after verification MUST invalidate cleanup until re-verified.
	seedValidWithoutBlobTorrent(t, restartedDB, commandHashFromBytes(0x99), "new-after-verify.mkv", model.FilesStatusSingle)
	outAfterSave, err := runCleanupCommandWithRetirement(t, restartedDB, true, flagConfirm)
	require.Error(t, err, outAfterSave)
	assert.Contains(t, outAfterSave, msgCorpusChangedAfterSnap)
	assert.True(t, torrentFilesTableExists(t, restartedDB))

	// Re-verify after save.
	outVerify2, err := runVerifyCommand(t, restartedDB, flagFull)
	require.NoError(t, err, outVerify2)

	// 4. Intervening live repair (clears files_data & compressed_bytes WITHOUT bumping updated_at)
	// MUST invalidate cleanup on both eligibility and corpus watermark.
	repairHash := commandHashFromBytes(0x35)
	require.NoError(t, restartedDB.Exec("UPDATE torrents SET files_data = NULL WHERE info_hash = ?", repairHash).Error)
	require.NoError(t, restartedDB.Exec("UPDATE torrent_file_summary SET compressed_bytes = NULL WHERE info_hash = ?", repairHash).Error)
	outAfterRepair, err := runCleanupCommandWithRetirement(t, restartedDB, true, flagConfirm)
	require.Error(t, err, outAfterRepair)
	assert.Contains(t, outAfterRepair, "multi torrents missing blob")
	assert.Contains(t, outAfterRepair, msgCorpusChangedAfterSnap)
	assert.True(t, torrentFilesTableExists(t, restartedDB))

	// Restore the repaired torrent and re-verify.
	seedCommandMigratedTorrent(t, restartedDB, repairHash, []string{sampleMoviePath, "movie/subs.srt"})
	outVerify3, err := runVerifyCommand(t, restartedDB, flagFull)
	require.NoError(t, err, outVerify3)

	// 5. Tampered future-dated record MUST be refused.
	savedRaw := getCommandKV(t, restartedDB, kvKeyVerificationRecord)
	rec, err := consistency.ParseVerificationRecord(savedRaw)
	require.NoError(t, err)
	futureRec := rec
	futureRec.CompletedAt = futureRec.CompletedAt.Add(time.Hour)
	futureRaw, err := futureRec.Marshal()
	require.NoError(t, err)
	require.NoError(t, upsertKV(&cli.Context{Context: context.Background()}, dao.Use(restartedDB), kvKeyVerificationRecord, futureRaw, time.Now().UTC()))

	outFuture, err := runCleanupCommandWithRetirement(t, restartedDB, true, flagConfirm)
	require.Error(t, err, outFuture)
	assert.Contains(t, outFuture, "future-dated")
	assert.True(t, torrentFilesTableExists(t, restartedDB))

	// Restore the real valid record.
	require.NoError(t, upsertKV(&cli.Context{Context: context.Background()}, dao.Use(restartedDB), kvKeyVerificationRecord, savedRaw, time.Now().UTC()))

	// 6. Permitted replay on valid nonempty mixed-status dataset (with retirement enabled in test):
	// proves valid single/over_threshold rows can make progress and DROP executes cleanly under writer fence,
	// advancing DB-visible compatibility generation to Gen 3 (retired).
	outPermitted, err := runCleanupCommandWithRetirement(t, restartedDB, true, flagConfirm)
	require.NoError(t, err, outPermitted)
	assert.Contains(t, outPermitted, "All safety gates passed under writer fence.")
	assert.Contains(t, outPermitted, "torrent_files table dropped.")
	assert.False(t, torrentFilesTableExists(t, restartedDB), "torrent_files must be dropped on permitted replay")

	// 7. Verify DB-visible Generation 3 (retired) refuses old Gen 1 / Gen 2 binaries and admits Gen 3 binaries.
	obsAfter, err := consistency.ReadObservedDatabaseState(context.Background(), restartedDB)
	require.NoError(t, err)
	assert.False(t, obsAfter.TorrentFilesExists)
	require.NotNil(t, obsAfter.Record)
	assert.Equal(t, consistency.GenerationRetired, obsAfter.Record.Generation)
	assert.Equal(t, consistency.StageRetired, obsAfter.Record.Stage)
	require.ErrorIs(t, consistency.CheckBinaryCompatibility(consistency.BinaryCompatibility{
		Name: "legacy-v1", MinGeneration: 1, MaxGeneration: 1,
	}, obsAfter), consistency.ErrIncompatibleBinaryGeneration)
	require.ErrorIs(t, consistency.CheckBinaryCompatibility(consistency.BinaryCompatibility{
		Name: "transition-v2", MinGeneration: 1, MaxGeneration: 2, DropCompatibleReads: true, LegacyWritesDisabled: true,
	}, obsAfter), consistency.ErrIncompatibleBinaryGeneration)
	require.NoError(t, consistency.CheckBinaryCompatibility(consistency.BinaryCompatibility{
		Name: "retired-v3", MinGeneration: 1, MaxGeneration: 3, DropCompatibleReads: true, LegacyWritesDisabled: true,
	}, obsAfter))
}

// TestBlobMigrationCleanupWriterFenceSerializesConcurrentSave_PG proves that
// cleanup's writer fence waits for an in-flight writer transaction on `torrents`
// and observes its committed mutation during fenced revalidation before refusing DROP.
func TestBlobMigrationCleanupWriterFenceSerializesConcurrentSave_PG(t *testing.T) {
	t.Cleanup(func() { dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{}) })
	dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{DropCompatibleReads: true})

	dsn := databasetest.New(t, "blob_fence")
	db := databasetest.Open(t, dsn)
	writerDB := databasetest.Open(t, dsn)

	seedValidMixedCorpus(t, db)
	setMigrationCompleted(t, db)
	setFinalValidationCompatibilityGeneration(t, db)

	outVerify, err := runVerifyCommand(t, db, flagFull)
	require.NoError(t, err, outVerify)

	// Start an in-flight writer transaction inserting a new torrent (holds ROW EXCLUSIVE on torrents).
	tx := writerDB.Begin()
	require.NoError(t, tx.Error)
	seedValidWithoutBlobTorrent(t, tx, commandHashFromBytes(0xaa), "inflight-save.mkv", model.FilesStatusSingle)

	type cleanupResult struct {
		out string
		err error
	}
	resCh := make(chan cleanupResult, 1)
	go func() {
		out, cErr := runCleanupCommandWithRetirement(t, db, true, flagConfirm)
		resCh <- cleanupResult{out: out, err: cErr}
	}()

	// Confirm cleanup is blocked on the writer fence while tx is open.
	select {
	case res := <-resCh:
		t.Fatalf("cleanup bypassed writer fence while writer transaction was open: err=%v out=%s", res.err, res.out)
	case <-time.After(150 * time.Millisecond):
	}

	// Commit the concurrent writer; cleanup's fence now acquires SHARE lock, revalidates,
	// observes the committed new torrent, and MUST abort without dropping torrent_files.
	require.NoError(t, tx.Commit().Error)

	select {
	case res := <-resCh:
		require.Error(t, res.err, res.out)
		assert.Contains(t, res.out, msgCorpusChangedAfterSnap)
		assert.True(t, torrentFilesTableExists(t, db), "torrent_files must NOT be dropped after concurrent save")
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for fenced cleanup to finish")
	}
}
