//go:build integration

package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration/consistency"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	dbsearch "github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/processor/batch"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue"
	migrationssql "github.com/bitmagnet-io/bitmagnet/migrations"
	goose "github.com/pressly/goose/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

// setupIntegrationDB connects to a THROWAWAY Postgres (POSTGRES_DSN), resets the public schema and
// runs all goose migrations. It drops the schema, so it must NEVER point at a real database.
// Because it resets `public`, run integration packages serially: `go test -tags integration -p 1 ./...`.
func setupIntegrationDB(t *testing.T) *gorm.DB {
	t.Helper()

	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_DSN not set, skipping integration test")
	}

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)

	sqlDB, err := db.DB()
	require.NoError(t, err)

	reset := func() {
		_, err := sqlDB.Exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
		require.NoError(t, err)
	}
	reset()

	goose.SetBaseFS(migrationssql.FS)
	require.NoError(t, goose.SetDialect("postgres"))
	goose.SetLogger(goose.NopLogger())
	require.NoError(t, goose.UpContext(context.Background(), sqlDB, "."))

	t.Cleanup(reset)

	return db
}

// hashFromBytes builds an info_hash from leading bytes (zero-padded). Lets tests place torrents at
// chosen points in the keyspace (incl. the <0x30 / >0x66 zone the old hex-string cursor mis-bound).
func hashFromBytes(b ...byte) protocol.ID {
	var id protocol.ID
	copy(id[:], b)

	return id
}

func seedTorrentWithFiles(t *testing.T, db *gorm.DB, infoHash protocol.ID, numFiles int) {
	t.Helper()

	paths := make([]string, numFiles)
	for i := range paths {
		paths[i] = fmt.Sprintf("videos/file_%03d.mkv", i)
	}

	seedTorrentPaths(t, db, infoHash, paths)
}

// seedTorrentPaths inserts a torrent + its torrent_files rows with the given paths.
func seedTorrentPaths(t *testing.T, db *gorm.DB, infoHash protocol.ID, paths []string) {
	t.Helper()

	now := time.Now()

	torrent := model.Torrent{
		InfoHash:    infoHash,
		Name:        fmt.Sprintf("t-%x", infoHash[:4]),
		Size:        uint(len(paths) * 1000),
		FilesStatus: model.FilesStatusMulti,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	require.NoError(t, db.Clauses(clause.OnConflict{DoNothing: true}).
		Omit("Extension", "FilesCount", "Hint", "Contents", "Sources", "Files", "Pieces", "Tags", "FilesData", "FileExts").
		Create(&torrent).Error)

	if len(paths) == 0 {
		return
	}

	files := make([]model.TorrentFile, len(paths))
	for i, p := range paths {
		files[i] = model.TorrentFile{
			InfoHash:  infoHash,
			Index:     uint(i),
			Path:      p,
			Size:      uint(1000 * (i + 1)),
			CreatedAt: now,
			UpdatedAt: now,
		}
	}

	require.NoError(t, db.Clauses(clause.OnConflict{DoNothing: true}).Omit("Extension").Create(&files).Error)
}

// testRanges mirrors command.computeRanges: k disjoint, gap-free (lower, upper] info_hash ranges.
func testRanges(k, chunkSize int) []MessageParams {
	step := 256 / k

	out := make([]MessageParams, 0, k)

	for i := range k {
		var lower, upper string

		if i > 0 {
			lower = hashFromBytes(byte(i * step)).String()
		}

		if i < k-1 {
			upper = hashFromBytes(byte((i + 1) * step)).String()
		}

		out = append(out, MessageParams{
			InfoHashGreaterThan: lower,
			InfoHashLessOrEqual: upper,
			RangeID:             i,
			NumRanges:           k,
			ChunkSize:           chunkSize,
		})
	}

	return out
}

// driveBackfill seeds k range jobs and drives them to completion in-process (standing in for the
// queue server): repeatedly run every pending blob_migration job through the real handler, then
// dequeue it, until none remain.
func driveBackfill(t *testing.T, db *gorm.DB, k, chunkSize int) {
	t.Helper()

	ctx := context.Background()
	d := dao.Use(db)
	fn := newHandleFunc(d, zap.NewNop().Sugar())

	for _, r := range testRanges(k, chunkSize) {
		job, err := NewQueueJob(r)
		require.NoError(t, err)
		require.NoError(t, db.Create(&job).Error)
	}

	for iter := 0; ; iter++ {
		require.Less(t, iter, 100000, "drive loop did not terminate")

		var jobs []model.QueueJob
		require.NoError(t, db.Where("queue = ? AND status = ?", MessageName, model.QueueJobStatusPending).
			Find(&jobs).Error)

		if len(jobs) == 0 {
			break
		}

		for _, job := range jobs {
			require.NoError(t, fn(ctx, job))
			require.NoError(t, db.Exec("DELETE FROM queue_jobs WHERE id = ?", job.ID).Error)
		}
	}
}

func kvVal(t *testing.T, db *gorm.DB, key string) string {
	t.Helper()

	var v string

	err := db.Table("key_values").Select("value").Where("key = ?", key).Scan(&v).Error
	require.NoError(t, err)

	return v
}

// migratedTotal sums the per-range migrated counters (blob_migration:migrated:<id>).
func migratedTotal(t *testing.T, db *gorm.DB) int64 {
	t.Helper()

	var n int64

	require.NoError(t, db.Table("key_values").
		Where("key LIKE ?", kvKeyMigratedPrefix+"%").
		Select("COALESCE(SUM(value::bigint), 0)").Scan(&n).Error)

	return n
}

func filesData(t *testing.T, db *gorm.DB, h protocol.ID) []byte {
	t.Helper()

	var row struct{ FilesData []byte }

	require.NoError(t, db.Table("torrents").Select("files_data").Where("info_hash = ?", h[:]).Scan(&row).Error)

	return row.FilesData
}

// TestBackfillFull_AllMigratedAndParity drives the full parallel-range streaming backfill over a
// varied set of torrents (different file counts, extension-less, CJK paths, and first-bytes spanning
// the whole keyspace), with a small chunk size to force many chunks + range boundaries. It asserts
// complete coverage, blob<->row parity, correct extensions, an HONEST migrated counter, and the
// completion barrier.
func TestBackfillFull_AllMigratedAndParity(t *testing.T) {
	db := setupIntegrationDB(t)

	type seed struct {
		h     protocol.ID
		paths []string
	}

	seeds := []seed{
		{hashFromBytes(0x00, 0x01), []string{"a/movie.mkv", "a/subs.srt", "a/info.nfo"}}, // first byte < 0x30
		{hashFromBytes(0x00, 0x02), []string{"README", "LICENSE"}},                       // extension-less -> '[]'
		{hashFromBytes(0x10), []string{"x.mp4", "y.mp4", "z.txt", "w.jpg"}},
		// CJK: 日本語/映画.mkv and 中文/电影.mp4
		{hashFromBytes(0x33, 0x07), []string{"\u65e5\u672c\u8a9e/\u6620\u753b.mkv", "\u4e2d\u6587/\u7535\u5f71.mp4"}},
		{hashFromBytes(0x66, 0x09), make20(40, "data/blob_%03d.bin")}, // many files
		{hashFromBytes(0x80), []string{"only.flac"}},
		{hashFromBytes(0xC0, 0x05), []string{"vid.mkv", "vid.idx", "vid.sub"}},
		{hashFromBytes(0xFF, 0xFE), []string{"last.mkv", "last.nfo"}}, // first byte > 0x66
	}
	for _, s := range seeds {
		seedTorrentPaths(t, db, s.h, s.paths)
	}

	// Mark a fresh migration started (the command normally does this).
	require.NoError(t, db.Exec("INSERT INTO key_values (key,value,created_at,updated_at) VALUES (?,?,?,?)",
		kvKeyStatus, statusRunning, time.Now(), time.Now()).Error)

	driveBackfill(t, db, 4 /*ranges*/, 3 /*chunk*/)

	// Completion barrier flipped status.
	assert.Equal(t, statusCompleted, kvVal(t, db, kvKeyStatus))

	// Every torrent migrated exactly once.
	var summaryCount int64
	require.NoError(t, db.Table("torrent_file_summary").Count(&summaryCount).Error)
	assert.Equal(t, int64(len(seeds)), summaryCount, "every torrent should have exactly one summary")

	// Honest counter (no re-delivery overcount in a clean run).
	assert.Equal(t, int64(len(seeds)), migratedTotal(t, db), "migrated count must equal distinct torrents")

	for _, s := range seeds {
		fd := filesData(t, db, s.h)
		require.NotNil(t, fd, "files_data set for %x", s.h[:4])

		blobFiles, err := blobmigration.DeserializeFiles(fd)
		require.NoError(t, err)

		var rows []model.TorrentFile
		require.NoError(t, db.Table("torrent_files").Where("info_hash = ?", s.h[:]).Order(`"index"`).Find(&rows).Error)

		res := consistency.CompareFiles(blobFiles, rows)
		assert.True(t, res.Match, "blob<->row parity for %x: %+v", s.h[:4], res.Mismatches)

		// flushChunk stamps compressed_bytes = len(blob) = octet_length(files_data).
		var summaryBytes *int64
		require.NoError(t, db.Table("torrent_file_summary").
			Select("compressed_bytes").Where("info_hash = ?", s.h[:]).Scan(&summaryBytes).Error)
		require.NotNil(t, summaryBytes, "compressed_bytes set for %x", s.h[:4])
		assert.Equal(t, int64(len(fd)), *summaryBytes, "compressed_bytes == octet_length for %x", s.h[:4])
	}

	// Extension-less torrent gets '[]' (not NULL) in both columns.
	noExt := hashFromBytes(0x00, 0x02)

	var fe, ext string
	require.NoError(t, db.Table("torrents").Select("file_extensions").Where("info_hash = ?", noExt[:]).Scan(&fe).Error)
	require.NoError(t, db.Table("torrent_file_summary").Select("extensions").Where("info_hash = ?", noExt[:]).Scan(&ext).Error)
	assert.Equal(t, "[]", fe)
	assert.Equal(t, "[]", ext)
}

// TestBackfillByteaCursorCoverage is the regression for the hex-vs-bytea cursor bug: torrents whose
// info_hash leading byte is OUTSIDE the ASCII-hex range (0x30-0x66) must still be covered. With the
// old string-bound cursor they were skipped/misordered.
func TestBackfillByteaCursorCoverage(t *testing.T) {
	db := setupIntegrationDB(t)

	firstBytes := []byte{0x00, 0x05, 0x2f, 0x30, 0x67, 0x90, 0xab, 0xfe, 0xff}
	for i, fb := range firstBytes {
		seedTorrentWithFiles(t, db, hashFromBytes(fb, byte(i)), 2)
	}

	require.NoError(t, db.Exec("INSERT INTO key_values (key,value,created_at,updated_at) VALUES (?,?,?,?)",
		kvKeyStatus, statusRunning, time.Now(), time.Now()).Error)

	driveBackfill(t, db, 4, 2)

	var summaryCount int64
	require.NoError(t, db.Table("torrent_file_summary").Count(&summaryCount).Error)
	assert.Equal(t, int64(len(firstBytes)), summaryCount,
		"all torrents across the keyspace (incl. <0x30 and >0x66 leading bytes) must be covered")
}

// TestBackfillIdempotentRedelivery proves a re-executed chunk (the queue's at-least-once delivery)
// neither errors nor double-counts: the NOT EXISTS scan skips already-migrated torrents.
func TestBackfillIdempotentRedelivery(t *testing.T) {
	db := setupIntegrationDB(t)
	ctx := context.Background()
	d := dao.Use(db)

	for i := range 5 {
		seedTorrentWithFiles(t, db, hashFromBytes(0x40, byte(i)), 3)
	}

	require.NoError(t, db.Exec("INSERT INTO key_values (key,value,created_at,updated_at) VALUES (?,?,?,?)",
		kvKeyStatus, statusRunning, time.Now(), time.Now()).Error)

	fn := newHandleFunc(d, zap.NewNop().Sugar())

	// A single-range job covering everything, chunk big enough for all 5.
	job, err := NewQueueJob(MessageParams{RangeID: 0, NumRanges: 1, ChunkSize: 100})
	require.NoError(t, err)

	require.NoError(t, fn(ctx, job))
	assert.Equal(t, int64(5), migratedTotal(t, db))

	// Re-execute the SAME job (redelivery). files_data IS NULL => 0 work => counter unchanged, no error.
	require.NoError(t, fn(ctx, job))
	assert.Equal(t, int64(5), migratedTotal(t, db), "re-delivery must not double-count")

	var summaryCount int64
	require.NoError(t, db.Table("torrent_file_summary").Count(&summaryCount).Error)
	assert.Equal(t, int64(5), summaryCount)
}

// TestBackfillResume checkpoints per range and resumes from the checkpoint without redoing or
// skipping work.
func TestBackfillResume(t *testing.T) {
	db := setupIntegrationDB(t)
	ctx := context.Background()
	d := dao.Use(db)

	const n = 12
	for i := range n {
		seedTorrentWithFiles(t, db, hashFromBytes(0x70, byte(i)), 2)
	}

	require.NoError(t, db.Exec("INSERT INTO key_values (key,value,created_at,updated_at) VALUES (?,?,?,?)",
		kvKeyStatus, statusRunning, time.Now(), time.Now()).Error)

	fn := newHandleFunc(d, zap.NewNop().Sugar())

	// Process exactly one chunk of 4 (single range), then "pause" by NOT self-chaining further.
	job, err := NewQueueJob(MessageParams{RangeID: 0, NumRanges: 1, ChunkSize: 4})
	require.NoError(t, err)
	require.NoError(t, fn(ctx, job))

	var afterOne int64
	require.NoError(t, db.Table("torrent_file_summary").Count(&afterOne).Error)
	require.Equal(t, int64(4), afterOne, "first chunk migrates 4")

	cursor := kvVal(t, db, rangeCursorKey(0))
	require.NotEmpty(t, cursor, "per-range cursor checkpointed")

	// Simulate a pause/crash: the chain is stopped (clear any self-chained pending jobs).
	require.NoError(t, db.Exec("DELETE FROM queue_jobs WHERE queue = ?", MessageName).Error)

	// Resume: re-seed a job from the persisted checkpoint cursor, then drive to completion.
	resumeJob, err := NewQueueJob(MessageParams{
		InfoHashGreaterThan: cursor,
		RangeID:             0,
		NumRanges:           1,
		ChunkSize:           4,
	})
	require.NoError(t, err)
	require.NoError(t, db.Create(&resumeJob).Error)

	for iter := 0; ; iter++ {
		require.Less(t, iter, 10000)

		var jobs []model.QueueJob
		require.NoError(t, db.Where("queue = ? AND status = ?", MessageName, model.QueueJobStatusPending).Find(&jobs).Error)

		if len(jobs) == 0 {
			break
		}

		for _, j := range jobs {
			require.NoError(t, fn(ctx, j))
			require.NoError(t, db.Exec("DELETE FROM queue_jobs WHERE id = ?", j.ID).Error)
		}
	}

	var total int64
	require.NoError(t, db.Table("torrent_file_summary").Count(&total).Error)
	assert.Equal(t, int64(n), total, "resume migrates the rest with no gaps/dupes")
	assert.Equal(t, int64(n), migratedTotal(t, db))
}

func make20(n int, format string) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf(format, i)
	}

	return out
}

func torrentXmin(t *testing.T, db *gorm.DB, h protocol.ID) string {
	t.Helper()

	var x string
	require.NoError(t, db.Raw("SELECT xmin::text FROM torrents WHERE info_hash = ?", h).Row().Scan(&x))

	return x
}

func seedAlreadyMigratedTorrent(t *testing.T, db *gorm.DB, infoHash protocol.ID, rowPaths, blobPaths []string) {
	t.Helper()

	seedTorrentPaths(t, db, infoHash, rowPaths)

	now := time.Now()
	blobFiles := make([]model.TorrentFile, len(blobPaths))
	for i, p := range blobPaths {
		blobFiles[i] = model.TorrentFile{
			InfoHash:  infoHash,
			Index:     uint(i),
			Path:      p,
			Size:      uint(1000 * (i + 1)),
			CreatedAt: now,
			UpdatedAt: now,
		}
	}

	blob, err := blobmigration.SerializeFiles(blobFiles)
	require.NoError(t, err)

	exts := blobmigration.ExtractUniqueExtensions(blobFiles)
	extsJSON, err := json.Marshal(exts)
	require.NoError(t, err)

	require.NoError(t, db.Exec(
		"UPDATE torrents SET files_data = ?, file_extensions = ?::jsonb WHERE info_hash = ?",
		blob, string(extsJSON), infoHash,
	).Error)

	summary := blobmigration.BuildFileSummary(infoHash, blobFiles, len(blob))
	summary.CreatedAt = now
	summary.UpdatedAt = now
	require.NoError(t, db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "info_hash"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"file_count",
			"total_size",
			"largest_file_size",
			"extensions",
			"has_video",
			"has_subtitle",
			"has_audio",
			"compressed_bytes",
			"updated_at",
		}),
	}).Create(&summary).Error)
}

// checkSameTxClassification independently reads queue_jobs, torrents, and torrent_file_summary
// from reader and verifies that:
//   - process_torrent jobs cover exact expectedChanged identities (chunked by batch.MaxPageSize),
//   - every job has pending status, priority 0, max_retries 2,
//   - every changed torrent row and its summary row committed in the EXACT SAME PostgreSQL
//     transaction (xmin) as its process_torrent job, and
//   - no expectedUnchanged identity appears in any process_torrent job.
func checkSameTxClassification(
	reader *gorm.DB,
	expectedChanged []protocol.ID,
	expectedUnchanged []protocol.ID,
) error {
	wantGroups := make([][]string, 0, (len(expectedChanged)+batch.MaxPageSize-1)/batch.MaxPageSize)
	for ids := range slices.Chunk(expectedChanged, batch.MaxPageSize) {
		group := make([]string, len(ids))
		for i, id := range ids {
			group[i] = id.String()
		}

		wantGroups = append(wantGroups, group)
	}

	type jobRow struct {
		Payload string
		Xmin    string
	}

	var jobs []jobRow
	if err := reader.Raw(`SELECT payload::text AS payload, xmin::text AS xmin
		FROM queue_jobs
		WHERE queue = ? AND status = 'pending' AND priority = 0 AND max_retries = 2
		ORDER BY jsonb_array_length(payload::jsonb->'InfoHashes') DESC, payload::text ASC`,
		processor.MessageName,
	).Scan(&jobs).Error; err != nil {
		return fmt.Errorf("reading process_torrent jobs: %w", err)
	}

	if len(jobs) != len(wantGroups) {
		return fmt.Errorf("expected %d process_torrent job(s), found %d", len(wantGroups), len(jobs))
	}

	unchangedSet := make(map[protocol.ID]struct{}, len(expectedUnchanged))
	for _, id := range expectedUnchanged {
		unchangedSet[id] = struct{}{}
	}

	for i, group := range wantGroups {
		wantJSON, err := json.Marshal(map[string][]string{"InfoHashes": group})
		if err != nil {
			return err
		}

		groupJSON, err := json.Marshal(group)
		if err != nil {
			return err
		}

		var gotParams processor.MessageParams
		if err := json.Unmarshal([]byte(jobs[i].Payload), &gotParams); err != nil {
			return fmt.Errorf("unmarshalling job %d payload: %w", i, err)
		}

		for _, id := range gotParams.InfoHashes {
			if _, bad := unchangedSet[id]; bad {
				return fmt.Errorf("unchanged torrent %s unexpectedly named in process_torrent job %d", id, i)
			}
		}

		gotJSON, err := json.Marshal(map[string][]protocol.ID{"InfoHashes": gotParams.InfoHashes})
		if err != nil {
			return err
		}

		if string(wantJSON) != string(gotJSON) {
			return fmt.Errorf("payload mismatch for job %d: want %s, got %s", i, string(wantJSON), string(gotJSON))
		}

		var torrentMatches int64
		if err := reader.Raw(`SELECT count(*) FROM torrents
			WHERE info_hash IN (SELECT decode(v, 'hex') FROM jsonb_array_elements_text(?::jsonb) AS v)
			  AND files_data IS NOT NULL
			  AND xmin::text = ?`, string(groupJSON), jobs[i].Xmin).Scan(&torrentMatches).Error; err != nil {
			return fmt.Errorf("checking torrents xmin for job %d: %w", i, err)
		}

		if torrentMatches != int64(len(group)) {
			return fmt.Errorf(
				"same-transaction xmin mismatch on torrents for job %d: %d of %d rows matched job xmin %s",
				i, torrentMatches, len(group), jobs[i].Xmin,
			)
		}

		var summaryMatches int64
		if err := reader.Raw(`SELECT count(*) FROM torrent_file_summary
			WHERE info_hash IN (SELECT decode(v, 'hex') FROM jsonb_array_elements_text(?::jsonb) AS v)
			  AND compressed_bytes IS NOT NULL
			  AND xmin::text = ?`, string(groupJSON), jobs[i].Xmin).Scan(&summaryMatches).Error; err != nil {
			return fmt.Errorf("checking torrent_file_summary xmin for job %d: %w", i, err)
		}

		if summaryMatches != int64(len(group)) {
			return fmt.Errorf(
				"same-transaction xmin mismatch on torrent_file_summary for job %d: %d of %d rows matched job xmin %s",
				i, summaryMatches, len(group), jobs[i].Xmin,
			)
		}
	}

	return nil
}

// TestBlobMigrationAsksForEveryChangedBlob proves that Go's blob migration commits
// torrents.files_data, torrents.file_extensions, torrent_file_summary, and
// process_torrent jobs in the exact same PostgreSQL transaction:
//   - a forced failure on the second job rolls back the first job AND all 101 blob/summary writes,
//   - a successful retry commits all 101 blobs + summaries + both process_torrent jobs (100 + 1)
//     in the same transaction while leaving the already-migrated torrent untouched, and
//   - replaying the chunk (or calling flushChunk with stale preps) schedules zero redundant jobs.
func TestBlobMigrationAsksForEveryChangedBlob(t *testing.T) {
	ctx := context.Background()
	dsn := databasetest.New(t, "blobmig_jobs")
	writer := dao.Use(databasetest.Open(t, dsn))
	reader := databasetest.Open(t, dsn)

	var (
		alreadyMigrated protocol.ID
		expectedChanged = make([]protocol.ID, 0, 101)
	)

	const videoPath = "movie/video.mkv"

	// Insert in reverse key order. One of the 102 is already migrated (must not be touched or enqueued).
	for n := 102; n >= 1; n-- {
		h := hashFromBytes(0x61, byte(n))
		paths := []string{videoPath}

		if n == 51 {
			alreadyMigrated = h
			seedAlreadyMigratedTorrent(t, reader, h, paths, paths)
		} else {
			seedTorrentPaths(t, reader, h, paths)
		}
	}

	for n := 1; n <= 102; n++ {
		if n != 51 {
			expectedChanged = append(expectedChanged, hashFromBytes(0x61, byte(n)))
		}
	}

	alreadyXmin := torrentXmin(t, reader, alreadyMigrated)

	// Refuse the second process_torrent insert. Even the first job and all 101 blob updates must roll back.
	require.NoError(t, reader.Exec(`CREATE FUNCTION refuse_second_process_torrent() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    IF NEW.queue = 'process_torrent' AND EXISTS (SELECT FROM public.queue_jobs WHERE queue = 'process_torrent') THEN
      RAISE EXCEPTION 'refused second job';
    END IF;
    RETURN NEW;
  END $$;
  CREATE TRIGGER refuse BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION refuse_second_process_torrent()`).Error)

	assertState := func(unmigrated, summaries, procJobs int64) {
		t.Helper()

		var count int64
		require.NoError(t, reader.Raw("SELECT count(*) FROM torrents WHERE files_data IS NULL").Scan(&count).Error)
		require.Equal(t, unmigrated, count, "unmigrated torrents")

		require.NoError(t, reader.Raw("SELECT count(*) FROM torrent_file_summary").Scan(&count).Error)
		require.Equal(t, summaries, count, "summary rows")

		require.NoError(t, reader.Raw("SELECT count(*) FROM queue_jobs WHERE queue = ?", processor.MessageName).
			Scan(&count).Error)
		require.Equal(t, procJobs, count, "process_torrent jobs")
	}

	fn := newHandleFunc(writer, zap.NewNop().Sugar())
	job, err := NewQueueJob(MessageParams{RangeID: 0, NumRanges: 1, ChunkSize: 102})
	require.NoError(t, err)

	// 1. Forced enqueue failure -> full rollback, no progress advanced, 0 process_torrent jobs.
	err = fn(ctx, job)
	require.ErrorContains(t, err, "refused second job")
	assertState(101, 1, 0)
	require.Equal(t, alreadyXmin, torrentXmin(t, reader, alreadyMigrated))
	require.Empty(t, kvVal(t, reader, rangeCursorKey(0)), "cursor must not advance on failed chunk")
	require.Zero(t, migratedTotal(t, reader), "migrated counter must not advance on failed chunk")

	// 2. Drop trigger and retry -> commits all 101 blobs, summaries, and 2 process_torrent jobs atomically.
	require.NoError(t, reader.Exec("DROP TRIGGER refuse ON queue_jobs").Error)
	require.NoError(t, fn(ctx, job))
	assertState(0, 102, 2)
	require.Equal(t, alreadyXmin, torrentXmin(t, reader, alreadyMigrated), "already-migrated torrent must stay untouched")
	require.Equal(t, int64(101), migratedTotal(t, reader))

	require.NoError(t, checkSameTxClassification(reader, expectedChanged, []protocol.ID{alreadyMigrated}))

	for _, h := range expectedChanged {
		res, checkErr := consistency.CheckTorrent(ctx, dao.Use(reader), h)
		require.NoError(t, checkErr)
		require.True(t, res.Match, "blob/row parity for %s: %+v", h, res.Mismatches)

		var exts string
		require.NoError(t, reader.Raw("SELECT file_extensions::text FROM torrents WHERE info_hash = ?", h).
			Scan(&exts).Error)
		require.JSONEq(t, `["mkv"]`, exts)

		var blobLen, summaryBytes int64
		require.NoError(t, reader.Raw(`SELECT octet_length(t.files_data), s.compressed_bytes
			FROM torrents t JOIN torrent_file_summary s ON s.info_hash = t.info_hash
			WHERE t.info_hash = ?`, h).Row().Scan(&blobLen, &summaryBytes))
		require.Equal(t, blobLen, summaryBytes)
	}

	// 3. Unchanged replay (even with empty queue) asks for zero jobs.
	require.NoError(t, reader.Exec("TRUNCATE queue_jobs").Error)
	require.NoError(t, fn(ctx, job))
	assertState(0, 102, 0)
	require.Equal(t, int64(101), migratedTotal(t, reader))

	// 4. Direct stale flushChunk call on already-migrated torrents is a no-op with zero jobs.
	migrated, verifyErrors, err := flushChunk(ctx, writer, []chunkTorrent{
		{
			infoHash: alreadyMigrated,
			files:    []model.TorrentFile{{Index: 0, Path: videoPath, Size: 1000}},
		},
		{
			infoHash: expectedChanged[0],
			files:    []model.TorrentFile{{Index: 0, Path: videoPath, Size: 1000}},
		},
	}, zap.NewNop().Sugar())
	require.NoError(t, err)
	require.Zero(t, migrated)
	require.Zero(t, verifyErrors)
	assertState(0, 102, 0)
	require.Equal(t, alreadyXmin, torrentXmin(t, reader, alreadyMigrated))
}

// TestBlobMigrationLiveRepairLifecycle traces the full legacy live-repair lifecycle through
// mismatch clearing, interruption before final copy, restart with forced enqueue failure,
// successful retry, and unchanged replay:
//   - LiveChecker clears inconsistent files_data + summary.compressed_bytes to NULL without
//     scheduling a process_torrent job (never classifies the temporary empty blob),
//   - readChunkFiles picks up healed torrents even though their summary row still exists,
//   - a forced enqueue failure during final copy rolls back every blob and summary update,
//   - retrying commits repaired blobs, summaries, and exact process_torrent jobs in one tx, and
//   - replaying both LiveChecker and blob migration afterwards schedules zero redundant jobs.
func TestBlobMigrationLiveRepairLifecycle(t *testing.T) {
	t.Cleanup(func() { dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{}) })
	dbsearch.SetFeatureFlags(dbsearch.FeatureFlags{})

	ctx := context.Background()
	dsn := databasetest.New(t, "blobmig_repair")
	writer := dao.Use(databasetest.Open(t, dsn))
	reader := databasetest.Open(t, dsn)

	healthy := hashFromBytes(0x10)
	corrupt1 := hashFromBytes(0x20)
	corrupt2 := hashFromBytes(0x30)
	unmigrated := hashFromBytes(0x40)

	seedAlreadyMigratedTorrent(t, reader, healthy, []string{"ok/good.mkv"}, []string{"ok/good.mkv"})
	seedAlreadyMigratedTorrent(t, reader, corrupt1,
		[]string{"repaired/one.mkv", "repaired/one.srt"},
		[]string{"wrong/stale.bin"},
	)
	seedAlreadyMigratedTorrent(t, reader, corrupt2,
		[]string{"repaired/two.flac"},
		[]string{"wrong/a.txt", "wrong/b.txt"},
	)
	seedTorrentPaths(t, reader, unmigrated, []string{"fresh/three.mp4"})

	healthyXmin := torrentXmin(t, reader, healthy)

	// Phase 1: Live repair clears corrupt1 and corrupt2 without enqueuing classification.
	lc := consistency.NewLiveChecker(writer, time.Second, 10, zap.NewNop().Sugar(), consistency.NewMetrics())
	lc.CheckOnce(ctx)

	// Independent readback right after repair (simulating interruption/crash before migration runs).
	var procJobs int64
	require.NoError(t, reader.Raw("SELECT count(*) FROM queue_jobs WHERE queue = ?", processor.MessageName).
		Scan(&procJobs).Error)
	require.Zero(t, procJobs, "live repair must NOT enqueue classification for the temporary NULL blob")

	require.Equal(t, healthyXmin, torrentXmin(t, reader, healthy))

	for _, h := range []protocol.ID{corrupt1, corrupt2} {
		var filesDataNull, summaryExists, compressedNull bool
		require.NoError(t, reader.Raw(`SELECT
			t.files_data IS NULL,
			s.info_hash IS NOT NULL,
			s.compressed_bytes IS NULL
			FROM torrents t
			LEFT JOIN torrent_file_summary s ON s.info_hash = t.info_hash
			WHERE t.info_hash = ?`, h).Row().Scan(&filesDataNull, &summaryExists, &compressedNull))
		require.True(t, filesDataNull, "live repair must clear files_data for %s", h)
		require.True(t, summaryExists, "summary row stays present after live repair for %s", h)
		require.True(t, compressedNull, "live repair must null compressed_bytes for %s", h)
	}

	// Phase 2: Restart after interruption with forced enqueue failure -> everything rolls back.
	require.NoError(t, reader.Exec(`CREATE FUNCTION refuse_repair_enqueue() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    IF NEW.queue = 'process_torrent' THEN
      RAISE EXCEPTION 'refused repair enqueue';
    END IF;
    RETURN NEW;
  END $$;
  CREATE TRIGGER refuse BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION refuse_repair_enqueue()`).Error)

	fn := newHandleFunc(writer, zap.NewNop().Sugar())
	job, err := NewQueueJob(MessageParams{RangeID: 0, NumRanges: 1, ChunkSize: 10})
	require.NoError(t, err)

	err = fn(ctx, job)
	require.ErrorContains(t, err, "refused repair enqueue")

	for _, h := range []protocol.ID{corrupt1, corrupt2, unmigrated} {
		var isNull bool
		require.NoError(t, reader.Raw("SELECT files_data IS NULL FROM torrents WHERE info_hash = ?", h).
			Scan(&isNull).Error)
		require.True(t, isNull, "failed enqueue must roll back files_data for %s", h)
	}

	for _, h := range []protocol.ID{corrupt1, corrupt2} {
		var compressedNull bool
		require.NoError(t, reader.Raw("SELECT compressed_bytes IS NULL FROM torrent_file_summary WHERE info_hash = ?", h).
			Scan(&compressedNull).Error)
		require.True(t, compressedNull, "failed enqueue must roll back compressed_bytes for %s", h)
	}

	var unmigratedSummaryCount int64
	require.NoError(t, reader.Raw("SELECT count(*) FROM torrent_file_summary WHERE info_hash = ?", unmigrated).
		Scan(&unmigratedSummaryCount).Error)
	require.Zero(t, unmigratedSummaryCount)

	require.NoError(t, reader.Raw("SELECT count(*) FROM queue_jobs WHERE queue = ?", processor.MessageName).
		Scan(&procJobs).Error)
	require.Zero(t, procJobs)

	// Phase 3: Retry succeeds -> commits repaired blobs, summaries, and exact process_torrent job atomically.
	require.NoError(t, reader.Exec("DROP TRIGGER refuse ON queue_jobs").Error)
	require.NoError(t, fn(ctx, job))

	require.Equal(t, healthyXmin, torrentXmin(t, reader, healthy), "healthy torrent must stay untouched")

	changed := []protocol.ID{corrupt1, corrupt2, unmigrated}
	require.NoError(t, checkSameTxClassification(reader, changed, []protocol.ID{healthy}))

	wantExts := map[protocol.ID]string{
		corrupt1:   `["mkv","srt"]`,
		corrupt2:   `["flac"]`,
		unmigrated: `["mp4"]`,
	}

	for _, h := range []protocol.ID{healthy, corrupt1, corrupt2, unmigrated} {
		res, checkErr := consistency.CheckTorrent(ctx, dao.Use(reader), h)
		require.NoError(t, checkErr)
		require.True(t, res.Match, "post-repair parity for %s: %+v", h, res.Mismatches)

		var blobLen, summaryBytes int64
		require.NoError(t, reader.Raw(`SELECT octet_length(t.files_data), s.compressed_bytes
			FROM torrents t JOIN torrent_file_summary s ON s.info_hash = t.info_hash
			WHERE t.info_hash = ?`, h).Row().Scan(&blobLen, &summaryBytes))
		require.Equal(t, blobLen, summaryBytes)

		if want, ok := wantExts[h]; ok {
			var got string
			require.NoError(t, reader.Raw("SELECT file_extensions::text FROM torrents WHERE info_hash = ?", h).
				Scan(&got).Error)
			require.JSONEq(t, want, got)
		}
	}

	// Phase 4: Unchanged replay after repair schedules zero jobs on both LiveChecker and migration.
	require.NoError(t, reader.Exec("TRUNCATE queue_jobs").Error)
	lc.CheckOnce(ctx)
	require.NoError(t, fn(ctx, job))

	require.NoError(t, reader.Raw("SELECT count(*) FROM queue_jobs WHERE queue = ?", processor.MessageName).
		Scan(&procJobs).Error)
	require.Zero(t, procJobs, "unchanged replay after repair must schedule zero jobs")
}

// TestBlobMigrationNegativeControls proves that the independent readback verification
// (checkSameTxClassification) rejects representative broken mutations for the exact intended reasons:
//   - omitting the same-tx enqueue fails with missing job,
//   - enqueuing in a second transaction fails the same-transaction xmin check (and leaks the
//     committed blob when the second transaction fails), and
//   - enqueuing an incomplete identity set fails with payload mismatch.
func TestBlobMigrationNegativeControls(t *testing.T) {
	ctx := context.Background()

	seedTwo := func(t *testing.T, prefix string) (*gorm.DB, *gorm.DB, []preparedBlob, []protocol.ID) {
		t.Helper()

		dsn := databasetest.New(t, prefix)
		writer := databasetest.Open(t, dsn)
		reader := databasetest.Open(t, dsn)

		h1 := hashFromBytes(0x71)
		h2 := hashFromBytes(0x72)
		seedTorrentPaths(t, reader, h1, []string{"a/one.mkv"})
		seedTorrentPaths(t, reader, h2, []string{"b/two.mkv"})

		preps, err := prepareChunkBlobs([]chunkTorrent{
			{infoHash: h1, files: []model.TorrentFile{{Index: 0, Path: "a/one.mkv", Size: 1000}}},
			{infoHash: h2, files: []model.TorrentFile{{Index: 0, Path: "b/two.mkv", Size: 1000}}},
		})
		require.NoError(t, err)

		return writer, reader, preps, []protocol.ID{h1, h2}
	}

	t.Run("omitted_enqueue_is_rejected", func(t *testing.T) {
		writer, reader, preps, changed := seedTwo(t, "blobmig_neg_omit")
		now := time.Now()

		// Mutation: commit blob + summary updates WITHOUT calling queue.EnsureJobsAfterCommit.
		require.NoError(t, writer.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			updated, err := updateTorrentBlobs(tx, preps)
			if err != nil {
				return err
			}

			updatedPreps, _ := filterUpdatedBlobs(preps, updated)

			return upsertFileSummaries(tx, updatedPreps, now)
		}))

		err := checkSameTxClassification(reader, changed, nil)
		require.ErrorContains(t, err, "expected 1 process_torrent job(s), found 0")
	})

	t.Run("separate_transaction_enqueue_is_rejected_and_leaks_on_failure", func(t *testing.T) {
		writer, reader, preps, changed := seedTwo(t, "blobmig_neg_two_tx")
		now := time.Now()

		// Mutation: commit blob + summary in TX1, then enqueue in TX2.
		require.NoError(t, writer.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			updated, err := updateTorrentBlobs(tx, preps)
			if err != nil {
				return err
			}

			updatedPreps, _ := filterUpdatedBlobs(preps, updated)

			return upsertFileSummaries(tx, updatedPreps, now)
		}))

		jobs, err := classifyJobs(changed)
		require.NoError(t, err)
		require.NoError(t, writer.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			return queue.EnsureJobsAfterCommit(ctx, dao.Use(tx), jobs...)
		}))

		err = checkSameTxClassification(reader, changed, nil)
		require.ErrorContains(t, err, "same-transaction xmin mismatch")

		// Also demonstrate the failure leak: if TX1 commits before TX2 fails, the blob stays committed with 0 jobs.
		writer2, reader2, preps2, changed2 := seedTwo(t, "blobmig_neg_leak")
		require.NoError(t, reader2.Exec(`CREATE FUNCTION refuse_late_tx() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    RAISE EXCEPTION 'late tx refused';
  END $$;
  CREATE TRIGGER refuse BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION refuse_late_tx()`).Error)

		require.NoError(t, writer2.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			updated, uErr := updateTorrentBlobs(tx, preps2)
			if uErr != nil {
				return uErr
			}

			updatedPreps, _ := filterUpdatedBlobs(preps2, updated)

			return upsertFileSummaries(tx, updatedPreps, now)
		}))

		jobs2, err := classifyJobs(changed2)
		require.NoError(t, err)
		err = writer2.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			return queue.EnsureJobsAfterCommit(ctx, dao.Use(tx), jobs2...)
		})
		require.ErrorContains(t, err, "late tx refused")

		var committedWithoutJob int64
		require.NoError(t, reader2.Raw("SELECT count(*) FROM torrents WHERE files_data IS NOT NULL").
			Scan(&committedWithoutJob).Error)
		require.Equal(t, int64(2), committedWithoutJob, "separate-tx bug leaks committed blobs when enqueue fails")
		require.ErrorContains(t, checkSameTxClassification(reader2, changed2, nil), "found 0")
	})

	t.Run("missing_changed_identity_is_rejected", func(t *testing.T) {
		writer, reader, preps, changed := seedTwo(t, "blobmig_neg_ident")
		now := time.Now()

		// Mutation: commit both blobs in TX1, but enqueue only changed[:1].
		require.NoError(t, writer.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			updated, err := updateTorrentBlobs(tx, preps)
			if err != nil {
				return err
			}

			updatedPreps, gotChanged := filterUpdatedBlobs(preps, updated)
			if err := upsertFileSummaries(tx, updatedPreps, now); err != nil {
				return err
			}

			jobs, err := classifyJobs(gotChanged[:1])
			if err != nil {
				return err
			}

			return queue.EnsureJobsAfterCommit(ctx, dao.Use(tx), jobs...)
		}))

		err := checkSameTxClassification(reader, changed, nil)
		require.ErrorContains(t, err, "payload mismatch")
	})
}
