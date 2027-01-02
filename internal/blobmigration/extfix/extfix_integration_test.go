//go:build integration

package extfix

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestBackfillExtensionsSyncsSummaryCompressedBytes verifies the e-backfill keeps
// torrent_file_summary.compressed_bytes equal to octet_length(files_data) after a
// re-encode that changes the blob's byte length.
func TestBackfillExtensionsSyncsSummaryCompressedBytes(t *testing.T) {
	db := databasetest.Open(t, databasetest.New(t, "extfix"))
	q := dao.Use(db)
	ctx := context.Background()

	var infoHash protocol.ID
	copy(infoHash[:], []byte{0x51, 0x22})

	// A pre-G1 blob with an empty `e` on a path that has a real extension -> the
	// backfill rewrites it, populating `e` and changing the byte length.
	legacy := encodeLegacy(t, []legacyFile{
		{Index: 0, Path: "movie/video.mkv", Extension: "", Size: 1000},
		{Index: 1, Path: "movie/audio.mp3", Extension: "", Size: 500},
	})

	now := time.Now()
	require.NoError(t, db.Exec(
		"INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at, files_data) "+
			"VALUES (?, 't', 0, false, 'multi', ?, ?, ?)",
		infoHash, now, now, legacy,
	).Error)
	// Seed the summary with the OLD (pre-rewrite) length, which the backfill must
	// correct to the new blob's length.
	require.NoError(t, db.Exec(
		"INSERT INTO torrent_file_summary (info_hash, file_count, compressed_bytes, created_at, updated_at) "+
			"VALUES (?, 2, ?, ?, ?)",
		infoHash, len(legacy), now, now,
	).Error)

	rep, err := BackfillExtensions(ctx, q, 1, 10, 0, false, nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), rep.Fixed, "the legacy blob must be rewritten")

	var newLen int64
	require.NoError(t, db.Raw(
		"SELECT octet_length(files_data) FROM torrents WHERE info_hash = ?", infoHash,
	).Scan(&newLen).Error)

	var fileExtsJSON string
	require.NoError(t, db.Raw(
		"SELECT file_extensions::text FROM torrents WHERE info_hash = ?", infoHash,
	).Scan(&fileExtsJSON).Error)
	require.JSONEq(t, `["mkv","mp3"]`, fileExtsJSON, "torrents.file_extensions must be refreshed")

	var summary struct {
		CompressedBytes *int64
		Extensions      string
		HasVideo        bool
		HasAudio        bool
		HasSubtitle     bool
	}
	require.NoError(t, db.Raw(
		"SELECT compressed_bytes, extensions::text AS extensions, has_video, has_audio, has_subtitle "+
			"FROM torrent_file_summary WHERE info_hash = ?", infoHash,
	).Scan(&summary).Error)
	require.NotNil(t, summary.CompressedBytes)
	require.Equal(t, newLen, *summary.CompressedBytes, "summary compressed_bytes must track the rewritten blob length")
	require.JSONEq(t, `["mkv","mp3"]`, summary.Extensions)
	require.True(t, summary.HasVideo)
	require.True(t, summary.HasAudio)
	require.False(t, summary.HasSubtitle)
}

// A canonical torrent in the middle must not displace a changed torrent from the last job.
func TestBackfillExtensionsAsksForEveryChangedBlob(t *testing.T) {
	ctx := context.Background()
	dsn := databasetest.New(t, "extfix_jobs")
	writer := dao.Use(databasetest.Open(t, dsn))
	db := databasetest.Open(t, dsn)
	legacy := encodeLegacy(t, []legacyFile{{Path: "a.mkv", Size: 1}})
	canonical := encodeLegacy(t, []legacyFile{{Path: "a.mkv", Extension: "mkv", Size: 1}})

	// Insert in reverse key order. One of the 102 needs no change (canonical blob AND canonical file_extensions).
	require.NoError(t, db.Exec(`INSERT INTO torrents
  (info_hash,name,size,private,files_status,created_at,updated_at,files_data,file_extensions)
  SELECT decode('51'||lpad(to_hex(n),2,'0')||repeat('00',18),'hex'),'t',1,false,'multi',now(),now(),
         CASE WHEN n=51 THEN ?::bytea ELSE ?::bytea END,
         '["mkv"]'::jsonb
  FROM generate_series(102,1,-1) AS n`, canonical, legacy).Error)

	// Refuse the next insert after the first job. Even that job must roll back.
	require.NoError(t, db.Exec(`CREATE FUNCTION refuse_second() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
   IF EXISTS (SELECT FROM public.queue_jobs) THEN RAISE EXCEPTION 'refused second job'; END IF;
   RETURN NEW;
  END $$;
  CREATE TRIGGER refuse BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION refuse_second()`).Error)
	check := func(old, jobs int64) {
		t.Helper()
		var count int64
		require.NoError(t, db.Raw("SELECT count(*) FROM torrents WHERE files_data = ?", legacy).Scan(&count).Error)
		require.Equal(t, old, count)
		require.NoError(t, db.Raw("SELECT count(*) FROM queue_jobs").Scan(&count).Error)
		require.Equal(t, jobs, count, "jobs after this step")
	}

	want := Report{Scanned: 102, Fixed: 101, Skipped: 1}
	report, err := BackfillExtensions(ctx, writer, 1, 102, 0, true, nil)
	require.NoError(t, err)
	require.Equal(t, want, report)
	check(101, 0)
	_, err = BackfillExtensions(ctx, writer, 1, 102, 0, false, nil)
	require.ErrorContains(t, err, "refused second job")
	check(101, 0)

	require.NoError(t, db.Exec("DROP TRIGGER refuse ON queue_jobs").Error)
	report, err = BackfillExtensions(ctx, writer, 1, 102, 0, false, nil)
	require.NoError(t, err)
	require.Equal(t, want, report)
	check(0, 2)

	hashes := make([]string, 0, 101)
	for n := 1; n <= 102; n++ {
		if n != 51 {
			hashes = append(hashes, fmt.Sprintf("51%02x%036d", n, 0))
		}
	}

	// This fixture starts with an empty queue. Both new jobs must commit with all 101 changed rows.
	var jobs []string
	require.NoError(t, db.Raw(`SELECT payload::text FROM queue_jobs AS job
  WHERE (SELECT count(*) FROM torrents AS t WHERE t.xmin = job.xmin) = 101
    AND queue='process_torrent' AND status='pending' AND priority=0 AND max_retries=2
  ORDER BY jsonb_array_length(payload::jsonb->'InfoHashes') DESC`).Scan(&jobs).Error)
	require.Len(t, jobs, 2, "jobs must commit with the 101 repairs")
	for i, group := range [][]string{hashes[:100], hashes[100:]} {
		payload, encErr := json.Marshal(map[string][]string{"InfoHashes": group})
		require.NoError(t, encErr)
		require.JSONEq(t, string(payload), jobs[i], "a job must name its exact group")
	}

	// An unchanged run owes no jobs even when none remain.
	require.NoError(t, db.Exec("TRUNCATE queue_jobs").Error)
	report, err = BackfillExtensions(ctx, writer, 1, 102, 0, false, nil)
	require.NoError(t, err)
	require.Equal(t, Report{Scanned: 102, Skipped: 102}, report)
	check(0, 0)
}

// The scan runs before the transaction. A replacement in between must survive,
// and the chunk must not ask for a job for a torrent it could not update.
func TestBackfillExtensionsRejectsAStaleRead(t *testing.T) {
	dsn := databasetest.New(t, "extfix_stale")
	writer := databasetest.Open(t, dsn)
	peer := databasetest.Open(t, dsn)
	legacy := encodeLegacy(t, []legacyFile{{Path: "a.mkv", Size: 1}})
	replacement := encodeLegacy(t, []legacyFile{{Path: "b.mkv", Extension: "mkv", Size: 1}})
	first, second := protocol.ID{1}, protocol.ID{2}
	for _, key := range []protocol.ID{first, second} {
		require.NoError(t, peer.Exec(`INSERT INTO torrents
    (info_hash,name,size,private,files_status,created_at,updated_at,files_data)
    VALUES (?,'t',1,false,'multi',now(),now(),?)`, key, legacy).Error)
	}

	// Make the second key stale just before the first write.
	var once sync.Once
	require.NoError(t, writer.Callback().Raw().Before("gorm:raw").Register("replace", func(tx *gorm.DB) {
		once.Do(func() {
			err := peer.Exec("UPDATE torrents SET files_data = ? WHERE info_hash = ?", replacement, second).Error
			_ = tx.AddError(err)
		})
	}))
	_, err := BackfillExtensions(context.Background(), dao.Use(writer), 1, 10, 0, false, nil)
	require.ErrorContains(t, err, "files_data changed during backfill")

	for key, want := range map[protocol.ID][]byte{first: legacy, second: replacement} {
		var got []byte
		require.NoError(t, peer.Raw("SELECT files_data FROM torrents WHERE info_hash = ?", key).Row().Scan(&got))
		require.Equal(t, want, got)
	}
	var jobs int64
	require.NoError(t, peer.Raw("SELECT count(*) FROM queue_jobs").Scan(&jobs).Error)
	require.Zero(t, jobs)
}

// TestBackfillExtensionsRepairsStaleProjectionsAndBumpsUpdatedAt reproduces #798
// end-to-end on PostgreSQL (recording the active database locale): a historical
// blob with clip.mp4 + stale e="avi" and stale JSONB/summary projections is
// repaired atomically, JSONB membership agrees on mp4 (included) vs avi
// (excluded), updated_at advances when file_extensions changes so downstream
// index followers re-index, and a second pass is an idempotent no-op.
func TestBackfillExtensionsRepairsStaleProjectionsAndBumpsUpdatedAt(t *testing.T) {
	ctx := context.Background()
	db := databasetest.Open(t, databasetest.New(t, "extfix_stale_proj"))
	q := dao.Use(db)

	var locale struct {
		DatCollate string `gorm:"column:datcollate"`
		DatCtype   string `gorm:"column:datctype"`
	}
	require.NoError(t, db.Raw(
		"SELECT datcollate, datctype FROM pg_database WHERE datname = current_database()",
	).Scan(&locale).Error)
	t.Logf("PostgreSQL locale: datctype=%q datcollate=%q", locale.DatCtype, locale.DatCollate)

	staleBlob := encodeLegacy(t, []legacyFile{{Index: 0, Path: "clip.mp4", Extension: "avi", Size: 2048}})
	controlBlob := encodeLegacy(t, []legacyFile{{Index: 0, Path: "clip.mp4", Extension: "mp4", Size: 2048}})
	oldTime := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

	staleID := protocol.ID{0x79, 0x80}
	jsonbOnlyID := protocol.ID{0x79, 0x81}
	controlID := protocol.ID{0x79, 0x82}

	// Historical stale blob + stale JSONB + stale summary.
	require.NoError(t, db.Exec(
		`INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at, files_data, file_extensions)
		 VALUES (?, 'stale', 2048, false, 'multi', ?, ?, ?, '["avi"]'::jsonb)`,
		staleID, oldTime, oldTime, staleBlob,
	).Error)
	require.NoError(t, db.Exec(
		`INSERT INTO torrent_file_summary (info_hash, file_count, total_size, largest_file_size, extensions, has_video, has_audio, has_subtitle, compressed_bytes, created_at, updated_at)
		 VALUES (?, 1, 2048, 2048, '["avi"]'::jsonb, false, true, false, ?, ?, ?)`,
		staleID, len(staleBlob), oldTime, oldTime,
	).Error)

	// Canonical blob but stale JSONB file_extensions.
	require.NoError(t, db.Exec(
		`INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at, files_data, file_extensions)
		 VALUES (?, 'jsonb-only', 2048, false, 'multi', ?, ?, ?, '["avi"]'::jsonb)`,
		jsonbOnlyID, oldTime, oldTime, controlBlob,
	).Error)

	// Current-data control: already canonical across blob, JSONB, and summary.
	require.NoError(t, db.Exec(
		`INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at, files_data, file_extensions)
		 VALUES (?, 'control', 2048, false, 'multi', ?, ?, ?, '["mp4"]'::jsonb)`,
		controlID, oldTime, oldTime, controlBlob,
	).Error)
	require.NoError(t, db.Exec(
		`INSERT INTO torrent_file_summary (info_hash, file_count, total_size, largest_file_size, extensions, has_video, has_audio, has_subtitle, compressed_bytes, created_at, updated_at)
		 VALUES (?, 1, 2048, 2048, '["mp4"]'::jsonb, true, false, false, ?, ?, ?)`,
		controlID, len(controlBlob), oldTime, oldTime,
	).Error)

	rep, err := BackfillExtensions(ctx, q, 1, 10, 0, false, nil)
	require.NoError(t, err)
	require.Equal(t, Report{Scanned: 3, Fixed: 2, Skipped: 1}, rep)

	// JSONB membership must now include all three under mp4 and zero under avi.
	var mp4Count, aviCount int64
	require.NoError(t, db.Raw(`SELECT count(*) FROM torrents WHERE file_extensions @> '["mp4"]'::jsonb`).Scan(&mp4Count).Error)
	require.NoError(t, db.Raw(`SELECT count(*) FROM torrents WHERE file_extensions @> '["avi"]'::jsonb`).Scan(&aviCount).Error)
	require.Equal(t, int64(3), mp4Count)
	require.Equal(t, int64(0), aviCount)

	// updated_at must have advanced for the two rows whose file_extensions changed,
	// and remained untouched for the canonical control row.
	var staleUpdated, jsonbUpdated, controlUpdated time.Time
	require.NoError(t, db.Raw("SELECT updated_at FROM torrents WHERE info_hash = ?", staleID).Scan(&staleUpdated).Error)
	require.NoError(t, db.Raw("SELECT updated_at FROM torrents WHERE info_hash = ?", jsonbOnlyID).Scan(&jsonbUpdated).Error)
	require.NoError(t, db.Raw("SELECT updated_at FROM torrents WHERE info_hash = ?", controlID).Scan(&controlUpdated).Error)
	require.True(t, staleUpdated.After(oldTime), "stale row updated_at must advance for index followers")
	require.True(t, jsonbUpdated.After(oldTime), "jsonb-only stale row updated_at must advance for index followers")
	require.True(t, controlUpdated.Equal(oldTime), "canonical control row must not be touched")

	// Summary compressed_bytes and flags must match the repaired blob.
	var newLen int64
	require.NoError(t, db.Raw("SELECT octet_length(files_data) FROM torrents WHERE info_hash = ?", staleID).Scan(&newLen).Error)
	var summary struct {
		Extensions      string
		HasVideo        bool
		HasAudio        bool
		CompressedBytes int64
	}
	require.NoError(t, db.Raw(
		"SELECT extensions::text AS extensions, has_video, has_audio, compressed_bytes FROM torrent_file_summary WHERE info_hash = ?",
		staleID,
	).Scan(&summary).Error)
	require.JSONEq(t, `["mp4"]`, summary.Extensions)
	require.True(t, summary.HasVideo)
	require.False(t, summary.HasAudio)
	require.Equal(t, newLen, summary.CompressedBytes)

	// Second pass is completely idempotent (0 writes, 0 new jobs).
	require.NoError(t, db.Exec("TRUNCATE queue_jobs").Error)
	rep2, err := BackfillExtensions(ctx, q, 1, 10, 0, false, nil)
	require.NoError(t, err)
	require.Equal(t, Report{Scanned: 3, Fixed: 0, Skipped: 3}, rep2)
	var jobsAfter int64
	require.NoError(t, db.Raw("SELECT count(*) FROM queue_jobs").Scan(&jobsAfter).Error)
	require.Zero(t, jobsAfter)
}
