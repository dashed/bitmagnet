// Package extfix implements the G1 extension backfill and historical drift
// repair: it re-canonicalizes the extension (`e`) stored inside each torrent's
// compressed files_data blob, refreshes the denormalized torrents.file_extensions
// JSONB projection, updates torrent_file_summary (extensions, file-type flags,
// and compressed_bytes for the compressed-byte cache), bumps torrents.updated_at
// whenever torrents.file_extensions changes so downstream search index followers
// re-index the corrected facets/filters, and requests classification in the same
// transaction.
//
// It never touches torrent_files, so it is DROP-order-independent. It is
// idempotent: a row whose blob `e`, torrents.file_extensions, and
// torrent_file_summary (when present) are already canonical is left untouched
// (no UPDATE, no job), and re-running over a fixed corpus rewrites nothing,
// which also makes it safely resumable after an interruption.
package extfix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/processor/batch"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue"
	"gorm.io/gorm"
)

// Report counts the outcome of a backfill run (or dry-run).
type Report struct {
	Scanned int64 // blobs read + decoded
	Fixed   int64 // rows rewritten (in --dry-run: rows that WOULD be rewritten)
	Skipped int64 // rows already canonical across blob, JSONB, and summary (no write)
	Errors  int64 // blobs that failed to decode or re-encode (left untouched)
}

// fixBlob applies the G1 canonicalization to one files_data blob. It returns the
// re-encoded blob and needsFix=true ONLY when at least one file's stored `e` diverges
// from model.FileExtensionFromPath(path) — i.e. an empty-but-fixable `e` (the
// crawl-path case) or a stale/wrong `e`. A blob that is already canonical (every `e`
// equals the path-derived value, including a legitimately empty `e` for an
// extension-less file) returns needsFix=false and is NOT rewritten.
//
// The re-encode uses blobmigration.SerializeFiles, which (post-G1 fix) derives `e`
// from the path. The operation is therefore idempotent: fixBlob over an
// already-fixed blob reports needsFix=false.
func fixBlob(data []byte) (newBlob []byte, needsFix bool, err error) {
	files, err := blobmigration.DeserializeFiles(data)
	if err != nil {
		return nil, false, err
	}

	for i := range files {
		if files[i].Extension.String != files[i].EffectiveExtension().String {
			needsFix = true
			break
		}
	}

	if !needsFix {
		return nil, false, nil
	}

	out, err := blobmigration.SerializeFiles(files)
	if err != nil {
		return nil, false, err
	}

	return out, true, nil
}

type rewrite struct {
	before           blobRow
	afterBlob        []byte
	afterExtsJSON    string
	summary          model.TorrentFileSummary
	blobNeedsFix     bool
	fileExtsNeedsFix bool
	summaryNeedsFix  bool
}

type blobRow struct {
	InfoHash               protocol.ID
	FilesData              []byte
	FileExtensionsJSON     string
	HasSummary             bool
	SummaryExtensionsJSON  model.NullString
	SummaryHasVideo        bool
	SummaryHasAudio        bool
	SummaryHasSubtitle     bool
	SummaryCompressedBytes model.NullInt
}

// planRepair determines every projection repair required for one scanned
// torrent row (blob `e`, torrents.file_extensions JSONB, and optional
// torrent_file_summary extensions, file-type flags, and compressed_bytes).
// It returns needsRepair=false when all stored projections already match the
// canonical path-derived values.
func planRepair(row blobRow) (rewrite, bool, error) {
	files, err := blobmigration.DeserializeFiles(row.FilesData)
	if err != nil {
		return rewrite{}, false, err
	}

	blobNeedsFix := false
	for i := range files {
		if files[i].Extension.String != files[i].EffectiveExtension().String {
			blobNeedsFix = true
			break
		}
	}

	afterBlob := row.FilesData
	if blobNeedsFix {
		afterBlob, err = blobmigration.SerializeFiles(files)
		if err != nil {
			return rewrite{}, false, err
		}
	}

	wantSummary := blobmigration.BuildFileSummary(row.InfoHash, files, len(afterBlob))

	wantExtsBytes, err := json.Marshal(wantSummary.Extensions)
	if err != nil {
		return rewrite{}, false, err
	}

	afterExtsJSON := string(wantExtsBytes)
	fileExtsNeedsFix := !jsonStringArrayEquals(row.FileExtensionsJSON, wantSummary.Extensions)

	summaryNeedsFix := false
	if row.HasSummary {
		summaryExtsMatch := row.SummaryExtensionsJSON.Valid &&
			jsonStringArrayEquals(row.SummaryExtensionsJSON.String, wantSummary.Extensions)
		compressedMatches := row.SummaryCompressedBytes.Valid &&
			row.SummaryCompressedBytes.Int == len(afterBlob)
		summaryNeedsFix = !summaryExtsMatch ||
			row.SummaryHasVideo != wantSummary.HasVideo ||
			row.SummaryHasAudio != wantSummary.HasAudio ||
			row.SummaryHasSubtitle != wantSummary.HasSubtitle ||
			!compressedMatches
	}

	if !blobNeedsFix && !fileExtsNeedsFix && !summaryNeedsFix {
		return rewrite{}, false, nil
	}

	return rewrite{
		before:           row,
		afterBlob:        afterBlob,
		afterExtsJSON:    afterExtsJSON,
		summary:          wantSummary,
		blobNeedsFix:     blobNeedsFix,
		fileExtsNeedsFix: fileExtsNeedsFix,
		summaryNeedsFix:  summaryNeedsFix,
	}, true, nil
}

func jsonStringArrayEquals(raw string, want []string) bool {
	var got []string
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		return false
	}

	return slices.Equal(got, want)
}

// idRange is a disjoint (lower, upper] info_hash range processed by one worker.
type idRange struct {
	lower    protocol.ID
	hasLower bool
	upper    protocol.ID
	hasUpper bool
}

// computeRanges partitions the 20-byte info_hash space into k disjoint, gap-free
// (lower, upper] ranges by the leading byte (mirrors the backfill/verify partition).
func computeRanges(k int) []idRange {
	if k < 1 {
		k = 1
	}

	step := 256 / k
	if step < 1 {
		step = 1
	}

	out := make([]idRange, 0, k)

	for i := range k {
		var r idRange

		if i > 0 {
			r.lower[0] = byte(i * step)
			r.hasLower = true
		}

		if i < k-1 {
			r.upper[0] = byte((i + 1) * step)
			r.hasUpper = true
		}

		out = append(out, r)
	}

	return out
}

// BackfillExtensions re-canonicalizes `e` in every files_data blob using `parallelism`
// keyset-streaming workers over disjoint info_hash ranges. Each chunk is rewritten in
// ONE transaction (per-batch COMMIT) and only the genuinely-non-canonical blobs are
// UPDATEd (content-based skip). The same transaction asks for their classifier jobs.
// A changed source blob or a rejected job aborts the whole chunk. When dryRun is true
// nothing is written and Report.Fixed counts what WOULD be rewritten (use it to size the load before the real run).
//
// limit > 0 caps the TOTAL blobs scanned (~limit/parallelism per range, ~uniform since
// info_hash is random) — use it for a bounded write smoke before the full run; limit <= 0
// processes everything.
//
// progress, if non-nil, is invoked after every chunk with a cumulative snapshot of the
// Report (serialized — safe to read/print).
func BackfillExtensions(
	ctx context.Context,
	q *dao.Query,
	parallelism, chunkSize, limit int,
	dryRun bool,
	progress func(Report),
) (Report, error) {
	if parallelism < 1 {
		parallelism = 1
	}

	if chunkSize < 1 {
		chunkSize = 2000
	}

	perRangeLimit := 0
	if limit > 0 {
		perRangeLimit = limit/parallelism + 1
	}

	var (
		mu       sync.Mutex
		rep      Report
		wg       sync.WaitGroup
		firstErr error
	)

	bump := func(d Report) {
		mu.Lock()
		defer mu.Unlock()

		rep.Scanned += d.Scanned
		rep.Fixed += d.Fixed
		rep.Skipped += d.Skipped
		rep.Errors += d.Errors

		if progress != nil {
			progress(rep)
		}
	}

	for _, rg := range computeRanges(parallelism) {
		wg.Add(1)

		go func(rg idRange) {
			defer wg.Done()

			if err := backfillRange(ctx, q, rg, chunkSize, perRangeLimit, dryRun, bump); err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}(rg)
	}

	wg.Wait()

	return rep, firstErr
}

func backfillRange(
	ctx context.Context,
	q *dao.Query,
	rg idRange,
	chunkSize, limit int,
	dryRun bool,
	bump func(Report),
) error {
	db := q.Torrent.UnderlyingDB().WithContext(ctx)

	cursor := rg.lower
	hasCursor := rg.hasLower

	var scanned int

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		var blobs []blobRow

		tq := db.Table("torrents AS t").
			Select(
				"t.info_hash, " +
					"t.files_data, " +
					"COALESCE(t.file_extensions, '[]'::jsonb)::text AS file_extensions_json, " +
					"(s.info_hash IS NOT NULL) AS has_summary, " +
					"s.extensions::text AS summary_extensions_json, " +
					"COALESCE(s.has_video, false) AS summary_has_video, " +
					"COALESCE(s.has_audio, false) AS summary_has_audio, " +
					"COALESCE(s.has_subtitle, false) AS summary_has_subtitle, " +
					"s.compressed_bytes AS summary_compressed_bytes",
			).
			Joins("LEFT JOIN torrent_file_summary AS s ON s.info_hash = t.info_hash").
			Where("t.files_data IS NOT NULL").
			Order("t.info_hash").
			Limit(chunkSize)

		if hasCursor {
			tq = tq.Where("t.info_hash > ?", cursor)
		}

		if rg.hasUpper {
			tq = tq.Where("t.info_hash <= ?", rg.upper)
		}

		if err := tq.Scan(&blobs).Error; err != nil {
			return fmt.Errorf("reading blob chunk: %w", err)
		}

		if len(blobs) == 0 {
			break
		}

		var (
			delta   Report
			pending []rewrite
		)

		for _, b := range blobs {
			delta.Scanned++

			plan, needsFix, err := planRepair(b)
			if err != nil {
				delta.Errors++
				continue
			}

			if !needsFix {
				delta.Skipped++
				continue
			}

			delta.Fixed++

			if !dryRun {
				pending = append(pending, plan)
			}
		}

		// One transaction per chunk (per-batch COMMIT) — bounds WAL growth.
		if len(pending) > 0 {
			if err := db.Transaction(func(tx *gorm.DB) error {
				return writeChunk(ctx, tx, pending)
			}); err != nil {
				return fmt.Errorf("updating chunk: %w", err)
			}
		}

		bump(delta)

		cursor = blobs[len(blobs)-1].InfoHash
		hasCursor = true

		scanned += len(blobs)
		if limit > 0 && scanned >= limit {
			break
		}

		if len(blobs) < chunkSize {
			break
		}
	}

	return nil
}

// writeChunk runs inside the existing chunk transaction. The scan happened before
// that transaction, so a concurrent replacement or deletion must not be
// overwritten or named in a job.
func writeChunk(ctx context.Context, tx *gorm.DB, pending []rewrite) error {
	changed := make([]protocol.ID, 0, len(pending))

	for _, r := range pending {
		if r.blobNeedsFix || r.fileExtsNeedsFix {
			// Bump updated_at only when torrents.file_extensions changed so L2
			// Tantivy and Parquet index followers re-index corrected facets/filters
			// without churning rows whose paths and file_extensions are unchanged.
			result := tx.Exec(
				"UPDATE torrents SET files_data = ?, file_extensions = ?::jsonb, "+
					"updated_at = CASE WHEN ? THEN now() ELSE updated_at END "+
					"WHERE info_hash = ? AND files_data = ? AND file_extensions = ?::jsonb",
				r.afterBlob,
				r.afterExtsJSON,
				r.fileExtsNeedsFix,
				r.before.InfoHash,
				r.before.FilesData,
				r.before.FileExtensionsJSON,
			)
			if result.Error != nil {
				return result.Error
			}

			if result.RowsAffected != 1 {
				return errors.New("files_data changed during backfill, retry the chunk")
			}

			changed = append(changed, r.before.InfoHash)
		}

		// Refresh summary projections (extensions, file-type flags, and
		// compressed_bytes for the compressed-byte cache) when a summary exists,
		// guarded against concurrent files_data replacement.
		summaryResult := tx.Exec(
			"UPDATE torrent_file_summary SET extensions = ?::jsonb, has_video = ?, has_subtitle = ?, "+
				"has_audio = ?, compressed_bytes = ?, updated_at = now() "+
				"WHERE info_hash = ? AND EXISTS (SELECT 1 FROM torrents t WHERE t.info_hash = torrent_file_summary.info_hash AND t.files_data = ?)",
			r.afterExtsJSON,
			r.summary.HasVideo,
			r.summary.HasSubtitle,
			r.summary.HasAudio,
			len(r.afterBlob),
			r.before.InfoHash,
			r.afterBlob,
		)
		if summaryResult.Error != nil {
			return summaryResult.Error
		}

		if r.summaryNeedsFix && summaryResult.RowsAffected != 1 {
			return errors.New("files_data changed during backfill, retry the chunk")
		}
	}

	if len(changed) == 0 {
		return nil
	}

	var jobs []model.QueueJob
	for ids := range slices.Chunk(changed, batch.MaxPageSize) {
		job, err := processor.NewQueueJob(processor.MessageParams{InfoHashes: ids})
		if err != nil {
			return err
		}
		jobs = append(jobs, job)
	}

	return queue.EnsureJobsAfterCommit(ctx, dao.Use(tx), jobs...)
}
