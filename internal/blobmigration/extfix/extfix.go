// Package extfix implements the G1 e-only backfill: it re-canonicalizes the
// extension (`e`) stored inside each torrent's compressed files_data blob so that
// it equals model.FileExtensionFromPath(path) for every file.
//
// Crawl-path blobs were written with an empty `e` (the crawler dual-write never set
// TorrentFile.Extension); once torrent_files is DROPped the blob is the source of
// truth, so `e` must be correct/complete. This backfill rewrites files_data and its summary length, and
// requests classification in the same transaction. It never touches torrent_files, so it is
// DROP-order-independent. It is idempotent: a blob that is already canonical is left
// untouched (no UPDATE), and re-running over a fixed corpus rewrites nothing, which
// also makes it safely resumable after an interruption.
package extfix

import (
	"context"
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
	Fixed   int64 // blobs rewritten (in --dry-run: blobs that WOULD be rewritten)
	Skipped int64 // blobs already canonical (no write)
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
		if files[i].Extension.String != model.FileExtensionFromPath(files[i].Path).String {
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
	before blobRow
	after  []byte
}

type blobRow struct {
	InfoHash  protocol.ID
	FilesData []byte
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

		tq := db.Table("torrents").
			Select("info_hash, files_data").
			Where("files_data IS NOT NULL").
			Order("info_hash").
			Limit(chunkSize)

		if hasCursor {
			tq = tq.Where("info_hash > ?", cursor)
		}

		if rg.hasUpper {
			tq = tq.Where("info_hash <= ?", rg.upper)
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

			newBlob, needsFix, err := fixBlob(b.FilesData)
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
				pending = append(pending, rewrite{before: b, after: newBlob})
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
// that transaction, so a replacement or deletion must not be overwritten or named in a job.
func writeChunk(ctx context.Context, tx *gorm.DB, pending []rewrite) error {
	changed := make([]protocol.ID, len(pending))
	for i, r := range pending {
		// Leave updated_at alone. L2 and L3 derive extensions from paths and
		// would otherwise re-index unchanged paths. The classifier reads the blob.
		result := tx.Exec("UPDATE torrents SET files_data = ? WHERE info_hash = ? AND files_data = ?",
			r.after, r.before.InfoHash, r.before.FilesData)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return errors.New("files_data changed during backfill, retry the chunk")
		}
		// A summary, when present, must still name the compressed size.
		if err := tx.Exec("UPDATE torrent_file_summary SET compressed_bytes = ? WHERE info_hash = ?",
			len(r.after), r.before.InfoHash).Error; err != nil {
			return err
		}
		changed[i] = r.before.InfoHash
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
