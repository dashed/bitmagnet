package blobmigrationcmd

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration/bytesfill"
	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration/consistency"
	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration/extfix"
	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration/queue"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/postgres"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/urfave/cli/v2"
	"go.uber.org/fx"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	kvKeyStatus             = "blob_migration:status"
	kvKeyTotal              = "blob_migration:total_count"
	kvKeyStartedAt          = "blob_migration:started_at"
	kvKeyVerifiedAt         = "blob_migration:verified_at"
	kvKeyVerificationRecord = consistency.VerificationRecordKVKey
	// Per-range checkpoint, done-flag, and migrated-counter key prefixes (suffixed with the range id).
	// migrated is per-range (summed for status) to avoid single-row contention at high concurrency.
	kvKeyCursorPrefix   = "blob_migration:cursor:"
	kvKeyRangePrefix    = "blob_migration:range:"
	kvKeyMigratedPrefix = "blob_migration:migrated:"

	statusRunning   = "running"
	statusPaused    = "paused"
	statusCompleted = "completed"
)

type Params struct {
	fx.In
	Config blobmigration.Config
	Dao    lazy.Lazy[*dao.Query]
}

type Result struct {
	fx.Out
	Command *cli.Command `group:"commands"`
}

func New(p Params) (Result, error) {
	cmd := &cli.Command{
		Name:  "blob-migration",
		Usage: "Manage the torrent_files to blob migration",
		// It looks through whole tables, and its clean-up runs a VACUUM.
		Before: func(ctx *cli.Context) error {
			ctx.Context = postgres.WithoutLimit(ctx.Context)
			return nil
		},
		Subcommands: []*cli.Command{
			p.startCmd(),
			p.statusCmd(),
			p.pauseCmd(),
			p.resumeCmd(),
			p.verifyCmd(),
			p.backfillExtCmd(),
			p.backfillBytesCmd(),
			p.cleanupCmd(),
		},
	}

	return Result{Command: cmd}, nil
}

func (p Params) startCmd() *cli.Command {
	return &cli.Command{
		Name:  "start",
		Usage: "Start the blob migration (parallel info_hash-range workers)",
		Flags: []cli.Flag{
			&cli.IntFlag{
				Name:    "chunk-size",
				Aliases: []string{"batch-size"},
				Value:   int(p.Config.ChunkSize),
				Usage:   "torrents (distinct info_hashes) processed per chunk",
			},
			&cli.BoolFlag{
				Name:  "resume",
				Usage: "resume from per-range checkpoints instead of starting fresh",
			},
		},
		Action: func(ctx *cli.Context) error {
			d, err := p.Dao.Get()
			if err != nil {
				return err
			}

			status, _ := getKV(ctx, d, kvKeyStatus)
			if status == statusRunning {
				return fmt.Errorf(
					"migration is already running; use 'status' to check progress or 'pause' to stop",
				)
			}

			resume := ctx.Bool("resume")

			chunkSize := ctx.Int("chunk-size")
			if chunkSize <= 0 {
				chunkSize = int(p.Config.ChunkSize)
			}

			now := time.Now()

			if !resume {
				// Fresh start: clear any leftover jobs + per-range checkpoints/done-flags so the new
				// K-way seeding is the only state, then reset counters.
				if err := d.Torrent.UnderlyingDB().WithContext(ctx.Context).
					Exec("DELETE FROM queue_jobs WHERE queue = ?", queue.MessageName).Error; err != nil {
					return fmt.Errorf("clearing old jobs: %w", err)
				}

				if err := d.Torrent.UnderlyingDB().WithContext(ctx.Context).
					Exec("DELETE FROM key_values WHERE key LIKE ? OR key LIKE ? OR key LIKE ? OR key IN (?, ?)",
						kvKeyCursorPrefix+"%", kvKeyRangePrefix+"%", kvKeyMigratedPrefix+"%",
						kvKeyVerifiedAt, kvKeyVerificationRecord).Error; err != nil {
					return fmt.Errorf("clearing range state: %w", err)
				}

				var totalCount int64
				if err := d.Torrent.UnderlyingDB().WithContext(ctx.Context).
					Table("torrent_files").
					Select("COUNT(DISTINCT info_hash)").
					Scan(&totalCount).Error; err != nil {
					return fmt.Errorf("counting torrents: %w", err)
				}

				for k, v := range map[string]string{
					kvKeyStatus:    statusRunning,
					kvKeyTotal:     strconv.FormatInt(totalCount, 10),
					kvKeyStartedAt: now.Format(time.RFC3339),
				} {
					if err := upsertKV(ctx, d, k, v, now); err != nil {
						return err
					}
				}
			} else if err := upsertKV(ctx, d, kvKeyStatus, statusRunning, now); err != nil {
				return err
			}

			seeded, err := p.seedRanges(ctx, d, chunkSize, resume)
			if err != nil {
				return fmt.Errorf("seeding range jobs: %w", err)
			}

			total, _ := getKV(ctx, d, kvKeyTotal)
			verb := "started"
			if resume {
				verb = "resumed"
			}

			_, _ = fmt.Fprintf(
				ctx.App.Writer,
				"Migration %s with %d parallel range workers (chunk-size %d). Total torrents with files: %s\n",
				verb,
				seeded,
				chunkSize,
				total,
			)

			return nil
		},
	}
}

func (p Params) statusCmd() *cli.Command {
	return &cli.Command{
		Name:  "status",
		Usage: "Show migration progress",
		Action: func(ctx *cli.Context) error {
			d, err := p.Dao.Get()
			if err != nil {
				return err
			}

			kvs, err := d.KeyValue.WithContext(ctx.Context).
				Where(d.KeyValue.Key.Like("blob_migration:%")).
				Find()
			if err != nil {
				return fmt.Errorf("reading migration state: %w", err)
			}

			m := make(map[string]string, len(kvs))
			for _, kv := range kvs {
				m[kv.Key] = kv.Value
			}

			status := m[kvKeyStatus]
			if status == "" {
				_, _ = fmt.Fprintln(ctx.App.Writer, "No migration has been started.")
				return nil
			}

			tw := table.NewWriter()
			tw.SetOutputMirror(ctx.App.Writer)
			tw.AppendHeader(table.Row{"Property", "Value"})
			tw.AppendRow(table.Row{"Status", status})

			// Sum the per-range migrated counters + count active/done ranges.
			var migrated int64

			rangesDone, rangesActive := 0, 0

			for k, v := range m {
				switch {
				case strings.HasPrefix(k, kvKeyMigratedPrefix):
					n, _ := strconv.ParseInt(v, 10, 64)
					migrated += n

					rangesActive++
				case strings.HasPrefix(k, kvKeyRangePrefix) && v == "done":
					rangesDone++
				}
			}

			total, _ := strconv.ParseInt(m[kvKeyTotal], 10, 64)
			tw.AppendRow(table.Row{"Migrated", migrated})
			tw.AppendRow(table.Row{"Total", total})

			if total > 0 {
				pct := float64(migrated) / float64(total) * 100
				tw.AppendRow(table.Row{"Progress", fmt.Sprintf("%.1f%%", pct)})
			}

			tw.AppendRow(table.Row{
				"Ranges",
				fmt.Sprintf("%d done / %d total", rangesDone, rangesActive+rangesDone),
			})

			if startedAt := m[kvKeyStartedAt]; startedAt != "" {
				t, parseErr := time.Parse(time.RFC3339, startedAt)
				if parseErr == nil {
					elapsed := time.Since(t).Truncate(time.Second)
					tw.AppendRow(table.Row{"Started At", startedAt})
					tw.AppendRow(table.Row{"Elapsed", elapsed.String()})
					if total > 0 && migrated > 0 && migrated < total {
						rate := float64(migrated) / elapsed.Seconds()
						remaining := float64(total-migrated) / rate
						eta := time.Duration(remaining) * time.Second
						tw.AppendRow(table.Row{"ETA", eta.Truncate(time.Second).String()})
					}
				}
			}

			if verifiedAt := m[kvKeyVerifiedAt]; verifiedAt != "" {
				tw.AppendRow(table.Row{"Verified At", verifiedAt})
			}

			if rawRec := m[kvKeyVerificationRecord]; rawRec != "" {
				if rec, parseErr := consistency.ParseVerificationRecord(rawRec); parseErr == nil {
					state := "valid"
					if rec.Invalidated {
						state = "invalidated: " + rec.InvalidationReason
					}

					tw.AppendRow(table.Row{
						"Full Parity Record",
						fmt.Sprintf("%s (mode=%s, schema=%d, algo=%d, checked=%d)",
							state, rec.Mode, rec.SchemaVersion, rec.AlgorithmVersion, rec.TotalChecked),
					})
				}
			}

			tw.Render()
			return nil
		},
	}
}

func (p Params) pauseCmd() *cli.Command {
	return &cli.Command{
		Name:  "pause",
		Usage: "Pause the migration (running batches will finish, no new ones start)",
		Action: func(ctx *cli.Context) error {
			d, err := p.Dao.Get()
			if err != nil {
				return err
			}

			status, _ := getKV(ctx, d, kvKeyStatus)
			if status != statusRunning {
				return fmt.Errorf("migration is not running (current status: %s)", status)
			}

			if err := upsertKV(ctx, d, kvKeyStatus, statusPaused, time.Now()); err != nil {
				return err
			}
			_, _ = fmt.Fprintln(
				ctx.App.Writer,
				"Migration paused. Current batch will finish, but no new batches will be queued.",
			)
			return nil
		},
	}
}

func (p Params) resumeCmd() *cli.Command {
	return &cli.Command{
		Name:  "resume",
		Usage: "Resume a paused migration from per-range checkpoints",
		Flags: []cli.Flag{
			&cli.IntFlag{
				Name:    "chunk-size",
				Aliases: []string{"batch-size"},
				Value:   int(p.Config.ChunkSize),
				Usage:   "torrents (distinct info_hashes) processed per chunk",
			},
		},
		Action: func(ctx *cli.Context) error {
			d, err := p.Dao.Get()
			if err != nil {
				return err
			}

			status, _ := getKV(ctx, d, kvKeyStatus)
			if !strings.HasPrefix(status, statusPaused) {
				return fmt.Errorf("migration is not paused (current status: %s)", status)
			}

			chunkSize := ctx.Int("chunk-size")
			if chunkSize <= 0 {
				chunkSize = int(p.Config.ChunkSize)
			}

			if err := upsertKV(ctx, d, kvKeyStatus, statusRunning, time.Now()); err != nil {
				return err
			}

			seeded, err := p.seedRanges(ctx, d, chunkSize, true)
			if err != nil {
				return fmt.Errorf("seeding range jobs: %w", err)
			}

			_, _ = fmt.Fprintf(
				ctx.App.Writer,
				"Migration resumed: %d range workers re-seeded from checkpoints (chunk-size %d).\n",
				seeded,
				chunkSize,
			)

			return nil
		},
	}
}

// numRanges is K — the number of parallel info_hash-range workers (= handler Concurrency).
func (p Params) numRanges() int {
	k := int(p.Config.Parallelism)
	if k < 1 {
		k = queue.DefaultConcurrency
	}

	return k
}

// computeRanges partitions the 20-byte info_hash space into k disjoint, gap-free (lower, upper]
// ranges by the leading byte. Bounds are hex (parsed to raw bytea by the handler). Range 0 has no
// lower bound (covers the smallest hashes); the last range has no upper bound (covers the largest).
func computeRanges(k int) []queue.MessageParams {
	if k < 1 {
		k = 1
	}

	step := 256 / k
	if step < 1 {
		step = 1
	}

	ranges := make([]queue.MessageParams, 0, k)

	for i := range k {
		var lower, upper string

		if i > 0 {
			var b protocol.ID
			b[0] = byte(i * step)
			lower = b.String()
		}

		if i < k-1 {
			var b protocol.ID
			b[0] = byte((i + 1) * step)
			upper = b.String()
		}

		ranges = append(ranges, queue.MessageParams{
			InfoHashGreaterThan: lower,
			InfoHashLessOrEqual: upper,
			RangeID:             i,
			NumRanges:           k,
		})
	}

	return ranges
}

// seedRanges enqueues one job per range. On resume it skips done ranges and starts each from its
// per-range checkpoint cursor.
func (p Params) seedRanges(ctx *cli.Context, d *dao.Query, chunkSize int, resume bool) (int, error) {
	seeded := 0

	for _, r := range computeRanges(p.numRanges()) {
		r.ChunkSize = chunkSize

		if resume {
			if done, _ := getKV(ctx, d, fmt.Sprintf("%s%d", kvKeyRangePrefix, r.RangeID)); done == "done" {
				continue
			}

			if cur, _ := getKV(ctx, d, fmt.Sprintf("%s%d", kvKeyCursorPrefix, r.RangeID)); cur != "" {
				r.InfoHashGreaterThan = cur
			}
		}

		job, err := queue.NewQueueJob(r)
		if err != nil {
			return seeded, err
		}

		if err := d.QueueJob.WithContext(ctx.Context).
			Clauses(clause.OnConflict{DoNothing: true}).Create(&job); err != nil {
			return seeded, err
		}

		seeded++
	}

	return seeded, nil
}

func (p Params) verifyCmd() *cli.Command {
	return &cli.Command{
		Name:  "verify",
		Usage: "Run a consistency check between blobs and torrent_files rows",
		Flags: []cli.Flag{
			&cli.Float64Flag{
				Name:  "sample-rate",
				Value: 0.1,
				Usage: "fraction of migrated torrents to sample (0.0-1.0)",
			},
			&cli.BoolFlag{
				Name:  "full",
				Usage: "verify all migrated torrents (overrides --sample-rate)",
			},
			&cli.BoolFlag{
				Name: "strict-e",
				Usage: "G1 gate: assert the RAW stored blob `e` == path-derived extension " +
					"(model.FileExtensionFromPath); reads only files_data, torrent_files-independent",
			},
			&cli.BoolFlag{
				Name: "file-index-set",
				Usage: "read-only crawl-path gate: compare torrent_files to the legacy duplicate-path " +
					"projection of decoded files_data; requires --full",
			},
		},
		Action: func(ctx *cli.Context) error {
			d, err := p.Dao.Get()
			if err != nil {
				return err
			}

			parallelism := int(p.Config.Parallelism)
			if parallelism < 1 {
				parallelism = queue.DefaultConcurrency
			}

			chunkSize := int(p.Config.ChunkSize)
			if chunkSize < 1 {
				chunkSize = queue.DefaultChunkSize
			}

			strictE := ctx.Bool("strict-e")
			fileIndexSet := ctx.Bool("file-index-set")
			full := ctx.Bool("full")
			if strictE && fileIndexSet {
				return fmt.Errorf("--strict-e and --file-index-set are mutually exclusive")
			}

			if fileIndexSet && !full {
				return fmt.Errorf(
					"--file-index-set requires --full; sampled checks cannot prove set equality",
				)
			}

			authoritativeFullParity := full && !strictE && !fileIndexSet
			if authoritativeFullParity {
				return runFullParityVerify(ctx, d, parallelism, chunkSize)
			}

			// Diagnostic verification modes (sampled, --strict-e, --file-index-set) NEVER
			// write or refresh the cleanup-authorizing verification record.
			sampleSize := 0
			if full {
				_, _ = fmt.Fprintf(
					ctx.App.Writer,
					"Running full parallel diagnostic verification (%d workers, chunk %d)...\n",
					parallelism, chunkSize,
				)
			} else {
				var count int64
				if err := d.Torrent.UnderlyingDB().WithContext(ctx.Context).
					Table("torrents").
					Where("files_data IS NOT NULL").
					Count(&count).Error; err != nil {
					return fmt.Errorf("counting migrated torrents: %w", err)
				}

				sampleSize = int(float64(count) * ctx.Float64("sample-rate"))
				if sampleSize < 1 {
					sampleSize = 1
				}

				_, _ = fmt.Fprintf(
					ctx.App.Writer,
					"Sampling %d of %d migrated torrents (%.0f%%, %d workers; diagnostic only)...\n",
					sampleSize, count, ctx.Float64("sample-rate")*100, parallelism,
				)
			}

			var summary consistency.Summary

			switch {
			case fileIndexSet:
				_, _ = fmt.Fprintln(
					ctx.App.Writer,
					"file-index-set diagnostic: read-only parity for (info_hash, file_index), "+
						"modulo legacy duplicate-path collapse.",
				)

				summary, err = consistency.CheckAllFileIndexSet(ctx.Context, d, parallelism, chunkSize)
			case strictE:
				_, _ = fmt.Fprintln(
					ctx.App.Writer,
					"strict-e diagnostic: asserting raw blob `e` == path-derived extension (torrent_files-independent).",
				)

				summary, err = consistency.CheckAllStrictE(ctx.Context, d, parallelism, chunkSize, sampleSize)
			default:
				summary, err = consistency.CheckAll(ctx.Context, d, parallelism, chunkSize, sampleSize)
			}
			if err != nil {
				return fmt.Errorf("verification failed: %w", err)
			}

			renderVerifySummary(ctx, summary, fileIndexSet)

			if summary.Mismatches > 0 || summary.Errors > 0 {
				_, _ = fmt.Fprintln(ctx.App.Writer, "\nVerification FAILED.")
				for _, detail := range summary.MismatchDetails {
					_, _ = fmt.Fprintf(ctx.App.Writer, "  Mismatch: %s (blob=%d, rows=%d)\n",
						detail.InfoHash, detail.BlobFiles, detail.RowFiles)
				}

				return fmt.Errorf(
					"verification found %d mismatches and %d errors",
					summary.Mismatches,
					summary.Errors,
				)
			}

			_, _ = fmt.Fprintln(
				ctx.App.Writer,
				"\nDiagnostic verification PASSED (cleanup verification record not updated; "+
					"run 'blob-migration verify --full' for cleanup authorization).",
			)

			return nil
		},
	}
}

func runFullParityVerify(ctx *cli.Context, d *dao.Query, parallelism, chunkSize int) error {
	_, _ = fmt.Fprintf(
		ctx.App.Writer,
		"Running authoritative full-corpus parity verification (%d workers, chunk %d)...\n",
		parallelism, chunkSize,
	)
	_, _ = fmt.Fprintln(
		ctx.App.Writer,
		"full parity mode: checking eligibility, bidirectional file parity (with legacy "+
			"duplicate-path collapse), raw blob extensions, file_extensions, and torrent_file_summary.",
	)

	db := cleanSession(ctx.Context, d)

	dbID, err := consistency.CaptureDatabaseIdentity(ctx.Context, db)
	if err != nil {
		return fmt.Errorf("capturing database identity: %w", err)
	}

	schemaVersion, err := consistency.CaptureSchemaVersion(ctx.Context, db)
	if err != nil {
		return fmt.Errorf("capturing schema version: %w", err)
	}

	startedAt, err := consistency.CaptureDBTime(ctx.Context, db)
	if err != nil {
		return fmt.Errorf("capturing start timestamp: %w", err)
	}

	snapBefore, err := consistency.CaptureCorpusWatermark(ctx.Context, db)
	if err != nil {
		return fmt.Errorf("capturing pre-scan corpus watermark: %w", err)
	}

	summary, rangesCovered, err := consistency.CheckFullParity(ctx.Context, d, parallelism, chunkSize)
	if err != nil {
		return fmt.Errorf("full parity verification failed: %w", err)
	}

	completedAt, err := consistency.CaptureDBTime(ctx.Context, db)
	if err != nil {
		return fmt.Errorf("capturing completion timestamp: %w", err)
	}

	snapAfter, err := consistency.CaptureCorpusWatermark(ctx.Context, db)
	if err != nil {
		return fmt.Errorf("capturing post-scan corpus watermark: %w", err)
	}

	renderVerifySummary(ctx, summary, true)

	if summary.Mismatches > 0 || summary.Errors > 0 || summary.EligibilityViolations > 0 {
		reason := fmt.Sprintf(
			"full parity verification failed (%d mismatches, %d errors, %d eligibility violations)",
			summary.Mismatches,
			summary.Errors,
			summary.EligibilityViolations,
		)
		_ = invalidateVerificationRecord(ctx, d, reason, completedAt)

		_, _ = fmt.Fprintln(ctx.App.Writer, "\nVerification FAILED (any prior parity record invalidated).")
		for _, detail := range summary.MismatchDetails {
			_, _ = fmt.Fprintf(ctx.App.Writer, "  Mismatch: %s (blob=%d, rows=%d, issues=%d)\n",
				detail.InfoHash, detail.BlobFiles, detail.RowFiles, len(detail.Mismatches))
		}

		return fmt.Errorf(
			"verification found %d mismatches, %d errors, and %d eligibility violations",
			summary.Mismatches,
			summary.Errors,
			summary.EligibilityViolations,
		)
	}

	if diffs := snapBefore.Diff(snapAfter); len(diffs) > 0 {
		reason := "concurrent corpus changes during full verification: " + strings.Join(diffs, ", ")
		_ = invalidateVerificationRecord(ctx, d, reason, completedAt)

		_, _ = fmt.Fprintln(ctx.App.Writer, "\nVerification FAILED (concurrent corpus mutation detected).")

		return fmt.Errorf(
			"concurrent corpus changes detected during full verification (%s); "+
				"re-run 'blob-migration verify --full' when writers are quiesced",
			strings.Join(diffs, ", "),
		)
	}

	rec := consistency.VerificationRecord{
		RecordVersion:               consistency.VerificationRecordVersion,
		Mode:                        consistency.VerificationModeFullParity,
		AlgorithmVersion:            consistency.VerificationAlgorithmVersion,
		SchemaVersion:               schemaVersion,
		Database:                    dbID,
		FullScan:                    true,
		SampleSize:                  0,
		RangesTotal:                 parallelism,
		RangesCovered:               rangesCovered,
		RangeSpan:                   consistency.FullRangeSpan,
		StartedAt:                   startedAt,
		CompletedAt:                 completedAt,
		TotalChecked:                summary.TotalChecked,
		Matches:                     summary.Matches,
		ValidWithoutBlob:            summary.ValidWithoutBlob,
		Mismatches:                  summary.Mismatches,
		Errors:                      summary.Errors,
		EligibilityViolations:       summary.EligibilityViolations,
		LegacyDuplicatePathTorrents: summary.LegacyDuplicatePathTorrents,
		LegacyDuplicatePathFiles:    summary.LegacyDuplicatePathFiles,
		Watermark:                   snapAfter,
		ConcurrentChangesDetected:   false,
		Invalidated:                 false,
	}

	if verr := consistency.ValidateVerificationRecord(rec, consistency.ValidationContext{
		Now:           completedAt,
		Database:      dbID,
		SchemaVersion: schemaVersion,
		Watermark:     snapAfter,
		MaxAge:        consistency.MaxVerificationAge,
	}); verr != nil {
		return fmt.Errorf("internal verification record self-check failed: %w", verr)
	}

	encoded, err := rec.Marshal()
	if err != nil {
		return fmt.Errorf("encoding verification record: %w", err)
	}

	if err := d.Transaction(func(txDao *dao.Query) error {
		if uErr := upsertKV(ctx, txDao, kvKeyVerificationRecord, encoded, completedAt); uErr != nil {
			return uErr
		}

		return upsertKV(ctx, txDao, kvKeyVerifiedAt, completedAt.Format(time.RFC3339), completedAt)
	}); err != nil {
		return fmt.Errorf("persisting verification record: %w", err)
	}

	_, _ = fmt.Fprintln(ctx.App.Writer, "\nVerification PASSED (full parity record saved).")

	return nil
}

func renderVerifySummary(ctx *cli.Context, summary consistency.Summary, showExtended bool) {
	tw := table.NewWriter()
	tw.SetOutputMirror(ctx.App.Writer)
	tw.AppendHeader(table.Row{"Metric", "Value"})
	tw.AppendRow(table.Row{"Checked", summary.TotalChecked})
	tw.AppendRow(table.Row{"Matches", summary.Matches})
	if showExtended || summary.ValidWithoutBlob > 0 {
		tw.AppendRow(table.Row{"Valid without blob", summary.ValidWithoutBlob})
	}
	tw.AppendRow(table.Row{"Mismatches", summary.Mismatches})
	tw.AppendRow(table.Row{"Errors", summary.Errors})
	if showExtended || summary.EligibilityViolations > 0 {
		tw.AppendRow(table.Row{"Eligibility violations", summary.EligibilityViolations})
	}
	if showExtended || summary.LegacyDuplicatePathTorrents > 0 || summary.LegacyDuplicatePathFiles > 0 {
		tw.AppendRow(table.Row{"Legacy duplicate-path torrents", summary.LegacyDuplicatePathTorrents})
		tw.AppendRow(table.Row{"Legacy duplicate-path files", summary.LegacyDuplicatePathFiles})
	}
	tw.Render()
}

func invalidateVerificationRecord(ctx *cli.Context, d *dao.Query, reason string, now time.Time) error {
	return d.Transaction(func(txDao *dao.Query) error {
		tx := cleanSession(ctx.Context, txDao)

		raw, err := getKV(ctx, txDao, kvKeyVerificationRecord)
		if err == nil && raw != "" {
			if existing, parseErr := consistency.ParseVerificationRecord(raw); parseErr == nil {
				if encoded, mErr := existing.MarkInvalidated(reason).Marshal(); mErr == nil {
					if uErr := upsertKV(ctx, txDao, kvKeyVerificationRecord, encoded, now); uErr != nil {
						return uErr
					}
				}
			} else {
				if dErr := tx.Exec("DELETE FROM key_values WHERE key = ?", kvKeyVerificationRecord).Error; dErr != nil {
					return dErr
				}
			}
		}

		return tx.Exec("DELETE FROM key_values WHERE key = ?", kvKeyVerifiedAt).Error
	})
}

// cleanSession returns a fresh *gorm.DB sharing the query's underlying ConnPool
// (including any active transaction) without inheriting table/model state from
// a model-bound DAO such as d.Torrent.
func cleanSession(ctx context.Context, d *dao.Query) *gorm.DB {
	return d.Torrent.UnderlyingDB().Session(&gorm.Session{NewDB: true}).WithContext(ctx)
}

func (p Params) backfillExtCmd() *cli.Command {
	return &cli.Command{
		Name: "backfill-ext",
		Usage: "G1: derive stored file extensions from paths, update summary sizes " +
			"and request classification for each repaired torrent",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:  "dry-run",
				Usage: "scan + report fixable/skipped counts WITHOUT writing any blob",
			},
			&cli.IntFlag{
				Name:    "chunk-size",
				Aliases: []string{"batch-size"},
				Value:   int(p.Config.ChunkSize),
				Usage:   "torrents processed (and committed) per chunk",
			},
			&cli.IntFlag{
				Name:  "parallelism",
				Value: int(p.Config.Parallelism),
				Usage: "parallel info_hash-range workers (K=16 sustainable; K=32 crashed PG under WAL load)",
			},
			&cli.IntFlag{
				Name:  "limit",
				Value: 0,
				Usage: "cap total blobs scanned (bounded write smoke before the full run); 0 = everything",
			},
		},
		Action: func(ctx *cli.Context) error {
			d, err := p.Dao.Get()
			if err != nil {
				return err
			}

			parallelism := ctx.Int("parallelism")
			if parallelism < 1 {
				parallelism = int(p.Config.Parallelism)
			}

			if parallelism < 1 {
				parallelism = queue.DefaultConcurrency
			}

			chunkSize := ctx.Int("chunk-size")
			if chunkSize < 1 {
				chunkSize = int(p.Config.ChunkSize)
			}

			if chunkSize < 1 {
				chunkSize = queue.DefaultChunkSize
			}

			dryRun := ctx.Bool("dry-run")
			limit := ctx.Int("limit")

			mode := "rewriting"
			if dryRun {
				mode = "dry-run (no writes)"
			}

			limitMsg := "all"
			if limit > 0 {
				limitMsg = fmt.Sprintf("≤%d", limit)
			}

			_, _ = fmt.Fprintf(
				ctx.App.Writer,
				"G1 e-backfill: %s, %d workers, chunk %d, scanning %s blobs...\n",
				mode, parallelism, chunkSize, limitMsg,
			)

			// Throttled progress: log roughly every 250k scanned blobs. progress is
			// invoked under the aggregator mutex, so the closure's lastLogged is safe.
			var lastLogged int64

			progress := func(r extfix.Report) {
				if r.Scanned-lastLogged >= 250_000 {
					lastLogged = r.Scanned
					_, _ = fmt.Fprintf(
						ctx.App.Writer,
						"  progress: scanned=%d fixed=%d skipped=%d errors=%d\n",
						r.Scanned, r.Fixed, r.Skipped, r.Errors,
					)
				}
			}

			rep, err := extfix.BackfillExtensions(
				ctx.Context,
				d,
				parallelism,
				chunkSize,
				limit,
				dryRun,
				progress,
			)
			if err != nil {
				return fmt.Errorf("e-backfill failed: %w", err)
			}

			tw := table.NewWriter()
			tw.SetOutputMirror(ctx.App.Writer)
			tw.AppendHeader(table.Row{"Metric", "Value"})
			tw.AppendRow(table.Row{"Scanned", rep.Scanned})

			if dryRun {
				tw.AppendRow(table.Row{"Fixable (would rewrite)", rep.Fixed})
			} else {
				tw.AppendRow(table.Row{"Fixed (rewritten)", rep.Fixed})
			}

			tw.AppendRow(table.Row{"Skipped (already canonical)", rep.Skipped})
			tw.AppendRow(table.Row{"Errors", rep.Errors})
			tw.Render()

			if rep.Errors > 0 {
				return fmt.Errorf("e-backfill completed with %d blob errors", rep.Errors)
			}

			return nil
		},
	}
}

func (p Params) backfillBytesCmd() *cli.Command {
	return &cli.Command{
		Name: "backfill-bytes",
		Usage: "00026: fill torrent_file_summary.compressed_bytes = octet_length(files_data) " +
			"for rows written before the column existed; set-based UPDATE, torrents-heap-light",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:  "dry-run",
				Usage: "scan + report how many summary rows WOULD be filled WITHOUT writing",
			},
			&cli.IntFlag{
				Name:    "chunk-size",
				Aliases: []string{"batch-size"},
				Value:   bytesfill.DefaultChunkSize,
				Usage:   "summary rows filled (and committed) per chunk",
			},
			&cli.IntFlag{
				Name:  "parallelism",
				Value: int(p.Config.Parallelism),
				Usage: "parallel info_hash-range workers (K=16 sustainable; K=32 crashed PG under WAL load)",
			},
			&cli.IntFlag{
				Name:  "limit",
				Value: 0,
				Usage: "cap total summary rows scanned (bounded smoke before the full run); 0 = everything",
			},
		},
		Action: func(ctx *cli.Context) error {
			d, err := p.Dao.Get()
			if err != nil {
				return err
			}

			parallelism := ctx.Int("parallelism")
			if parallelism < 1 {
				parallelism = int(p.Config.Parallelism)
			}

			if parallelism < 1 {
				parallelism = queue.DefaultConcurrency
			}

			chunkSize := ctx.Int("chunk-size")
			if chunkSize < 1 {
				chunkSize = bytesfill.DefaultChunkSize
			}

			dryRun := ctx.Bool("dry-run")
			limit := ctx.Int("limit")

			mode := "filling"
			if dryRun {
				mode = "dry-run (no writes)"
			}

			limitMsg := "all"
			if limit > 0 {
				limitMsg = fmt.Sprintf("≤%d", limit)
			}

			_, _ = fmt.Fprintf(
				ctx.App.Writer,
				"00026 compressed_bytes backfill: %s, %d workers, chunk %d, scanning %s rows...\n",
				mode, parallelism, chunkSize, limitMsg,
			)

			// Throttled progress: log roughly every 500k scanned rows. progress is
			// invoked under the aggregator mutex, so the closure's lastLogged is safe.
			var lastLogged int64

			progress := func(r bytesfill.Report) {
				if r.Scanned-lastLogged >= 500_000 {
					lastLogged = r.Scanned
					_, _ = fmt.Fprintf(
						ctx.App.Writer,
						"  progress: scanned=%d updated=%d\n",
						r.Scanned, r.Updated,
					)
				}
			}

			rep, err := bytesfill.BackfillCompressedBytes(
				ctx.Context,
				d,
				parallelism,
				chunkSize,
				limit,
				dryRun,
				progress,
			)
			if err != nil {
				return fmt.Errorf("compressed_bytes backfill failed: %w", err)
			}

			tw := table.NewWriter()
			tw.SetOutputMirror(ctx.App.Writer)
			tw.AppendHeader(table.Row{"Metric", "Value"})
			tw.AppendRow(table.Row{"Scanned (compressed_bytes was NULL)", rep.Scanned})

			if dryRun {
				tw.AppendRow(table.Row{"Would fill", rep.Updated})
			} else {
				tw.AppendRow(table.Row{"Filled (rows affected)", rep.Updated})
			}

			tw.Render()

			return nil
		},
	}
}

func (p Params) cleanupCmd() *cli.Command {
	// Final destructive retirement stays disabled in the production CLI until
	// all consumer and writer prerequisites are established.
	return p.cleanupCmdWithOptions(false)
}

func (p Params) cleanupCmdWithOptions(allowFinalRetirement bool) *cli.Command {
	return &cli.Command{
		Name:  "cleanup",
		Usage: "Drop the torrent_files table after migration is verified",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:  "confirm",
				Usage: "required flag to confirm destructive DROP TABLE operation",
			},
		},
		Action: func(ctx *cli.Context) error {
			d, err := p.Dao.Get()
			if err != nil {
				return err
			}

			db := cleanSession(ctx.Context, d)

			var (
				gates   []gate
				allPass bool
			)

			// Acquire a writer fence (advisory lock + SHARE table locks in canonical
			// writer order) and revalidate every gate against live database state in
			// the same transaction that executes the final mutation.
			txErr := d.Transaction(func(txDao *dao.Query) error {
				tx := cleanSession(ctx.Context, txDao)

				if fenceErr := consistency.AcquireCleanupWriterFence(ctx.Context, tx); fenceErr != nil {
					return fenceErr
				}

				var vctx consistency.ValidationContext
				gates, allPass, vctx = p.checkCleanupGatesInTx(ctx, tx, txDao, allowFinalRetirement)
				if !allPass {
					return nil
				}

				if dropErr := tx.Exec("DROP TABLE IF EXISTS torrent_files").Error; dropErr != nil {
					return fmt.Errorf("DROP TABLE failed: %w", dropErr)
				}

				retiredRec := consistency.CompatibilityRecord{
					RecordVersion:      consistency.CompatibilityRecordVersion,
					Generation:         consistency.GenerationRetired,
					Stage:              consistency.StageRetired,
					WritersDrained:     true,
					PeakOverlapChecked: true,
					BackupVerified:     true,
					UpdatedAt:          vctx.Now,
					SchemaVersion:      vctx.SchemaVersion,
					Database:           vctx.Database,
				}
				if writeErr := consistency.WriteCompatibilityRecord(ctx.Context, tx, retiredRec); writeErr != nil {
					return fmt.Errorf("recording retired compatibility generation: %w", writeErr)
				}

				return nil
			})

			for _, g := range gates {
				status := "PASS"
				if !g.passed {
					status = "FAIL"
				}
				_, _ = fmt.Fprintf(ctx.App.Writer, "  [%s] %s\n", status, g.description)
			}

			if txErr != nil {
				return txErr
			}

			if !allPass {
				return fmt.Errorf("cleanup aborted: one or more safety gates failed")
			}

			_, _ = fmt.Fprintln(ctx.App.Writer, "\nAll safety gates passed under writer fence.")
			_, _ = fmt.Fprintln(ctx.App.Writer, "torrent_files table dropped.")
			_, _ = fmt.Fprintln(ctx.App.Writer, "Running VACUUM...")

			if err := db.Exec("VACUUM").Error; err != nil {
				_, _ = fmt.Fprintf(ctx.App.Writer, "VACUUM failed (non-fatal): %v\n", err)
			} else {
				_, _ = fmt.Fprintln(ctx.App.Writer, "VACUUM complete.")
			}

			return nil
		},
	}
}

type gate struct {
	description string
	passed      bool
}

type cleanupGateInput struct {
	status                string
	eligibility           consistency.EligibilityReport
	eligibilityErr        error
	rawVerificationRecord string
	validationCtx         consistency.ValidationContext
	validationCtxErr      error
	dbCompatibility       consistency.ObservedDatabaseState
	dbCompatibilityErr    error
	flags                 search.FeatureFlags
	confirmFlag           bool
	allowFinalRetirement  bool
}

func (Params) checkCleanupGatesInTx(
	ctx *cli.Context,
	tx *gorm.DB,
	d *dao.Query,
	allowFinalRetirement bool,
) ([]gate, bool, consistency.ValidationContext) {
	status, _ := getKV(ctx, d, kvKeyStatus)
	rawRec, _ := getKV(ctx, d, kvKeyVerificationRecord)
	eligibility, eligErr := consistency.CheckEligibility(ctx.Context, tx)

	vctx, vctxErr := captureValidationContext(ctx.Context, tx)
	dbCompat, dbCompatErr := consistency.ReadObservedDatabaseState(ctx.Context, tx)

	gates, allPass := evaluateCleanupGates(cleanupGateInput{
		status:                status,
		eligibility:           eligibility,
		eligibilityErr:        eligErr,
		rawVerificationRecord: rawRec,
		validationCtx:         vctx,
		validationCtxErr:      vctxErr,
		dbCompatibility:       dbCompat,
		dbCompatibilityErr:    dbCompatErr,
		flags:                 search.FeatureFlagsValue(),
		confirmFlag:           ctx.Bool("confirm"),
		allowFinalRetirement:  allowFinalRetirement,
	})

	return gates, allPass, vctx
}

func captureValidationContext(
	ctx context.Context,
	tx *gorm.DB,
) (consistency.ValidationContext, error) {
	dbID, err := consistency.CaptureDatabaseIdentity(ctx, tx)
	if err != nil {
		return consistency.ValidationContext{}, err
	}

	schemaVer, err := consistency.CaptureSchemaVersion(ctx, tx)
	if err != nil {
		return consistency.ValidationContext{}, err
	}

	now, err := consistency.CaptureDBTime(ctx, tx)
	if err != nil {
		return consistency.ValidationContext{}, err
	}

	wm, err := consistency.CaptureCorpusWatermark(ctx, tx)
	if err != nil {
		return consistency.ValidationContext{}, err
	}

	return consistency.ValidationContext{
		Now:           now,
		Database:      dbID,
		SchemaVersion: schemaVer,
		Watermark:     wm,
		MaxAge:        consistency.MaxVerificationAge,
	}, nil
}

// evaluateCleanupGates is the single authoritative cleanup gate evaluator.
func evaluateCleanupGates(in cleanupGateInput) ([]gate, bool) {
	gates := make([]gate, 0, 7)

	allPassed := true

	fail := func(desc string) {
		gates = append(gates, gate{desc, false})
		allPassed = false
	}
	pass := func(desc string) {
		gates = append(gates, gate{desc, true})
	}

	// Gate 1: migration completed.
	if in.status == statusCompleted {
		pass("Migration status is 'completed'")
	} else {
		fail(fmt.Sprintf("Migration status is '%s', expected 'completed'", in.status))
	}

	// Gate 2: actual retained data and files_status eligibility.
	switch {
	case in.eligibilityErr != nil:
		fail(fmt.Sprintf("Failed to check eligibility: %v", in.eligibilityErr))
	case in.eligibility.Eligible():
		pass(in.eligibility.Description())
	default:
		fail(in.eligibility.Description())
	}

	// Gate 3: current, complete, full-parity verification record bound to this
	// database, schema, algorithm, and live corpus watermark.
	if desc, ok := evaluateVerificationRecordGate(in); ok {
		pass(desc)
	} else {
		fail(desc)
	}

	// Gate 4: runtime read path is DROP-compatible.
	if desc, ok := cleanupRuntimeReadGateForFlags(in.flags); ok {
		pass(desc)
	} else {
		fail(desc)
	}

	// Gate 5: database-visible compatibility generation is at Gen 2 (final_validation)
	// with drained writers, peak-overlap capacity verified, and backup verified.
	// Local flags alone cannot authorize retirement.
	if desc, ok := evaluateCompatibilityGenerationGate(in); ok {
		pass(desc)
	} else {
		fail(desc)
	}

	// Gate 6: --confirm flag.
	if in.confirmFlag {
		pass("--confirm flag provided")
	} else {
		fail("--confirm flag required for destructive operation")
	}

	// Gate 7: final retirement prerequisite interlock.
	if in.allowFinalRetirement {
		pass("Final torrent_files retirement enabled")
	} else {
		fail("Final torrent_files retirement is disabled until all consumer and writer prerequisites are established")
	}

	return gates, allPassed
}

func evaluateCompatibilityGenerationGate(in cleanupGateInput) (string, bool) {
	if in.dbCompatibilityErr != nil {
		return fmt.Sprintf("Failed to read database compatibility generation: %v", in.dbCompatibilityErr), false
	}

	eff, err := consistency.ResolveEffectiveDatabaseState(in.dbCompatibility)
	if err != nil {
		return err.Error(), false
	}

	if err := consistency.CanTransitionStage(eff, consistency.StageRetired, consistency.TransitionPrereqs{
		BackfillComplete:   true,
		FullParityVerified: true,
		ShadowReadsPassed:  true,
		WritersDrained:     eff.WritersDrained,
		PeakOverlapChecked: eff.PeakOverlapChecked,
		BackupVerified:     eff.BackupVerified,
	}); err != nil {
		return fmt.Sprintf(
			"Database compatibility generation is %d (stage=%s): %v (local flags alone cannot authorize retirement)",
			eff.Generation,
			eff.Stage,
			err,
		), false
	}

	return fmt.Sprintf(
		"Database compatibility generation %d (stage=%s) ready for retirement (writers_drained=%t, peak_overlap_checked=%t, backup_verified=%t)",
		eff.Generation,
		eff.Stage,
		eff.WritersDrained,
		eff.PeakOverlapChecked,
		eff.BackupVerified,
	), true
}

func evaluateVerificationRecordGate(in cleanupGateInput) (string, bool) {
	if in.validationCtxErr != nil {
		return fmt.Sprintf("Failed to capture live verification context: %v", in.validationCtxErr), false
	}

	if strings.TrimSpace(in.rawVerificationRecord) == "" {
		return "No full parity verification record found (run 'blob-migration verify --full' first)", false
	}

	rec, parseErr := consistency.ParseVerificationRecord(in.rawVerificationRecord)
	if parseErr != nil {
		return fmt.Sprintf("Invalid verification record: %v", parseErr), false
	}

	if valErr := consistency.ValidateVerificationRecord(rec, in.validationCtx); valErr != nil {
		return valErr.Error(), false
	}

	return fmt.Sprintf(
		"Full parity verification record valid (completed=%s, checked=%d, valid_without_blob=%d, schema=%d, algo=%d)",
		rec.CompletedAt.UTC().Format(time.RFC3339),
		rec.TotalChecked,
		rec.ValidWithoutBlob,
		rec.SchemaVersion,
		rec.AlgorithmVersion,
	), true
}

func cleanupRuntimeReadGateForFlags(flags search.FeatureFlags) (string, bool) {
	if !flags.DropCompatibleReads {
		return "SEARCH_FEATURES_DROP_COMPATIBLE_READS is false; " +
			"active runtime has not proven no-legacy-read mode", false
	}

	var missing []string
	if !flags.UseFileBrowserFromBlob() {
		missing = append(missing, "blob browser")
	}

	if !flags.UseFileExtensionsJSONB() {
		missing = append(missing, "JSONB extension filter")
	}

	if flags.AllowTorrentFilesRepair() {
		missing = append(missing, "blob-only repair")
	}

	if len(missing) > 0 {
		return "SEARCH_FEATURES_DROP_COMPATIBLE_READS is true, but effective " +
			"no-legacy-read gates are not forced: " + strings.Join(missing, ", "), false
	}

	return "SEARCH_FEATURES_DROP_COMPATIBLE_READS is true; blob browser, " +
		"JSONB extension filter, and blob-only repair gates are forced", true
}

func getKV(ctx *cli.Context, d *dao.Query, key string) (string, error) {
	kv, err := d.KeyValue.WithContext(ctx.Context).
		Where(d.KeyValue.Key.Eq(key)).
		First()
	if err != nil {
		return "", err
	}

	return kv.Value, nil
}

func upsertKV(ctx *cli.Context, d *dao.Query, key, value string, now time.Time) error {
	kv := model.KeyValue{Key: key, Value: value, CreatedAt: now, UpdatedAt: now}

	return cleanSession(ctx.Context, d).
		Table("key_values").
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "key"}},
			DoUpdates: clause.AssignmentColumns([]string{"value", "updated_at"}),
		}).
		Create(&kv).Error
}
