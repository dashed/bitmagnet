package consistency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"gorm.io/gorm"
)

const (
	// VerificationRecordKVKey is the dedicated durable key_values key for a
	// cleanup-authorizing full parity verification record. Diagnostic runs
	// (--sample-rate, --strict-e, --file-index-set) MUST NOT write this key.
	VerificationRecordKVKey = "blob_migration:full_parity_record"

	// VerificationRecordVersion is the JSON schema version of VerificationRecord.
	VerificationRecordVersion = 1

	// VerificationModeFullParity is the sole verification mode permitted to
	// authorize cleanup.
	VerificationModeFullParity = "full_parity"

	// VerificationAlgorithmVersion identifies the full parity verification
	// algorithm (eligibility + bidirectional file parity with legacy
	// duplicate-path collapse + raw stored `e` canonicalization + searchable
	// projections `torrents.file_extensions` and `torrent_file_summary`).
	VerificationAlgorithmVersion = 1

	// FullRangeSpan marks complete gap-free coverage of the 20-byte info_hash space.
	FullRangeSpan = "(-inf,+inf]"

	// MaxVerificationAge is the maximum age of a verification record accepted by cleanup.
	MaxVerificationAge = 24 * time.Hour

	// CleanupAdvisoryLockKey is the transaction-scoped PostgreSQL advisory lock key
	// ("blobclnp" in ASCII) used by cleanup's writer fence.
	CleanupAdvisoryLockKey int64 = 0x626c6f62636c6e70
)

// DatabaseIdentity binds a verification record to the exact PostgreSQL cluster,
// database, and schema it verified so records copied or restored from another
// database are rejected.
type DatabaseIdentity struct {
	DatabaseName     string `json:"database_name"`
	DatabaseOID      string `json:"database_oid"`
	CurrentSchema    string `json:"current_schema"`
	SystemIdentifier string `json:"system_identifier,omitempty"`
}

// CorpusWatermark captures a mutation-sensitive snapshot across all tables
// involved in blob parity so any insert, update, delete, live repair, or
// extension rewrite after (or during) verification invalidates the record —
// even mutations that intentionally leave updated_at unchanged.
type CorpusWatermark struct {
	TorrentsCount           int64      `json:"torrents_count"`
	TorrentsWithBlobCount   int64      `json:"torrents_with_blob_count"`
	TorrentsMultiCount      int64      `json:"torrents_multi_count"`
	TorrentsMaxUpdatedAt    *time.Time `json:"torrents_max_updated_at,omitempty"`
	TorrentsMaxCreatedAt    *time.Time `json:"torrents_max_created_at,omitempty"`
	TorrentsBlobBytesSum    int64      `json:"torrents_blob_bytes_sum"`
	TorrentsXminMax         int64      `json:"torrents_xmin_max"`
	TorrentsXminXOR         int64      `json:"torrents_xmin_xor"`
	TorrentFilesCount       int64      `json:"torrent_files_count"`
	TorrentFilesHashesCount int64      `json:"torrent_files_hashes_count"`
	TorrentFilesMaxUpdated  *time.Time `json:"torrent_files_max_updated_at,omitempty"`
	TorrentFilesSizeSum     string     `json:"torrent_files_size_sum"`
	TorrentFilesXminMax     int64      `json:"torrent_files_xmin_max"`
	TorrentFilesXminXOR     int64      `json:"torrent_files_xmin_xor"`
	SummaryCount            int64      `json:"summary_count"`
	SummaryWithBytesCount   int64      `json:"summary_with_bytes_count"`
	SummaryMaxUpdatedAt     *time.Time `json:"summary_max_updated_at,omitempty"`
	SummaryBytesSum         int64      `json:"summary_bytes_sum"`
	SummaryTotalSizeSum     string     `json:"summary_total_size_sum"`
	SummaryXminMax          int64      `json:"summary_xmin_max"`
	SummaryXminXOR          int64      `json:"summary_xmin_xor"`
	DeletedTorrentsCount    int64      `json:"deleted_torrents_count"`
	DeletedTorrentsMaxAt    *time.Time `json:"deleted_torrents_max_at,omitempty"`
}

func equalOptionalTime(a, b *time.Time) bool {
	if a == nil && b == nil {
		return true
	}

	if a == nil || b == nil {
		return false
	}

	return a.UTC().Truncate(time.Microsecond).Equal(b.UTC().Truncate(time.Microsecond))
}

func normalizeOptionalTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}

	u := t.UTC().Truncate(time.Microsecond)

	return &u
}

// Equal reports whether two corpus watermarks represent the same corpus state.
func (w CorpusWatermark) Equal(other CorpusWatermark) bool {
	return len(w.Diff(other)) == 0
}

// Diff lists every watermark field that differs between w and other.
func (w CorpusWatermark) Diff(other CorpusWatermark) []string {
	var diffs []string

	if w.TorrentsCount != other.TorrentsCount {
		diffs = append(diffs, fmt.Sprintf("torrents_count (%d -> %d)", w.TorrentsCount, other.TorrentsCount))
	}

	if w.TorrentsWithBlobCount != other.TorrentsWithBlobCount {
		diffs = append(diffs, fmt.Sprintf("torrents_with_blob_count (%d -> %d)", w.TorrentsWithBlobCount, other.TorrentsWithBlobCount))
	}

	if w.TorrentsMultiCount != other.TorrentsMultiCount {
		diffs = append(diffs, fmt.Sprintf("torrents_multi_count (%d -> %d)", w.TorrentsMultiCount, other.TorrentsMultiCount))
	}

	if !equalOptionalTime(w.TorrentsMaxUpdatedAt, other.TorrentsMaxUpdatedAt) {
		diffs = append(diffs, "torrents_max_updated_at")
	}

	if !equalOptionalTime(w.TorrentsMaxCreatedAt, other.TorrentsMaxCreatedAt) {
		diffs = append(diffs, "torrents_max_created_at")
	}

	if w.TorrentsBlobBytesSum != other.TorrentsBlobBytesSum {
		diffs = append(diffs, fmt.Sprintf("torrents_blob_bytes_sum (%d -> %d)", w.TorrentsBlobBytesSum, other.TorrentsBlobBytesSum))
	}

	if w.TorrentsXminMax != other.TorrentsXminMax || w.TorrentsXminXOR != other.TorrentsXminXOR {
		diffs = append(diffs, "torrents_xmin")
	}

	if w.TorrentFilesCount != other.TorrentFilesCount {
		diffs = append(diffs, fmt.Sprintf("torrent_files_count (%d -> %d)", w.TorrentFilesCount, other.TorrentFilesCount))
	}

	if w.TorrentFilesHashesCount != other.TorrentFilesHashesCount {
		diffs = append(diffs, fmt.Sprintf("torrent_files_hashes_count (%d -> %d)", w.TorrentFilesHashesCount, other.TorrentFilesHashesCount))
	}

	if !equalOptionalTime(w.TorrentFilesMaxUpdated, other.TorrentFilesMaxUpdated) {
		diffs = append(diffs, "torrent_files_max_updated_at")
	}

	if w.TorrentFilesSizeSum != other.TorrentFilesSizeSum {
		diffs = append(diffs, "torrent_files_size_sum")
	}

	if w.TorrentFilesXminMax != other.TorrentFilesXminMax || w.TorrentFilesXminXOR != other.TorrentFilesXminXOR {
		diffs = append(diffs, "torrent_files_xmin")
	}

	if w.SummaryCount != other.SummaryCount {
		diffs = append(diffs, fmt.Sprintf("summary_count (%d -> %d)", w.SummaryCount, other.SummaryCount))
	}

	if w.SummaryWithBytesCount != other.SummaryWithBytesCount {
		diffs = append(diffs, fmt.Sprintf("summary_with_bytes_count (%d -> %d)", w.SummaryWithBytesCount, other.SummaryWithBytesCount))
	}

	if !equalOptionalTime(w.SummaryMaxUpdatedAt, other.SummaryMaxUpdatedAt) {
		diffs = append(diffs, "summary_max_updated_at")
	}

	if w.SummaryBytesSum != other.SummaryBytesSum {
		diffs = append(diffs, fmt.Sprintf("summary_bytes_sum (%d -> %d)", w.SummaryBytesSum, other.SummaryBytesSum))
	}

	if w.SummaryTotalSizeSum != other.SummaryTotalSizeSum {
		diffs = append(diffs, "summary_total_size_sum")
	}

	if w.SummaryXminMax != other.SummaryXminMax || w.SummaryXminXOR != other.SummaryXminXOR {
		diffs = append(diffs, "summary_xmin")
	}

	if w.DeletedTorrentsCount != other.DeletedTorrentsCount {
		diffs = append(diffs, fmt.Sprintf("deleted_torrents_count (%d -> %d)", w.DeletedTorrentsCount, other.DeletedTorrentsCount))
	}

	if !equalOptionalTime(w.DeletedTorrentsMaxAt, other.DeletedTorrentsMaxAt) {
		diffs = append(diffs, "deleted_torrents_max_at")
	}

	return diffs
}

// RequiresBlob is the single authoritative eligibility rule for whether a
// torrent MUST have a durable, decodable replacement files_data blob before
// torrent_files can be retired.
//
// Legitimate no_info, single, and over_threshold torrents with zero retained
// legacy torrent_files rows validly have no blob and do NOT block cleanup.
// Every multi torrent AND every torrent that still has retained legacy
// torrent_files rows (regardless of files_status, covering historical
// anomalies) MUST have a valid replacement blob.
func RequiresBlob(status model.FilesStatus, retainedLegacyRowCount int) bool {
	return status == model.FilesStatusMulti || retainedLegacyRowCount > 0
}

// EligibilityReport summarizes live SQL eligibility counts computed from actual
// retained data and files_status.
type EligibilityReport struct {
	TotalTorrents             int64
	ValidWithoutBlob          int64
	MissingRequiredMultiBlobs int64
	RowOnlyLegacyTorrents     int64
	MissingOrStaleSummaries   int64
}

// Eligible reports whether every torrent that requires a blob (by files_status
// or retained legacy rows) has a non-empty blob and matching summary bytes.
func (r EligibilityReport) Eligible() bool {
	return r.MissingRequiredMultiBlobs == 0 &&
		r.RowOnlyLegacyTorrents == 0 &&
		r.MissingOrStaleSummaries == 0
}

// Description returns a human-readable summary for cleanup gate output.
func (r EligibilityReport) Description() string {
	if r.Eligible() {
		return fmt.Sprintf(
			"All required torrents have blob data and summaries (%d total, %d valid without blob)",
			r.TotalTorrents,
			r.ValidWithoutBlob,
		)
	}

	var problems []string
	if r.MissingRequiredMultiBlobs > 0 {
		problems = append(problems, fmt.Sprintf("%d multi torrents missing blob", r.MissingRequiredMultiBlobs))
	}

	if r.RowOnlyLegacyTorrents > 0 {
		problems = append(problems, fmt.Sprintf("%d torrents with retained legacy torrent_files rows missing blob", r.RowOnlyLegacyTorrents))
	}

	if r.MissingOrStaleSummaries > 0 {
		problems = append(problems, fmt.Sprintf("%d blobbed torrents missing or stale torrent_file_summary", r.MissingOrStaleSummaries))
	}

	return "Eligibility check failed: " + strings.Join(problems, "; ")
}

// VerificationRecord is the durable, self-describing full-corpus parity proof
// persisted by `blob-migration verify --full` and revalidated by `cleanup`.
type VerificationRecord struct {
	RecordVersion               int              `json:"record_version"`
	Mode                        string           `json:"mode"`
	AlgorithmVersion            int              `json:"algorithm_version"`
	SchemaVersion               int64            `json:"schema_version"`
	Database                    DatabaseIdentity `json:"database"`
	FullScan                    bool             `json:"full_scan"`
	SampleSize                  int              `json:"sample_size"`
	RangesTotal                 int              `json:"ranges_total"`
	RangesCovered               int              `json:"ranges_covered"`
	RangeSpan                   string           `json:"range_span"`
	StartedAt                   time.Time        `json:"started_at"`
	CompletedAt                 time.Time        `json:"completed_at"`
	TotalChecked                int              `json:"total_checked"`
	Matches                     int              `json:"matches"`
	ValidWithoutBlob            int              `json:"valid_without_blob"`
	Mismatches                  int              `json:"mismatches"`
	Errors                      int              `json:"errors"`
	EligibilityViolations       int              `json:"eligibility_violations"`
	LegacyDuplicatePathTorrents int              `json:"legacy_duplicate_path_torrents"`
	LegacyDuplicatePathFiles    int              `json:"legacy_duplicate_path_files"`
	Watermark                   CorpusWatermark  `json:"watermark"`
	ConcurrentChangesDetected   bool             `json:"concurrent_changes_detected"`
	Invalidated                 bool             `json:"invalidated"`
	InvalidationReason          string           `json:"invalidation_reason,omitempty"`
}

// Marshal serializes the verification record as canonical JSON.
func (r VerificationRecord) Marshal() (string, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return "", err
	}

	return string(b), nil
}

// ParseVerificationRecord decodes a stored verification record strictly.
func ParseVerificationRecord(raw string) (VerificationRecord, error) {
	if strings.TrimSpace(raw) == "" {
		return VerificationRecord{}, errors.New("verification record is empty")
	}

	var rec VerificationRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return VerificationRecord{}, fmt.Errorf("malformed verification record: %w", err)
	}

	return rec, nil
}

// MarkInvalidated returns a copy of the record marked invalidated so a stale
// passing proof cannot authorize cleanup after a failed verification or reset.
func (r VerificationRecord) MarkInvalidated(reason string) VerificationRecord {
	r.Invalidated = true
	r.InvalidationReason = reason

	return r
}

// ValidationContext provides the live database environment against which a
// stored VerificationRecord is validated at cleanup time.
type ValidationContext struct {
	Now           time.Time
	Database      DatabaseIdentity
	SchemaVersion int64
	Watermark     CorpusWatermark
	MaxAge        time.Duration
}

// ValidateVerificationRecord is the single authoritative validator deciding
// whether a durable VerificationRecord authorizes cleanup for the current
// database state.
func ValidateVerificationRecord(rec VerificationRecord, vctx ValidationContext) error {
	if rec.Invalidated {
		reason := rec.InvalidationReason
		if reason == "" {
			reason = "unspecified reason"
		}

		return fmt.Errorf("verification record was invalidated (%s); re-run 'blob-migration verify --full'", reason)
	}

	if rec.RecordVersion != VerificationRecordVersion {
		return fmt.Errorf(
			"unsupported verification record version %d (expected %d); re-run 'blob-migration verify --full'",
			rec.RecordVersion,
			VerificationRecordVersion,
		)
	}

	if rec.Mode != VerificationModeFullParity {
		return fmt.Errorf(
			"verification mode %q cannot authorize cleanup (expected %q); re-run 'blob-migration verify --full'",
			rec.Mode,
			VerificationModeFullParity,
		)
	}

	if rec.AlgorithmVersion != VerificationAlgorithmVersion {
		return fmt.Errorf(
			"verification algorithm version %d does not match current version %d; re-run 'blob-migration verify --full'",
			rec.AlgorithmVersion,
			VerificationAlgorithmVersion,
		)
	}

	if !rec.FullScan || rec.SampleSize != 0 {
		return fmt.Errorf(
			"verification record is incomplete (full_scan=%t, sample_size=%d); re-run 'blob-migration verify --full'",
			rec.FullScan,
			rec.SampleSize,
		)
	}

	if rec.RangesTotal < 1 || rec.RangesCovered != rec.RangesTotal || rec.RangeSpan != FullRangeSpan {
		return fmt.Errorf(
			"verification range coverage is incomplete (%d/%d ranges, span=%q); re-run 'blob-migration verify --full'",
			rec.RangesCovered,
			rec.RangesTotal,
			rec.RangeSpan,
		)
	}

	if rec.ConcurrentChangesDetected {
		return errors.New("concurrent corpus changes occurred during verification; re-run 'blob-migration verify --full'")
	}

	if rec.Mismatches != 0 || rec.Errors != 0 || rec.EligibilityViolations != 0 {
		return fmt.Errorf(
			"verification record is not clean (mismatches=%d, errors=%d, eligibility_violations=%d)",
			rec.Mismatches,
			rec.Errors,
			rec.EligibilityViolations,
		)
	}

	if rec.TotalChecked < 0 || rec.Matches != rec.TotalChecked {
		return fmt.Errorf(
			"verification totals are inconsistent (matches=%d, total_checked=%d)",
			rec.Matches,
			rec.TotalChecked,
		)
	}

	if int64(rec.TotalChecked) != rec.Watermark.TorrentsCount {
		return fmt.Errorf(
			"verification coverage mismatch (checked=%d, torrents_count=%d); re-run 'blob-migration verify --full'",
			rec.TotalChecked,
			rec.Watermark.TorrentsCount,
		)
	}

	if rec.Database.DatabaseName == "" || rec.Database.DatabaseOID == "" || rec.Database.CurrentSchema == "" {
		return errors.New("verification record is missing database identity")
	}

	if rec.Database != vctx.Database {
		return fmt.Errorf(
			"verification record database identity mismatch (record=%+v, current=%+v)",
			rec.Database,
			vctx.Database,
		)
	}

	if rec.SchemaVersion <= 0 || vctx.SchemaVersion <= 0 || rec.SchemaVersion != vctx.SchemaVersion {
		return fmt.Errorf(
			"verification schema version mismatch (record=%d, current=%d); re-run 'blob-migration verify --full'",
			rec.SchemaVersion,
			vctx.SchemaVersion,
		)
	}

	if rec.StartedAt.IsZero() || rec.CompletedAt.IsZero() || rec.CompletedAt.Before(rec.StartedAt) {
		return errors.New("verification record has invalid timestamps")
	}

	now := vctx.Now.UTC()
	if now.IsZero() {
		return errors.New("validation context is missing current time")
	}

	if rec.StartedAt.UTC().After(now) || rec.CompletedAt.UTC().After(now) {
		return fmt.Errorf(
			"verification record is future-dated (completed_at=%s, now=%s)",
			rec.CompletedAt.UTC().Format(time.RFC3339),
			now.Format(time.RFC3339),
		)
	}

	maxAge := vctx.MaxAge
	if maxAge <= 0 {
		maxAge = MaxVerificationAge
	}

	if age := now.Sub(rec.CompletedAt.UTC()); age > maxAge {
		return fmt.Errorf(
			"verification record is stale (%s ago, max %s); re-run 'blob-migration verify --full'",
			age.Truncate(time.Minute),
			maxAge,
		)
	}

	if diffs := rec.Watermark.Diff(vctx.Watermark); len(diffs) > 0 {
		return fmt.Errorf(
			"corpus changed after verification snapshot (%s); re-run 'blob-migration verify --full'",
			strings.Join(diffs, ", "),
		)
	}

	return nil
}

// CompareSearchableProjections verifies that a blobbed torrent's searchable
// projections (`torrents.file_extensions` JSONB and `torrent_file_summary`)
// agree exactly with the decoded replacement blob.
func CompareSearchableProjections(
	infoHash protocol.ID,
	blobFiles []model.TorrentFile,
	rawBlobLen int,
	actualExts []string,
	actualExtsValid bool,
	summary *model.TorrentFileSummary,
) []FieldMismatch {
	var mismatches []FieldMismatch

	wantExts := blobmigration.ExtractUniqueExtensions(blobFiles)

	if !actualExtsValid {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "file_extensions",
			Expected:  strings.Join(wantExts, ","),
			Got:       "<invalid json>",
		})
	} else if !slices.Equal(actualExts, wantExts) {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "file_extensions",
			Expected:  strings.Join(wantExts, ","),
			Got:       strings.Join(actualExts, ","),
		})
	}

	if summary == nil {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "torrent_file_summary",
			Expected:  "present",
			Got:       "missing",
		})

		return mismatches
	}

	want := blobmigration.BuildFileSummary(infoHash, blobFiles, rawBlobLen)

	if summary.FileCount != want.FileCount {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "summary_file_count",
			Expected:  fmt.Sprintf("%d", want.FileCount),
			Got:       fmt.Sprintf("%d", summary.FileCount),
		})
	}

	if summary.TotalSize != want.TotalSize {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "summary_total_size",
			Expected:  fmt.Sprintf("%d", want.TotalSize),
			Got:       fmt.Sprintf("%d", summary.TotalSize),
		})
	}

	if summary.LargestFileSize != want.LargestFileSize {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "summary_largest_file_size",
			Expected:  fmt.Sprintf("%d", want.LargestFileSize),
			Got:       fmt.Sprintf("%d", summary.LargestFileSize),
		})
	}

	if !slices.Equal(summary.Extensions, want.Extensions) {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "summary_extensions",
			Expected:  strings.Join(want.Extensions, ","),
			Got:       strings.Join(summary.Extensions, ","),
		})
	}

	if summary.HasVideo != want.HasVideo {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "summary_has_video",
			Expected:  fmt.Sprintf("%t", want.HasVideo),
			Got:       fmt.Sprintf("%t", summary.HasVideo),
		})
	}

	if summary.HasAudio != want.HasAudio {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "summary_has_audio",
			Expected:  fmt.Sprintf("%t", want.HasAudio),
			Got:       fmt.Sprintf("%t", summary.HasAudio),
		})
	}

	if summary.HasSubtitle != want.HasSubtitle {
		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "summary_has_subtitle",
			Expected:  fmt.Sprintf("%t", want.HasSubtitle),
			Got:       fmt.Sprintf("%t", summary.HasSubtitle),
		})
	}

	if !summary.CompressedBytes.Valid || summary.CompressedBytes.Int != rawBlobLen {
		got := "NULL"
		if summary.CompressedBytes.Valid {
			got = fmt.Sprintf("%d", summary.CompressedBytes.Int)
		}

		mismatches = append(mismatches, FieldMismatch{
			FileIndex: -1,
			Field:     "summary_compressed_bytes",
			Expected:  fmt.Sprintf("%d", rawBlobLen),
			Got:       got,
		})
	}

	return mismatches
}

// CaptureDatabaseIdentity reads the current PostgreSQL database identity.
func CaptureDatabaseIdentity(ctx context.Context, db *gorm.DB) (DatabaseIdentity, error) {
	var id DatabaseIdentity
	if err := db.WithContext(ctx).Raw(`
		SELECT
			current_database() AS database_name,
			(SELECT oid::text FROM pg_database WHERE datname = current_database()) AS database_oid,
			current_schema() AS current_schema
	`).Scan(&id).Error; err != nil {
		return DatabaseIdentity{}, fmt.Errorf("reading database identity: %w", err)
	}

	var sysID string
	if err := db.WithContext(ctx).Raw(`SELECT system_identifier::text FROM pg_control_system()`).Scan(&sysID).Error; err == nil {
		id.SystemIdentifier = sysID
	}

	return id, nil
}

// CaptureSchemaVersion reads the highest applied goose migration version.
func CaptureSchemaVersion(ctx context.Context, db *gorm.DB) (int64, error) {
	var version int64
	if err := db.WithContext(ctx).Raw(
		`SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = true`,
	).Scan(&version).Error; err != nil {
		return 0, fmt.Errorf("reading schema version: %w", err)
	}

	return version, nil
}

// CaptureDBTime reads the current database server clock in UTC.
func CaptureDBTime(ctx context.Context, db *gorm.DB) (time.Time, error) {
	var now time.Time
	if err := db.WithContext(ctx).Raw(`SELECT now()`).Scan(&now).Error; err != nil {
		return time.Time{}, fmt.Errorf("reading database clock: %w", err)
	}

	return now.UTC().Truncate(time.Microsecond), nil
}

// CaptureCorpusWatermark computes a mutation-sensitive watermark over torrents,
// torrent_files, torrent_file_summary, and deleted_torrents.
func CaptureCorpusWatermark(ctx context.Context, db *gorm.DB) (CorpusWatermark, error) {
	var wm CorpusWatermark

	var tRow struct {
		TorrentsCount         int64
		TorrentsWithBlobCount int64
		TorrentsMultiCount    int64
		TorrentsMaxUpdatedAt  *time.Time
		TorrentsMaxCreatedAt  *time.Time
		TorrentsBlobBytesSum  int64
		TorrentsXminMax       int64
		TorrentsXminXOR       int64
	}
	if err := db.WithContext(ctx).Raw(`
		SELECT
			COUNT(*)::bigint AS torrents_count,
			COUNT(files_data)::bigint AS torrents_with_blob_count,
			COUNT(*) FILTER (WHERE files_status = 'multi')::bigint AS torrents_multi_count,
			MAX(updated_at) AS torrents_max_updated_at,
			MAX(created_at) AS torrents_max_created_at,
			COALESCE(SUM(octet_length(files_data)), 0)::bigint AS torrents_blob_bytes_sum,
			COALESCE(MAX(xmin::text::bigint), 0)::bigint AS torrents_xmin_max,
			COALESCE(BIT_XOR(xmin::text::bigint), 0)::bigint AS torrents_xmin_xor
		FROM torrents
	`).Scan(&tRow).Error; err != nil {
		return CorpusWatermark{}, fmt.Errorf("capturing torrents watermark: %w", err)
	}

	wm.TorrentsCount = tRow.TorrentsCount
	wm.TorrentsWithBlobCount = tRow.TorrentsWithBlobCount
	wm.TorrentsMultiCount = tRow.TorrentsMultiCount
	wm.TorrentsMaxUpdatedAt = normalizeOptionalTime(tRow.TorrentsMaxUpdatedAt)
	wm.TorrentsMaxCreatedAt = normalizeOptionalTime(tRow.TorrentsMaxCreatedAt)
	wm.TorrentsBlobBytesSum = tRow.TorrentsBlobBytesSum
	wm.TorrentsXminMax = tRow.TorrentsXminMax
	wm.TorrentsXminXOR = tRow.TorrentsXminXOR

	var tfRow struct {
		TorrentFilesCount       int64
		TorrentFilesHashesCount int64
		TorrentFilesMaxUpdated  *time.Time
		TorrentFilesSizeSum     string
		TorrentFilesXminMax     int64
		TorrentFilesXminXOR     int64
	}
	if err := db.WithContext(ctx).Raw(`
		SELECT
			COUNT(*)::bigint AS torrent_files_count,
			COUNT(DISTINCT info_hash)::bigint AS torrent_files_hashes_count,
			MAX(updated_at) AS torrent_files_max_updated,
			COALESCE(SUM(size), 0)::text AS torrent_files_size_sum,
			COALESCE(MAX(xmin::text::bigint), 0)::bigint AS torrent_files_xmin_max,
			COALESCE(BIT_XOR(xmin::text::bigint), 0)::bigint AS torrent_files_xmin_xor
		FROM torrent_files
	`).Scan(&tfRow).Error; err != nil {
		return CorpusWatermark{}, fmt.Errorf("capturing torrent_files watermark: %w", err)
	}

	wm.TorrentFilesCount = tfRow.TorrentFilesCount
	wm.TorrentFilesHashesCount = tfRow.TorrentFilesHashesCount
	wm.TorrentFilesMaxUpdated = normalizeOptionalTime(tfRow.TorrentFilesMaxUpdated)
	wm.TorrentFilesSizeSum = tfRow.TorrentFilesSizeSum
	wm.TorrentFilesXminMax = tfRow.TorrentFilesXminMax
	wm.TorrentFilesXminXOR = tfRow.TorrentFilesXminXOR

	var sRow struct {
		SummaryCount          int64
		SummaryWithBytesCount int64
		SummaryMaxUpdatedAt   *time.Time
		SummaryBytesSum       int64
		SummaryTotalSizeSum   string
		SummaryXminMax        int64
		SummaryXminXOR        int64
	}
	if err := db.WithContext(ctx).Raw(`
		SELECT
			COUNT(*)::bigint AS summary_count,
			COUNT(compressed_bytes)::bigint AS summary_with_bytes_count,
			MAX(updated_at) AS summary_max_updated_at,
			COALESCE(SUM(compressed_bytes), 0)::bigint AS summary_bytes_sum,
			COALESCE(SUM(total_size), 0)::text AS summary_total_size_sum,
			COALESCE(MAX(xmin::text::bigint), 0)::bigint AS summary_xmin_max,
			COALESCE(BIT_XOR(xmin::text::bigint), 0)::bigint AS summary_xmin_xor
		FROM torrent_file_summary
	`).Scan(&sRow).Error; err != nil {
		return CorpusWatermark{}, fmt.Errorf("capturing torrent_file_summary watermark: %w", err)
	}

	wm.SummaryCount = sRow.SummaryCount
	wm.SummaryWithBytesCount = sRow.SummaryWithBytesCount
	wm.SummaryMaxUpdatedAt = normalizeOptionalTime(sRow.SummaryMaxUpdatedAt)
	wm.SummaryBytesSum = sRow.SummaryBytesSum
	wm.SummaryTotalSizeSum = sRow.SummaryTotalSizeSum
	wm.SummaryXminMax = sRow.SummaryXminMax
	wm.SummaryXminXOR = sRow.SummaryXminXOR

	var dRow struct {
		DeletedTorrentsCount int64
		DeletedTorrentsMaxAt *time.Time
	}
	if err := db.WithContext(ctx).Raw(`
		SELECT
			COUNT(*)::bigint AS deleted_torrents_count,
			MAX(deleted_at) AS deleted_torrents_max_at
		FROM deleted_torrents
	`).Scan(&dRow).Error; err != nil {
		return CorpusWatermark{}, fmt.Errorf("capturing deleted_torrents watermark: %w", err)
	}

	wm.DeletedTorrentsCount = dRow.DeletedTorrentsCount
	wm.DeletedTorrentsMaxAt = normalizeOptionalTime(dRow.DeletedTorrentsMaxAt)

	return wm, nil
}

// CheckEligibility computes live cleanup eligibility from actual retained data
// and files_status:
//   - Valid no_info, single, and over_threshold torrents without legacy
//     torrent_files rows do NOT block cleanup.
//   - Every multi torrent MUST have a non-empty files_data blob.
//   - Every torrent with retained legacy torrent_files rows (any files_status)
//     MUST have a non-empty files_data blob.
//   - Every blobbed torrent MUST have a matching torrent_file_summary with
//     compressed_bytes = octet_length(files_data).
func CheckEligibility(ctx context.Context, db *gorm.DB) (EligibilityReport, error) {
	var rep EligibilityReport

	if err := db.WithContext(ctx).Raw(`
		SELECT
			COUNT(*)::bigint AS total_torrents,
			COUNT(*) FILTER (
				WHERE t.files_data IS NULL
				  AND t.files_status IN ('no_info', 'single', 'over_threshold')
				  AND NOT EXISTS (SELECT 1 FROM torrent_files tf WHERE tf.info_hash = t.info_hash)
			)::bigint AS valid_without_blob,
			COUNT(*) FILTER (
				WHERE t.files_status = 'multi'
				  AND (t.files_data IS NULL OR octet_length(t.files_data) = 0)
			)::bigint AS missing_required_multi_blobs
		FROM torrents t
	`).Scan(&rep).Error; err != nil {
		return EligibilityReport{}, fmt.Errorf("checking torrent eligibility: %w", err)
	}

	if err := db.WithContext(ctx).Raw(`
		SELECT COUNT(DISTINCT tf.info_hash)::bigint
		FROM torrent_files tf
		LEFT JOIN torrents t ON t.info_hash = tf.info_hash
		WHERE t.info_hash IS NULL OR t.files_data IS NULL OR octet_length(t.files_data) = 0
	`).Scan(&rep.RowOnlyLegacyTorrents).Error; err != nil {
		return EligibilityReport{}, fmt.Errorf("checking retained legacy torrent_files rows: %w", err)
	}

	if err := db.WithContext(ctx).Raw(`
		SELECT COUNT(*)::bigint
		FROM torrents t
		LEFT JOIN torrent_file_summary s ON s.info_hash = t.info_hash
		WHERE t.files_data IS NOT NULL
		  AND (
			s.info_hash IS NULL
			OR s.compressed_bytes IS NULL
			OR s.compressed_bytes != octet_length(t.files_data)
		  )
	`).Scan(&rep.MissingOrStaleSummaries).Error; err != nil {
		return EligibilityReport{}, fmt.Errorf("checking blob summaries: %w", err)
	}

	return rep, nil
}

// AcquireCleanupWriterFence acquires a transaction-scoped advisory lock and
// SHARE table locks on torrents, torrent_files, and torrent_file_summary in
// canonical writer lock order so no concurrent save, repair, migration, or
// extension rewrite can commit between final revalidation and table retirement.
func AcquireCleanupWriterFence(ctx context.Context, tx *gorm.DB) error {
	if err := tx.WithContext(ctx).Exec(`SELECT pg_advisory_xact_lock(?)`, CleanupAdvisoryLockKey).Error; err != nil {
		return fmt.Errorf("acquiring cleanup advisory lock: %w", err)
	}

	if err := tx.WithContext(ctx).Exec(
		`LOCK TABLE torrents, torrent_files, torrent_file_summary IN SHARE MODE`,
	).Error; err != nil {
		return fmt.Errorf("acquiring cleanup writer table fence: %w", err)
	}

	return nil
}
