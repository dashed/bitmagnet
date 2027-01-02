package extfix

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// legacyFile mirrors the on-wire compactFile {i,p,e,s}. The G1-fixed SerializeFiles
// always derives `e` from the path and so can no longer produce a non-canonical blob;
// this lets the test synthesize a pre-G1 blob (empty / stale `e`) to exercise fixBlob.
type legacyFile struct {
	Index     int    `msgpack:"i"`
	Path      string `msgpack:"p"`
	Extension string `msgpack:"e"`
	Size      uint   `msgpack:"s"`
}

func encodeLegacy(t *testing.T, files []legacyFile) []byte {
	t.Helper()

	raw, err := msgpack.Marshal(files)
	require.NoError(t, err)

	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)

	defer func() { _ = enc.Close() }()

	return enc.EncodeAll(raw, nil)
}

func TestFixBlob_PopulatesEmptyE(t *testing.T) {
	t.Parallel()

	blob := encodeLegacy(t, []legacyFile{
		{Index: 0, Path: "Season 1/Episode 1.mkv", Extension: "", Size: 100}, // empty e (crawl) -> fixable
		{Index: 1, Path: "subs/ep1.srt", Extension: "", Size: 5},             // empty e -> fixable
	})

	newBlob, needsFix, err := fixBlob(blob)
	require.NoError(t, err)
	require.True(t, needsFix)

	got, err := blobmigration.DeserializeFiles(newBlob)
	require.NoError(t, err)
	require.Len(t, got, 2)

	assert.Equal(t, "mkv", got[0].Extension.String)
	assert.Equal(t, "srt", got[1].Extension.String)

	for i := range got {
		assert.Equal(t,
			model.FileExtensionFromPath(got[i].Path).String,
			got[i].Extension.String,
			"file %d: backfilled e must equal path-derived extension", i,
		)
	}

	// Idempotent: a second pass over the fixed blob rewrites nothing.
	_, needsFix2, err := fixBlob(newBlob)
	require.NoError(t, err)
	assert.False(t, needsFix2)
}

func TestFixBlob_FixesStaleE(t *testing.T) {
	t.Parallel()

	blob := encodeLegacy(t, []legacyFile{{Index: 0, Path: "clip.mkv", Extension: "mp4", Size: 1}})

	newBlob, needsFix, err := fixBlob(blob)
	require.NoError(t, err)
	require.True(t, needsFix)

	got, err := blobmigration.DeserializeFiles(newBlob)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "mkv", got[0].Extension.String)
}

func TestFixBlob_SkipsCanonical(t *testing.T) {
	t.Parallel()

	// Already-canonical, including a legitimately extension-less file with empty e.
	blob := encodeLegacy(t, []legacyFile{
		{Index: 0, Path: "movie.mkv", Extension: "mkv", Size: 1},
		{Index: 1, Path: "README", Extension: "", Size: 1},
	})

	_, needsFix, err := fixBlob(blob)
	require.NoError(t, err)
	assert.False(t, needsFix)
}

func TestFixBlob_SerializerProducedBlobIsCanonical(t *testing.T) {
	t.Parallel()

	// A blob produced by the (G1-fixed) SerializeFiles needs no fixing by construction.
	blob, err := blobmigration.SerializeFiles([]model.TorrentFile{
		{Index: 0, Path: "Season 1/Episode 1.mkv"},
		{Index: 1, Path: "notes"},
	})
	require.NoError(t, err)

	_, needsFix, err := fixBlob(blob)
	require.NoError(t, err)
	assert.False(t, needsFix)
}

func TestFixBlob_CorruptBlobErrors(t *testing.T) {
	t.Parallel()

	_, _, err := fixBlob([]byte("not a valid zstd blob"))
	require.Error(t, err)
}

func TestPlanRepair_RepairsStaleBlobJSONBAndSummaryIdempotently(t *testing.T) {
	t.Parallel()

	staleBlob := encodeLegacy(t, []legacyFile{
		{Index: 0, Path: "clip.mp4", Extension: "avi", Size: 4_096},
		{Index: 1, Path: "subs/clip.SRT", Extension: "", Size: 512},
	})

	row := blobRow{
		InfoHash:               protocol.ID{0x79, 0x80},
		FilesData:              staleBlob,
		FileExtensionsJSON:     `["avi"]`,
		HasSummary:             true,
		SummaryExtensionsJSON:  model.NewNullString(`["avi"]`),
		SummaryHasVideo:        false,
		SummaryHasAudio:        true,
		SummaryHasSubtitle:     false,
		SummaryCompressedBytes: model.NewNullInt(len(staleBlob) + 17),
	}

	plan, needsFix, err := planRepair(row)
	require.NoError(t, err)
	require.True(t, needsFix)
	assert.True(t, plan.blobNeedsFix)
	assert.True(t, plan.fileExtsNeedsFix)
	assert.True(t, plan.summaryNeedsFix)
	assert.JSONEq(t, `["mp4","srt"]`, plan.afterExtsJSON)
	assert.True(t, plan.summary.HasVideo)
	assert.False(t, plan.summary.HasAudio)
	assert.True(t, plan.summary.HasSubtitle)
	assert.Equal(t, len(plan.afterBlob), plan.summary.CompressedBytes.Int)

	// Re-running over the repaired row must be a complete no-op (idempotent).
	repairedRow := blobRow{
		InfoHash:               row.InfoHash,
		FilesData:              plan.afterBlob,
		FileExtensionsJSON:     plan.afterExtsJSON,
		HasSummary:             true,
		SummaryExtensionsJSON:  model.NewNullString(plan.afterExtsJSON),
		SummaryHasVideo:        plan.summary.HasVideo,
		SummaryHasAudio:        plan.summary.HasAudio,
		SummaryHasSubtitle:     plan.summary.HasSubtitle,
		SummaryCompressedBytes: model.NewNullInt(len(plan.afterBlob)),
	}
	_, needsFixAgain, err := planRepair(repairedRow)
	require.NoError(t, err)
	assert.False(t, needsFixAgain, "repaired row must be a fixed point")
}

func TestPlanRepair_DetectsStaleJSONBWithCanonicalBlob(t *testing.T) {
	t.Parallel()

	canonicalBlob, err := blobmigration.SerializeFiles([]model.TorrentFile{
		{Index: 0, Path: "clip.mp4", Size: 100},
	})
	require.NoError(t, err)

	plan, needsFix, err := planRepair(blobRow{
		InfoHash:               protocol.ID{0x79, 0x81},
		FilesData:              canonicalBlob,
		FileExtensionsJSON:     `["avi"]`,
		HasSummary:             true,
		SummaryExtensionsJSON:  model.NewNullString(`["mp4"]`),
		SummaryHasVideo:        true,
		SummaryCompressedBytes: model.NewNullInt(len(canonicalBlob)),
	})
	require.NoError(t, err)
	require.True(t, needsFix)
	assert.False(t, plan.blobNeedsFix)
	assert.True(t, plan.fileExtsNeedsFix)
	assert.False(t, plan.summaryNeedsFix)
	assert.JSONEq(t, `["mp4"]`, plan.afterExtsJSON)
}

func TestPlanRepair_DetectsStaleSummaryOrCompressedBytes(t *testing.T) {
	t.Parallel()

	canonicalBlob, err := blobmigration.SerializeFiles([]model.TorrentFile{
		{Index: 0, Path: "clip.mp4", Size: 100},
	})
	require.NoError(t, err)

	for name, row := range map[string]blobRow{
		"stale_summary_extensions": {
			InfoHash:               protocol.ID{0x79, 0x82},
			FilesData:              canonicalBlob,
			FileExtensionsJSON:     `["mp4"]`,
			HasSummary:             true,
			SummaryExtensionsJSON:  model.NewNullString(`["avi"]`),
			SummaryHasVideo:        true,
			SummaryCompressedBytes: model.NewNullInt(len(canonicalBlob)),
		},
		"stale_summary_flags": {
			InfoHash:               protocol.ID{0x79, 0x83},
			FilesData:              canonicalBlob,
			FileExtensionsJSON:     `["mp4"]`,
			HasSummary:             true,
			SummaryExtensionsJSON:  model.NewNullString(`["mp4"]`),
			SummaryHasVideo:        false,
			SummaryCompressedBytes: model.NewNullInt(len(canonicalBlob)),
		},
		"stale_compressed_bytes": {
			InfoHash:               protocol.ID{0x79, 0x84},
			FilesData:              canonicalBlob,
			FileExtensionsJSON:     `["mp4"]`,
			HasSummary:             true,
			SummaryExtensionsJSON:  model.NewNullString(`["mp4"]`),
			SummaryHasVideo:        true,
			SummaryCompressedBytes: model.NewNullInt(len(canonicalBlob) + 1),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			plan, needsFix, err := planRepair(row)
			require.NoError(t, err)
			require.True(t, needsFix)
			assert.False(t, plan.blobNeedsFix)
			assert.False(t, plan.fileExtsNeedsFix)
			assert.True(t, plan.summaryNeedsFix)
			assert.Equal(t, len(canonicalBlob), plan.summary.CompressedBytes.Int)
			assert.True(t, plan.summary.HasVideo)
		})
	}
}

func TestPlanRepair_SharedFixtureCorpus(t *testing.T) {
	t.Parallel()

	_, thisFile, _, ok := runtime.Caller(0)
	require.True(t, ok)

	fixturePath := filepath.Join(filepath.Dir(thisFile), "..", "..", "..", "testdata", "file-extension-fixtures.json")
	raw, err := os.ReadFile(fixturePath)
	require.NoError(t, err)

	var fx struct {
		Cases []struct {
			Name              string `json:"name"`
			Path              string `json:"path"`
			BlobE             string `json:"blob_e"`
			ExpectedExtension string `json:"expected_extension"`
		} `json:"cases"`
	}
	require.NoError(t, json.Unmarshal(raw, &fx))
	require.NotEmpty(t, fx.Cases)

	for _, c := range fx.Cases {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()

			legacy := encodeLegacy(t, []legacyFile{
				{Index: 0, Path: c.Path, Extension: c.BlobE, Size: 123},
			})

			wantJSON := `[]`
			if c.ExpectedExtension != "" {
				encoded, mErr := json.Marshal([]string{c.ExpectedExtension})
				require.NoError(t, mErr)
				wantJSON = string(encoded)
			}

			staleJSON := `["staleext"]`
			plan, needsFix, pErr := planRepair(blobRow{
				InfoHash:               protocol.ID{0x79, 0x85},
				FilesData:              legacy,
				FileExtensionsJSON:     staleJSON,
				HasSummary:             true,
				SummaryExtensionsJSON:  model.NewNullString(staleJSON),
				SummaryCompressedBytes: model.NewNullInt(len(legacy)),
			})
			require.NoError(t, pErr)
			require.True(t, needsFix)
			assert.JSONEq(t, wantJSON, plan.afterExtsJSON)
			assert.Equal(t, c.BlobE != c.ExpectedExtension, plan.blobNeedsFix)
			assert.True(t, plan.fileExtsNeedsFix)
			assert.True(t, plan.summaryNeedsFix)

			decoded, dErr := blobmigration.DeserializeFiles(plan.afterBlob)
			require.NoError(t, dErr)
			require.Len(t, decoded, 1)
			assert.Equal(t, c.ExpectedExtension, decoded[0].Extension.String)

			_, needsFix2, pErr2 := planRepair(blobRow{
				InfoHash:               protocol.ID{0x79, 0x85},
				FilesData:              plan.afterBlob,
				FileExtensionsJSON:     plan.afterExtsJSON,
				HasSummary:             true,
				SummaryExtensionsJSON:  model.NewNullString(plan.afterExtsJSON),
				SummaryHasVideo:        plan.summary.HasVideo,
				SummaryHasAudio:        plan.summary.HasAudio,
				SummaryHasSubtitle:     plan.summary.HasSubtitle,
				SummaryCompressedBytes: model.NewNullInt(len(plan.afterBlob)),
			})
			require.NoError(t, pErr2)
			assert.False(t, needsFix2)
		})
	}
}
