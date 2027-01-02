package dhtcrawler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	pmetainfo "github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestCreateTorrentModelWithBlob(t *testing.T) {
	t.Parallel()

	var hash protocol.ID

	copy(hash[:], []byte("01234567890123456789"))

	info := metainfo.Info{
		Name:        "test-torrent",
		PieceLength: 256 * 1024,
		Files: []metainfo.FileInfo{
			{Length: 1000, Path: []string{"dir", "video.mkv"}},
			{Length: 500, Path: []string{"dir", "subs.srt"}},
			{Length: 100, Path: []string{"dir", "readme.txt"}},
		},
	}

	torrent, err := createTorrentModel(hash, pmetainfo.ParsedInfo{Info: info, MetaVersion: 1}, false, 1000)
	require.NoError(t, err)

	assert.NotNil(t, torrent.FilesData)
	assert.NotEmpty(t, torrent.FilesData)

	files, err := blobmigration.DeserializeFiles(torrent.FilesData)
	require.NoError(t, err)
	assert.Len(t, files, 3)

	assert.NotNil(t, torrent.FileExts)
	assert.Contains(t, torrent.FileExts, "mkv")
	assert.Contains(t, torrent.FileExts, "srt")
	assert.Contains(t, torrent.FileExts, "txt")
}

func TestCreateTorrentModelSingleFile(t *testing.T) {
	t.Parallel()

	var hash protocol.ID

	copy(hash[:], []byte("01234567890123456789"))

	info := metainfo.Info{
		Name:        "movie.mkv",
		PieceLength: 256 * 1024,
		Length:      1_500_000_000,
	}

	torrent, err := createTorrentModel(hash, pmetainfo.ParsedInfo{Info: info, MetaVersion: 1}, false, 1000)
	require.NoError(t, err)

	assert.Nil(t, torrent.FilesData)
	assert.Nil(t, torrent.FileExts)
}

func TestCreateTorrentModelNoFiles(t *testing.T) {
	t.Parallel()

	var hash protocol.ID

	copy(hash[:], []byte("01234567890123456789"))

	info := metainfo.Info{
		Name:        "empty-torrent",
		PieceLength: 256 * 1024,
	}

	torrent, err := createTorrentModel(hash, pmetainfo.ParsedInfo{Info: info, MetaVersion: 1}, false, 1000)
	require.NoError(t, err)

	assert.Nil(t, torrent.FilesData)
	assert.Nil(t, torrent.FileExts)
}

// A list is saved whole or not at all: whoever reads a torrent over the limit takes it to have none.
func TestCreateTorrentModelAroundTheFilesLimit(t *testing.T) {
	t.Parallel()

	const limit = 50

	for _, count := range []int{limit - 1, limit, limit + 1, 3 * limit} {
		files := make([]metainfo.FileInfo, count)
		for i := range files {
			files[i] = metainfo.FileInfo{Length: 1000, Path: []string{"dir", fmt.Sprintf("%d.mp3", i)}}
		}

		torrent, err := createTorrentModel(protocol.ID{}, pmetainfo.ParsedInfo{MetaVersion: 1, Info: metainfo.Info{
			Name:        "big-torrent",
			PieceLength: 256 * 1024,
			Files:       files,
		}}, false, limit)
		require.NoError(t, err)

		assert.Equal(t, "big-torrent", torrent.Name)
		assert.Equal(t, uint(1000*count), torrent.Size)
		assert.Equal(t, model.NewNullUint(uint(count)), torrent.FilesCount)

		if count > limit {
			assert.Equal(t, model.FilesStatusOverThreshold, torrent.FilesStatus, "%d files", count)
			assert.Empty(t, torrent.Files, "%d files", count)
			assert.Nil(t, torrent.FilesData)
			assert.Nil(t, torrent.FileExts)

			continue
		}

		assert.Equal(t, model.FilesStatusMulti, torrent.FilesStatus, "%d files", count)
		assert.Len(t, torrent.Files, count)
		assert.Equal(t, []string{"mp3"}, torrent.FileExts)

		deserialized, err := blobmigration.DeserializeFiles(torrent.FilesData)
		require.NoError(t, err)
		assert.Len(t, deserialized, count)
	}
}

func TestBuildTorrentFileSummaryForFreshCrawl(t *testing.T) {
	t.Parallel()

	var hash protocol.ID

	copy(hash[:], []byte("01234567890123456789"))

	now := time.Unix(1_800_000_000, 0).UTC()
	files := []model.TorrentFile{
		{InfoHash: hash, Index: 0, Path: "movie/video.mkv", Size: 1_000},
		{InfoHash: hash, Index: 1, Path: "movie/subs.srt", Size: 100},
	}

	summary := buildTorrentFileSummary(hash, files, make([]byte, 512), now)

	assert.Equal(t, hash, summary.InfoHash)
	assert.Equal(t, 2, summary.FileCount)
	assert.Equal(t, model.NewNullInt(512), summary.CompressedBytes)
	assert.Equal(t, int64(1_100), summary.TotalSize)
	assert.Equal(t, int64(1_000), summary.LargestFileSize)
	assert.Equal(t, []string{"mkv", "srt"}, summary.Extensions)
	assert.True(t, summary.HasVideo)
	assert.True(t, summary.HasSubtitle)
	assert.False(t, summary.HasAudio)
	assert.Equal(t, now, summary.CreatedAt)
	assert.Equal(t, now, summary.UpdatedAt)
}

func TestBuildTorrentFileSummaryNilBlobLeavesCompressedBytesNull(t *testing.T) {
	t.Parallel()

	var hash protocol.ID

	files := []model.TorrentFile{
		{InfoHash: hash, Index: 0, Path: "movie/video.mkv", Size: 1_000},
	}

	// nil filesData models a serialization failure: files_data is written as SQL
	// NULL, so compressed_bytes must stay NULL (not 0) to preserve the invariant.
	summary := buildTorrentFileSummary(hash, files, nil, time.Unix(1_800_000_000, 0).UTC())

	assert.Equal(t, 1, summary.FileCount)
	assert.False(t, summary.CompressedBytes.Valid, "nil blob must leave compressed_bytes NULL")
}

func TestParseFileListWriteMode(t *testing.T) {
	t.Parallel()

	mode, err := ParseFileListWriteMode("")
	require.NoError(t, err)
	assert.Equal(t, FileListWriteModeDualWrite, mode)

	mode, err = ParseFileListWriteMode(FileListWriteModeDualWrite)
	require.NoError(t, err)
	assert.Equal(t, FileListWriteModeDualWrite, mode)

	mode, err = ParseFileListWriteMode(FileListWriteModeBlobOnly)
	require.NoError(t, err)
	assert.Equal(t, FileListWriteModeBlobOnly, mode)

	_, err = ParseFileListWriteMode("unknown_mode")
	require.Error(t, err)
}

func TestCreateTorrentModelDualWriteEncoderFailurePreservesConsistentExtensions(t *testing.T) {
	t.Parallel()

	var hash protocol.ID
	copy(hash[:], []byte("dual-write-fail-hash"))

	info := metainfo.Info{
		Name:        "test-torrent",
		PieceLength: 256 * 1024,
		Files: []metainfo.FileInfo{
			{Length: 1000, Path: []string{"dir", "video.mkv"}},
			{Length: 500, Path: []string{"dir", "subs.srt"}},
			{Length: 100, Path: []string{"dir", "readme.txt"}},
		},
	}

	failSerialize := func([]model.TorrentFile) ([]byte, error) {
		return nil, errors.New("scripted encoder failure")
	}

	torrent, err := createTorrentModelWithMode(
		hash,
		pmetainfo.ParsedInfo{Info: info, MetaVersion: 1},
		false,
		1000,
		FileListWriteModeDualWrite,
		failSerialize,
	)
	require.NoError(t, err)

	assert.Equal(t, model.FilesStatusMulti, torrent.FilesStatus)
	assert.Equal(t, model.NewNullUint(3), torrent.FilesCount)
	assert.Len(t, torrent.Files, 3)
	assert.Nil(t, torrent.FilesData)
	// Critical #800 invariant: JSONB file_extensions must stay consistent with
	// legacy torrent_files rows and torrent_file_summary.extensions even when
	// blob encoding fails in DualWrite mode.
	assert.Equal(t, []string{"mkv", "srt", "txt"}, torrent.FileExts)

	summary := buildTorrentFileSummary(hash, torrent.Files, torrent.FilesData, time.Unix(1_800_000_000, 0).UTC())
	assert.Equal(t, torrent.FileExts, summary.Extensions)
	assert.False(t, summary.CompressedBytes.Valid)
}

func TestCreateTorrentModelBlobOnlyEncoderFailureRefusesAtomically(t *testing.T) {
	t.Parallel()

	var hash protocol.ID
	copy(hash[:], []byte("blob-only-fail-hash!"))

	info := metainfo.Info{
		Name:        "test-torrent",
		PieceLength: 256 * 1024,
		Files: []metainfo.FileInfo{
			{Length: 1000, Path: []string{"dir", "video.mkv"}},
		},
	}

	failSerialize := func([]model.TorrentFile) ([]byte, error) {
		return nil, errors.New("scripted encoder failure")
	}

	_, err := createTorrentModelWithMode(
		hash,
		pmetainfo.ParsedInfo{Info: info, MetaVersion: 1},
		false,
		1000,
		FileListWriteModeBlobOnly,
		failSerialize,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrBlobEncodingFailed)
}

func TestCreateTorrentModelDuplicatePathsPreserved(t *testing.T) {
	t.Parallel()

	var hash protocol.ID
	copy(hash[:], []byte("dup-paths-hash-12345"))

	info := metainfo.Info{
		Name:        "dup-paths",
		PieceLength: 256 * 1024,
		Files: []metainfo.FileInfo{
			{Length: 1000, Path: []string{"dir", "same.mkv"}},
			{Length: 2000, Path: []string{"dir", "same.mkv"}},
		},
	}

	for _, mode := range []FileListWriteMode{FileListWriteModeDualWrite, FileListWriteModeBlobOnly} {
		torrent, err := createTorrentModelWithMode(
			hash,
			pmetainfo.ParsedInfo{Info: info, MetaVersion: 1},
			false,
			1000,
			mode,
			blobmigration.SerializeFiles,
		)
		require.NoError(t, err, "mode=%s", mode)
		assert.Equal(t, model.FilesStatusMulti, torrent.FilesStatus)
		assert.Equal(t, model.NewNullUint(2), torrent.FilesCount)
		assert.Equal(t, []string{"mkv"}, torrent.FileExts)

		decoded, err := blobmigration.DeserializeFiles(torrent.FilesData)
		require.NoError(t, err)
		require.Len(t, decoded, 2)
		assert.Equal(t, uint(0), decoded[0].Index)
		assert.Equal(t, uint(1), decoded[1].Index)
		assert.Equal(t, "dir/same.mkv", decoded[0].Path)
		assert.Equal(t, "dir/same.mkv", decoded[1].Path)

		summary := buildTorrentFileSummary(hash, torrent.Files, torrent.FilesData, time.Unix(1_800_000_000, 0).UTC())
		assert.Equal(t, 2, summary.FileCount)
		assert.Equal(t, int64(3000), summary.TotalSize)
		assert.Equal(t, int64(2000), summary.LargestFileSize)
		assert.Equal(t, model.NewNullInt(len(torrent.FilesData)), summary.CompressedBytes)
	}
}

type recordingResult struct{}

func (recordingResult) LastInsertId() (int64, error) { return 0, nil }
func (recordingResult) RowsAffected() (int64, error) { return 1, nil }

type recordingConnPool struct {
	mu         sync.Mutex
	statements []string
	begins     int
	commits    int
	rollbacks  int
	rowsDB     *sql.DB
	rowsMock   sqlmock.Sqlmock
}

func (*recordingConnPool) PrepareContext(context.Context, string) (*sql.Stmt, error) {
	return nil, errors.New("unexpected PrepareContext")
}

func (p *recordingConnPool) ExecContext(_ context.Context, query string, _ ...any) (sql.Result, error) {
	p.mu.Lock()
	p.statements = append(p.statements, query)
	p.mu.Unlock()
	return recordingResult{}, nil
}

func (p *recordingConnPool) QueryContext(ctx context.Context, query string, _ ...any) (*sql.Rows, error) {
	p.mu.Lock()
	p.statements = append(p.statements, query)
	p.rowsMock.ExpectQuery("SELECT 1").WillReturnRows(sqlmock.NewRows([]string{"file_extensions"}).AddRow(`["srt"]`))
	rows, err := p.rowsDB.QueryContext(ctx, "SELECT 1")
	p.mu.Unlock()
	return rows, err
}

func (p *recordingConnPool) QueryRowContext(_ context.Context, query string, _ ...any) *sql.Row {
	p.mu.Lock()
	p.statements = append(p.statements, query)
	p.mu.Unlock()
	return &sql.Row{}
}

func (p *recordingConnPool) BeginTx(context.Context, *sql.TxOptions) (gorm.ConnPool, error) {
	p.mu.Lock()
	p.begins++
	p.mu.Unlock()
	return p, nil
}

func (p *recordingConnPool) Commit() error {
	p.mu.Lock()
	p.commits++
	p.mu.Unlock()
	return nil
}

func (p *recordingConnPool) Rollback() error {
	p.mu.Lock()
	p.rollbacks++
	p.mu.Unlock()
	return nil
}

func TestPersistTorrentBatchBlobOnlyRefusesFailedAndPreservesSiblingWithoutTorrentFilesInsert(t *testing.T) {
	t.Parallel()

	rowsDB, rowsMock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rowsDB.Close() })

	pool := &recordingConnPool{rowsDB: rowsDB, rowsMock: rowsMock}
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: pool}), &gorm.Config{})
	require.NoError(t, err)

	var badHash, goodHash protocol.ID
	copy(badHash[:], []byte("blob-only-bad-hash-1"))
	copy(goodHash[:], []byte("blob-only-good-hash2"))

	scrapeCh := concurrency.NewBufferedConcurrentChannel[nodeHasPeersForHash](4, 4)
	c := &crawler{
		scrape:             scrapeCh,
		saveFilesThreshold: 100,
		fileListWriteMode:  FileListWriteModeBlobOnly,
		serializeFiles: func(files []model.TorrentFile) ([]byte, error) {
			if len(files) > 0 && strings.Contains(files[0].Path, "broken") {
				return nil, errors.New("scripted blob-only failure")
			}
			return blobmigration.SerializeFiles(files)
		},
		dao: dao.Use(db),
		persistedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "test_persisted_total",
		}, []string{"entity"}),
		torrentsDropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "test_torrents_dropped_total",
		}, []string{"reason"}),
		logger: zap.NewNop().Sugar(),
	}

	batch := []infoHashWithMetaInfo{
		{
			nodeHasPeersForHash: nodeHasPeersForHash{infoHash: badHash},
			metaInfo: pmetainfo.ParsedInfo{
				MetaVersion: 1,
				Info: metainfo.Info{
					Name:        "broken-torrent",
					PieceLength: 16384,
					Files:       []metainfo.FileInfo{{Length: 100, Path: []string{"broken.mkv"}}},
				},
			},
		},
		{
			nodeHasPeersForHash: nodeHasPeersForHash{infoHash: goodHash},
			metaInfo: pmetainfo.ParsedInfo{
				MetaVersion: 1,
				Info: metainfo.Info{
					Name:        "healthy-torrent",
					PieceLength: 16384,
					Files:       []metainfo.FileInfo{{Length: 200, Path: []string{"healthy.srt"}}},
				},
			},
		},
	}

	scrapedCh := make(chan protocol.ID, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = scrapeCh.Run(ctx, func(item nodeHasPeersForHash) {
			scrapedCh <- item.infoHash
		})
	}()

	require.NoError(t, c.persistTorrentBatch(ctx, batch))

	assert.GreaterOrEqual(t, pool.begins, 1)
	assert.Equal(t, pool.begins, pool.commits)
	assert.Equal(t, 0, pool.rollbacks)
	var sawTorrents, sawTorrentFiles, sawSummary, sawSources, sawJobs bool
	for _, stmt := range pool.statements {
		if strings.Contains(stmt, `INSERT INTO "torrents"`) {
			sawTorrents = true
		}
		if strings.Contains(stmt, `INSERT INTO "torrent_files"`) {
			sawTorrentFiles = true
		}
		if strings.Contains(stmt, `INSERT INTO "torrent_file_summary"`) {
			sawSummary = true
		}
		if strings.Contains(stmt, `INSERT INTO "torrents_torrent_sources"`) {
			sawSources = true
		}
		if strings.Contains(stmt, `ensure_process_torrent_jobs`) {
			sawJobs = true
		}
	}
	assert.True(t, sawTorrents, "expected torrents upsert for healthy sibling")
	assert.False(t, sawTorrentFiles, "blob-only mode must never insert into torrent_files")
	assert.True(t, sawSummary, "expected torrent_file_summary upsert for healthy sibling")
	assert.True(t, sawSources, "expected torrents_torrent_sources insert for healthy sibling")
	assert.True(t, sawJobs, "expected same-tx ensure_process_torrent_jobs call")

	assert.InDelta(t, 1.0, testutil.ToFloat64(c.persistedTotal.WithLabelValues("Torrent")), 1e-9)
	assert.InDelta(t, 1.0, testutil.ToFloat64(c.torrentsDropped.WithLabelValues("blob_encoding_failed")), 1e-9)

	select {
	case scraped := <-scrapedCh:
		assert.Equal(t, goodHash, scraped)
	case <-time.After(2 * time.Second):
		t.Fatal("expected unaffected sibling to be forwarded to scrape")
	}

	select {
	case extra := <-scrapedCh:
		t.Fatalf("did not expect refused torrent to be scraped: %v", extra)
	case <-time.After(50 * time.Millisecond):
	}
}
