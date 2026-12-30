//go:build integration

package dhtcrawler

import (
	"context"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	pmetainfo "github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestRunPersistTorrentsWriteContract(t *testing.T) {
	db := setupV2TestDB(t)

	var infoHash protocol.ID
	copy(infoHash[:], []byte("write-contract-hash"))

	parsed := pmetainfo.ParsedInfo{
		MetaVersion: 1,
		Info: metainfo.Info{
			Name:        "write-contract",
			PieceLength: 256 * 1024,
			Files: []metainfo.FileInfo{
				{Length: 1_000, Path: []string{"show", "episode.mkv"}},
				{Length: 100, Path: []string{"show", "episode.srt"}},
			},
		},
	}

	c := &crawler{
		persistTorrents:    concurrency.NewBatchingChannel[infoHashWithMetaInfo](1, 1, time.Hour),
		scrape:             concurrency.NewBufferedConcurrentChannel[nodeHasPeersForHash](1, 1),
		blockingManager:    &blockedHashes{},
		saveFilesThreshold: 1000,
		dao:                dao.Use(db),
		persistedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bitmagnet",
			Subsystem: "dht_crawler",
			Name:      "persisted_total",
			Help:      "A counter of persisted database entities.",
		}, []string{"entity"}),
		torrentsDropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bitmagnet",
			Subsystem: "dht_crawler",
			Name:      "torrents_dropped_total",
			Help:      "A counter of torrents dropped before persistence, by reason.",
		}, []string{"reason"}),
		logger: zap.NewNop().Sugar(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go c.runPersistTorrents(ctx)

	c.persistTorrents.In() <- infoHashWithMetaInfo{
		nodeHasPeersForHash: nodeHasPeersForHash{infoHash: infoHash},
		metaInfo:            parsed,
	}

	require.Eventually(t, func() bool {
		var count int64
		require.NoError(t, db.Table(model.TableNameTorrent).
			Where("info_hash = ?", infoHash[:]).
			Count(&count).Error)

		return count == 1
	}, 5*time.Second, 50*time.Millisecond)

	var torrent model.Torrent
	require.NoError(t, db.Where("info_hash = ?", infoHash[:]).First(&torrent).Error)
	assert.Equal(t, model.FilesStatusMulti, torrent.FilesStatus)
	require.True(t, torrent.FilesCount.Valid)
	assert.Equal(t, uint(2), torrent.FilesCount.Uint)
	assert.NotEmpty(t, torrent.FilesData)
	assert.ElementsMatch(t, []string{"mkv", "srt"}, torrent.FileExts)
	assert.False(t, torrent.CreatedAt.IsZero())
	assert.False(t, torrent.UpdatedAt.IsZero())

	decodedFiles, err := blobmigration.DeserializeFiles(torrent.FilesData)
	require.NoError(t, err)
	require.Len(t, decodedFiles, 2)
	assert.Equal(t, "show/episode.mkv", decodedFiles[0].Path)
	assert.Equal(t, "show/episode.srt", decodedFiles[1].Path)

	var fileRows []model.TorrentFile
	require.NoError(t, db.Where("info_hash = ?", infoHash[:]).
		Order(`"index"`).
		Find(&fileRows).Error)
	require.Len(t, fileRows, 2)
	assert.Equal(t, "show/episode.mkv", fileRows[0].Path)
	assert.Equal(t, "show/episode.srt", fileRows[1].Path)

	var summary model.TorrentFileSummary
	require.NoError(t, db.Where("info_hash = ?", infoHash[:]).First(&summary).Error)
	assert.Equal(t, 2, summary.FileCount)
	assert.Equal(t, int64(1_100), summary.TotalSize)
	assert.Equal(t, int64(1_000), summary.LargestFileSize)
	assert.ElementsMatch(t, []string{"mkv", "srt"}, summary.Extensions)
	assert.True(t, summary.HasVideo)
	assert.True(t, summary.HasSubtitle)
	assert.False(t, summary.HasAudio)
	assert.False(t, summary.CreatedAt.IsZero())
	assert.False(t, summary.UpdatedAt.IsZero())
}

func TestPersistScrapedTorrentSourcesSeenCount(t *testing.T) {
	db := setupV2TestDB(t)
	q := dao.Use(db)

	var infoHash protocol.ID
	copy(infoHash[:], []byte("source-seen-count-1"))

	now := time.Now()
	torrent := model.Torrent{
		InfoHash:    infoHash,
		Name:        "source-seen-count",
		Size:        1000,
		FilesStatus: model.FilesStatusSingle,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	require.NoError(t, insertTorrentModel(db, &torrent))

	source := &model.TorrentsTorrentSource{
		Source:    "dht",
		InfoHash:  infoHash,
		Seeders:   model.NewNullUint(1),
		Leechers:  model.NewNullUint(2),
		SeenCount: 1,
	}
	require.NoError(t, persistScrapedTorrentSources(context.Background(), q, []*model.TorrentsTorrentSource{source}))

	source.Seeders = model.NewNullUint(3)
	source.Leechers = model.NewNullUint(4)
	require.NoError(t, persistScrapedTorrentSources(context.Background(), q, []*model.TorrentsTorrentSource{source}))

	var got model.TorrentsTorrentSource
	require.NoError(t, db.Where("info_hash = ? AND source = ?", infoHash[:], "dht").First(&got).Error)
	assert.Equal(t, uint(2), got.SeenCount)
	assert.Equal(t, uint(3), got.Seeders.Uint)
	assert.Equal(t, uint(4), got.Leechers.Uint)
	assert.False(t, got.CreatedAt.IsZero())
	assert.False(t, got.UpdatedAt.IsZero())
	assert.True(t, got.UpdatedAt.After(got.CreatedAt) || got.UpdatedAt.Equal(got.CreatedAt))

	var missingHash protocol.ID
	copy(missingHash[:], []byte("source-missing-hash"))
	require.NoError(t, persistScrapedTorrentSources(context.Background(), q, []*model.TorrentsTorrentSource{{
		Source:    "dht",
		InfoHash:  missingHash,
		Seeders:   model.NewNullUint(9),
		Leechers:  model.NewNullUint(9),
		SeenCount: 1,
	}}))

	var missingCount int64
	require.NoError(t, db.Table(model.TableNameTorrentsTorrentSource).
		Where("info_hash = ?", missingHash[:]).
		Count(&missingCount).Error)
	assert.Zero(t, missingCount)

	// Scrapes refresh counts. Keep imported dates, clearing only pre-0.8 zero times.
	dates := []time.Time{
		time.Date(2025, 5, 4, 3, 2, 1, 123456000, time.UTC),
		{},
		time.Time{}.Add(time.Microsecond),
	}
	seen := got.SeenCount
	for _, date := range dates {
		var stored time.Time
		require.NoError(t, db.Raw(`UPDATE torrents_torrent_sources SET published_at = ?
			WHERE info_hash = ? AND source = 'dht' RETURNING published_at`, date, infoHash[:]).Row().Scan(&stored))
		require.True(t, date.Equal(stored))

		require.NoError(t, persistScrapedTorrentSources(context.Background(), q, []*model.TorrentsTorrentSource{source}))

		var refreshed model.TorrentsTorrentSource
		require.NoError(t, db.Where("info_hash = ? AND source = ?", infoHash[:], "dht").First(&refreshed).Error)
		seen++
		assert.Equal(t, seen, refreshed.SeenCount)
		assert.Equal(t, !date.IsZero(), refreshed.PublishedAt.Valid, "date %s", date)
		if !date.IsZero() {
			assert.True(t, date.Equal(refreshed.PublishedAt.Time), "date %s", date)
		}
	}
}
