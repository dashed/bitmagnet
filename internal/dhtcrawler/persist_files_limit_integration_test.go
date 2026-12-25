//go:build integration

package dhtcrawler

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type blocksNothing struct{ blocking.Manager }

func (blocksNothing) Filter(_ context.Context, hashes []protocol.ID) ([]protocol.ID, error) {
	return hashes, nil
}

// TestPersistAroundTheFilesLimit reads back what the crawler saves of torrents with about as many files as
// the limit. One over it is saved and gets its job like the others, but without its list. It is only asked
// for again once the limit is as high as its number of files.
//
//nolint:paralleltest // the tests here share a database
func TestPersistAroundTheFilesLimit(t *testing.T) {
	db := setupV2TestDB(t)

	const limit = 20

	counts := []int{limit - 1, limit, limit + 1, 3 * limit}
	batch := make([]infoHashWithMetaInfo, 0, len(counts))

	for _, count := range counts {
		files := make([]metainfo.FileInfo, count)
		for i := range files {
			files[i] = metainfo.FileInfo{Length: 1_000, Path: []string{fmt.Sprintf("%d.txt", i)}}
		}

		torrent := crawled(count)
		torrent.metaInfo.Info.Files = files
		batch = append(batch, torrent)
	}

	c, logged := newPersistingCrawler(db, len(batch))
	c.saveFilesThreshold = limit
	persistBatch(t, c, batch)
	requireCounted(t, c, len(batch))

	for i, count := range counts {
		hash := batch[i].infoHash

		var row struct {
			Name, FilesStatus      string
			Size, FilesCount       int
			HasData, HasExtensions bool
			Files, Summaries, Jobs int
		}

		require.NoError(t, db.Raw(`SELECT name, size, files_status::text, files_count,
			files_data IS NOT NULL AS has_data, file_extensions::text NOT IN ('[]', 'null') AS has_extensions,
			(SELECT count(*) FROM torrent_files f WHERE f.info_hash = t.info_hash) AS files,
			(SELECT count(*) FROM torrent_file_summary s WHERE s.info_hash = t.info_hash) AS summaries,
			(SELECT count(*) FROM queue_jobs j WHERE j.payload::text LIKE ?) AS jobs
			FROM torrents t WHERE info_hash = ?`, "%"+hash.String()+"%", hash[:]).Scan(&row).Error)

		assert.Equal(t, batch[i].metaInfo.Info.Name, row.Name)
		assert.Equal(t, 1_000*count, row.Size)
		assert.Equal(t, count, row.FilesCount)
		assert.Equal(t, 1, row.Jobs, "%d files", count)

		if count > limit {
			assert.Equal(t, "over_threshold", row.FilesStatus)
			assert.Zero(t, row.Files+row.Summaries, "%d files", count)
			assert.False(t, row.HasData || row.HasExtensions, "%d files", count)
		} else {
			assert.Equal(t, "multi", row.FilesStatus)
			assert.Equal(t, count, row.Files)
			assert.Equal(t, 1, row.Summaries)
			assert.True(t, row.HasData && row.HasExtensions, "%d files", count)
		}
	}

	// Those that are not asked for again are scraped, as nobody has said yet how many peers they have.
	assert.Empty(t, askedForAgain(t, c, batch, limit))
	assert.Empty(t, askedForAgain(t, c, batch, limit), "nor the next time")
	assert.Equal(t, []int{limit + 1}, askedForAgain(t, c, batch, limit+1))
	assert.Equal(t, []int{limit + 1}, askedForAgain(t, c, batch, 3*limit-1))
	assert.Equal(t, []int{limit + 1, 3 * limit}, askedForAgain(t, c, batch, 3*limit))
	assert.Zero(t, logged.Len())
}

// TestPersistKeepsASavedList has torrents that were saved with their list before there was a count, one of
// them before there was `files_data`. The crawler asks for them again, and finds more files than it saves by
// now. They keep their list and get their count, and are not asked for again.
//
//nolint:paralleltest // the tests here share a database
func TestPersistKeepsASavedList(t *testing.T) {
	db := setupV2TestDB(t)

	const limit, count = 20, 60

	batch := make([]infoHashWithMetaInfo, 0, 2)

	for i := range 2 {
		files := make([]metainfo.FileInfo, count)
		for j := range files {
			files[j] = metainfo.FileInfo{Length: 1_000, Path: []string{fmt.Sprintf("%d.txt", j)}}
		}

		torrent := crawled(i)
		torrent.metaInfo.Info.Files = files
		batch = append(batch, torrent)
	}

	before, _ := newPersistingCrawler(db, len(batch))
	persistBatch(t, before, batch)
	requireCounted(t, before, len(batch))
	require.NoError(t, db.Exec("UPDATE torrents SET files_count = NULL").Error)
	require.NoError(t, db.Exec("UPDATE torrents SET files_data = NULL, file_extensions = '[]' WHERE info_hash = ?",
		batch[1].infoHash[:]).Error)

	type list struct {
		FilesStatus, FileExtensions string
		FilesData                   []byte
		Files, Summaries            int
	}

	lists := func() []list {
		var found []list

		require.NoError(t, db.Raw(`SELECT files_status::text, file_extensions::text, files_data,
			(SELECT count(*) FROM torrent_files f WHERE f.info_hash = t.info_hash) AS files,
			(SELECT count(*) FROM torrent_file_summary s WHERE s.info_hash = t.info_hash) AS summaries
			FROM torrents t ORDER BY info_hash`).Scan(&found).Error)

		return found
	}

	saved := lists()
	require.Len(t, saved, 2)
	assert.NotEmpty(t, saved[0].FilesData)
	assert.Empty(t, saved[1].FilesData)

	c, logged := newPersistingCrawler(db, len(batch))
	c.saveFilesThreshold = limit

	assert.Equal(t, []int{count, count}, askedForAgain(t, c, batch, limit))
	persistBatch(t, c, batch)
	requireCounted(t, c, len(batch))

	assert.Equal(t, saved, lists())
	assert.Equal(t, list{"multi", "[]", nil, count, 1}, saved[1])

	var counts []int

	require.NoError(t, db.Table("torrents").Pluck("files_count", &counts).Error)
	assert.Equal(t, []int{count, count}, counts)
	assert.Empty(t, askedForAgain(t, c, batch, limit))
	assert.Zero(t, logged.Len())
}

// askedForAgain runs the triage with another limit, and returns the numbers of files of those that it wants.
func askedForAgain(t *testing.T, c *crawler, batch []infoHashWithMetaInfo, limit uint) []int {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	triage := crawler{
		infoHashTriage:     concurrency.NewBatchingChannel[nodeHasPeersForHash](len(batch), len(batch), time.Hour),
		getPeers:           concurrency.NewBufferedConcurrentChannel[nodeHasPeersForHash](len(batch), 1),
		scrape:             concurrency.NewBufferedConcurrentChannel[nodeHasPeersForHash](len(batch), 1),
		saveFilesThreshold: limit,
		rescrapeThreshold:  time.Hour,
		blockingManager:    blocksNothing{},
		dao:                c.dao,
		logger:             c.logger,
	}

	wanted := make(chan protocol.ID, len(batch))
	others := make(chan protocol.ID, len(batch))

	go func() {
		_ = triage.getPeers.Run(ctx, func(found nodeHasPeersForHash) { wanted <- found.infoHash })
	}()
	go func() {
		_ = triage.scrape.Run(ctx, func(found nodeHasPeersForHash) { others <- found.infoHash })
	}()
	go triage.runInfoHashTriage(ctx)

	for _, torrent := range batch {
		triage.infoHashTriage.In() <- torrent.nodeHasPeersForHash
	}

	again := make(map[protocol.ID]bool)

	for range batch {
		select {
		case hash := <-wanted:
			again[hash] = true
		case <-others:
		case <-time.After(30 * time.Second):
			t.Fatal("the triage does not end")
		}
	}

	var counts []int

	for _, torrent := range batch {
		if again[torrent.infoHash] {
			counts = append(counts, len(torrent.metaInfo.Info.Files))
		}
	}

	return counts
}
