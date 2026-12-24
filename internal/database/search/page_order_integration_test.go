//go:build integration

package search

import (
	"context"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/database/query"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestPagesShowEveryJobAndFileOnce reads jobs and files page by page, as the web UI does, while one
// row changes in a way that the order doesn't show. All rows are equal in what they are sorted by.
func TestPagesShowEveryJobAndFileOnce(t *testing.T) {
	const pageSize = 2

	db := databasetest.Open(t, databasetest.New(t, "page_order"))
	seedEqualJobsAndFiles(t, db)

	searcher := search{q: dao.Use(db)}

	jobs := func(order QueueJobsOrderBy, direction OrderDirection, limit, offset int) []string {
		result, err := searcher.QueueJobs(context.Background(),
			query.OrderBy(order.Clauses(direction)...), query.Limit(uint(limit)), query.Offset(uint(offset)))
		require.NoError(t, err)

		var keys []string
		for _, job := range result.Items {
			keys = append(keys, job.ID)
		}

		return keys
	}
	files := func(order TorrentFilesOrderBy, direction OrderDirection, limit, offset int) []string {
		result, err := searcher.TorrentFiles(context.Background(),
			query.OrderBy(order.Clauses(direction)...), query.Limit(uint(limit)), query.Offset(uint(offset)))
		require.NoError(t, err)

		var keys []string
		for _, file := range result.Items {
			keys = append(keys, file.InfoHash.String()+"/"+file.Path)
		}

		return keys
	}

	const (
		touchJob  = `UPDATE queue_jobs SET retries = retries + 1 WHERE id = ?`
		touchFile = `UPDATE torrent_files SET updated_at = now()
			WHERE encode(info_hash, 'hex') || '/' || path = ?`
	)

	type list struct {
		page  func(direction OrderDirection, limit, offset int) []string
		touch string
	}

	lists := map[string]list{}

	for _, name := range QueueJobsOrderByNames() {
		order, err := ParseQueueJobsOrderBy(name)
		require.NoError(t, err)

		lists["jobs by "+name] = list{
			touch: touchJob,
			page: func(direction OrderDirection, limit, offset int) []string {
				return jobs(order, direction, limit, offset)
			},
		}
	}

	for _, name := range TorrentFilesOrderByNames() {
		order, err := ParseTorrentFilesOrderBy(name)
		require.NoError(t, err)

		lists["files by "+name] = list{
			touch: touchFile,
			page: func(direction OrderDirection, limit, offset int) []string {
				return files(order, direction, limit, offset)
			},
		}
	}

	for name, list := range lists {
		for _, direction := range []OrderDirection{OrderDirectionAscending, OrderDirectionDescending} {
			t.Run(name+" "+string(direction), func(t *testing.T) {
				all := list.page(direction, 100, 0)
				require.Greater(t, len(all), 2*pageSize)

				var paged []string

				for offset := 0; offset < len(all); offset += pageSize {
					paged = append(paged, list.page(direction, pageSize, offset)...)

					touched := db.Exec(list.touch, paged[0])
					require.NoError(t, touched.Error)
					require.EqualValues(t, 1, touched.RowsAffected)
				}

				require.ElementsMatch(t, all, paged)
			})
		}
	}
}

// seedEqualJobsAndFiles gives every torrent one file, so that the files are equal in all their orders.
func seedEqualJobsAndFiles(t *testing.T, db *gorm.DB) {
	t.Helper()

	for _, statement := range []string{
		`INSERT INTO queue_jobs (fingerprint, queue, payload, run_after, archival_duration, created_at)
			SELECT number::text, 'process_torrent', '{}', now(), '24:00:00', now()
			FROM generate_series(1, 7) AS number`,
		`INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at)
			SELECT decode(repeat('0' || number, 20), 'hex'), 'torrent', 1, false, now(), now()
			FROM generate_series(1, 7) AS number`,
		`INSERT INTO torrent_files (info_hash, index, path, size, created_at, updated_at)
			SELECT info_hash, 0, 'file.mkv', 1, now(), now() FROM torrents`,
	} {
		require.NoError(t, db.Exec(statement).Error)
	}
}
