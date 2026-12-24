//go:build integration

package search

import (
	"context"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/database/query"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/require"
)

// PostgreSQL keeps microseconds, and a period ends a nanosecond before the next one. If that were
// rounded on its way there, a torrent that is published when a period starts would be in both.
func TestPeriodsMeetInPostgreSQL(t *testing.T) {
	db := databasetest.Open(t, databasetest.New(t, "time_frames"))

	originalTimeNow := timeNow

	timeNow = func() time.Time {
		return time.Date(2023, 3, 15, 10, 30, 0, 0, time.UTC)
	}

	defer func() { timeNow = originalTimeNow }()

	for i, period := range []struct {
		last, this string
		start      time.Time
	}{
		{"yesterday", "today", time.Date(2023, 3, 15, 0, 0, 0, 0, time.UTC)},
		{"last week", "this week", time.Date(2023, 3, 13, 0, 0, 0, 0, time.UTC)},
		{"last month", "this month", time.Date(2023, 3, 1, 0, 0, 0, 0, time.UTC)},
		{"last year", "this year", time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)},
	} {
		t.Run(period.this, func(t *testing.T) {
			before, at, after := protocol.ID{byte(i), 1}, protocol.ID{byte(i), 2}, protocol.ID{byte(i), 3}

			for infoHash, publishedAt := range map[protocol.ID]time.Time{
				before: period.start.Add(-time.Microsecond),
				at:     period.start,
				after:  period.start.Add(time.Microsecond),
			} {
				require.NoError(t, db.Exec(`INSERT INTO torrents
					(info_hash, name, size, private, files_status, created_at, updated_at)
					VALUES (?, 'a', 1, false, 'single', now(), now())`, infoHash).Error)
				require.NoError(t, db.Exec(`INSERT INTO torrent_contents
					(info_hash, languages, size, tsv, published_at, created_at, updated_at)
					VALUES (?, '[]', 1, '', ?, now(), now())`, infoHash, publishedAt).Error)
			}

			found := func(timeFrame string) []protocol.ID {
				result, err := search{q: dao.Use(db)}.TorrentContent(
					context.Background(),
					TorrentContentDefaultOption(),
					query.Where(
						TorrentContentPublishedAtCriteria(timeFrame),
						TorrentContentInfoHashCriteria(before, at, after),
					),
				)
				require.NoError(t, err)

				infoHashes := make([]protocol.ID, 0, len(result.Items))
				for _, item := range result.Items {
					infoHashes = append(infoHashes, item.InfoHash)
				}

				return infoHashes
			}

			require.ElementsMatch(t, []protocol.ID{before}, found(period.last))
			require.ElementsMatch(t, []protocol.ID{at, after}, found(period.this))
		})
	}
}
