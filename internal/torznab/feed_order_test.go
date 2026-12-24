//go:build integration

package torznab_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/parity"
	"github.com/bitmagnet-io/bitmagnet/internal/torznab"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestFeedShowsEveryTorrentOnce reads a feed page by page, as an indexer does, while one torrent
// changes in a way that the feed doesn't show. All torrents have the same date.
func TestFeedShowsEveryTorrentOnce(t *testing.T) {
	const pageSize = 2

	db := setupV2TestDB(t, true)
	engine := newTorznabEngine(t, db, torznab.Config{
		Profiles: []torznab.Profile{{ID: "dated", DisableOrderByRelevance: true}},
	})
	seedTorznabFixtures(t, db)
	require.NoError(t, db.Exec(`UPDATE torrent_contents SET published_at = ?`,
		time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)).Error)

	for name, feed := range map[string]string{
		"newest first":       "/torznab/?t=search",
		"categories":         "/torznab/?t=search&cat=2000,5000",
		"text, by relevance": "/torznab/?t=search&q=1080p",
		"text, newest first": "/torznab/dated?t=search&q=1080p",
	} {
		t.Run(name, func(t *testing.T) {
			page := func(limit, offset int) []string {
				return readFeed(t, engine, fmt.Sprintf("%s&limit=%d&offset=%d", feed, limit, offset))
			}
			all := page(100, 0)
			require.Greater(t, len(all), pageSize)

			var paged []string

			for offset := 0; offset < len(all); offset += pageSize {
				paged = append(paged, page(pageSize, offset)...)

				touchTorrent(t, db, paged[0])
			}

			require.ElementsMatch(t, all, paged)
		})
	}
}

// touchTorrent changes a row. PostgreSQL then keeps it in another place, and finds it there.
func touchTorrent(t *testing.T, db *gorm.DB, infoHash string) {
	t.Helper()

	result := db.Exec(`UPDATE torrent_contents SET updated_at = now()
		WHERE info_hash = decode(?, 'hex')`, infoHash)
	require.NoError(t, result.Error)
	require.EqualValues(t, 1, result.RowsAffected)
}

func readFeed(t *testing.T, engine http.Handler, path string) []string {
	t.Helper()

	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, path, nil)
	require.NoError(t, err)

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())

	infoHashes, err := parity.ExtractInfohashes(response.Body.Bytes())
	require.NoError(t, err)

	return infoHashes
}
