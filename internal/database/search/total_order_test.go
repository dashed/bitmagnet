package search

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/database/query"
	"github.com/stretchr/testify/require"
)

// Two torrents can be equal in everything that a client can sort by, and a page may end between them.
func TestEveryTorrentContentOrderEndsWithTheID(t *testing.T) {
	t.Parallel()

	orders := map[string][]query.Option{"default DESC": {TorrentContentDefaultOption()}}

	for _, name := range TorrentContentOrderByNames() {
		orderBy, err := ParseTorrentContentOrderBy(name)
		require.NoError(t, err)

		for direction, suffix := range map[OrderDirection]string{
			OrderDirectionAscending:  "",
			OrderDirectionDescending: " DESC",
		} {
			orders[name+suffix] = []query.Option{
				TorrentContentDefaultOption(), query.OrderBy(orderBy.Clauses(direction)...),
			}
		}
	}

	last := regexp.MustCompile(
		`"torrent_contents"\."id" AS (_order_\d+) FROM .* ORDER BY .*,"(_order_\d+)"( DESC)? LIMIT`)

	for name, options := range orders {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			q, statements := recordingDaoQuery(t, 1)
			_, err := search{q: q}.TorrentContent(context.Background(), options...)
			require.NoError(t, err)
			require.Len(t, statements(), 1)

			match := last.FindStringSubmatch(statements()[0])
			require.NotNil(t, match, statements()[0])
			require.Equal(t, match[1], match[2])
			require.Equal(t, strings.HasSuffix(name, " DESC"), match[3] != "")
		})
	}
}
