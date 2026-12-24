package adapter

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/query"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/torznab"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type searchOptions struct {
	search.Search
	options []query.Option
}

func (s *searchOptions) TorrentContent(
	_ context.Context,
	options ...query.Option,
) (search.TorrentContentResult, error) {
	s.options = options

	return search.TorrentContentResult{}, nil
}

// An indexer reads the feed page by page. Without an order, a page says nothing about the next one.
func TestEverySearchNamesAnOrder(t *testing.T) {
	t.Parallel()

	conn, _, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	db, err := gorm.Open(postgres.New(postgres.Config{Conn: conn}), &gorm.Config{})
	require.NoError(t, err)

	for _, function := range []string{
		torznab.FunctionSearch,
		torznab.FunctionMovie,
		torznab.FunctionTV,
		torznab.FunctionMusic,
		torznab.FunctionBook,
	} {
		for _, text := range []string{"", "ubuntu"} {
			for _, profile := range []torznab.Profile{{}, {DisableOrderByRelevance: true}} {
				asked := &searchOptions{}
				_, err := New(asked).Search(context.Background(), torznab.SearchRequest{
					Type: function, Query: text, Profile: profile,
				})
				require.NoError(t, err)

				resolved, err := query.ResolveOptions(dao.Use(db), asked.options...)
				require.NoError(t, err)
				require.NotEmpty(t, resolved.OrderBy, "t=%s q=%q %+v", function, text, profile)
			}
		}
	}
}
