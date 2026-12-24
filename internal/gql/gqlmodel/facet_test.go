package gqlmodel

import (
	"testing"

	q "github.com/bitmagnet-io/bitmagnet/internal/database/query"
	"github.com/bitmagnet-io/bitmagnet/internal/gql/gqlmodel/gen"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/stretchr/testify/require"
)

// Somebody can import torrents from a source that is called "null", or give a torrent that tag.
func TestAFacetValueCanBeCalledNull(t *testing.T) {
	t.Parallel()

	items := q.AggregationItems{
		"null": {Label: "null", Count: 1},
		"b":    {Label: "Tracker 9", Count: 2},
		"a":    {Label: "Tracker 10", Count: 3},
	}

	sources, err := torrentSourceAggs(items)
	require.NoError(t, err)
	require.Equal(t, []gen.TorrentSourceAgg{
		{Value: "b", Label: "Tracker 9", Count: 2},
		{Value: "a", Label: "Tracker 10", Count: 3},
		{Value: "null", Label: "null", Count: 1},
	}, sources)

	tags, err := torrentTagAggs(items)
	require.NoError(t, err)
	require.Len(t, tags, 3)
}

func TestWhatIsUnknownIsCountedLast(t *testing.T) {
	t.Parallel()

	movie := model.ContentTypeMovie
	aggs, err := contentTypeAggs(q.AggregationItems{
		"null":  {Label: "Unknown", Count: 1},
		"movie": {Label: "movie", Count: 2},
	})
	require.NoError(t, err)
	require.Equal(t, []gen.ContentTypeAgg{
		{Value: &movie, Label: "movie", Count: 2},
		{Value: nil, Label: "Unknown", Count: 1},
	}, aggs)

	none, err := contentTypeAggs(nil)
	require.NoError(t, err)
	require.Nil(t, none)
}
