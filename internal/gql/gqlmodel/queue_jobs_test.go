package gqlmodel

import (
	"testing"

	q "github.com/bitmagnet-io/bitmagnet/internal/database/query"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/stretchr/testify/require"
)

func TestTheErrorOfAJobHasNoQueriesOfURLs(t *testing.T) {
	t.Parallel()

	result, err := transformQueueJobsQueryResult(q.GenericResult[model.QueueJob]{
		Items: []model.QueueJob{
			{ID: "a", Error: model.NewNullString(`Get "https://a.b/c?x=1&y=SECRET": timeout`)},
			{ID: "b"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, []model.QueueJob{
		{ID: "a", Error: model.NewNullString(`Get "https://a.b/c?…": timeout`)},
		{ID: "b"},
	}, result.Items)
}
