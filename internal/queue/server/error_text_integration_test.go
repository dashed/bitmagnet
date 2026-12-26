//go:build integration

package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestTheErrorOfAJobIsSavedAndLoggedWithoutTheQueriesOfItsURLs(t *testing.T) {
	t.Parallel()

	query := openDriveQuery(t, databasetest.New(t, "bitmagnet_error_text"))
	db := query.QueueJob.UnderlyingDB()
	now := time.Now()

	require.NoError(t, db.Exec(
		`INSERT INTO queue_jobs
		 (id, fingerprint, queue, status, payload, max_retries, run_after, archival_duration, created_at)
		 VALUES ('retried', 'retried', 'test', ?, '{}', 1, ?, ?, ?), ('failed', 'failed', 'test', ?, '{}', 0, ?, ?, ?)`,
		model.QueueJobStatusPending, now.Add(-time.Second), model.Duration(time.Hour), now,
		model.QueueJobStatusPending, now.Add(-time.Second), model.Duration(time.Hour), now,
	).Error)

	core, logged := observer.New(zap.ErrorLevel)
	srv := server{query: query, jobsClaimed: newJobsClaimedTotal(), logger: zap.New(core).Sugar()}
	h := srv.newServerHandler(handler.New("test", func(context.Context, model.QueueJob) error {
		return errors.New(`Get "https://a.b/c?x=1&y=SECRET": timeout`)
	}), nil)

	for range 2 {
		_, processed, err := h.handleJob(context.Background())
		require.NoError(t, err)
		require.False(t, processed)
	}

	const shown = `job failed to process: Get "https://a.b/c?…": timeout`

	var jobs []struct{ ID, Status, Error string }

	require.NoError(t, db.Raw("SELECT id, status, error FROM queue_jobs ORDER BY id").Scan(&jobs).Error)
	require.Equal(t, []struct{ ID, Status, Error string }{
		{"failed", "failed", shown},
		{"retried", "retry", shown},
	}, jobs)

	require.Equal(t, 2, logged.Len())

	for _, entry := range logged.All() {
		require.Equal(t, shown, entry.ContextMap()["error"])
	}
}
