//go:build integration

package server

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// Changing a job's inputs must not spend a retry, even on the last allowed
// attempt. Compare the complete row on a separate connection after settlement.
func TestChangedInputsLeaveTheSameJobWaiting(t *testing.T) {
	t.Parallel()

	const key = "a-prior-try"

	query := newIntegrationQuery(t)
	db := query.QueueJob.UnderlyingDB()
	pool, err := db.DB()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	reader, err := pool.Conn(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	_, err = reader.ExecContext(ctx, `INSERT INTO queue_jobs
	    (id, fingerprint, queue, payload, status, run_after, ran_at, retries, max_retries, error,
	     priority, deadline, archival_duration, created_at)
	    VALUES ($1, 'same-request', 'process_torrent', '{"options":["a","b"]}', 'retry',
	           now()-'2 hours'::interval, now()-'3 hours'::interval, 1, 2, 'earlier error',
	           21, now()+'1 day'::interval, $2, now()-'4 hours'::interval)`, key, model.Duration(48*time.Hour))
	require.NoError(t, err)

	read := func() (string, time.Time) {
		t.Helper()

		var row string
		var due time.Time
		require.NoError(t, reader.QueryRowContext(ctx,
			`SELECT jsonb_agg(to_jsonb(j)-'run_after' ORDER BY id)::text, min(run_after) FROM queue_jobs j`,
		).Scan(&row, &due))

		return row, due
	}
	before, _ := read()

	var calls int
	var observed time.Time
	run := func(ctx context.Context, job model.QueueJob) error {
		calls++
		if job.ID != key || job.Retries != 2 {
			return fmt.Errorf("unexpected attempt on %s at retry %d", job.ID, job.Retries)
		}

		var held bool
		if err := reader.QueryRowContext(ctx,
			`SELECT NOT EXISTS(SELECT 1 FROM queue_jobs WHERE id=$1 FOR UPDATE SKIP LOCKED)`, key,
		).Scan(&held); err != nil {
			return err
		}
		if !held {
			return errors.New("claim missing inside handler")
		}

		if calls == 1 {
			observed = time.Now()

			return handler.ErrInputsChanged
		}

		return nil
	}

	s := server{query: query, jobsClaimed: newJobsClaimedTotal(), logger: zap.NewNop().Sugar()}
	h := s.newServerHandler(handler.New("process_torrent", run), nil)
	id, processed, err := h.handleJob(ctx)
	returned := time.Now()
	require.NoError(t, err)
	require.Equal(t, key, id)
	require.False(t, processed)
	require.Equal(t, 1, calls)

	after, due := read()
	require.JSONEq(t, before, after, "a change must leave the entire request and retry history intact")
	require.False(t, due.Before(observed.Add(5*time.Second).Truncate(time.Microsecond)))
	require.False(t, due.After(returned.Add(5*time.Second+time.Microsecond)))
	require.True(t, time.Now().Before(due), "the job must still be waiting at the next poll")
	id, processed, err = h.handleJob(ctx)
	require.NoError(t, err)
	require.Empty(t, id)
	require.False(t, processed)
	require.Equal(t, 1, calls)

	_, err = reader.ExecContext(ctx, "UPDATE queue_jobs SET run_after = now() - interval '1 minute' WHERE id = $1", key)
	require.NoError(t, err)
	id, processed, err = h.handleJob(ctx)
	require.NoError(t, err)
	require.Equal(t, key, id)
	require.True(t, processed)
	require.Equal(t, 2, calls)

	var finished bool
	require.NoError(t, reader.QueryRowContext(ctx, `SELECT count(*)=1 AND bool_and(
	    id=$1 AND status='processed' AND retries=2 AND error='earlier error' AND ran_at>=run_after
	) FROM queue_jobs`, key).Scan(&finished))
	require.True(t, finished)
}

func TestAnErrorAboutChangedInputsStillFails(t *testing.T) {
	t.Parallel()

	query := newIntegrationQuery(t)
	db := query.QueueJob.UnderlyingDB()
	s := server{query: query, jobsClaimed: newJobsClaimedTotal(), logger: zap.NewNop().Sugar()}
	cases := []error{
		errors.New(handler.ErrInputsChanged.Error()),
		fmt.Errorf("could not roll back: %w", handler.ErrInputsChanged),
		errors.Join(handler.ErrInputsChanged, errors.New("transaction failed")),
	}
	for i, failure := range cases {
		key := fmt.Sprintf("failed-%d", i)
		require.NoError(t, db.Exec(`INSERT INTO queue_jobs
		    (id, fingerprint, queue, payload, run_after, archival_duration, created_at)
		    VALUES (?, ?, 'process_torrent', '{}', now()-interval '1 minute', ?, now())`,
			key, key, model.Duration(24*time.Hour)).Error)
		h := s.newServerHandler(handler.New("process_torrent", func(context.Context, model.QueueJob) error {
			return failure
		}), nil)
		id, processed, err := h.handleJob(context.Background())
		require.NoError(t, err)
		require.Equal(t, key, id)
		require.False(t, processed)

		var failed bool
		require.NoError(t, db.Raw(`SELECT status='failed' AND ran_at IS NOT NULL AND error LIKE '%job inputs changed%'
			FROM queue_jobs WHERE id=?`, key).Row().Scan(&failed))
		require.True(t, failed, "ordinary error at case %d was treated as a change", i)
	}
}
