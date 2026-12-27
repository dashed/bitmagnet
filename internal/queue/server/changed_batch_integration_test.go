//go:build integration

package server_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/classifier"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
)

// The handler runs directly, so the only job it can create is for the missing hash.
func TestAChangedSaveWaitsToQueueTheFailedSubset(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	dsn := databasetest.New(t, "bitmagnet_changed_subset")
	db, err := databasetest.Open(t, dsn).DB()
	require.NoError(t, err)

	present, missing := protocol.ID{1}, protocol.ID{2}
	_, err = db.ExecContext(ctx, `
        INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at)
        VALUES ($1, 'Synthetic Story 1999 1080p BluRay x264.mkv', 4000000000, false, 'single', now(), now())`, present.Bytes())
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
        INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
        VALUES ('dht', $1, now(), now())`, present.Bytes())
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
        INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at)
        VALUES ($1, 'movie', now(), now())`, present.Bytes())
	require.NoError(t, err)

	// The title request arrives after the read and before the save. Change the
	// input only on the first attempt, then leave it stable for the next one.
	changed := make(chan error, 1)
	var once sync.Once
	handle := newProcessTorrent(ctx, t, dsn, func() {
		once.Do(func() {
			_, updateErr := db.ExecContext(ctx, `
                UPDATE torrent_hints SET content_type = 'tv_show', updated_at = now()
                WHERE info_hash = $1 AND content_type = 'movie'`, present.Bytes())
			changed <- updateErr
		})
	}).Handler

	params := processor.MessageParams{
		InfoHashes:         []protocol.ID{present, missing},
		ClassifyMode:       processor.ClassifyModeRematch,
		ClassifierWorkflow: classifier.NewDefaultConfig().Workflow,
		ClassifierFlags:    classifier.Flags{"local_search_enabled": false},
	}
	job, err := processor.NewQueueJob(params)
	require.NoError(t, err)
	first := handle(ctx, job)
	select {
	case updateErr := <-changed:
		require.NoError(t, updateErr)
	default:
		t.Fatal("the worker never reached the title search")
	}

	params.InfoHashes = []protocol.ID{missing}
	child, err := processor.NewQueueJob(params)
	require.NoError(t, err)
	var trace bytes.Buffer
	record := func(stale bool, fault string, result error) batchEffects {
		t.Helper()
		view := batchEffects{Stale: stale, Fault: fault}
		require.NoError(t, view.observe(ctx, db, present, child, result))
		require.NoError(t, json.NewEncoder(&trace).Encode(view))

		return view
	}

	old := record(true, "none", first)
	require.Zero(t, old.Jobs, "a changed save queued the failed subset")
	require.Zero(t, old.Saved, "a changed save wrote an association")
	require.Zero(t, old.Tags)
	require.Same(t, handler.ErrInputsChanged, first)

	// With current inputs, failure of either write must leave neither behind.
	for _, table := range []string{"queue_jobs", "torrent_contents"} {
		refusal := "reject_" + table
		_, err = db.ExecContext(ctx, "ALTER TABLE "+table+" ADD CONSTRAINT "+refusal+" CHECK (false)")
		require.NoError(t, err)
		result := handle(ctx, job)
		require.ErrorContains(t, result, refusal)
		failed := record(false, table, result)
		require.Zero(t, failed.Jobs, "an unsuccessful save committed its child")
		require.Zero(t, failed.Saved, "a refused child committed its save")
		require.Zero(t, failed.Tags)
		_, err = db.ExecContext(ctx, "ALTER TABLE "+table+" DROP CONSTRAINT "+refusal)
		require.NoError(t, err)
	}

	result := handle(ctx, job)
	require.NoError(t, result)
	ok := record(false, "none", result)
	require.Equal(t, 1, ok.Saved)
	require.True(t, ok.Current, "the fresh answer was not saved")
	require.Equal(t, 1, ok.Jobs, "the failed subset needs one job")
	require.True(t, ok.Subset, "the child must keep the options and only the missing hash")
	require.Zero(t, ok.Tags)
	if dir := os.Getenv("SPOCK_TRACE_DIR"); dir != "" {
		require.NoError(t, os.MkdirAll(dir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "changed_batch.jsonl"), trace.Bytes(), 0o600))
	}
}

type batchEffects struct {
	Stale   bool   `json:"stale"`
	Fault   string `json:"fault"`
	Outcome string `json:"outcome"`
	Saved   int    `json:"saved"`
	Jobs    int    `json:"jobs"`
	Tags    int    `json:"tags"`
	Current bool   `json:"current"`
	Subset  bool   `json:"subset"`
}

// Read all the effects in one statement from the observer's connection. A
// classified title may fail or be deferred for a newer hint. Only the exact
// queue marker can represent that second result.
func (v *batchEffects) observe(
	ctx context.Context, db *sql.DB, present protocol.ID, child model.QueueJob, result error,
) error {
	switch {
	case result == nil:
		v.Outcome = "success"
	case handler.ShouldDefer(result):
		v.Outcome = "deferred"
	default:
		v.Outcome = "ordinary"
	}
	var correctHint bool
	err := db.QueryRowContext(ctx, `
        SELECT EXISTS (SELECT FROM torrent_hints WHERE info_hash=$1 AND content_type='tv_show'),
               (SELECT count(*) FROM torrent_contents), (SELECT count(*) FROM queue_jobs),
               (SELECT count(*) FROM torrent_tags),
               EXISTS (SELECT FROM torrent_contents WHERE info_hash = $1 AND content_type = 'tv_show'),
               EXISTS (SELECT FROM queue_jobs WHERE queue = $2 AND status = 'pending' AND retries = 0
                   AND payload = $3::jsonb AND fingerprint = $4 AND max_retries = $5 AND priority=0
                   AND ran_at IS NULL AND run_after <= clock_timestamp())`,
		present.Bytes(), child.Queue, child.Payload, child.Fingerprint, child.MaxRetries,
	).Scan(&correctHint, &v.Saved, &v.Jobs, &v.Tags, &v.Current, &v.Subset)
	if err != nil {
		return err
	}
	if !correctHint {
		return errors.New("missing TV hint at the end of the classification")
	}

	return nil
}
