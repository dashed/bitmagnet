//go:build integration

package server_test

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/classifier"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
)

// TestChangedBatchOracle takes generated cases from the job parity campaign.
// Each case has a fresh handler and an independent connection for observations.
func TestChangedBatchOracle(t *testing.T) {
	if os.Getenv("BITMAGNET_CHANGED_BATCH") != "1" {
		t.Skip("run by the changed batch campaign")
	}

	dsn := databasetest.New(t, "bitmagnet_batch_cases")
	db, err := databasetest.Open(t, dsn).DB()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	present := protocol.ID{1}
	_, err = db.ExecContext(ctx, `
        INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at)
        VALUES ($1, 'Synthetic Story 1999 1080p BluRay x264.mkv', 4000000000, false, 'single', now(), now())`, present.Bytes())
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
        INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
        VALUES ('dht', $1, now(), now())`, present.Bytes())
	require.NoError(t, err)

	scanner := bufio.NewScanner(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	count := 0
	for scanner.Scan() {
		var inputs []int
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &inputs))
		canonical, marshalErr := json.Marshal(inputs)
		require.NoError(t, marshalErr)
		require.Equal(t, string(canonical), scanner.Text(), "expected four integer choices")
		require.Len(t, inputs, 4)
		var v batchEffects
		if !t.Run("batch", func(t *testing.T) {
			v = classifyBatch(ctx, t, db, dsn, present, inputs)
		}) {
			return
		}
		require.NoError(t, out.Encode(v))
		count++
	}
	require.NoError(t, scanner.Err())
	require.Positive(t, count)
}

func classifyBatch(
	ctx context.Context, t *testing.T, db *sql.DB, dsn string, present protocol.ID, inputs []int,
) batchEffects {
	t.Helper()
	change, failure, order, support := inputs[0], inputs[1], inputs[2], inputs[3]
	for i, limit := range []int{2, 2, 3, 3} {
		require.GreaterOrEqual(t, inputs[i], 0)
		require.LessOrEqual(t, inputs[i], limit)
	}

	_, err := db.ExecContext(ctx, `
        DELETE FROM queue_jobs;
        DELETE FROM torrent_contents;
        DELETE FROM torrent_tags;
        DELETE FROM torrent_hints`)
	require.NoError(t, err)
	var empty bool
	require.NoError(t, db.QueryRowContext(ctx, `
        SELECT NOT EXISTS (SELECT FROM queue_jobs) AND NOT EXISTS (SELECT FROM torrent_contents)
           AND NOT EXISTS (SELECT FROM torrent_tags) AND NOT EXISTS (SELECT FROM torrent_hints)`).Scan(&empty))
	require.True(t, empty)

	hint := "tv_show"
	if change == 1 {
		hint = "movie"
	}
	var before string
	err = db.QueryRowContext(ctx, `
        INSERT INTO torrent_hints(info_hash,content_type,created_at,updated_at)
        VALUES ($1,$2,now(),now()) RETURNING xmin::text`, present.Bytes(), hint).Scan(&before)
	require.NoError(t, err)
	fault := []string{"none", "queue_jobs", "torrent_contents"}[failure]
	refusal := "reject_" + fault
	if failure != 0 {
		_, err = db.ExecContext(ctx, "ALTER TABLE "+fault+" ADD CONSTRAINT "+refusal+" CHECK (false)")
		require.NoError(t, err)
	}

	// Rewriting the same TV hint is still a new version. The UPDATE
	// must finish before the local title service sends the first reply.
	var once sync.Once
	changed := make(chan error, 1)
	handle := newProcessTorrent(ctx, t, dsn, func() {
		once.Do(func() {
			if change == 0 {
				changed <- nil
				return
			}
			var updated []byte
			updateErr := db.QueryRowContext(ctx, `
                UPDATE torrent_hints SET content_type='tv_show',updated_at=now()
                WHERE info_hash=$1 RETURNING info_hash`, present.Bytes()).Scan(&updated)
			changed <- updateErr
		})
	}).Handler
	a, b := protocol.ID{2}, protocol.ID{3}
	missing := [][]protocol.ID{{a}, {a, b}, {b, a}, {b, a, b}}[support]
	ids := make([]protocol.ID, 0, len(missing)+2)
	if order != 1 {
		ids = append(ids, present)
	}
	for i, h := range missing {
		ids = append(ids, h)
		if i == 0 && order == 2 {
			ids = append(ids, present)
		}
	}
	if order == 1 || order == 3 {
		ids = append(ids, present)
	}
	params := processor.MessageParams{
		InfoHashes: ids, ClassifyMode: processor.ClassifyModeRematch,
		ClassifierWorkflow: classifier.NewDefaultConfig().Workflow,
		ClassifierFlags:    classifier.Flags{"local_search_enabled": false},
	}
	job, err := processor.NewQueueJob(params)
	require.NoError(t, err)
	params.InfoHashes = missing
	child, err := processor.NewQueueJob(params)
	require.NoError(t, err)
	result := handle(ctx, job)
	select {
	case updateErr := <-changed:
		require.NoError(t, updateErr)
	default:
		t.Fatal("the generated request never reached title search")
	}
	if result != nil && !handler.ShouldDefer(result) && change == 0 && failure != 0 {
		require.ErrorContains(t, result, refusal)
	}
	var after string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT xmin::text FROM torrent_hints WHERE info_hash=$1", present.Bytes()).Scan(&after))
	require.Equal(t, change != 0, before != after)
	v := batchEffects{Stale: before != after, Fault: fault}
	require.NoError(t, v.observe(ctx, db, present, child, result))
	if failure != 0 {
		_, err = db.ExecContext(ctx, "ALTER TABLE "+fault+" DROP CONSTRAINT "+refusal)
		require.NoError(t, err)
	}

	return v
}
