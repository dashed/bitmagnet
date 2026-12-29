//go:build integration

package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/app/cmd/reprocesscmd"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/processor/batch"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// batches runs the real handler over a database with older torrents.
type batches struct {
	db      *gorm.DB
	dao     lazy.Lazy[*dao.Query]
	handler handler.Handler
	hashes  []string
}

func newBatches(t *testing.T, database string, count int) batches {
	t.Helper()

	db, err := gorm.Open(
		postgres.Open(databasetest.New(t, database)),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)},
	)
	require.NoError(t, err)

	pool, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })

	query := dao.Use(db)
	result := batches{db: db, dao: lazy.New(func() (*dao.Query, error) { return query, nil })}
	result.handler, err = New(Params{Dao: result.dao}).Handler.Handler.Get()
	require.NoError(t, err)

	for i := 1; i <= count; i++ {
		result.hashes = append(result.hashes, fmt.Sprintf("%040x", i))
		require.NoError(t, db.Exec(
			`INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at)
			VALUES (decode(?, 'hex'), 'a torrent', 42, false, now(), now() - interval '1 day')`,
			result.hashes[i-1],
		).Error)
	}

	return result
}

// request asks for every torrent. A page is one torrent, a chunk all four.
func (b batches) request(t *testing.T, cutoff time.Time) {
	t.Helper()

	job, err := batch.NewQueueJob(batch.MessageParams{
		UpdatedBefore: cutoff,
		ChunkSize:     4,
		BatchSize:     1,
	})
	require.NoError(t, err)
	require.NoError(t, handler.Exec(context.Background(), b.handler, job))
}

// waiting is the torrents of the jobs that wait, without those that a worker has claimed.
func (b batches) waiting(t *testing.T) (hashes []string) {
	t.Helper()
	require.NoError(t, b.db.Raw(
		`SELECT payload->'InfoHashes'->>0 FROM queue_jobs
		WHERE queue = 'process_torrent' AND status IN ('pending', 'retry')
		ORDER BY 1 FOR UPDATE SKIP LOCKED`,
	).Scan(&hashes).Error)

	return hashes
}

func (b batches) count(t *testing.T, condition string) (jobs int64) {
	t.Helper()
	require.NoError(t, b.db.Raw(`SELECT count(*) FROM queue_jobs WHERE `+condition).Scan(&jobs).Error)

	return jobs
}

// What a batch does with the page jobs of an earlier one. The histories are those of
// docs/dev/rust-rewrite/spec/batch_queue.spock, which batch_drive.rs runs with the Rust worker.
func TestABatchThatMeetsActiveJobs(t *testing.T) {
	b := newBatches(t, "bitmagnet_batch_handler_test", 4)

	b.request(t, time.Now())
	require.Equal(t, b.hashes, b.waiting(t))

	var due []string
	require.NoError(t, b.db.Raw(
		`SELECT payload->'InfoHashes'->>0 FROM queue_jobs WHERE queue = 'process_torrent' ORDER BY run_after`,
	).Scan(&due).Error)
	require.Equal(t, b.hashes, due, "in the order of the plan")

	// Two are processed, one has failed and waits for its retry, and a worker has the last one.
	require.NoError(t, b.db.Exec(
		`UPDATE queue_jobs SET status = CASE payload->'InfoHashes'->>0
		WHEN ? THEN 'retry' WHEN ? THEN 'pending' ELSE 'processed' END::queue_job_status
		WHERE queue = 'process_torrent'`,
		b.hashes[2], b.hashes[3],
	).Error)

	worker := b.db.Begin()
	require.NoError(t, worker.Error)

	defer worker.Rollback()

	require.NoError(t, worker.Exec(
		`SELECT FROM queue_jobs WHERE queue = 'process_torrent' AND status = 'pending' FOR UPDATE`,
	).Error)
	require.Equal(t, b.hashes[2:3], b.waiting(t))

	// The next request finds a job for every torrent that starts after it.
	b.request(t, time.Now())
	require.Equal(t, b.hashes, b.waiting(t))
	require.EqualValues(t, 1, b.count(t, `status = 'retry'`), "the job that waits stays as it was")

	// Now a job waits for each of them, so one more request adds none.
	pages := b.count(t, `queue = 'process_torrent'`)

	b.request(t, time.Now())
	require.Equal(t, pages, b.count(t, `queue = 'process_torrent'`))
}

// A batch job that runs again after its insert, because it ended before it was settled.
func TestABatchThatMeetsItsOwnJobs(t *testing.T) {
	b := newBatches(t, "bitmagnet_batch_handler_redo_test", 4)
	cutoff := time.Now()

	for range 2 {
		b.request(t, cutoff)
		require.EqualValues(t, 4, b.count(t, `queue = 'process_torrent'`), "the pages")
		require.EqualValues(t, 1, b.count(t, `queue = 'process_torrent_batch'`), "the next chunk")
	}
}

// The last chunk is often empty, and then the batch ends without another job.
func TestABatchThatFindsNothing(t *testing.T) {
	b := newBatches(t, "bitmagnet_batch_handler_empty_test", 4)

	b.request(t, time.Now().AddDate(0, 0, -2))
	require.Zero(t, b.count(t, `true`))
}

func (b batches) pending(t *testing.T, queue string) model.QueueJob {
	t.Helper()

	var job model.QueueJob
	require.NoError(t, b.db.Select("id", "queue", "status", "priority", "payload").
		Where("queue = ? AND status = 'pending'", queue).Take(&job).Error)
	require.NotEmpty(t, job.ID)

	return job
}

// The CLI and the recorded API requests must give the same work to the classifier.
// The handler runs directly, so the batch itself stays pending.
func TestReprocessPageJobs(t *testing.T) {
	data, err := os.ReadFile("../../../../testdata/parity/queue/reprocess_children.json")
	require.NoError(t, err)

	var children []struct {
		Name     string          `json:"name"`
		Args     []string        `json:"args"`
		Priority int             `json:"priority"`
		Payload  json.RawMessage `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(data, &children))

	require.Len(t, children, 3)

	seen := make(map[string]bool)
	for _, child := range children {
		require.NotEmpty(t, child.Name)
		require.False(t, seen[child.Name], "one request per command")
		seen[child.Name] = true
		require.NotEmpty(t, child.Args)

		t.Run(child.Name, func(t *testing.T) {
			b := newBatches(t, "bitmagnet_reprocess_page", 3)
			require.NoError(t, b.db.Exec(
				`INSERT INTO torrent_contents (info_hash, content_type, created_at, updated_at)
				VALUES (decode(?, 'hex'), 'movie', now(), now()), (decode(?, 'hex'), NULL, now(), now())`,
				b.hashes[0], b.hashes[1],
			).Error)

			command, err := reprocesscmd.New(reprocesscmd.Params{Dao: b.dao, Logger: zap.NewNop().Sugar()})
			require.NoError(t, err)

			var output bytes.Buffer
			app := cli.NewApp()
			app.Commands = []*cli.Command{command.Command}
			app.Writer, app.ErrWriter = &output, io.Discard
			ctx := context.Background()
			before := time.Now()
			require.NoError(t, app.RunContext(ctx, append([]string{"bitmagnet", "reprocess"}, child.Args...)))
			require.Equal(t, "Reprocess queued!\n", output.String())
			require.EqualValues(t, 1, b.count(t, "TRUE"))

			parent := b.pending(t, batch.MessageName)
			var params batch.MessageParams
			require.NoError(t, json.Unmarshal([]byte(parent.Payload), &params))
			require.WithinRange(t, params.UpdatedBefore, before, time.Now())
			require.NoError(t, handler.Exec(ctx, b.handler, parent))
			require.EqualValues(t, 2, b.count(t, "TRUE"))
			require.Equal(t, parent.ID, b.pending(t, batch.MessageName).ID)

			job := b.pending(t, processor.MessageName)
			require.Equal(t, child.Priority, job.Priority, "page priority")
			require.JSONEq(t, string(child.Payload), job.Payload, "page payload")
		})
	}
}

// The command, the saved parent and the batch handler are all real.
// Read the committed page jobs independently in key order.
func TestReprocessPageLimit(t *testing.T) {
	b := newBatches(t, "bitmagnet_batch_pages", 101)
	command, err := reprocesscmd.New(reprocesscmd.Params{Dao: b.dao, Logger: zap.NewNop().Sugar()})
	require.NoError(t, err)
	app := cli.NewApp()
	app.Commands = []*cli.Command{command.Command}
	app.Writer, app.ErrWriter = io.Discard, io.Discard
	ctx := context.Background()
	require.NoError(t, app.RunContext(ctx, []string{"bitmagnet", "reprocess", "--batchSize", "101", "--apisDisabled"}))
	parent := b.pending(t, batch.MessageName)
	var request batch.MessageParams
	require.NoError(t, json.Unmarshal([]byte(parent.Payload), &request))
	require.Equal(t, uint(101), request.BatchSize, "the stored request still asks for 101")
	require.NoError(t, handler.Exec(ctx, b.handler, parent))
	var jobs []model.QueueJob
	require.NoError(t, b.db.Raw(`SELECT priority, payload, run_after FROM queue_jobs
		WHERE queue = 'process_torrent' AND status = 'pending'
		ORDER BY payload->'InfoHashes'->>0`).Scan(&jobs).Error)
	require.EqualValues(t, 3, b.count(t, "TRUE"))
	require.Len(t, jobs, 2)
	for i, hashes := range [][]string{b.hashes[:100], b.hashes[100:]} {
		want, err := json.Marshal(map[string]any{
			"InfoHashes":      hashes,
			"ClassifierFlags": map[string]bool{"apis_enabled": false},
		})
		require.NoError(t, err)
		require.Equal(t, 4, jobs[i].Priority)
		require.JSONEq(t, string(want), jobs[i].Payload)
	}
	require.False(t, jobs[1].RunAfter.Before(jobs[0].RunAfter))
}
