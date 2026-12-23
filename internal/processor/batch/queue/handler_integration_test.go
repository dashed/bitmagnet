//go:build integration

package queue

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/processor/batch"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// A known limit, shared with the Rust worker: one process_torrent job left over from an earlier
// batch, such as one that waits for its retry, fails the insert of a whole chunk, so the other
// pages it selected are not queued. known_limit_a_leftover_drops_the_rest in
// docs/dev/rust-rewrite/spec/batch_queue.spock is the same history, and queue_pg.rs runs it with
// the Rust worker.
func TestKnownLimitALeftoverJobDropsTheRestOfABatch(t *testing.T) {
	db, err := gorm.Open(
		postgres.Open(databasetest.New(t, "bitmagnet_batch_handler_test")),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)},
	)
	require.NoError(t, err)

	query := dao.Use(db)
	batches, err := New(Params{
		Dao: lazy.New(func() (*dao.Query, error) { return query, nil }),
	}).Handler.Handler.Get()
	require.NoError(t, err)

	var hashes []string

	for i := 1; i <= 4; i++ {
		hashes = append(hashes, fmt.Sprintf("%040x", i))
		require.NoError(t, db.Exec(
			`INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at)
			VALUES (decode(?, 'hex'), 'a torrent', 42, false, now(), now() - interval '1 day')`,
			hashes[i-1],
		).Error)
	}

	// A request for every torrent: a page is one torrent, a chunk all four.
	request := func(cutoff time.Time) error {
		job, jobErr := batch.NewQueueJob(batch.MessageParams{
			UpdatedBefore: cutoff,
			ChunkSize:     4,
			BatchSize:     1,
		})
		require.NoError(t, jobErr)

		return handler.Exec(context.Background(), batches, job)
	}
	queued := func() (result []string) {
		require.NoError(t, db.Raw(
			`SELECT payload->'InfoHashes'->>0 FROM queue_jobs
			WHERE queue = 'process_torrent' AND status IN ('pending', 'retry') ORDER BY 1`,
		).Scan(&result).Error)

		return
	}

	require.NoError(t, request(time.Now()))
	require.Equal(t, hashes, queued())
	// All of them are processed, but for one that fails and waits for its retry.
	require.NoError(t, db.Exec(
		`UPDATE queue_jobs SET status = CASE WHEN payload->'InfoHashes'->>0 = ?
		THEN 'retry' ELSE 'processed' END::queue_job_status WHERE queue = 'process_torrent'`,
		hashes[2],
	).Error)

	// The queue server runs a failing batch job three times.
	for range 3 {
		require.ErrorContains(t, request(time.Now()), "queue_jobs_fingerprint_idx")
	}
	// The second request named four torrents, and three of them have no job.
	require.Equal(t, hashes[2:3], queued())
}
