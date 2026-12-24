//go:build integration

package queue

import (
	"context"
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

// A known limit, shared with the Rust worker: a batch from the beginning has the cursor 00…00, and
// starts after it. A cursor that included its own hash would read the last torrent of each chunk
// twice, and the message has no other way to say where it starts. So the importer takes no torrent
// with that hash.
func TestKnownLimitABatchLeavesOutTheHashOfZeros(t *testing.T) {
	db, err := gorm.Open(
		postgres.Open(databasetest.New(t, "bitmagnet_batch_zero_hash_test")),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)},
	)
	require.NoError(t, err)

	query := dao.Use(db)
	batches, err := New(Params{
		Dao: lazy.New(func() (*dao.Query, error) { return query, nil }),
	}).Handler.Handler.Get()
	require.NoError(t, err)

	require.NoError(t, db.Exec(
		`INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at)
		SELECT decode(lpad(to_hex(n), 40, '0'), 'hex'), 'a torrent', 42, false, now(), now() - interval '1 day'
		FROM generate_series(0, 1) AS n`,
	).Error)

	job, err := batch.NewQueueJob(batch.MessageParams{UpdatedBefore: time.Now()})
	require.NoError(t, err)
	require.NoError(t, handler.Exec(context.Background(), batches, job))

	var queued []string

	require.NoError(t, db.Raw(
		`SELECT jsonb_array_elements_text(payload->'InfoHashes') FROM queue_jobs WHERE queue = 'process_torrent'`,
	).Scan(&queued).Error)
	require.Equal(t, []string{"0000000000000000000000000000000000000001"}, queued)
}
