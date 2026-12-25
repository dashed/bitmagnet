//go:build integration

package manager

import (
	"context"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// Whoever purges the queue must learn why that failed, and that all jobs are still there.
func TestAPurgeThatWaitsTooLongSaysThatNothingWasDeleted(t *testing.T) {
	ctx := context.Background()
	db := databasetest.Open(t, databasetest.New(t, "purge"))
	m := manager{db: db}

	job, err := model.NewQueueJob("a_queue", "a message")
	require.NoError(t, err)
	require.NoError(t, db.Create(&job).Error)

	jobs := func() (count int64) {
		require.NoError(t, db.Model(&model.QueueJob{}).Count(&count).Error)
		return count
	}
	requests := []PurgeJobsRequest{{}, {Queues: []string{"a_queue"}}}

	running := db.Begin()
	require.NoError(t, running.Exec("SELECT 1 FROM queue_jobs FOR UPDATE").Error)

	for _, request := range requests {
		err = db.Transaction(func(tx *gorm.DB) error {
			return purge(ctx, tx, request, 300*time.Millisecond)
		})
		require.ErrorContains(t, err, "nothing was deleted, because jobs that are running kept the queue busy for 300ms")
		require.Equal(t, int64(1), jobs())
	}

	require.NoError(t, running.Rollback().Error)

	for _, request := range requests {
		require.NoError(t, m.PurgeJobs(ctx, request))
		require.Zero(t, jobs())

		job.ID = ""
		require.NoError(t, db.Create(&job).Error)
	}
}
