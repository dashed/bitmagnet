package manager

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
)

// purgeTime is how long a purge may take, and that is mostly to wait for jobs that are running. It is shorter than the
// limit that the pool has for an answer. So PostgreSQL ends the purge, and then it is certain that nothing was deleted.
const purgeTime = 9 * time.Minute

func (m manager) PurgeJobs(ctx context.Context, req PurgeJobsRequest) error {
	return m.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return purge(ctx, tx, req, purgeTime)
	})
}

// purge changes the time limit for the rest of the transaction, too.
func purge(ctx context.Context, tx *gorm.DB, req PurgeJobsRequest, within time.Duration) error {
	limit := fmt.Sprintf("SET LOCAL statement_timeout = %d", within.Milliseconds())
	if err := tx.WithContext(ctx).Exec(limit).Error; err != nil {
		return err
	}

	err := deleteJobs(ctx, tx, req)

	var refused *pgconn.PgError
	if errors.As(err, &refused) && refused.Code == queryCanceled {
		return fmt.Errorf("nothing was deleted, because jobs that are running kept the queue busy for %s, "+
			"please try again later: %w", within, err)
	}

	return err
}

// queryCanceled is what PostgreSQL says about a statement that has used up its time.
const queryCanceled = "57014"

func deleteJobs(ctx context.Context, tx *gorm.DB, req PurgeJobsRequest) error {
	if len(req.Queues) == 0 && len(req.Statuses) == 0 {
		return tx.WithContext(ctx).Exec("TRUNCATE TABLE queue_jobs").Error
	}

	d := dao.Use(tx)

	q := d.QueueJob.WithContext(ctx)
	if len(req.Queues) > 0 {
		q = q.Where(d.QueueJob.Queue.In(req.Queues...))
	}

	if len(req.Statuses) > 0 {
		statuses := make([]string, len(req.Statuses))
		for i, s := range req.Statuses {
			statuses[i] = string(s)
		}

		q = q.Where(d.QueueJob.Status.In(statuses...))
	}

	_, err := q.Delete()

	return err
}
