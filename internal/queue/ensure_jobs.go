package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
)

const processTorrent = "process_torrent"

// EnsureJobsAfterCommit makes sure that once tx has committed, a job reads the torrents of each of
// these process_torrent jobs. Whoever changes a torrent calls it in the same transaction.
//
// The queue takes no second active job with the same torrents, and an insert that is refused fails the
// transaction. So this holds a job that waits until the commit, and adds a copy beside one that runs.
// The rule is a function in PostgreSQL (migration 38), which the Rust programs call too.
func EnsureJobsAfterCommit(ctx context.Context, tx *dao.Query, jobs ...model.QueueJob) error {
	payloads := make([]string, 0, len(jobs))
	runAfters := make([]time.Time, 0, len(jobs))
	priorities := make([]int, 0, len(jobs))
	maxRetries := make([]uint, 0, len(jobs))

	for _, job := range jobs {
		if job.Queue != processTorrent {
			return fmt.Errorf("a job of the queue %q instead of %q", job.Queue, processTorrent)
		}

		payloads = append(payloads, job.Payload)
		runAfters = append(runAfters, job.RunAfter)
		priorities = append(priorities, job.Priority)
		maxRetries = append(maxRetries, job.MaxRetries)
	}

	// Not through gorm, which makes a list of parameters out of each slice.
	_, err := tx.QueueJob.UnderlyingDB().Statement.ConnPool.ExecContext(
		ctx,
		`SELECT public.ensure_process_torrent_jobs(
			$1::text[], $2::timestamptz[], $3::integer[], $4::integer[], $5::timestamptz
		)`,
		payloads, runAfters, priorities, maxRetries, time.Now(),
	)

	return err
}
