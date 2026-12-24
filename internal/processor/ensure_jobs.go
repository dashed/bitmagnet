package processor

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/jackc/pgx/v5/pgtype"
)

// EnsureJobs makes sure that once tx has committed, a job reads the torrents of each of these jobs,
// and returns how many it added. A job that already waits is enough. One that runs is not, since it
// may have read its torrents before. The rule is in PostgreSQL, in ensure_process_torrent_jobs, which
// Go and Rust share.
func EnsureJobs(ctx context.Context, tx *dao.Query, jobs ...model.QueueJob) (int64, error) {
	payloads := make([]string, 0, len(jobs))
	runAfters := make([]time.Time, 0, len(jobs))
	priorities := make([]int32, 0, len(jobs))
	maxRetries := make([]int32, 0, len(jobs))

	for _, job := range jobs {
		if job.Queue != MessageName {
			return 0, fmt.Errorf("a %s job is not a %s job", job.Queue, MessageName)
		}

		if job.Priority < math.MinInt32 || job.Priority > math.MaxInt32 || job.MaxRetries > math.MaxInt32 {
			return 0, fmt.Errorf("priority %d or %d retries are out of range", job.Priority, job.MaxRetries)
		}

		payloads = append(payloads, job.Payload)
		runAfters = append(runAfters, job.RunAfter)
		priorities = append(priorities, int32(job.Priority))
		maxRetries = append(maxRetries, int32(job.MaxRetries))
	}

	var added int64
	err := tx.QueueJob.WithContext(ctx).UnderlyingDB().Raw(
		`SELECT public.ensure_process_torrent_jobs(
			?::text[], ?::timestamptz[], ?::integer[], ?::integer[], ?::timestamptz
		)`,
		array(payloads), array(runAfters), array(priorities), array(maxRetries), time.Now(),
	).Scan(&added).Error

	return added, err
}

// array is a PostgreSQL array. gorm would spread a plain slice over a list of parameters.
func array[T any](elements []T) pgtype.Array[T] {
	return pgtype.Array[T]{
		Elements: elements,
		Dims:     []pgtype.ArrayDimension{{Length: int32(len(elements)), LowerBound: 1}},
		Valid:    true,
	}
}
