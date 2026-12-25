//go:build integration

package queuemetrics

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/stretchr/testify/require"
)

// job is one of the rows: each queue, status and time is there with every other.
type job struct {
	queue   string
	status  model.QueueJobStatus
	created time.Time
	// ran is zero if the job has not run.
	ran time.Time
}

// matches says in plain Go what the request asks for.
func (j job) matches(req Request) bool {
	if req.Queues != nil && !slices.Contains(req.Queues, j.queue) {
		return false
	}

	if req.Statuses != nil && !slices.Contains(req.Statuses, j.status) {
		return false
	}

	if req.StartTime.IsZero() && req.EndTime.IsZero() {
		return true
	}

	at := j.ran
	if j.status == model.QueueJobStatusPending {
		at = j.created
	}

	return !at.IsZero() &&
		(req.StartTime.IsZero() || !at.Before(req.StartTime)) &&
		(req.EndTime.IsZero() || !at.After(req.EndTime))
}

// A job is counted only if it matches every part of a request. Once a start or an end let in all jobs
// that are not pending, whatever else was asked for.
func TestEachFilterHoldsBesideTheOthers(t *testing.T) {
	db := databasetest.Open(t, databasetest.New(t, "queuemetrics"))

	start := time.Date(2024, 1, 1, 0, 20, 0, 0, time.UTC)
	end := start.Add(10 * time.Minute)
	times := []time.Time{
		start.Add(-time.Microsecond), start, start.Add(5 * time.Minute), end, end.Add(time.Microsecond),
	}

	queues, statuses := []string{"one", "other"}, model.QueueJobStatusValues()
	jobs := make([]job, 0, len(queues)*len(statuses)*len(times)*(1+len(times)))

	for _, queue := range queues {
		for _, status := range statuses {
			for _, created := range times {
				for _, ran := range append([]time.Time{{}}, times...) {
					jobs = append(jobs, job{queue: queue, status: status, created: created, ran: ran})
				}
			}
		}
	}

	for i, j := range jobs {
		var ran any
		if !j.ran.IsZero() {
			ran = j.ran
		}

		require.NoError(t, db.Exec(
			`INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, retries, max_retries,
			   run_after, ran_at, archival_duration, created_at, priority)
			 VALUES (?, ?, ?, ?, '{}', 0, 0, ?, ?, interval '1 hour', ?, 0)`,
			fmt.Sprintf("job-%d", i), fmt.Sprintf("job-%d", i), j.queue, string(j.status), j.created, ran, j.created,
		).Error)
	}

	pending, failed := model.QueueJobStatusPending, model.QueueJobStatusFailed

	for _, from := range []time.Time{{}, start} {
		for _, until := range []time.Time{{}, end} {
			for _, queues := range [][]string{nil, {}, {"one"}, {"one", "other"}} {
				for _, statuses := range [][]model.QueueJobStatus{nil, {}, {pending}, {failed}, {pending, failed}} {
					req := Request{
						BucketDuration: "minute",
						StartTime:      from,
						EndTime:        until,
						Queues:         queues,
						Statuses:       statuses,
					}

					buckets, err := client{db}.Request(context.Background(), req)
					require.NoError(t, err)
					require.Equal(t, expected(jobs, req), counted(buckets), "%+v", req)
				}
			}
		}
	}
}

func expected(jobs []job, req Request) map[string]uint {
	counts := map[string]uint{}

	for _, j := range jobs {
		if j.matches(req) {
			counts[key(j.queue, j.status, j.created, j.ran)]++
		}
	}

	return counts
}

func counted(buckets []Bucket) map[string]uint {
	counts := map[string]uint{}
	for _, b := range buckets {
		counts[key(b.Queue, b.Status, b.CreatedAtBucket, b.RanAtBucket)] += b.Count
	}

	return counts
}

func key(queue string, status model.QueueJobStatus, created time.Time, ran time.Time) string {
	minute := func(t time.Time) string {
		if t.IsZero() {
			return "never"
		}

		return t.UTC().Truncate(time.Minute).Format("15:04")
	}

	return fmt.Sprintf("%s %s created %s ran %s", queue, status, minute(created), minute(ran))
}
