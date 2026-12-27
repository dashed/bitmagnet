//go:build integration

package server

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// TestHandleJobStandbyClaimsOnlyOverdueJobs drives the real claim against
// PostgreSQL: a standby handler (15 minute lag) and then an active one drain
// the same queue. The seed puts a job just inside the lag ahead of everything
// else in claim order, so a cutoff that ignored the lag would claim it first.
func TestHandleJobStandbyClaimsOnlyOverdueJobs(t *testing.T) {
	t.Parallel()

	query := newIntegrationQuery(t)
	now := time.Now()

	const (
		pending = model.QueueJobStatusPending
		retry   = model.QueueJobStatusRetry
	)

	seed := []struct {
		id       string
		queue    string
		status   model.QueueJobStatus
		priority int
		age      time.Duration
	}{
		{id: "young-urgent", queue: "process_torrent", status: pending, priority: -100, age: time.Minute},
		{id: "young-retry", queue: "process_torrent", status: retry, age: 14*time.Minute + 30*time.Second},
		{
			id:       "overdue",
			queue:    "process_torrent",
			status:   pending,
			priority: 10,
			age:      15*time.Minute + 30*time.Second,
		},
		{id: "overdue-retry", queue: "process_torrent", status: retry, age: time.Hour},
		{id: "future", queue: "process_torrent", status: pending, priority: -100, age: -time.Hour},
		{id: "other-queue", queue: "process_torrent_batch", status: pending, age: time.Hour},
	}

	for _, job := range seed {
		if err := query.QueueJob.UnderlyingDB().Exec(
			`INSERT INTO queue_jobs
			 (id, fingerprint, queue, status, payload, priority, run_after, archival_duration, created_at)
			 VALUES (?, ?, ?, ?, '{}', ?, ?, ?, ?)`,
			job.id, job.id, job.queue, job.status, job.priority, now.Add(-job.age),
			model.Duration(7*24*time.Hour), now,
		).Error; err != nil {
			t.Fatalf("seed job %q: %v", job.id, err)
		}
	}

	// Read back the stored due time at PostgreSQL precision.
	db := query.QueueJob.UnderlyingDB()
	var due time.Time
	if err := db.Raw(`UPDATE queue_jobs SET retries = 1, max_retries = 2,
		error = 'earlier attempt', ran_at = run_after - interval '17 seconds'
		WHERE id = 'overdue-retry' RETURNING run_after`).Row().Scan(&due); err != nil {
		t.Fatalf("seed earlier retry: %v", err)
	}

	var ran []string

	h := handler.New("process_torrent", func(_ context.Context, job model.QueueJob) error {
		ran = append(ran, job.ID)

		return nil
	})

	jobsClaimed := newJobsClaimedTotal()
	standby := server{
		query:         query,
		standbyQueues: map[string]struct{}{"process_torrent": {}},
		standbyLag:    15 * time.Minute,
		jobsClaimed:   jobsClaimed,
		logger:        zap.NewNop().Sugar(),
	}
	drain(t, standby.newServerHandler(h, nil))

	if want := []string{"overdue", "overdue-retry"}; !reflect.DeepEqual(ran, want) {
		t.Fatalf("standby claimed %v, want %v", ran, want)
	}

	var settled model.QueueJob
	if err := db.Where("id = ?", "overdue-retry").Take(&settled).Error; err != nil {
		t.Fatalf("read settled retry: %v", err)
	}

	if settled.Status != model.QueueJobStatusProcessed || settled.Retries != 2 {
		t.Fatalf("settled retry: status %s, retries %d", settled.Status, settled.Retries)
	}

	if settled.Error != model.NewNullString("earlier attempt") || !settled.RunAfter.Equal(due) {
		t.Fatalf("retry history changed: error %v, run_after %v, want %v", settled.Error, settled.RunAfter, due)
	}

	if !settled.RanAt.Valid || settled.RanAt.Time.Before(due) {
		t.Fatalf("retry did not record its run: ran_at %v, due %v", settled.RanAt, due)
	}

	for _, id := range []string{"young-urgent", "young-retry"} {
		var job model.QueueJob
		if err := query.QueueJob.UnderlyingDB().Where("id = ?", id).Take(&job).Error; err != nil {
			t.Fatalf("read job %q: %v", id, err)
		}

		if job.RanAt.Valid || job.Status == model.QueueJobStatusProcessed {
			t.Fatalf(
				"standby touched job %q inside the lag: status %s, ran_at %v",
				id,
				job.Status,
				job.RanAt,
			)
		}
	}

	ran = nil
	active := server{
		query:       query,
		standbyLag:  15 * time.Minute,
		jobsClaimed: jobsClaimed,
		logger:      zap.NewNop().Sugar(),
	}
	drain(t, active.newServerHandler(h, nil))

	if want := []string{"young-urgent", "young-retry"}; !reflect.DeepEqual(ran, want) {
		t.Fatalf("active claimed %v, want %v", ran, want)
	}

	for _, mode := range []string{claimModeStandby, claimModeActive} {
		if got := testutil.ToFloat64(jobsClaimed.WithLabelValues("process_torrent", mode)); got != 2 {
			t.Fatalf("claims{mode=%q} = %v, want 2", mode, got)
		}
	}
}

// TestHandleJobFailsAnExpiredJobForGood polls again and again, each time as if the pause after a
// failure were over. A deadline doesn't move, so another try could never succeed.
func TestHandleJobFailsAnExpiredJobForGood(t *testing.T) {
	t.Parallel()

	query := newIntegrationQuery(t)
	db := query.QueueJob.UnderlyingDB()
	now := time.Now()

	const (
		hour       = time.Hour
		maxRetries = 3
	)

	seed := []struct {
		id       string
		status   model.QueueJobStatus
		retries  uint
		deadline time.Duration
		want     string
	}{
		{id: "first try", status: model.QueueJobStatusPending, deadline: -hour, want: "failed after 0 retries"},
		{id: "retry", status: model.QueueJobStatusRetry, retries: 1, deadline: -hour, want: "failed after 1 retries"},
		{id: "in time", status: model.QueueJobStatusRetry, retries: 1, deadline: hour, want: "processed after 2 retries"},
	}

	for _, job := range seed {
		if err := db.Exec(
			`INSERT INTO queue_jobs
			 (id, fingerprint, queue, status, payload, retries, max_retries, run_after, deadline,
			  archival_duration, created_at)
			 VALUES (?, ?, 'process_torrent', ?, '{}', ?, ?, ?, ?, ?, ?)`,
			job.id, job.id, job.status, job.retries, maxRetries, now.Add(-hour), now.Add(job.deadline),
			model.Duration(7*24*hour), now,
		).Error; err != nil {
			t.Fatalf("seed job %q: %v", job.id, err)
		}
	}

	var ran []string

	srv := server{
		query:       query,
		jobsClaimed: newJobsClaimedTotal(),
		logger:      zap.NewNop().Sugar(),
	}
	h := srv.newServerHandler(handler.New("process_torrent", func(_ context.Context, job model.QueueJob) error {
		ran = append(ran, job.ID)

		return nil
	}), nil)

	claims := map[string]int{}

	for range 10 {
		id, _, err := h.handleJob(context.Background())
		if err != nil {
			t.Fatalf("handleJob: %v", err)
		}

		if id != "" {
			claims[id]++
		}

		if err := db.Exec(
			"UPDATE queue_jobs SET run_after = ? WHERE status IN ('pending', 'retry')", now.Add(-hour),
		).Error; err != nil {
			t.Fatalf("end the pause: %v", err)
		}
	}

	if want := []string{"in time"}; !reflect.DeepEqual(ran, want) {
		t.Errorf("the handler ran for %q, want %q", ran, want)
	}

	for _, seeded := range seed {
		var job model.QueueJob
		if err := db.Where("id = ?", seeded.id).Take(&job).Error; err != nil {
			t.Fatalf("read job %q: %v", seeded.id, err)
		}

		got := fmt.Sprintf("%s after %d retries", job.Status, job.Retries)
		if got != seeded.want || claims[seeded.id] != 1 {
			t.Errorf("job %q: %s and %d claims, want %s and 1", seeded.id, got, claims[seeded.id], seeded.want)
		}

		expired := seeded.deadline < 0
		if job.Error.Valid != expired || expired && job.Error.String != ErrJobExceededDeadline.Error() {
			t.Errorf("job %q has the error %q", seeded.id, job.Error.String)
		}
	}
}

// TestHandleJobStoresEveryError has a handler fail with a text that PostgreSQL can't store. A claim that
// can't write the error settles nothing. Then the job would stay the first in the queue, without a try
// counted, and the job behind it would never run.
func TestHandleJobStoresEveryError(t *testing.T) {
	t.Parallel()

	const maxRetries = 1

	for name, fail := range map[string]func() error{
		"a zero byte":            func() error { return errors.New("before\x00after") },
		"a zero byte in a panic": func() error { panic("before\x00after") },
		"no UTF-8":               func() error { return errors.New("before\xffafter") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			query := newIntegrationQuery(t)
			db := query.QueueJob.UnderlyingDB()
			past := time.Now().Add(-time.Hour)

			for priority, id := range []string{"fails", "behind it"} {
				if err := db.Exec(
					`INSERT INTO queue_jobs
					 (id, fingerprint, queue, status, payload, retries, max_retries, run_after, priority,
					  archival_duration, created_at)
					 VALUES (?, ?, 'process_torrent', 'pending', '{}', 0, ?, ?, ?, ?, ?)`,
					id, id, maxRetries, past, priority, model.Duration(7*24*time.Hour), past,
				).Error; err != nil {
					t.Fatalf("seed job %q: %v", id, err)
				}
			}

			srv := server{
				query:       query,
				jobsClaimed: newJobsClaimedTotal(),
				logger:      zap.NewNop().Sugar(),
			}
			h := srv.newServerHandler(handler.New("process_torrent", func(_ context.Context, job model.QueueJob) error {
				if job.ID == "fails" {
					return fail()
				}

				return nil
			}), nil)

			var claims []string

			for range 5 {
				id, _, err := h.handleJob(context.Background())
				if err != nil {
					id += ": " + err.Error()
				}

				if id != "" {
					claims = append(claims, id)
				}

				if err := db.Exec(
					"UPDATE queue_jobs SET run_after = ? WHERE status IN ('pending', 'retry')", past,
				).Error; err != nil {
					t.Fatalf("end the pause: %v", err)
				}
			}

			if want := []string{"fails", "behind it", "fails"}; !reflect.DeepEqual(claims, want) {
				t.Errorf("claimed %q, want %q", claims, want)
			}

			var job model.QueueJob
			if err := db.Where("id = 'fails'").Take(&job).Error; err != nil {
				t.Fatalf("read the job: %v", err)
			}

			if job.Status != model.QueueJobStatusFailed || job.Retries != maxRetries {
				t.Errorf("%s after %d retries, want failed after %d", job.Status, job.Retries, maxRetries)
			}

			if !strings.HasSuffix(job.Error.String, "before\uFFFDafter") {
				t.Errorf("the error is %q", job.Error.String)
			}
		})
	}
}

// drain claims jobs until handleJob finds none, failing on any error.
func drain(t *testing.T, h serverHandler) {
	t.Helper()

	for range 10 {
		jobID, _, err := h.handleJob(context.Background())
		if err != nil {
			t.Fatalf("handleJob: %v", err)
		}

		if jobID == "" {
			return
		}
	}

	t.Fatal("handleJob kept finding jobs")
}

// newIntegrationQuery opens a database of this test's own ([databasetest.New]).
func newIntegrationQuery(t *testing.T) *dao.Query {
	t.Helper()

	db, err := gorm.Open(
		postgres.Open(databasetest.New(t, "bitmagnet_queue_server_test")),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)},
	)
	if err != nil {
		t.Fatalf("open gorm: %v", err)
	}

	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})

	return dao.Use(db)
}
