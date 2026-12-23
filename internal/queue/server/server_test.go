package server

import (
	"context"
	"database/sql/driver"
	"errors"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// claimSQL is the statement handleJob claims a job with, as gorm renders it
// for the postgres dialect. Standby changes only the value bound to $4, the
// run_after cutoff; the text is the same for every queue.
const claimSQL = `SELECT * FROM "queue_jobs" WHERE "queue_jobs"."queue" = $1 ` +
	`AND "queue_jobs"."status" IN ($2,$3) AND "queue_jobs"."run_after" <= $4 ` +
	`ORDER BY "queue_jobs"."status" = 'retry',"queue_jobs"."priority","queue_jobs"."run_after","queue_jobs"."id" ` +
	`LIMIT $5 FOR UPDATE SKIP LOCKED`

func TestNewServerHandlerAppliesTheLagToStandbyQueuesOnly(t *testing.T) {
	t.Parallel()

	s := server{
		standbyQueues: map[string]struct{}{"standby": {}},
		standbyLag:    15 * time.Minute,
		jobsClaimed:   newJobsClaimedTotal(),
		logger:        zap.NewNop().Sugar(),
	}

	if got := s.newServerHandler(handler.New("standby", nil), nil).standbyLag; got != 15*time.Minute {
		t.Fatalf("standby queue lag = %s, want 15m0s", got)
	}

	if got := s.newServerHandler(handler.New("active", nil), nil).standbyLag; got != 0 {
		t.Fatalf("active queue lag = %s, want 0s", got)
	}
}

func TestHandleJobClaimsWithTheQueueCutoff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		standby map[string]struct{}
		wantLag time.Duration
	}{
		{name: "active", wantLag: 0},
		{name: "standby", standby: map[string]struct{}{"process_torrent": {}}, wantLag: 15 * time.Minute},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			query, mock := newMockQuery(t)
			s := server{
				query:         query,
				standbyQueues: tt.standby,
				standbyLag:    15 * time.Minute,
				jobsClaimed:   newJobsClaimedTotal(),
				logger:        zap.NewNop().Sugar(),
			}
			h := s.newServerHandler(handler.New("process_torrent", unexpectedHandle(t)), nil)

			var cutoff time.Time

			mock.ExpectBegin()
			mock.ExpectQuery(exactly(claimSQL)).
				WithArgs("process_torrent", "pending", "retry", capturedTime{&cutoff}, 1).
				WillReturnRows(sqlmock.NewRows([]string{"id"}))
			mock.ExpectCommit()

			before := time.Now()
			jobID, processed, err := h.handleJob(context.Background())
			after := time.Now()

			if err != nil || jobID != "" || processed {
				t.Fatalf("handleJob = (%q, %t, %v), want no job and no error", jobID, processed, err)
			}

			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("claim statements: %v", err)
			}

			if got := testutil.ToFloat64(h.claimed); got != 0 {
				t.Fatalf("claims = %v with no job claimed, want 0", got)
			}

			lo, hi := before.Add(-tt.wantLag), after.Add(-tt.wantLag)
			if cutoff.Before(lo) || cutoff.After(hi) {
				t.Fatalf(
					"run_after cutoff = %s, want now - %s, within [%s, %s]",
					cutoff,
					tt.wantLag,
					lo,
					hi,
				)
			}
		})
	}
}

func TestNewServerHandlerExportsAZeroClaimSeriesPerQueue(t *testing.T) {
	t.Parallel()

	jobsClaimed := newJobsClaimedTotal()
	s := server{
		standbyQueues: map[string]struct{}{"process_torrent": {}},
		standbyLag:    15 * time.Minute,
		jobsClaimed:   jobsClaimed,
		logger:        zap.NewNop().Sugar(),
	}

	s.newServerHandler(handler.New("process_torrent", nil), nil)
	s.newServerHandler(handler.New("process_torrent_batch", nil), nil)

	want := `
# HELP bitmagnet_queue_jobs_claimed_total Number of jobs claimed by this queue server; broken down by queue and mode.
# TYPE bitmagnet_queue_jobs_claimed_total counter
bitmagnet_queue_jobs_claimed_total{mode="active",queue="process_torrent_batch"} 0
bitmagnet_queue_jobs_claimed_total{mode="standby",queue="process_torrent"} 0
`
	if err := testutil.CollectAndCompare(jobsClaimed, strings.NewReader(want)); err != nil {
		t.Fatalf("claims series: %v", err)
	}
}

func TestHandleJobCountsEachClaimOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		standby   map[string]struct{}
		handleErr error
		wantMode  string
	}{
		{name: "active", wantMode: claimModeActive},
		{name: "standby", standby: map[string]struct{}{"process_torrent": {}}, wantMode: claimModeStandby},
		{
			name:      "standby, handler fails",
			standby:   map[string]struct{}{"process_torrent": {}},
			handleErr: errors.New("handler failed"),
			wantMode:  claimModeStandby,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			query, mock := newMockQuery(t)
			jobsClaimed := newJobsClaimedTotal()
			s := server{
				query:         query,
				standbyQueues: tt.standby,
				standbyLag:    15 * time.Minute,
				jobsClaimed:   jobsClaimed,
				logger:        zap.NewNop().Sugar(),
			}

			var ran []string

			h := s.newServerHandler(
				handler.New("process_torrent", func(_ context.Context, job model.QueueJob) error {
					ran = append(ran, job.ID)

					return tt.handleErr
				}),
				nil,
			)

			mock.ExpectBegin()
			mock.ExpectQuery(exactly(claimSQL)).WillReturnRows(queueJobRow("job-1", "process_torrent"))
			mock.ExpectExec(`^UPDATE "queue_jobs" SET `).WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()

			jobID, _, err := h.handleJob(context.Background())
			if err != nil || jobID != "job-1" {
				t.Fatalf("handleJob = (%q, %v), want job-1 and no error", jobID, err)
			}

			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("claim statements: %v", err)
			}

			if !reflect.DeepEqual(ran, []string{"job-1"}) {
				t.Fatalf("handler ran for %v, want [job-1]", ran)
			}

			if got := testutil.ToFloat64(jobsClaimed.WithLabelValues("process_torrent", tt.wantMode)); got != 1 {
				t.Fatalf("claims{mode=%q} = %v, want 1", tt.wantMode, got)
			}

			if got := testutil.CollectAndCount(jobsClaimed); got != 1 {
				t.Fatalf("claims series = %d, want only the %s one", got, tt.wantMode)
			}
		})
	}
}

// queueJobRow is one due pending job, as the claim's SELECT * returns it.
func queueJobRow(id, queueName string) *sqlmock.Rows {
	now := time.Now()

	return sqlmock.NewRows([]string{
		"id", "fingerprint", "queue", "status", "payload", "retries", "max_retries", "run_after",
		"ran_at", "error", "deadline", "archival_duration", "created_at", "priority",
	}).AddRow(
		id, id, queueName, "pending", "{}", 0, 0, now.Add(-time.Hour),
		nil, nil, nil, "168:00:00", now.Add(-time.Hour), 0,
	)
}

func newMockQuery(t *testing.T) (*dao.Query, sqlmock.Sqlmock) {
	t.Helper()

	mockDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create sqlmock: %v", err)
	}

	t.Cleanup(func() { _ = mockDB.Close() })

	db, err := gorm.Open(postgres.New(postgres.Config{Conn: mockDB}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("open gorm over sqlmock: %v", err)
	}

	return dao.Use(db), mock
}

func exactly(sql string) string {
	return "^" + regexp.QuoteMeta(sql) + "$"
}

// capturedTime matches any time.Time argument and keeps it for the test.
type capturedTime struct{ into *time.Time }

func (c capturedTime) Match(v driver.Value) bool {
	t, ok := v.(time.Time)
	if ok {
		*c.into = t
	}

	return ok
}

func unexpectedHandle(t *testing.T) handler.Func {
	t.Helper()

	return func(context.Context, model.QueueJob) error {
		t.Error("handler ran, but no job should have been claimed")

		return nil
	}
}
