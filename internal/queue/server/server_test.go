package server

import (
	"context"
	"database/sql/driver"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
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
