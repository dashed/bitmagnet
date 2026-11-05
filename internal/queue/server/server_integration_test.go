//go:build integration

package server

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	migrationssql "github.com/bitmagnet-io/bitmagnet/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	goose "github.com/pressly/goose/v3"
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

// newIntegrationQuery creates a database named for this test on the
// POSTGRES_DSN server, migrates it, and drops it when the test ends. It never
// touches the database the DSN names.
func newIntegrationQuery(t *testing.T) *dao.Query {
	t.Helper()

	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_DSN not set, skipping integration test")
	}

	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open admin connection: %v", err)
	}

	t.Cleanup(func() { _ = admin.Close() })

	name := fmt.Sprintf("bitmagnet_queue_server_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatalf("create test database: %v", err)
	}

	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse POSTGRES_DSN: %v", err)
	}

	cfg.Database = name
	sqlDB := stdlib.OpenDB(*cfg)

	t.Cleanup(func() {
		_ = sqlDB.Close()

		if _, err := admin.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)"); err != nil {
			t.Errorf("drop test database %s: %v", name, err)
		}
	})

	goose.SetBaseFS(migrationssql.FS)
	goose.SetLogger(goose.NopLogger())

	if err := goose.SetDialect("postgres"); err != nil {
		t.Fatalf("set goose dialect: %v", err)
	}

	if err := goose.UpContext(context.Background(), sqlDB, "."); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}

	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("open gorm: %v", err)
	}

	return dao.Use(db)
}
