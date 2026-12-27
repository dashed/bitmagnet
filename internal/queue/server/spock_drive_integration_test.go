//go:build integration

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/bitmagnet-io/bitmagnet/internal/spockdrive"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

const (
	driveQueue = "process_torrent"
	// How the models call a job that is done.
	driveProcessed = "Processed"
	// The default lag is LAG = 3 of these in queue_standby.spock.
	driveTick = 5 * time.Minute
	// MAX_RETRIES and HORIZON in queue_standby.spock.
	driveMaxRetries = 1
	driveHorizon    = 4
	// The first retry waits for 16 seconds, and later ones for longer.
	driveLeastBackoff = 10 * time.Second
	// A claim that waits for a lock instead of skipping it fails here.
	drivePollTimeout = 10 * time.Second
)

// Ways to break the driven system on purpose, for the tests that must fail.
const (
	driveFaithful          = "faithful"
	driveShortLag          = "short-lag"
	driveWorkerWithoutLock = "worker-without-a-lock"
)

// TestSpockDrive isn't a test of its own. `spock test` starts it through
// docs/dev/rust-rewrite/spec/drive-go-queue.sh, names one step of queue_standby.spock per
// line on stdin, and compares the state on each reply with the model.
func TestSpockDrive(t *testing.T) {
	variant := os.Getenv("SPOCK_DRIVE")

	switch variant {
	case "":
		t.Skip("SPOCK_DRIVE not set, run by spock test")
	case driveFaithful, driveShortLag, driveWorkerWithoutLock:
	default:
		t.Fatalf("unknown SPOCK_DRIVE %q", variant)
	}

	d := &queueDrive{variant: variant, query: newIntegrationQuery(t)}

	defer func() { _ = d.workerLetsGo() }()

	serveQueue(t, d.query.QueueJob.UnderlyingDB(), d)
}

// queueDriver is a queue whose real code takes the steps that spock picks.
type queueDriver interface {
	reset() error
	step(action string, args []json.RawMessage) error
	state() (map[string]any, error)
}

// serveQueue answers `spock test` for a model that counts due times in ticks.
func serveQueue(t *testing.T, db *gorm.DB, d queueDriver) {
	t.Helper()

	failures := map[string]time.Time{}

	spockdrive.Serve(t, func(request spockdrive.Request) (map[string]any, error) {
		var err error

		switch request.Op {
		case "read":
			// Observe the committed rows and locks again without moving a retry.
			return d.state()
		case spockdrive.Reset:
			err = d.reset()
		case spockdrive.Step:
			err = d.step(request.Action, request.Args)
		default:
			err = fmt.Errorf("unknown op %q", request.Op)
		}

		if err != nil {
			return nil, err
		}

		if err := putOffRetries(db, failures); err != nil {
			return nil, err
		}

		return d.state()
	})
}

// putOffRetries checks that a job that has failed waits, and puts its retry half a tick from now,
// like a job that enqueue makes. Otherwise it would be due after a few seconds, and on a busy machine
// the next steps take longer than that.
//
// It does so once for each failure, since a tick makes the job older on purpose. The time of the run
// says which failures it has seen. A retry that is further away than half a tick stays as it is.
func putOffRetries(db *gorm.DB, seen map[string]time.Time) error {
	var jobs []model.QueueJob
	if err := db.Where("status = ?", model.QueueJobStatusRetry).Find(&jobs).Error; err != nil {
		return err
	}

	for _, job := range jobs {
		if !job.RanAt.Valid {
			return fmt.Errorf("%s waits for a retry, and never ran", job.ID)
		}

		if job.RanAt.Time.Equal(seen[job.ID]) {
			continue
		}

		seen[job.ID] = job.RanAt.Time

		if backoff := job.RunAfter.Sub(job.RanAt.Time); backoff < driveLeastBackoff {
			return fmt.Errorf("the retry of %s is due after %s, which is too early", job.ID, backoff)
		}

		halfATick := time.Now().Add(driveTick / 2)
		if job.RunAfter.After(halfATick) {
			continue
		}

		if err := db.Exec("UPDATE queue_jobs SET run_after = ? WHERE id = ?", halfATick, job.ID).Error; err != nil {
			return err
		}
	}

	return nil
}

// queueDrive is the queue's three parties: the Go queue server under test, a worker that
// shares the queue through row locks as the Rust one does, and the passing of time.
type queueDrive struct {
	variant string
	query   *dao.Query

	mode     string
	handler  serverHandler
	claimed  *prometheus.CounterVec
	succeeds bool

	// The worker's claim transaction, and the row it holds.
	workerTx *gorm.DB
	held     string
	// Ticks since the claim. The lock keeps the driver from ageing the row until it ends.
	heldTicks int
}

func (d *queueDrive) reset() error {
	if err := d.workerLetsGo(); err != nil {
		return err
	}

	if err := d.exec("DELETE FROM queue_jobs"); err != nil {
		return err
	}

	return d.restart("Standby")
}

func (d *queueDrive) step(action string, args []json.RawMessage) error {
	switch action {
	case "State::enqueue":
		var (
			job      string
			priority int
			due      bool
		)

		if err := spockdrive.Args(args, &job, &priority, &due); err != nil {
			return err
		}

		return d.enqueue(job, priority, due)
	case "State::tick":
		return d.tick()
	case "State::go_polls":
		if err := spockdrive.Args(args, &d.succeeds); err != nil {
			return err
		}

		ctx, cancel := context.WithTimeout(context.Background(), drivePollTimeout)
		defer cancel()

		_, _, err := d.handler.handleJob(ctx)

		return err
	case "State::restart":
		var mode string
		if err := spockdrive.Args(args, &mode); err != nil {
			return err
		}

		return d.restart(mode)
	case "State::worker_claims":
		var job string
		if err := spockdrive.Args(args, &job); err != nil {
			return err
		}

		return d.workerClaims(job)
	case "State::worker_settles":
		return d.workerSettles()
	case "State::worker_lets_go":
		return d.workerLetsGo()
	default:
		return fmt.Errorf("unknown action %q", action)
	}
}

// restart builds the queue server the way server.New does, from the default config.
func (d *queueDrive) restart(mode string) error {
	config := NewDefaultConfig()
	if mode == "Standby" {
		config.StandbyQueues = []string{driveQueue}
	}

	if d.variant == driveShortLag {
		config.StandbyLag -= driveTick
	}

	registrations := []RegisteredHandler{{
		Name: driveQueue,
		Handler: lazy.New(func() (handler.Handler, error) {
			return handler.New(driveQueue, func(context.Context, model.QueueJob) error {
				if d.succeeds {
					return nil
				}

				return errors.New("the step says this run fails")
			}), nil
		}),
	}}

	d.mode = mode
	d.claimed = newJobsClaimedTotal()

	handlers, err := driveServerHandlers(d.query, config, registrations, d.claimed)
	if err != nil {
		return err
	}

	d.handler = handlers[0]

	return nil
}

// driveServerHandlers builds a handler for each queue that is not disabled, the way server.New does.
func driveServerHandlers(
	query *dao.Query,
	config Config,
	registrations []RegisteredHandler,
	claimed *prometheus.CounterVec,
) ([]serverHandler, error) {
	enabled, disabled, err := selectHandlerRegistrations(registrations, config.DisabledQueues)
	if err != nil {
		return nil, err
	}

	standby, err := selectStandbyQueues(registrations, disabled, config.StandbyQueues, config.StandbyLag)
	if err != nil {
		return nil, err
	}

	handlers, err := realizeHandlers(enabled)
	if err != nil {
		return nil, err
	}

	srv := server{
		query:         query,
		standbyQueues: standby,
		standbyLag:    config.StandbyLag,
		jobsClaimed:   claimed,
		logger:        zap.NewNop().Sugar(),
	}

	servers := make([]serverHandler, 0, len(handlers))
	for _, h := range handlers {
		servers = append(servers, srv.newServerHandler(h, nil))
	}

	return servers, nil
}

// enqueue puts run_after half a tick from now, so the seconds a run takes never move a job
// across a tick.
func (d *queueDrive) enqueue(job string, priority int, due bool) error {
	now := time.Now()
	runAfter := now.Add(driveTick / 2)

	if due {
		runAfter = now.Add(-driveTick / 2)
	}

	return d.exec(
		`INSERT INTO queue_jobs
		 (id, fingerprint, queue, status, payload, priority, max_retries, run_after, archival_duration, created_at)
		 VALUES (?, ?, ?, ?, '{}', ?, ?, ?, ?, ?)`,
		job, job, driveQueue, model.QueueJobStatusPending, priority, driveMaxRetries, runAfter,
		model.Duration(7*24*time.Hour), now,
	)
}

func (d *queueDrive) tick() error {
	if d.held != "" {
		d.heldTicks++
	}

	return d.age(1, "id <> ?", d.held)
}

// age makes jobs older by moving their run_after back, since the code reads the real clock.
func (d *queueDrive) age(ticks int, where string, args ...any) error {
	return d.exec(
		"UPDATE queue_jobs SET run_after = run_after - ? * interval '1 second' WHERE "+where,
		append([]any{(time.Duration(ticks) * driveTick).Seconds()}, args...)...,
	)
}

func (d *queueDrive) workerClaims(job string) error {
	lock := " FOR UPDATE SKIP LOCKED"
	if d.variant == driveWorkerWithoutLock {
		lock = ""
	}

	tx := d.query.QueueJob.UnderlyingDB().Begin()
	if tx.Error != nil {
		return tx.Error
	}

	var id string

	err := tx.Raw(
		"SELECT id FROM queue_jobs WHERE id = ? AND run_after <= clock_timestamp()"+lock, job,
	).Scan(&id).Error
	if err == nil && id != job {
		err = fmt.Errorf("the worker could not claim %q", job)
	}

	if err != nil {
		return errors.Join(err, tx.Rollback().Error)
	}

	d.workerTx, d.held, d.heldTicks = tx, job, 0

	return nil
}

func (d *queueDrive) workerSettles() error {
	if err := d.workerTx.Exec(
		"UPDATE queue_jobs SET status = ?, ran_at = now() WHERE id = ?",
		model.QueueJobStatusProcessed, d.held,
	).Error; err != nil {
		return err
	}

	err := d.workerTx.Commit().Error
	d.workerTx, d.held, d.heldTicks = nil, "", 0

	return err
}

func (d *queueDrive) workerLetsGo() error {
	if d.workerTx == nil {
		return nil
	}

	err := d.workerTx.Rollback().Error
	job, ticks := d.held, d.heldTicks
	d.workerTx, d.held, d.heldTicks = nil, "", 0

	if err != nil {
		return err
	}

	return d.age(ticks, "id = ?", job)
}

func (d *queueDrive) exec(sql string, args ...any) error {
	return d.query.QueueJob.UnderlyingDB().Exec(sql, args...).Error
}

// state reads the queue back from PostgreSQL and the counter from its collector.
func (d *queueDrive) state() (map[string]any, error) {
	var jobs []model.QueueJob
	if err := d.query.QueueJob.UnderlyingDB().Order("id").Find(&jobs).Error; err != nil {
		return nil, err
	}

	now := time.Now()
	status, priority, retries, overdue := [][2]any{}, [][2]any{}, [][2]any{}, [][2]any{}

	for _, job := range jobs {
		name, waiting, err := driveStatus(job.Status)
		if err != nil {
			return nil, err
		}

		status = append(status, [2]any{job.ID, name})
		priority = append(priority, [2]any{job.ID, job.Priority})
		retries = append(retries, [2]any{job.ID, job.Retries})

		if waiting {
			ticks := int(math.Floor(float64(now.Sub(job.RunAfter)) / float64(driveTick)))
			if job.ID == d.held {
				ticks += d.heldTicks
			}

			overdue = append(overdue, [2]any{job.ID, min(ticks, driveHorizon)})
		}
	}

	held := []string{}
	if d.held != "" {
		held = append(held, d.held)
	}

	return map[string]any{
		"mode":     d.mode,
		"status":   status,
		"priority": priority,
		"retries":  retries,
		"overdue":  overdue,
		"held":     held,
		"claims": [][2]any{
			{"Active", testutil.ToFloat64(d.claimed.WithLabelValues(driveQueue, claimModeActive))},
			{"Standby", testutil.ToFloat64(d.claimed.WithLabelValues(driveQueue, claimModeStandby))},
		},
	}, nil
}

func driveStatus(status model.QueueJobStatus) (name string, waiting bool, err error) {
	switch status {
	case model.QueueJobStatusPending:
		return "Pending", true, nil
	case model.QueueJobStatusRetry:
		return "Retry", true, nil
	case model.QueueJobStatusProcessed:
		return driveProcessed, false, nil
	case model.QueueJobStatusFailed:
		return "Failed", false, nil
	default:
		return "", false, fmt.Errorf("unknown job status %q", status)
	}
}
