//go:build integration

package server

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/bitmagnet-io/bitmagnet/internal/spockdrive"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	// RUST_MAX_PRIORITY in both_workers.spock.
	bothMaxPriority = 1
	// HORIZON in the `driven` model of both_workers.spock.
	bothHorizon = 3
	// Names the claims' connections, so that the driver can break them.
	bothGoClaims = "drive-go-claims"
	bothRust     = "drive-rust"
	// A step of each model whose jobs come one by one.
	stepEnqueue = "enqueue"
	// Starts each line that the Rust worker's driver writes.
	bothRustReply = "@beside-go "
	bothTimeout   = 30 * time.Second
	// One side's connections. Another run on the same server has a database of its own.
	bothConnections = " FROM pg_stat_activity WHERE datname = current_database() AND application_name = ?"
)

const (
	// Where a run starts: the worker beside Go, or alone. Or whose steps it takes: those of
	// same_torrent.spock or expired_jobs.spock.
	bothBesideGo    = "beside-go"
	bothPriorities  = "priorities"
	bothSole        = "sole"
	bothSameTorrent = "same-torrent"
	bothExpired     = "expired"
	// Ways to misconfigure a worker on purpose, for the tests that must fail.
	bothShortLag          = "short-lag"
	bothHighPriorityBound = "high-priority-bound"
	bothForgetsRefusals   = "forgets-refusals"
	bothIgnoresSole       = "ignores-sole"
	bothIgnoresOff        = "ignores-off"
)

// Mode and Admission in both_workers.spock.
const (
	bothModeActive        = "Active"
	bothModeStandby       = "Standby"
	bothModeOff           = "Off"
	bothAdmissionBesideGo = "BesideGo"
	bothAdmissionSole     = "Sole"
)

// ProcessTorrent is Go's real process_torrent handler, and a payload that asks it for one torrent.
type ProcessTorrent struct {
	Handler handler.Func
	Payload func(infoHash string) (string, error)
}

// NewProcessTorrent builds it for a database, and calls askedTmdb before TMDB answers a request.
// process_torrent_integration_test.go sets it from outside this package, which the processor's
// queue handler imports.
var NewProcessTorrent func(t *testing.T, dsn string, askedTmdb func()) ProcessTorrent

// TestSpockDriveBoth isn't a test of its own. `spock test` starts it through
// docs/dev/rust-rewrite/spec/drive-both-workers.sh and names the steps of both_workers.spock.
func TestSpockDriveBoth(t *testing.T) {
	start, mistake := os.Getenv("SPOCK_DRIVE_BOTH"), os.Getenv("SPOCK_DRIVE_BOTH_MISTAKE")

	maxPriority := bothMaxPriority

	switch start {
	case bothPriorities:
		// job_parity uses the real producer priorities, including values above the bound.
		maxPriority = 20
	case "":
		t.Skip("SPOCK_DRIVE_BOTH not set, run by spock test")
	case bothBesideGo, bothSole, bothSameTorrent, bothExpired:
	default:
		t.Fatalf("unknown SPOCK_DRIVE_BOTH %q", start)
	}

	switch mistake {
	case "", bothShortLag, bothHighPriorityBound, bothForgetsRefusals, bothIgnoresSole, bothIgnoresOff:
	default:
		t.Fatalf("unknown SPOCK_DRIVE_BOTH_MISTAKE %q", mistake)
	}

	query := newIntegrationQuery(t)

	var name string
	if err := query.QueueJob.UnderlyingDB().Raw("SELECT current_database()").Scan(&name).Error; err != nil {
		t.Fatalf("read the database's name: %v", err)
	}

	d := &bothDrive{
		start:   start,
		mistake: mistake,
		db:      query.QueueJob.UnderlyingDB(),
		goSide:  &goSide{claims: openDriveQuery(t, driveDSN(t, name, bothGoClaims))},
		rust: &rustSide{
			maxPriority: maxPriority,
			mistake:     mistake,
			dsn:         databasetest.Roles(t, driveDSN(t, name, bothRust), "process_torrent.sql"),
		},
	}
	d.goSide.pausesAtTmdb = start == bothSameTorrent
	d.goSide.work = NewProcessTorrent(t, driveDSN(t, name, "drive-go-work"), d.goSide.askedTmdb)

	defer func() {
		if err := d.stop(); err != nil {
			t.Errorf("stop the workers: %v", err)
		}

		d.rust.kill()
	}()

	switch start {
	case bothSameTorrent:
		serveQueue(t, d.db, &sameTorrentDrive{d})
	case bothExpired:
		serveQueue(t, d.db, &expiredDrive{bothDrive: d})
	default:
		serveQueue(t, d.db, d)
	}
}

// A pause belongs to one claim of one job. Leave a replacement and another
// queue's note alone, even when the job ID is the same.
func TestBothDrivePassesOnlyTheKilledWorkersPause(t *testing.T) {
	t.Parallel()

	query := newIntegrationQuery(t)
	d := &bothDrive{db: query.QueueJob.UnderlyingDB(), goSide: &goSide{claims: query}, rust: &rustSide{}}

	require.NoError(t, d.exec(
		`INSERT INTO queue_jobs
		 (id, fingerprint, queue, status, payload, max_retries, run_after, archival_duration, created_at)
		 VALUES ('j1', 'j1', ?, 'pending', '{}', 1, now(), ?, now())`,
		driveQueue, model.Duration(time.Hour),
	))

	_, err := d.heldStart("j1")
	require.ErrorIs(t, err, sql.ErrNoRows)

	const (
		first   = "00000000-0000-0000-0000-000000000001"
		second  = "00000000-0000-0000-0000-000000000002"
		refused = "the killed worker did not leave its start and release job"
	)

	require.NoError(t, d.exec("SELECT public.queue_job_start('j1', ?)", first))
	held, err := d.heldStart("j1")
	require.NoError(t, err)

	tx := d.db.Begin()
	require.NoError(t, tx.Error)
	require.NoError(t, tx.Exec("SELECT id FROM queue_jobs WHERE id = 'j1' FOR UPDATE").Error)
	blocked := d.passPause(held)
	require.NoError(t, tx.Rollback().Error)
	require.ErrorContains(t, blocked, refused)

	require.NoError(t, d.exec("SELECT public.queue_job_start('j1', ?)", second))
	require.ErrorContains(t, d.passPause(held), refused)
	replaced, err := d.heldStart("j1")
	require.NoError(t, err)
	require.Equal(t, second, replaced.claim)

	require.NoError(t, d.exec("UPDATE queue_jobs SET priority = 1 WHERE id = 'j1'"))
	require.ErrorContains(t, d.passPause(replaced), refused)
	current, err := d.heldStart("j1")
	require.NoError(t, err)

	require.NoError(t, d.exec(
		`INSERT INTO queue_job_starts (job_id, queue, claim, started_at, pauses)
		 VALUES ('j1', 'other', ?, now(), 0), ('j2', ?, NULL, now(), 1)`,
		second, driveQueue,
	))
	require.NoError(t, d.passPause(current))
	require.ErrorContains(t, d.passPause(current), refused)
	_, err = d.heldStart("j1")
	require.ErrorIs(t, err, sql.ErrNoRows)

	var left []string
	require.NoError(t, d.db.Raw("SELECT job_id FROM queue_job_starts ORDER BY job_id").Scan(&left).Error)
	require.Equal(t, []string{"j1", "j2"}, left)

	require.NoError(t, d.reset())

	var starts int
	require.NoError(t, d.db.Raw("SELECT count(*) FROM queue_job_starts").Scan(&starts).Error)
	require.Zero(t, starts)
}

func driveDSN(t *testing.T, database, application string) string {
	t.Helper()

	dsn, err := url.Parse(os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatalf("parse POSTGRES_DSN: %v", err)
	}

	dsn.Path = "/" + database
	values := dsn.Query()
	values.Set("application_name", application)
	dsn.RawQuery = values.Encode()

	return dsn.String()
}

func openDriveQuery(t *testing.T, dsn string) *dao.Query {
	t.Helper()

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatalf("open %s: %v", bothGoClaims, err)
	}

	t.Cleanup(func() {
		if sqlDB, dbErr := db.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	})

	return dao.Use(db)
}

// bothDrive is one queue with its two real consumers, and the passing of time.
type bothDrive struct {
	start   string
	mistake string
	db      *gorm.DB
	goSide  *goSide
	rust    *rustSide

	// What the deployment asks of each side, and how often that changed.
	mode      string
	admission string
	moves     int

	refused map[string]bool
	settles map[string][]string
}

// reset keeps the Rust process when it can, since a new one compiles the classifier again.
func (d *bothDrive) reset() error {
	if err := d.stop(); err != nil {
		return err
	}

	// Runs reuse job IDs. A killed worker can leave a start even after its job is gone.
	for _, table := range []string{"queue_job_starts", "queue_jobs", "torrent_contents", "torrents"} {
		if err := d.exec("DELETE FROM " + table); err != nil {
			return err
		}
	}

	d.refused, d.settles = map[string]bool{}, map[string][]string{}

	d.moves = 0

	switch d.start {
	case bothSole:
		d.rustRestarts(bothAdmissionSole)

		return d.goRestarts(bothModeOff)
	case bothExpired:
		// Beside Go, the worker leaves a job to Go when TMDB is down, instead of failing it.
		d.rustRestarts(bothAdmissionSole)

		return d.goRestarts(bothModeActive)
	}

	d.rustRestarts(bothAdmissionBesideGo)

	return d.goRestarts(bothModeActive)
}

// stop leaves no worker in the middle of a job, wherever the last run ended. It also has to work
// after a step that broke the rules, such as two claims of one job.
func (d *bothDrive) stop() error {
	if d.goSide.held != "" {
		if err := d.breakClaim(bothGoClaims); err != nil {
			return err
		}

		// The claim is gone, so this ends with an error of no interest.
		_ = d.goSide.finish(false)
	}

	if d.rust.held || len(d.refused) > 0 {
		return d.killRust()
	}

	return nil
}

func (d *bothDrive) step(action string, args []json.RawMessage) error {
	switch strings.TrimPrefix(action, "State::") {
	case stepEnqueue:
		var (
			job             string
			priority        int
			due, hasTorrent bool
		)

		if err := spockdrive.Args(args, &job, &priority, &due, &hasTorrent); err != nil {
			return err
		}

		if hasTorrent {
			if err := d.torrentArrives(job); err != nil {
				return err
			}
		}

		return d.enqueue(job, priority, due)
	case "torrent_arrives":
		var job string
		if err := spockdrive.Args(args, &job); err != nil {
			return err
		}

		return d.torrentArrives(job)
	case "tick":
		return d.tick()
	case "go_polls":
		return d.goSide.poll()
	case "go_finishes":
		return d.withWorks(args, d.goFinishes)
	case "go_loses_its_claim":
		return d.withWorks(args, d.goLosesItsClaim)
	case "go_restarts":
		var mode string
		if err := spockdrive.Args(args, &mode); err != nil {
			return err
		}

		return d.goRestarts(mode)
	case "switch_go":
		var to string
		if err := spockdrive.Args(args, &to); err != nil {
			return err
		}

		d.moves++

		return d.goRestarts(to)
	case "switch_rust":
		var to string
		if err := spockdrive.Args(args, &to); err != nil {
			return err
		}

		d.moves++

		return d.switchRust(to)
	case "rust_polls":
		return d.rustAnswers("poll")
	case "rust_finishes":
		return d.withWorks(args, d.rustFinishes)
	case "rust_loses_its_claim":
		return d.rustLosesItsClaim()
	case "rust_is_killed":
		return d.rustIsKilled()
	default:
		return fmt.Errorf("unknown action %q", action)
	}
}

func (*bothDrive) withWorks(args []json.RawMessage, step func(bool) error) error {
	var works bool
	if err := spockdrive.Args(args, &works); err != nil {
		return err
	}

	return step(works)
}

func (d *bothDrive) goRestarts(mode string) error {
	config := NewDefaultConfig()

	switch {
	case mode == bothModeStandby:
		config.StandbyQueues = []string{driveQueue}
	case mode == bothModeOff && d.mistake != bothIgnoresOff:
		config.DisabledQueues = []string{driveQueue}
	}

	if d.mistake == bothShortLag {
		config.StandbyLag -= driveTick
	}

	d.mode = mode

	return d.goSide.restart(config)
}

// switchRust replaces the worker, whatever it is doing.
func (d *bothDrive) switchRust(admission string) error {
	if d.rust.held {
		if err := d.rustIsKilled(); err != nil {
			return err
		}
	}

	d.refused = map[string]bool{}
	d.rustRestarts(admission)

	return nil
}

// rustRestarts changes the worker's admission. A process that has it already can stay.
func (d *bothDrive) rustRestarts(admission string) {
	d.admission = admission

	sole := admission == bothAdmissionSole && d.mistake != bothIgnoresSole
	if sole != d.rust.sole {
		d.rust.kill()
	}

	d.rust.sole = sole
}

func (d *bothDrive) goFinishes(works bool) error {
	job := d.goSide.held

	if err := d.goSide.finish(works); err != nil {
		return err
	}

	var status model.QueueJobStatus
	if err := d.db.Raw("SELECT status FROM queue_jobs WHERE id = ?", job).Scan(&status).Error; err != nil {
		return err
	}

	// handleJob reports only whether it processed the job, so a failure is read from the row.
	if status == model.QueueJobStatusProcessed || status == model.QueueJobStatusFailed {
		d.settles[job] = append(d.settles[job], "Go")
	}

	return nil
}

// goLosesItsClaim breaks the connection of Go's claim, then lets the work end.
func (d *bothDrive) goLosesItsClaim(works bool) error {
	job, ticks := d.goSide.held, d.goSide.heldTicks

	if err := d.breakClaim(bothGoClaims); err != nil {
		return err
	}

	if err := d.goSide.finish(works); err == nil {
		d.settles[job] = append(d.settles[job], "Go")
	}

	return d.age(ticks, "id = ?", job)
}

func (d *bothDrive) rustFinishes(works bool) error {
	if works {
		return d.rustAnswers("finish up")
	}

	return d.rustAnswers("finish down")
}

// rustLosesItsClaim breaks the connection of the worker's claim, then lets the work end.
func (d *bothDrive) rustLosesItsClaim() error {
	return d.rustAnswers("finish up", func() error { return d.breakClaim(bothRust) })
}

// rustIsKilled ends the process with SIGKILL. The next step starts a new one.
func (d *bothDrive) rustIsKilled() error {
	job, ticks, err := d.rustHolds()
	if err != nil {
		return err
	}

	if job == "" {
		// The worker held only refusals.
		return d.killRust()
	}

	start, err := d.heldStart(job)
	if err != nil {
		return err
	}

	if err := d.killRust(); err != nil {
		return err
	}

	if err := d.passPause(start); err != nil {
		return err
	}

	return d.age(ticks, "id = ?", job)
}

// The row version still visible while the claim holds the job, and the note that
// the worker committed on its other connection before it reached the handler.
type driveStart struct {
	job, version, claim string
}

func (d *bothDrive) heldStart(job string) (driveStart, error) {
	start := driveStart{job: job}
	err := d.db.Raw(
		`SELECT j.xmin::text, s.claim::text
		 FROM queue_jobs j JOIN queue_job_starts s ON s.job_id = j.id AND s.queue = j.queue
		 WHERE j.id = ? AND j.queue = ? AND j.status IN ('pending', 'retry')
		   AND s.claim IS NOT NULL AND s.pauses = 0`,
		job, driveQueue,
	).Row().Scan(&start.version, &start.claim)
	if err != nil {
		return driveStart{}, fmt.Errorf("read the start of held job %q: %w", job, err)
	}

	return start, nil
}

// lost_claims.spock drives the pause after a worker dies. In both_workers.spock
// the job is due again at once. Pass only this pause, after checking that the
// claim rolled back: the same job version must be free and the lost start its own.
func (d *bothDrive) passPause(start driveStart) error {
	removed := d.db.Exec(
		`DELETE FROM queue_job_starts s USING
		   (SELECT id, queue FROM queue_jobs
		    WHERE id = ? AND queue = ? AND xmin::text = ? FOR UPDATE SKIP LOCKED) AS j
		 WHERE s.job_id = j.id AND s.queue = j.queue AND s.claim = ?::uuid
		   AND public.queue_job_lost_claim(j.id) = 0`,
		start.job, driveQueue, start.version, start.claim,
	)
	if removed.Error != nil {
		return removed.Error
	}

	if removed.RowsAffected != 1 {
		return fmt.Errorf("the killed worker did not leave its start and release job %q unchanged", start.job)
	}

	return nil
}

// killRust returns once PostgreSQL has noticed, and so has rolled the worker's claim back.
func (d *bothDrive) killRust() error {
	d.rust.kill()
	clear(d.refused)

	return d.awaitNone("SELECT count(*)"+bothConnections, bothRust)
}

// rustAnswers sends the worker a command and notes what it says became of the job. What happens
// before the command happens after the driver has read which row the worker has locked.
func (d *bothDrive) rustAnswers(command string, before ...func() error) error {
	job, ticks, err := d.rustHolds()
	if err != nil {
		return err
	}

	for _, happens := range before {
		if err := happens(); err != nil {
			return err
		}
	}

	reply, err := d.rust.ask(command)
	if err != nil {
		return err
	}

	switch reply.Outcome {
	case "holds", "empty":
		return nil
	case "processed", "failed":
		d.settles[reply.Job] = append(d.settles[reply.Job], "Rust")

		return nil
	case "retry":
		return nil
	case "abstained":
		d.refused[reply.Job] = true

		return d.age(ticks, "id = ?", job)
	case "error":
		if command == "poll" {
			return fmt.Errorf("the worker's poll failed: %s", reply.Error)
		}

		return d.age(ticks, "id = ?", job)
	default:
		return fmt.Errorf("unexpected outcome %q", reply.Outcome)
	}
}

// breakClaim closes the one connection of an application that has a transaction open.
func (d *bothDrive) breakClaim(application string) error {
	var broken int64

	const open = bothConnections + " AND state = 'idle in transaction'"
	if err := d.db.Raw("SELECT count(pg_terminate_backend(pid)) "+open, application).Scan(&broken).Error; err != nil {
		return err
	}

	if broken != 1 {
		return fmt.Errorf("%s has %d open claims, want 1", application, broken)
	}

	return d.awaitNone("SELECT count(*) "+open, application)
}

func (d *bothDrive) awaitNone(count string, args ...any) error {
	for deadline := time.Now().Add(bothTimeout); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		var left int64
		if err := d.db.Raw(count, args...).Scan(&left).Error; err != nil {
			return err
		}

		if left == 0 {
			return nil
		}
	}

	return errors.New("a connection did not close")
}

func (d *bothDrive) enqueue(job string, priority int, due bool) error {
	payload, err := d.goSide.work.Payload(bothInfoHash(job))
	if err != nil {
		return err
	}

	now := time.Now()
	runAfter := now.Add(driveTick / 2)

	if due {
		runAfter = now.Add(-driveTick / 2)
	}

	return d.exec(
		`INSERT INTO queue_jobs
		 (id, fingerprint, queue, status, payload, priority, max_retries, run_after, archival_duration, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		job, job, driveQueue, model.QueueJobStatusPending, payload, priority, driveMaxRetries, runAfter,
		model.Duration(7*24*time.Hour), now,
	)
}

// bothInfoHash gives each job a torrent of its own.
func bothInfoHash(job string) string {
	return fmt.Sprintf("%040x", job)
}

func (d *bothDrive) torrentArrives(job string) error {
	now := time.Now()

	if err := d.exec(
		`INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at)
		 VALUES (decode(?, 'hex'), 'Synthetic Story 1999 1080p BluRay x264.mkv', 4000000000, false, 'single', ?, ?)`,
		bothInfoHash(job), now, now,
	); err != nil {
		return err
	}

	return d.exec(
		`INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
		 VALUES ('dht', decode(?, 'hex'), ?, ?)`,
		bothInfoHash(job), now, now,
	)
}

// tick moves run_after back, except on rows that a claim has locked: those catch up afterwards.
func (d *bothDrive) tick() error {
	locked, err := d.locked()
	if err != nil {
		return err
	}

	if d.goSide.held != "" {
		d.goSide.heldTicks++
	}

	if d.rust.held {
		d.rust.heldTicks++
	}

	return d.age(1, "NOT id = ANY(string_to_array(?, ','))", strings.Join(locked, ","))
}

func (d *bothDrive) age(ticks int, where string, args ...any) error {
	return d.exec(
		"UPDATE queue_jobs SET run_after = run_after - ? * interval '1 second' WHERE "+where,
		append([]any{(time.Duration(ticks) * driveTick).Seconds()}, args...)...,
	)
}

// exec fails rather than wait for a row that a worker has locked.
func (d *bothDrive) exec(sql string, args ...any) error {
	return d.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SET LOCAL lock_timeout = '5s'").Error; err != nil {
			return err
		}

		return tx.Exec(sql, args...).Error
	})
}

// locked asks PostgreSQL which rows a claim holds, rather than either worker.
func (d *bothDrive) locked() ([]string, error) {
	var ids []string
	err := d.db.Raw(
		`WITH free AS (SELECT id FROM queue_jobs FOR UPDATE SKIP LOCKED)
		 SELECT id FROM queue_jobs WHERE id NOT IN (SELECT id FROM free) ORDER BY id`,
	).Scan(&ids).Error

	return ids, err
}

// rustHolds is the locked row that isn't Go's, and how long it has been locked.
func (d *bothDrive) rustHolds() (job string, ticks int, err error) {
	locked, err := d.locked()
	if err != nil || !d.rust.held {
		return "", 0, err
	}

	for _, id := range locked {
		if id != d.goSide.held {
			return id, d.rust.heldTicks, nil
		}
	}

	return "", 0, errors.New("the worker works on a job that it has not locked")
}

// state reads the queue, its locks and what was written back from PostgreSQL.
func (d *bothDrive) state() (map[string]any, error) {
	var jobs []model.QueueJob
	if err := d.db.Order("id").Find(&jobs).Error; err != nil {
		return nil, err
	}

	locked, err := d.locked()
	if err != nil {
		return nil, err
	}

	goHolds, rustHolds := []string{}, []string{}

	for _, id := range locked {
		if id == d.goSide.held {
			goHolds = append(goHolds, id)
		} else {
			rustHolds = append(rustHolds, id)
		}
	}

	if d.goSide.held != "" && len(goHolds) == 0 {
		return nil, errors.New("Go works on a job that it has not locked")
	}

	if d.rust.held != (len(rustHolds) == 1) {
		return nil, fmt.Errorf("the worker holds a job: %v, but it has locked %v", d.rust.held, rustHolds)
	}

	now := time.Now()
	status, priority, retries, overdue := [][2]any{}, [][2]any{}, [][2]any{}, [][2]any{}
	settles, settledBy := [][2]any{}, [][2]any{}
	refused, torrents, written := []string{}, []string{}, []string{}

	for _, job := range jobs {
		name, waiting, err := driveStatus(job.Status)
		if err != nil {
			return nil, err
		}

		status = append(status, [2]any{job.ID, name})
		priority = append(priority, [2]any{job.ID, job.Priority})
		retries = append(retries, [2]any{job.ID, job.Retries})
		by := d.settles[job.ID]
		settles = append(settles, [2]any{job.ID, len(by)})

		if len(by) > 0 {
			settledBy = append(settledBy, [2]any{job.ID, by[len(by)-1]})
		}

		if d.refused[job.ID] {
			refused = append(refused, job.ID)
		}

		if waiting {
			ticks := int(math.Floor(float64(now.Sub(job.RunAfter)) / float64(driveTick)))

			switch {
			case job.ID == d.goSide.held:
				ticks += d.goSide.heldTicks
			case slices.Contains(rustHolds, job.ID):
				ticks += d.rust.heldTicks
			}

			overdue = append(overdue, [2]any{job.ID, min(ticks, bothHorizon)})
		}

		var rows struct{ Torrents, Contents int }
		if err := d.db.Raw(
			`SELECT (SELECT count(*) FROM torrents WHERE info_hash = decode(@hash, 'hex')) AS torrents,
			        (SELECT count(*) FROM torrent_contents WHERE info_hash = decode(@hash, 'hex')) AS contents`,
			map[string]any{"hash": bothInfoHash(job.ID)},
		).Scan(&rows).Error; err != nil {
			return nil, err
		}

		if rows.Contents > 1 {
			return nil, fmt.Errorf("the torrent of %s has %d content rows", job.ID, rows.Contents)
		}

		if rows.Torrents == 1 {
			torrents = append(torrents, job.ID)
		}

		if rows.Contents == 1 {
			written = append(written, job.ID)
		}
	}

	return map[string]any{
		"mode":       d.mode,
		"admission":  d.admission,
		"moves":      d.moves,
		"status":     status,
		"priority":   priority,
		"retries":    retries,
		"overdue":    overdue,
		"torrents":   torrents,
		"written":    written,
		"go":         goHolds,
		"rust":       rustHolds,
		"refused":    refused,
		"settled_by": settledBy,
		"settles":    settles,
	}, nil
}

// goSide is Go's queue server with its real handler. It waits for the driver before it works, or
// at its first request to TMDB, when it has read the torrent and has written nothing.
type goSide struct {
	claims *dao.Query
	work   ProcessTorrent
	// Go polls nothing for a disabled queue, since it has no handler then.
	handler      *serverHandler
	pausesAtTmdb bool
	// The job that runs and has not asked TMDB for anything yet.
	unpaused atomic.Pointer[string]

	entered chan string
	works   chan bool
	done    chan error

	held      string
	heldTicks int
}

func (g *goSide) restart(config Config) error {
	g.entered, g.works, g.done = make(chan string), make(chan bool), make(chan error, 1)

	handlers, err := driveServerHandlers(g.claims, config, []RegisteredHandler{{
		Name: driveQueue,
		Handler: lazy.New(func() (handler.Handler, error) {
			return handler.New(driveQueue, func(ctx context.Context, job model.QueueJob) error {
				if g.pausesAtTmdb {
					g.unpaused.Store(&job.ID)

					return g.work.Handler(ctx, job)
				}

				g.entered <- job.ID

				if !<-g.works {
					return errors.New("the step says that something is down")
				}

				return g.work.Handler(ctx, job)
			}), nil
		}),
	}}, newJobsClaimedTotal())
	if err != nil {
		return err
	}

	g.handler = nil
	if len(handlers) > 0 {
		g.handler = &handlers[0]
	}

	return nil
}

func (g *goSide) askedTmdb() {
	if job := g.unpaused.Swap(nil); job != nil {
		g.entered <- *job
		<-g.works
	}
}

func (g *goSide) poll() error {
	if g.handler == nil {
		return nil
	}

	go func() {
		_, _, err := g.handler.handleJob(context.Background())
		g.done <- err
	}()

	select {
	case g.held = <-g.entered:
		g.heldTicks = 0

		return nil
	case err := <-g.done:
		return err
	case <-time.After(bothTimeout):
		return errors.New("Go's poll neither claimed a job nor ended")
	}
}

func (g *goSide) finish(works bool) error {
	g.works <- works
	g.held, g.heldTicks = "", 0

	select {
	case err := <-g.done:
		return err
	case <-time.After(bothTimeout):
		return errors.New("Go's job did not end")
	}
}

// rustSide is the process that runs the real worker: tests/worker_pg/beside_go.rs.
type rustSide struct {
	maxPriority int
	mistake     string
	dsn         string
	sole        bool

	process *exec.Cmd
	in      io.WriteCloser
	replies chan rustReply

	held      bool
	heldTicks int
}

type rustReply struct {
	Outcome string `json:"outcome"`
	Job     string `json:"job"`
	Error   string `json:"error"`
}

func (r *rustSide) start() error {
	maxPriority, maxExcluded := r.maxPriority, 1_024

	switch r.mistake {
	case bothHighPriorityBound:
		maxPriority++
	case bothForgetsRefusals:
		maxExcluded = 0
	}

	r.process = exec.Command(
		os.Getenv("SPOCK_DRIVE_RUST"), "--ignored", "--exact", "beside_go::drive", "--nocapture",
	)
	r.process.Env = append(
		os.Environ(),
		"BITMAGNET_BESIDE_GO_DATABASE_URL="+r.dsn,
		fmt.Sprintf("BITMAGNET_BESIDE_GO_MAX_PRIORITY=%d", maxPriority),
		fmt.Sprintf("BITMAGNET_BESIDE_GO_MAX_EXCLUDED=%d", maxExcluded),
		fmt.Sprintf("BITMAGNET_BESIDE_GO_SOLE=%t", r.sole),
	)
	r.process.Stderr = os.Stderr

	out, err := r.process.StdoutPipe()
	if err != nil {
		return err
	}

	if r.in, err = r.process.StdinPipe(); err != nil {
		return err
	}

	if err := r.process.Start(); err != nil {
		return err
	}

	replies := make(chan rustReply, 1)
	r.replies = replies

	go func() {
		defer close(replies)

		for lines := bufio.NewScanner(out); lines.Scan(); {
			// libtest writes the start of its own line before the first reply.
			_, line, isReply := strings.Cut(lines.Text(), bothRustReply)
			if !isReply {
				continue
			}

			var reply rustReply
			if err := json.Unmarshal([]byte(line), &reply); err != nil {
				reply = rustReply{Outcome: "unreadable", Error: line}
			}

			replies <- reply
		}
	}()

	if ready, err := r.reply(); err != nil || ready.Outcome != "ready" {
		return fmt.Errorf("the worker did not start: %v %w", ready, err)
	}

	return nil
}

func (r *rustSide) ask(command string) (rustReply, error) {
	if r.process == nil {
		if err := r.start(); err != nil {
			return rustReply{}, err
		}
	}

	if _, err := fmt.Fprintln(r.in, command); err != nil {
		return rustReply{}, err
	}

	reply, err := r.reply()
	r.held, r.heldTicks = reply.Outcome == "holds", 0

	return reply, err
}

func (r *rustSide) reply() (rustReply, error) {
	select {
	case reply, open := <-r.replies:
		if !open {
			return rustReply{}, errors.New("the worker's process ended")
		}

		return reply, nil
	case <-time.After(bothTimeout):
		return rustReply{}, errors.New("the worker did not answer")
	}
}

func (r *rustSide) kill() {
	if r.process != nil {
		_ = r.process.Process.Kill()
		_ = r.process.Wait()
	}

	r.process, r.held, r.heldTicks = nil, false, 0
}
