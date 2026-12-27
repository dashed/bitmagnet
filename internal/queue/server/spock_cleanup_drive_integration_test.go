//go:build integration

package server

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/bitmagnet-io/bitmagnet/internal/spockdrive"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

const (
	// Side in queue_cleanup.spock, and the name of that cleaner's connections.
	cleanupGo   = "Go"
	cleanupRust = "Rust"
	// The worker that claims and settles jobs. It is Go's.
	cleanupWorker = "drive-worker"
	// The driver lets a cleaner sweep. Without that, Go's gets an error so often.
	cleanupInterval = 25 * time.Millisecond
	cleanupTimeout  = 30 * time.Second
	// A process that has nothing to wait for has ended by then.
	cleanupPrompt = 3 * time.Second
	// How long a side may take to say that a sweep has succeeded, if it says so at all.
	cleanupSays = 2 * time.Second
	// drive-queue-cleanup.sh runs the driver at the top of the repository.
	cleanupRoles = "testdata/roles/process_torrent_batch.sql"
	// Both sides have this metric. It is 0 before their first sweep.
	cleanupMetric = "bitmagnet_queue_cleanup_last_success_timestamp_seconds"
	openSweeps    = "FROM drive.cleaner_locks WHERE side = ? AND opened"
)

// cleanupStage gives each cleaner a clock that the driver sets, and stops its sweeps where the driver
// says.
//
//go:embed spock_cleanup_drive.sql
var cleanupStage string

// TestSpockDriveCleanup isn't a test of its own. `spock test` starts it through
// docs/dev/rust-rewrite/spec/drive-queue-cleanup.sh and names the steps of queue_cleanup.spock.
func TestSpockDriveCleanup(t *testing.T) {
	words := strings.Fields(os.Getenv("SPOCK_DRIVE_CLEANUP"))
	if len(words) == 0 {
		t.Skip("SPOCK_DRIVE_CLEANUP not set, run by spock test")
	}

	mostSweeps, err := strconv.Atoi(strings.TrimPrefix(words[0], "sweeps="))
	if err != nil || len(words) < 2 {
		t.Fatalf("SPOCK_DRIVE_CLEANUP=%q: %v", words, err)
	}

	jobs := words[1]
	if jobs != "jobs=none" && jobs != "jobs=always" {
		t.Fatalf("SPOCK_DRIVE_CLEANUP=%q", words)
	}

	mistake := strings.Join(words[2:], " ")

	switch mistake {
	case "", "deletes-nothing", "ignores-the-status", "deletes-at-the-cutoff", "nobody-runs-rust":
	default:
		t.Fatalf("unknown mistake %q", mistake)
	}

	var name string
	// The roles can only go once the database is gone, which the next line sees to.
	t.Cleanup(func() { dropCleanupRoles(t, name) })

	query := newIntegrationQuery(t)
	db := query.QueueJob.UnderlyingDB()

	if err := db.Raw("SELECT current_database()").Scan(&name).Error; err != nil {
		t.Fatalf("read the database's name: %v", err)
	}

	roles, err := os.ReadFile(cleanupRoles)
	if err != nil {
		t.Fatalf("read the rights of the worker: %v", err)
	}

	rights := strings.NewReplacer("{owner}", name+"_owner", "{runtime}", name+"_runtime").Replace(string(roles))
	if err := db.Exec(rights + cleanupStage).Error; err != nil {
		t.Fatalf("set the stage: %v", err)
	}

	locks, err := openDriveQuery(t, driveDSN(t, name, "drive-locks")).QueueJob.UnderlyingDB().DB()
	if err != nil {
		t.Fatal(err)
	}

	holds, err := locks.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = holds.Close() })

	d := &cleanupDrive{
		mistake:    mistake,
		alwaysBusy: jobs == "jobs=always",
		mostSweeps: mostSweeps,
		db:         db,
		holds:      holds,
		worker:     newCleanupWorker(t, driveDSN(t, name, cleanupWorker)),
		sides:      map[string]*cleanupSide{},
	}

	for side, options := range map[string]string{
		cleanupGo: "",
		// The batch worker's role, which can call functions and nothing else.
		cleanupRust: "%20-c%20role%3D" + name + "_runtime",
	} {
		proxy, dsn := newCleanupProxy(t, cleanerDSN(t, name, side, options))

		var cleans cleaner = &goCleaner{t: t, dsn: dsn}
		if side == cleanupRust {
			cleans = &rustCleaner{dsn: dsn}
		}

		d.sides[side] = &cleanupSide{name: side, cleaner: cleans, proxy: proxy}
	}

	defer func() {
		if err := d.stop(); err != nil {
			t.Errorf("stop the cleaners: %v", err)
		}
	}()

	spockdrive.Serve(t, d.answer)
}

func dropCleanupRoles(t *testing.T, database string) {
	t.Helper()

	server, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = server.Close() }()

	if _, err := server.Exec(
		"DROP ROLE IF EXISTS " + database + "_owner, " + database + "_runtime",
	); err != nil {
		t.Errorf("drop the roles: %v", err)
	}
}

// cleanerDSN has a cleaner find what the stage puts in front of PostgreSQL's own.
func cleanerDSN(t *testing.T, database, application, options string) string {
	t.Helper()

	dsn, err := url.Parse(driveDSN(t, database, application))
	if err != nil {
		t.Fatal(err)
	}

	// Not url.Values, which writes a space as a plus: neither side reads that.
	dsn.RawQuery += "&options=-c%20search_path%3Ddrive,public,pg_catalog" + options

	return dsn.String()
}

// cleanupJob is a Job of the model: what it asks for, and which of the jobs that ask for it.
type cleanupJob struct {
	ask  string
	copy int
}

func (j *cleanupJob) UnmarshalJSON(data []byte) error {
	return json.Unmarshal(data, &[]any{&j.ask, &j.copy})
}

func (j cleanupJob) MarshalJSON() ([]byte, error) {
	return json.Marshal([]any{j.ask, j.copy})
}

func (j cleanupJob) id() string {
	return fmt.Sprintf("%s/%d", j.ask, j.copy)
}

func cleanupJobOf(id string) (cleanupJob, error) {
	ask, copied, _ := strings.Cut(id, "/")
	number, err := strconv.Atoi(copied)

	return cleanupJob{ask, number}, err
}

// cleanupDrive is the queue, its two real cleaners, a worker, and the passing of time.
type cleanupDrive struct {
	mistake string
	// The worker that has the Rust cleaner always finds a job. Otherwise it never does.
	alwaysBusy bool
	mostSweeps int
	db         *gorm.DB
	// Has the lock that a held sweep waits for.
	holds  *sql.Conn
	worker *cleanupWorkerSide
	sides  map[string]*cleanupSide

	// The time. A tick is a microsecond, the least that PostgreSQL tells apart.
	now                     time.Time
	switches, kills, errors int
}

// cleaner is the real thing.
type cleaner interface {
	start() error
	// again has it sweep now, and not only after its pause.
	again() error
	// stop asks it to stop.
	stop() error
	// kill returns once it no longer runs.
	kill()
	running() bool
	metrics() (string, error)
}

type cleanupSide struct {
	name    string
	cleaner cleaner
	proxy   *cleanupProxy

	asked    bool
	stopping bool
	// The sweeps that were committed before this process started.
	before int
	// The metric when it was last read, or "0", and how often it has changed since the start.
	said  string
	swept int
	// The sweeps whose answer was lost.
	unheard int
}

func (d *cleanupDrive) answer(request spockdrive.Request) (map[string]any, error) {
	var err error

	switch request.Op {
	case spockdrive.Reset:
		err = d.reset()
	case spockdrive.Step:
		err = d.step(strings.TrimPrefix(request.Action, "State::"), request.Args)
	default:
		err = fmt.Errorf("unknown op %q", request.Op)
	}

	if err != nil {
		return nil, err
	}

	return d.state()
}

func (d *cleanupDrive) stop() error {
	for _, side := range d.sides {
		if err := d.end(side); err != nil {
			return err
		}

		side.asked, side.stopping = false, false
		side.before, side.said, side.swept, side.unheard = 0, "0", 0, 0
	}

	return d.worker.letGo()
}

func (d *cleanupDrive) reset() error {
	if err := d.stop(); err != nil {
		return err
	}

	for _, statement := range []string{
		"DELETE FROM queue_jobs",
		"DELETE FROM drive.sweeps",
	} {
		if err := d.exec(statement); err != nil {
			return err
		}
	}

	if err := d.exec("UPDATE drive.cleaner SET mistake = ?", d.mistake); err != nil {
		return err
	}

	if d.alwaysBusy {
		// The worker gives it back each time. It is as old as a job that a wrong cleaner would delete.
		if err := d.exec(
			`INSERT INTO queue_jobs
			 (id, fingerprint, queue, status, payload, run_after, ran_at, archival_duration, created_at)
			 VALUES ('busy', 'busy', 'process_torrent_batch', 'retry', '{}', now() - interval '30 days',
			   now() - interval '30 days', '1 hour', now() - interval '30 days')`,
		); err != nil {
			return err
		}
	}

	// An hour ahead, so that a job can run now and has some time left.
	d.now = time.Now().Add(time.Hour).Truncate(time.Microsecond)
	d.switches, d.kills, d.errors = 0, 0, 0

	// Go cleans up from the start. The model counts its sweeps from the next one.
	side := d.sides[cleanupGo]
	side.asked = true

	if err := d.start(side); err != nil {
		return err
	}

	side.before, side.swept = side.before+1, 0

	return nil
}

func (d *cleanupDrive) step(action string, args []json.RawMessage) error {
	var (
		job     cleanupJob
		end     string
		keeps   int
		side    string
		commits bool
	)

	read := func(into ...any) error { return spockdrive.Args(args, into...) }

	switch action {
	case stepEnqueue, "claim":
		if err := read(&job); err != nil {
			return err
		}

		if action == "claim" {
			return d.worker.claim(job)
		}

		return d.enqueue(job)
	case "settle", "finish_by_hand":
		if err := read(&job, &end, &keeps); err != nil {
			return err
		}

		if action == "settle" {
			return d.settle(job, end, keeps)
		}

		return d.finishByHand(job, end, keeps)
	case "tick":
		d.now = d.now.Add(time.Microsecond)

		return nil
	case "kill":
		if err := read(&side, &commits); err != nil {
			return err
		}

		return d.kill(d.sides[side], commits)
	}

	if err := read(&side); err != nil {
		return err
	}

	switch action {
	case "sweep":
		return d.sweep(d.sides[side])
	case "hold":
		return d.hold(d.sides[side])
	case "let_go":
		return d.letGo(d.sides[side])
	case "fail":
		return d.fail(d.sides[side])
	case "lose_answer":
		return d.loseAnswer(d.sides[side])
	case "turn_on":
		d.switches++

		return d.turnOn(d.sides[side])
	case "turn_off":
		d.switches++

		return d.turnOff(d.sides[side])
	case "start_again":
		return d.start(d.sides[side])
	default:
		return fmt.Errorf("unknown action %q", action)
	}
}

// enqueue adds a job that a cleaner would delete, if it did not look at the status.
func (d *cleanupDrive) enqueue(job cleanupJob) error {
	status, ranAt := model.QueueJobStatusPending, "NULL"
	if job.copy%2 == 1 {
		status, ranAt = model.QueueJobStatusRetry, "now() - interval '30 days'"
	}

	return d.exec(
		`INSERT INTO queue_jobs
		 (id, fingerprint, queue, status, payload, run_after, ran_at, archival_duration, created_at)
		 VALUES (?, ?, ?, ?, '{}', now() - interval '30 days', `+ranAt+`, '1 hour', now() - interval '30 days')`,
		job.id(), job.ask, driveQueue, status,
	)
}

func (d *cleanupDrive) settle(job cleanupJob, end string, keeps int) error {
	if err := d.worker.settle(job, end == driveProcessed); err != nil {
		return err
	}

	return d.keep(job, keeps)
}

func (d *cleanupDrive) finishByHand(job cleanupJob, end string, keeps int) error {
	if err := d.exec(
		"UPDATE queue_jobs SET status = ?, ran_at = NULL WHERE id = ?", strings.ToLower(end), job.id(),
	); err != nil {
		return err
	}

	return d.keep(job, keeps)
}

// keep sets how long a job is kept, from when it ran, or could have run first.
func (d *cleanupDrive) keep(job cleanupJob, ticks int) error {
	return d.exec(
		`UPDATE queue_jobs SET archival_duration = ?::timestamptz - `+cleanupRanAt+` WHERE id = ?`,
		d.now.Add(time.Duration(ticks)*time.Microsecond), job.id(),
	)
}

const cleanupRanAt = "coalesce(ran_at, greatest(run_after, created_at))"

// permit lets a cleaner sweep once, at the time that it is.
func (d *cleanupDrive) permit(side *cleanupSide, held bool) error {
	return d.exec(
		`UPDATE drive.cleaner SET now = ?, held = ?, permitted = drive.begun(side) + 1,
		 permitted_at = clock_timestamp() WHERE side = ?`,
		d.now, held, side.name,
	)
}

func (d *cleanupDrive) sweep(side *cleanupSide) error {
	if err := d.permit(side, false); err != nil {
		return err
	}

	if err := side.cleaner.again(); err != nil {
		return err
	}

	return d.await(side)
}

func (d *cleanupDrive) start(side *cleanupSide) error {
	if d.mistake == "nobody-runs-rust" && side.name == cleanupRust {
		return nil
	}

	committed, err := d.committed(side)
	if err != nil {
		return err
	}

	side.before, side.said, side.swept, side.unheard, side.stopping = committed, "0", 0, 0, false

	if err := d.permit(side, false); err != nil {
		return err
	}

	if err := side.cleaner.start(); err != nil {
		return err
	}

	return d.await(side)
}

func (d *cleanupDrive) turnOn(side *cleanupSide) error {
	side.asked = true

	return d.start(side)
}

func (d *cleanupDrive) hold(side *cleanupSide) error {
	if err := d.lock("SELECT pg_advisory_lock(hashtext($1))", side); err != nil {
		return err
	}

	if err := d.permit(side, true); err != nil {
		return err
	}

	if err := side.cleaner.again(); err != nil {
		return err
	}

	return d.await(side)
}

func (d *cleanupDrive) letGo(side *cleanupSide) error {
	if err := d.lock("SELECT pg_advisory_unlock(hashtext($1))", side); err != nil {
		return err
	}

	if err := d.goesOn(side); err != nil {
		return err
	}

	if side.stopping {
		if err := side.ends(); err != nil {
			return err
		}
	}

	return d.otherGoesOn(side)
}

// fail ends the statement of a held sweep from outside.
func (d *cleanupDrive) fail(side *cleanupSide) error {
	d.errors++

	var cancelled bool
	if err := d.db.Raw(
		"SELECT CASE WHEN count(*) = 1 THEN pg_cancel_backend(min(pid)) ELSE false END "+openSweeps+" AND sweeping",
		side.name,
	).Scan(&cancelled).Error; err != nil {
		return err
	}

	if !cancelled {
		return fmt.Errorf("could not cancel exactly one held sweep of %s", side.name)
	}

	if err := d.awaitNoWait(side); err != nil {
		return err
	}

	if err := d.lock("SELECT pg_advisory_unlock(hashtext($1))", side); err != nil {
		return err
	}

	if err := d.await(side); err != nil {
		return err
	}

	if side.stopping {
		if err := side.ends(); err != nil {
			return err
		}
	}

	return d.otherGoesOn(side)
}

// loseAnswer lets a held sweep commit, and breaks its connection before the cleaner hears of that.
func (d *cleanupDrive) loseAnswer(side *cleanupSide) error {
	d.errors++

	before, err := d.committed(side)
	if err != nil {
		return err
	}

	side.proxy.lose.Store(true)

	if err := d.lock("SELECT pg_advisory_unlock(hashtext($1))", side); err != nil {
		return err
	}

	select {
	case <-side.proxy.lost:
	case <-time.After(cleanupTimeout):
		return fmt.Errorf("%s ends no transaction", side.name)
	}

	if after, err := d.committed(side); err != nil || after != before+1 {
		return fmt.Errorf("%d sweeps of %s are committed, want %d: %w", after, side.name, before+1, err)
	}

	side.unheard++

	if err := d.awaitNoWait(side); err != nil {
		return err
	}

	if side.stopping {
		if err := side.ends(); err != nil {
			return err
		}
	} else {
		// If it takes silence for a success, it says so at once.
		time.Sleep(50 * time.Millisecond)

		if err := d.await(side); err != nil {
			return err
		}
	}

	return d.otherGoesOn(side)
}

func (d *cleanupDrive) turnOff(side *cleanupSide) error {
	at, err := d.at(side)
	if err != nil {
		return err
	}

	side.asked, side.stopping = false, true

	if err := side.cleaner.stop(); err != nil {
		return err
	}

	if err := side.ends(); err != nil {
		return err
	}

	// PostgreSQL ends the statement too, though what that waits for is still there.
	if err := d.awaitNoWait(side); err != nil {
		return err
	}

	if at.sweeping {
		if err := d.lock("SELECT pg_advisory_unlock(hashtext($1))", side); err != nil {
			return err
		}
	}

	return d.otherGoesOn(side)
}

func (d *cleanupDrive) kill(side *cleanupSide, commits bool) error {
	d.kills++

	if commits {
		if err := d.letGo(side); err != nil {
			return err
		}
	}

	if err := d.end(side); err != nil {
		return err
	}

	committed, err := d.committed(side)
	side.before, side.said, side.swept, side.unheard = committed, "0", 0, 0

	if err != nil {
		return err
	}

	return d.otherGoesOn(side)
}

// end leaves nothing of a cleaner, whatever it was doing.
func (d *cleanupDrive) end(side *cleanupSide) error {
	side.cleaner.kill()

	// PostgreSQL does not notice that a client is gone while its statement waits.
	if err := d.exec("SELECT pg_terminate_backend(pid) "+bothConnections, side.name); err != nil {
		return err
	}

	// Only its own: the other cleaner's sweep may be held as well.
	if err := d.lock("SELECT pg_advisory_unlock(hashtext($1))", side); err != nil {
		return err
	}

	return d.awaitTrue(
		"SELECT count(*) = 0 "+bothConnections, "the cleaner's connections do not close", side.name,
	)
}

// ends waits for a cleaner that was told to stop and has nothing left to do.
func (side *cleanupSide) ends() error {
	for deadline := time.Now().Add(cleanupPrompt); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if !side.cleaner.running() {
			side.stopping = false

			return nil
		}
	}

	return fmt.Errorf("%s still runs %s after it was told to stop", side.name, cleanupPrompt)
}

// otherGoesOn waits for the other cleaner, if it had to wait for this one.
func (d *cleanupDrive) otherGoesOn(side *cleanupSide) error {
	for _, other := range d.sides {
		at, err := d.at(other)
		if err != nil {
			return err
		}

		if other == side || !other.cleaner.running() || !at.open || at.sweeping {
			continue
		}

		if err := d.goesOn(other); err != nil {
			return err
		}

		if other.stopping {
			return other.ends()
		}
	}

	return nil
}

// cleanupAt is what PostgreSQL knows of a cleaner.
type cleanupAt struct {
	open, sweeping, stuck bool
	rows                  []string
}

func (d *cleanupDrive) at(side *cleanupSide) (cleanupAt, error) {
	var at struct {
		Open, Sweeping, Stuck bool
		Rows                  string
	}

	err := d.db.Raw(
		`WITH cleaner AS (SELECT backend_xid, sweeping, stuck `+openSweeps+`)
		 SELECT EXISTS (SELECT FROM cleaner) AS open,
		   EXISTS (SELECT FROM cleaner WHERE sweeping) AS sweeping,
		   EXISTS (SELECT FROM cleaner WHERE stuck) AS stuck,
		   (SELECT coalesce(string_agg(id, ',' ORDER BY id), '') FROM queue_jobs
		    WHERE xmax::text IN (SELECT backend_xid::text FROM cleaner)) AS rows`,
		side.name,
	).Scan(&at).Error

	return cleanupAt{at.Open, at.Sweeping, at.Stuck, strings.FieldsFunc(at.Rows, func(r rune) bool {
		return r == ','
	})}, err
}

func (d *cleanupDrive) committed(side *cleanupSide) (int, error) {
	var sweeps int
	err := d.db.Raw("SELECT count(*) FROM drive.sweeps WHERE side = ?", side.name).Scan(&sweeps).Error

	return sweeps, err
}

// await returns once the sweep that a cleaner may make is over, or stops at a lock.
func (d *cleanupDrive) await(side *cleanupSide) error {
	reminded := time.Now()

	for deadline := time.Now().Add(cleanupTimeout); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		at, err := d.at(side)
		if err != nil {
			return err
		}

		if at.sweeping || at.stuck {
			return nil
		}

		over, err := d.sweepIsOver(side)
		if err != nil {
			return err
		}

		if over {
			return d.listen(side)
		}

		// The process may not have reached its pause when it was told to end it.
		if time.Since(reminded) > time.Second {
			reminded = time.Now()

			if err := side.cleaner.again(); err != nil {
				return err
			}
		}
	}

	return fmt.Errorf("%s did not sweep", side.name)
}

// sweepIsOver asks first whether the sweep has begun, and then whether it is still open: the other way
// round, all of it could happen in between.
func (d *cleanupDrive) sweepIsOver(side *cleanupSide) (bool, error) {
	var begun, over bool

	if err := d.db.Raw(
		"SELECT drive.begun(side) >= permitted FROM drive.cleaner WHERE side = ?", side.name,
	).Scan(&begun).Error; err != nil || !begun {
		return false, err
	}

	err := d.db.Raw("SELECT count(*) = 0 "+openSweeps, side.name).Scan(&over).Error

	return over, err
}

// listen reads what a cleaner says after a sweep that has committed.
func (d *cleanupDrive) listen(side *cleanupSide) error {
	committed, err := d.committed(side)
	if err != nil {
		return err
	}

	for deadline := time.Now().Add(cleanupSays); ; time.Sleep(time.Millisecond) {
		said, err := side.says()
		if err != nil {
			return err
		}

		if said != side.said {
			side.said = said
			side.swept++

			return nil
		}

		if committed-side.before-side.unheard == side.swept || time.Now().After(deadline) {
			return nil
		}
	}
}

func (side *cleanupSide) says() (string, error) {
	if !side.cleaner.running() {
		return side.said, nil
	}

	metrics, err := side.cleaner.metrics()
	if err != nil {
		return "", err
	}

	for _, line := range strings.Split(metrics, "\n") {
		if value, found := strings.CutPrefix(line, cleanupMetric+" "); found {
			return value, nil
		}
	}

	return "", fmt.Errorf("%s does not have %s", side.name, cleanupMetric)
}

// goesOn waits for the end of a sweep whose lock is free now. PostgreSQL says for a moment longer that it
// waits.
func (d *cleanupDrive) goesOn(side *cleanupSide) error {
	if err := d.awaitNoWait(side); err != nil {
		return err
	}

	return d.await(side)
}

func (d *cleanupDrive) awaitNoWait(side *cleanupSide) error {
	return d.awaitTrue(
		"SELECT count(*) = 0 "+openSweeps+" AND waiting",
		"the sweep still waits for a lock", side.name,
	)
}

func (d *cleanupDrive) awaitTrue(query, otherwise string, args ...any) error {
	for deadline := time.Now().Add(cleanupTimeout); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		var holds bool
		if err := d.db.Raw(query, args...).Scan(&holds).Error; err != nil {
			return err
		}

		if holds {
			return nil
		}
	}

	return errors.New(otherwise)
}

func (d *cleanupDrive) lock(statement string, side *cleanupSide) error {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()

	_, err := d.holds.ExecContext(ctx, statement, side.name)

	return err
}

// exec fails rather than wait for a row that a cleaner has locked.
func (d *cleanupDrive) exec(statement string, args ...any) error {
	return d.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SET LOCAL lock_timeout = '5s'").Error; err != nil {
			return err
		}

		return tx.Exec(statement, args...).Error
	})
}

// state reads the queue and its locks from PostgreSQL, and the rest from the cleaners.
func (d *cleanupDrive) state() (map[string]any, error) {
	rows, err := d.rows()
	if err != nil {
		return nil, err
	}

	asked, cleaners, swept, committed := []string{}, [][2]any{}, [][2]any{}, [][2]any{}

	for _, name := range []string{cleanupGo, cleanupRust} {
		side := d.sides[name]
		if side.asked {
			asked = append(asked, name)
		}

		cleaner, err := d.cleanerState(side)
		if err != nil {
			return nil, err
		}

		sweeps, err := d.committed(side)
		if err != nil {
			return nil, err
		}

		cleaners = append(cleaners, [2]any{name, cleaner})
		swept = append(swept, [2]any{name, d.count(side.swept)})
		committed = append(committed, [2]any{name, d.count(sweeps - side.before)})
	}

	return map[string]any{
		"rows":      rows,
		"asked":     asked,
		"cleaner":   cleaners,
		"swept":     swept,
		"committed": committed,
		"switches":  d.switches,
		"kills":     d.kills,
		"errors":    d.errors,
	}, nil
}

// count is `count` in queue_cleanup.spock, taken so often.
func (d *cleanupDrive) count(sweeps int) int {
	if sweeps == 0 {
		return 0
	}

	return (sweeps-1)%d.mostSweeps + 1
}

func (d *cleanupDrive) cleanerState(side *cleanupSide) (any, error) {
	if !side.cleaner.running() {
		if side.asked {
			return "Dead", nil
		}

		return "Off", nil
	}

	at, err := d.at(side)
	if err != nil {
		return nil, err
	}

	switch {
	case at.sweeping:
		jobs := []cleanupJob{}

		for _, id := range at.rows {
			job, err := cleanupJobOf(id)
			if err != nil {
				return nil, err
			}

			jobs = append(jobs, job)
		}

		return map[string]any{"Sweeping": map[string]any{"jobs": jobs, "stopping": side.stopping}}, nil
	case at.stuck:
		return map[string]any{"Stuck": map[string]any{"stopping": side.stopping}}, nil
	case side.stopping:
		return nil, fmt.Errorf("%s was told to stop, has nothing to do and still runs", side.name)
	default:
		return "Resting", nil
	}
}

func (d *cleanupDrive) rows() ([][2]any, error) {
	var found []struct {
		ID            string
		Status        model.QueueJobStatus
		Dated, Locked bool
		Left          int64
	}

	if err := d.db.Raw(
		`SELECT id, status, ran_at IS NOT NULL AS dated,
		   xmax::text IN (SELECT backend_xid::text `+bothConnections+` AND backend_xid IS NOT NULL) AS locked,
		   round(extract(epoch FROM `+cleanupRanAt+` + archival_duration - ?::timestamptz) * 1000000)::bigint AS left
		 FROM queue_jobs WHERE queue = ? ORDER BY id`,
		cleanupWorker, d.now, driveQueue,
	).Scan(&found).Error; err != nil {
		return nil, err
	}

	rows := make([][2]any, 0, len(found))

	for _, row := range found {
		job, err := cleanupJobOf(row.ID)
		if err != nil {
			return nil, err
		}

		var is any

		switch row.Status {
		case model.QueueJobStatusPending, model.QueueJobStatusRetry:
			is = "Waiting"
			if row.Locked {
				is = "Running"
			}
		case model.QueueJobStatusProcessed, model.QueueJobStatusFailed:
			end := driveProcessed
			if row.Status == model.QueueJobStatusFailed {
				end = "Failed"
			}

			is = map[string]any{"Finished": map[string]any{
				"end": end, "dated": row.Dated, "left": max(row.Left, -1),
			}}
		}

		rows = append(rows, [2]any{job, is})
	}

	return rows, nil
}

// cleanupWorkerSide claims and settles jobs with Go's real queue server.
type cleanupWorkerSide struct {
	handler serverHandler
	entered chan string
	results map[string]chan bool
	done    map[string]chan error
}

func newCleanupWorker(t *testing.T, dsn string) *cleanupWorkerSide {
	t.Helper()

	w := &cleanupWorkerSide{
		entered: make(chan string),
		results: map[string]chan bool{},
		done:    map[string]chan error{},
	}
	results := make(chan map[string]chan bool, 1)
	results <- w.results

	handlers, err := driveServerHandlers(openDriveQuery(t, dsn), NewDefaultConfig(), []RegisteredHandler{{
		Name: driveQueue,
		Handler: lazy.New(func() (handler.Handler, error) {
			return handler.New(driveQueue, func(_ context.Context, job model.QueueJob) error {
				known := <-results
				result := known[job.ID]
				results <- known

				w.entered <- job.ID

				if !<-result {
					return errors.New("the step says that this job fails")
				}

				return nil
			}), nil
		}),
	}}, newJobsClaimedTotal())
	if err != nil {
		t.Fatal(err)
	}

	w.handler = handlers[0]

	return w
}

func (w *cleanupWorkerSide) claim(job cleanupJob) error {
	done := make(chan error, 1)
	w.results[job.id()], w.done[job.id()] = make(chan bool), done

	go func() {
		_, _, err := w.handler.handleJob(context.Background(), w.handler.query.QueueJob.ID.Eq(job.id()))
		done <- err
	}()

	select {
	case <-w.entered:
		return nil
	case err := <-done:
		return fmt.Errorf("the worker did not claim %s: %w", job.id(), err)
	case <-time.After(cleanupTimeout):
		return fmt.Errorf("the worker's claim of %s hangs", job.id())
	}
}

func (w *cleanupWorkerSide) settle(job cleanupJob, works bool) error {
	return w.finish(job.id(), works)
}

func (w *cleanupWorkerSide) finish(id string, works bool) error {
	w.results[id] <- works

	select {
	case err := <-w.done[id]:
		delete(w.done, id)

		return err
	case <-time.After(cleanupTimeout):
		return fmt.Errorf("the settle of %s hangs", id)
	}
}

func (w *cleanupWorkerSide) letGo() error {
	for id := range w.done {
		if err := w.finish(id, true); err != nil {
			return err
		}
	}

	return nil
}

// goCleaner is the cleaner of Go's queue server.
type goCleaner struct {
	t   *testing.T
	dsn string

	cancel   context.CancelFunc
	ended    chan struct{}
	registry *prometheus.Registry
}

func (c *goCleaner) start() error {
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	c.cancel, c.ended = cancel, ended
	srv := &server{
		query:              openDriveQuery(c.t, c.dsn),
		gcInterval:         cleanupInterval,
		cleanupLastSuccess: newCleanupLastSuccess(),
		logger:             zap.NewNop().Sugar(),
	}

	c.registry = prometheus.NewRegistry()
	c.registry.MustRegister(srv.cleanupLastSuccess)

	go func() {
		defer close(ended)

		srv.runGarbageCollection(ctx)
	}()

	return nil
}

func (*goCleaner) again() error { return nil }

func (c *goCleaner) stop() error {
	c.cancel()

	return nil
}

func (c *goCleaner) kill() {
	if c.cancel != nil {
		c.cancel()

		<-c.ended
	}
}

func (c *goCleaner) running() bool {
	if c.ended == nil {
		return false
	}

	select {
	case <-c.ended:
		return false
	default:
		return true
	}
}

func (c *goCleaner) metrics() (string, error) {
	answer := httptest.NewRecorder()
	promhttp.HandlerFor(c.registry, promhttp.HandlerOpts{}).
		ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	return answer.Body.String(), nil
}

// rustCleaner is a process of its own: tests/cleanup_drive.rs in bitmagnet-queue.
type rustCleaner struct {
	dsn string

	process *exec.Cmd
	in      io.WriteCloser
	replies chan string
	ended   chan struct{}
}

func (c *rustCleaner) start() error {
	c.process = exec.Command(os.Getenv("SPOCK_DRIVE_CLEANUP_RUST"))
	c.process.Env = append(os.Environ(), "SPOCK_DRIVE_CLEANUP_DATABASE_URL="+c.dsn)
	c.process.Stderr = os.Stderr

	out, err := c.process.StdoutPipe()
	if err != nil {
		return err
	}

	if c.in, err = c.process.StdinPipe(); err != nil {
		return err
	}

	if err := c.process.Start(); err != nil {
		return err
	}

	process, replies, ended := c.process, make(chan string, 1), make(chan struct{})
	c.replies, c.ended = replies, ended

	go func() {
		lines := bufio.NewScanner(out)
		lines.Buffer(nil, 1<<20)

		for lines.Scan() {
			replies <- lines.Text()
		}

		_ = process.Wait()

		close(ended)
	}()

	return nil
}

func (c *rustCleaner) again() error {
	if !c.running() {
		return errors.New("the Rust cleaner has ended")
	}

	_, err := fmt.Fprintln(c.in, "again")

	return err
}

func (c *rustCleaner) metrics() (string, error) {
	if _, err := fmt.Fprintln(c.in, "metrics"); err != nil {
		return "", err
	}

	select {
	case reply := <-c.replies:
		var metrics string
		err := json.Unmarshal([]byte(reply), &metrics)

		return metrics, err
	case <-time.After(cleanupTimeout):
		return "", errors.New("the Rust cleaner does not answer")
	}
}

func (c *rustCleaner) stop() error {
	// It can be turned off after it was killed.
	if !c.running() {
		return nil
	}

	return c.process.Process.Signal(syscall.SIGTERM)
}

func (c *rustCleaner) kill() {
	if c.process != nil {
		_ = c.process.Process.Kill()

		<-c.ended
	}
}

func (c *rustCleaner) running() bool {
	if c.ended == nil {
		return false
	}

	select {
	case <-c.ended:
		return false
	default:
		return true
	}
}

// cleanupProxy stands between a cleaner and PostgreSQL. The cleaner cannot tell it from a network.
type cleanupProxy struct {
	// lose has it keep the next answer that ends a transaction, and close that connection.
	lose atomic.Bool
	lost chan struct{}
}

// newCleanupProxy also returns the DSN that leads through it.
func newCleanupProxy(t *testing.T, dsn string) (*cleanupProxy, string) {
	t.Helper()

	address, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = listener.Close() })

	proxy := &cleanupProxy{lost: make(chan struct{}, 1)}
	server := address.Host
	address.Host = listener.Addr().String()

	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}

			go proxy.relay(client, server)
		}
	}()

	return proxy, address.String()
}

func (p *cleanupProxy) relay(client net.Conn, address string) {
	defer func() { _ = client.Close() }()

	server, err := net.Dial("tcp", address)
	if err != nil {
		return
	}

	go func() {
		_, _ = io.Copy(server, client)
		_ = server.Close()
	}()

	// PostgreSQL ends each answer with "ready for query", which says whether a transaction is open.
	idle := []byte("Z\x00\x00\x00\x05I")
	answer := make([]byte, 64*1024)

	for {
		length, err := server.Read(answer)
		if err != nil {
			return
		}

		if bytes.HasSuffix(answer[:length], idle) && p.lose.CompareAndSwap(true, false) {
			_ = server.Close()
			p.lost <- struct{}{}

			return
		}

		if _, err := client.Write(answer[:length]); err != nil {
			_ = server.Close()

			return
		}
	}
}

// The wait event is a sample. Its absence cannot turn an outstanding request into
// a finished sweep. Keep PostgreSQL's real locks, withhold only the sample, then
// release the barrier and check that the very same sweep commits.
func TestCleanupSeesAHeldSweepWithoutAWaitEvent(t *testing.T) {
	db := newIntegrationQuery(t).QueueJob.UnderlyingDB()

	const blind = "SET LOCAL search_path = observer, pg_catalog, public"
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`CREATE SCHEMA observer;
			CREATE VIEW observer.pg_stat_activity AS
			SELECT pid, datid, datname, application_name, backend_xid, state,
			       NULL::text AS wait_event_type, NULL::text AS wait_event
			FROM pg_catalog.pg_stat_activity;` + blind).Error; err != nil {
			return err
		}

		return tx.Exec(cleanupStage).Error
	}); err != nil {
		t.Fatal(err)
	}

	var database string
	if err := db.Raw("SELECT current_database()").Scan(&database).Error; err != nil {
		t.Fatal(err)
	}

	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}

	holds, err := pool.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holds.Close() }()

	d := cleanupDrive{db: db, holds: holds, now: time.Now().UTC()}
	side := &cleanupSide{name: cleanupGo, cleaner: &goCleaner{t: t, dsn: cleanerDSN(t, database, cleanupGo, "")}}
	defer side.cleaner.kill()

	if err := d.start(side); err != nil {
		t.Fatal(err)
	}

	if err := d.hold(side); err != nil {
		t.Fatal(err)
	}

	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(blind).Error; err != nil {
			return err
		}

		observer := cleanupDrive{db: tx}
		at, err := observer.at(side)
		if err != nil {
			return err
		}

		if !at.open || !at.sweeping || at.stuck {
			return fmt.Errorf("Go has a held sweep without a wait event, got %+v", at)
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := d.letGo(side); err != nil {
		t.Fatal(err)
	}

	committed, err := d.committed(side)
	if err != nil || committed != 2 {
		t.Fatalf("committed %d sweeps, want the initial and the released one, err %v", committed, err)
	}
}
