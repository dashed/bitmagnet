//go:build integration

package queue_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue"
	goose "github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// A job arrives as it was made, and in the caller's transaction. bitmagnet-queue/tests/ensure_job
// checks what the function does with one that is active, also when Go calls it.
func TestEnsureJobsAfterCommit(t *testing.T) {
	db := open(t, databasetest.New(t, "ensure_jobs"))
	made := []model.QueueJob{
		newJob(t, []protocol.ID{{1}, {2}}, model.QueueJobDelayBy(time.Minute)),
		newJob(t, []protocol.ID{{3}}, model.QueueJobPriority(20), model.QueueJobMaxRetries(5)),
	}
	ensure := func(result error, jobs ...model.QueueJob) error {
		return dao.Use(db).Transaction(func(tx *dao.Query) error {
			if err := queue.EnsureJobsAfterCommit(context.Background(), tx, jobs...); err != nil {
				return err
			}

			return result
		})
	}

	rolledBack := errors.New("rolled back")
	require.ErrorIs(t, ensure(rolledBack, made...), rolledBack)
	require.Empty(t, stored(t, db))

	require.NoError(t, ensure(nil))
	require.Empty(t, stored(t, db))

	require.NoError(t, ensure(nil, made...))

	jobs := stored(t, db)
	require.Len(t, jobs, len(made))

	for i, job := range jobs {
		require.Equal(t, made[i].Fingerprint, job.Fingerprint)
		require.Equal(t, made[i].Queue, job.Queue)
		require.Equal(t, model.QueueJobStatusPending, job.Status)
		require.JSONEq(t, made[i].Payload, job.Payload)
		require.Equal(t, made[i].Priority, job.Priority)
		require.Equal(t, made[i].MaxRetries, job.MaxRetries)
		require.Equal(t, made[i].ArchivalDuration, job.ArchivalDuration)
		require.WithinDuration(t, made[i].RunAfter, job.RunAfter, time.Millisecond)
		require.WithinDuration(t, time.Now(), job.CreatedAt, time.Minute)
	}

	elsewhere, err := model.NewQueueJob("another_queue", struct{}{})
	require.NoError(t, err)
	require.ErrorContains(t, ensure(nil, elsewhere), "another_queue")

	tooHigh := newJob(t, []protocol.ID{{4}}, model.QueueJobPriority(math.MaxInt32+1))
	require.ErrorContains(t, ensure(nil, tooHigh), "greater than maximum value for int4")

	tooMany := newJob(t, []protocol.ID{{4}}, model.QueueJobMaxRetries(math.MaxInt32+1))
	require.ErrorContains(t, ensure(nil, tooMany), "greater than maximum value for int4")
	require.Len(t, stored(t, db), len(made))
}

// The crawler and the importer call the function without its last two arguments, which migrations 43
// and 45 have added, and with the rights that they had before them, which can be on single columns.
// The second call finds the job, and locks it.
func TestEnsureJobsAfterCommitNeedsNoNewRight(t *testing.T) {
	db := open(t, databasetest.New(t, "ensure_jobs_role"))
	// Roles belong to the server, so the name has to be free.
	role := fmt.Sprintf("ensure_jobs_%d", time.Now().UnixNano())

	require.NoError(t, db.Exec("CREATE ROLE "+role).Error)
	t.Cleanup(func() {
		require.NoError(t, db.Exec("DROP OWNED BY "+role).Error)
		require.NoError(t, db.Exec("DROP ROLE "+role).Error)
	})
	require.NoError(t, db.Exec(
		"GRANT SELECT (fingerprint, run_after, status), INSERT, UPDATE (run_after) ON queue_jobs TO "+
			role).Error)

	job := newJob(t, []protocol.ID{{1}}, model.QueueJobDelayBy(time.Hour))

	for range 2 {
		require.NoError(t, dao.Use(db).Transaction(func(tx *dao.Query) error {
			if err := tx.QueueJob.UnderlyingDB().Exec("SET LOCAL ROLE " + role).Error; err != nil {
				return err
			}

			return queue.EnsureJobsAfterCommit(context.Background(), tx, job)
		}))
	}

	jobs := stored(t, db)
	require.Len(t, jobs, 1)
	require.WithinDuration(t, job.RunAfter, jobs[0].RunAfter, time.Millisecond)
}

// Migrations 43 and 45 replace the function. The way down gives back the one before, with its rights,
// and there is always one of that name. A program that runs meanwhile has prepared its call on a
// connection that it keeps, and goes on.
func TestEnsureJobsGoesDownAndUp(t *testing.T) {
	dsn := databasetest.New(t, "ensure_jobs_down")
	db := open(t, dsn)
	pool, err := db.DB()
	require.NoError(t, err)

	ctx := context.Background()

	type function struct{ Definition, Owner, Rights string }

	read := func() (found []function) {
		require.NoError(t, db.Raw(`SELECT pg_get_functiondef(oid) AS definition,
			proowner::regrole::text AS owner, coalesce(proacl::text, 'none') AS rights
			FROM pg_proc WHERE proname = 'ensure_process_torrent_jobs'`).Scan(&found).Error)

		return found
	}

	program := open(t, dsn)
	connections, err := program.DB()
	require.NoError(t, err)
	connections.SetMaxOpenConns(1)

	calls := func() {
		t.Helper()
		require.NoError(t, dao.Use(program).Transaction(func(tx *dao.Query) error {
			return queue.EnsureJobsAfterCommit(ctx, tx, newJob(t, []protocol.ID{{1}}))
		}))
		require.Len(t, stored(t, program), 1)
	}

	calls()

	// The argument that each version has added.
	versions := []struct {
		version  int64
		argument string
	}{
		{45, "claimed_fingerprint text DEFAULT NULL"},
		{43, "due_now boolean DEFAULT false"},
		{38, "shared_created_at"},
	}
	functions := map[int64][]function{}

	for i, at := range versions {
		require.NoError(t, goose.DownToContext(ctx, pool, ".", at.version))
		calls()

		functions[at.version] = read()
		require.Len(t, functions[at.version], 1)
		require.Contains(t, functions[at.version][0].Definition, at.argument)

		for _, newer := range versions[:i] {
			require.NotContains(t, functions[at.version][0].Definition, newer.argument)
		}
	}

	require.NoError(t, goose.DownToContext(ctx, pool, ".", 37))
	require.Empty(t, read())

	for _, at := range slices.Backward(versions) {
		require.NoError(t, goose.UpToContext(ctx, pool, ".", at.version))
		require.Equal(t, functions[at.version], read())
		calls()
	}
}

// TestEnsureJobCaller is a caller for the driver of ensure_job.spock, which starts it
// (bitmagnet-queue/tests/ensure_job/caller.rs). The first line on stdin has the torrents of each job.
// It changes them all, asks for the jobs, and says so on stdout. The next line lets it commit.
func TestEnsureJobCaller(t *testing.T) {
	dsn := os.Getenv("ENSURE_JOB_CALLER_DSN")
	if dsn == "" {
		t.Skip("ENSURE_JOB_CALLER_DSN not set, started by drive-ensure-job.sh")
	}

	in, out := bufio.NewScanner(os.Stdin), json.NewEncoder(os.Stdout)

	var torrents [][]protocol.ID

	require.True(t, in.Scan())
	require.NoError(t, json.Unmarshal(in.Bytes(), &torrents))

	jobs := make([]model.QueueJob, 0, len(torrents))
	for _, hashes := range torrents {
		jobs = append(jobs, newJob(t, hashes))
	}

	reply := map[string]string{"did": "commit"}

	if err := dao.Use(open(t, dsn)).Transaction(func(tx *dao.Query) error {
		for _, hash := range changed(torrents) {
			if err := tx.QueueJob.UnderlyingDB().
				Exec("INSERT INTO test_changes VALUES (?)", hash.String()).Error; err != nil {
				return err
			}
		}

		if err := queue.EnsureJobsAfterCommit(context.Background(), tx, jobs...); err != nil {
			return err
		}

		if err := out.Encode(map[string]string{"did": "ask"}); err != nil {
			return err
		}

		if !in.Scan() {
			return errors.New("nobody lets it commit")
		}

		return nil
	}); err != nil {
		reply = map[string]string{"error": err.Error()}
	}

	require.NoError(t, out.Encode(reply))
}

// changed has each torrent once.
func changed(torrents [][]protocol.ID) []protocol.ID {
	seen := make(map[protocol.ID]struct{})

	var result []protocol.ID

	for _, hashes := range torrents {
		for _, hash := range hashes {
			if _, ok := seen[hash]; !ok {
				seen[hash] = struct{}{}

				result = append(result, hash)
			}
		}
	}

	return result
}

func newJob(t *testing.T, hashes []protocol.ID, options ...model.QueueJobOption) model.QueueJob {
	t.Helper()

	job, err := processor.NewQueueJob(processor.MessageParams{InfoHashes: hashes}, options...)
	require.NoError(t, err)

	return job
}

func open(t *testing.T, dsn string) *gorm.DB {
	t.Helper()

	db, err := gorm.Open(
		postgres.Open(dsn),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)},
	)
	require.NoError(t, err)

	t.Cleanup(func() {
		if pool, poolErr := db.DB(); poolErr == nil {
			_ = pool.Close()
		}
	})

	return db
}

func stored(t *testing.T, db *gorm.DB) (jobs []model.QueueJob) {
	t.Helper()
	require.NoError(t, db.Order("priority").Find(&jobs).Error)

	return jobs
}
