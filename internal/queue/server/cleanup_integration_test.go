//go:build integration

package server

import (
	"context"
	"slices"
	"testing"
	"time"

	"go.uber.org/zap"
	"gorm.io/gorm"
)

// startCleanup runs the real cleaner until the test ends. It sweeps again after each millisecond.
func startCleanup(t *testing.T, srv *server) {
	t.Helper()

	srv.gcInterval = time.Millisecond
	srv.cleanupLastSuccess = newCleanupLastSuccess()
	srv.logger = zap.NewNop().Sugar()
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})

	go func() {
		defer close(ended)

		srv.runGarbageCollection(ctx)
	}()

	t.Cleanup(func() {
		cancel()

		select {
		case <-ended:
		case <-time.After(10 * time.Second):
			t.Error("the cleaner does not stop")
		}
	})
}

// awaitJobs waits until these jobs are left, and fails if it is not so within ten seconds.
func awaitJobs(t *testing.T, db *gorm.DB, want ...string) {
	t.Helper()

	var left []string

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		left = nil
		if err := db.Raw("SELECT id FROM queue_jobs ORDER BY id").Scan(&left).Error; err != nil {
			t.Fatal(err)
		}

		if slices.Equal(left, want) {
			return
		}
	}

	if len(left) > 20 {
		t.Fatalf("%d jobs are left, want %v", len(left), want)
	}

	t.Fatalf("%v are left, want %v", left, want)
}

func mustExec(t *testing.T, db *gorm.DB, statement string, args ...any) {
	t.Helper()

	if err := db.Exec(statement, args...).Error; err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

const insertFinishedJobs = `INSERT INTO queue_jobs
  (id, fingerprint, queue, status, payload, run_after, ran_at, archival_duration, created_at) `

// A job goes once it is finished and its time is up, and no other. The sorted names of those that
// stay start with an x.
func TestCleanupDeletesOverdueJobs(t *testing.T) {
	t.Parallel()

	query := newIntegrationQuery(t)
	db := query.QueueJob.UnderlyingDB()

	mustExec(t, db, insertFinishedJobs+`
	  SELECT id, id, 'process_torrent', status::queue_job_status, '{}', now() - run_ago::interval,
	    CASE ran WHEN 'never' THEN NULL WHEN 'at last' THEN 'infinity' ELSE now() - ran::interval END,
	    kept::interval, now() - interval '30 days'
	  FROM (VALUES
	    ('processed',             'processed', '30 days', '8 days',   '7 days'),
	    ('failed',                'failed',    '30 days', '8 days',   '7 days'),
	    ('just over',             'processed', '30 days', '7 days',   '7 days'),
	    ('kept for no time',      'processed', '30 days', '1 second', '0'),
	    ('without a time',        'processed', '30 days', 'never',    '7 days'),
	    ('x under',               'processed', '30 days', '6 days 23:59:00', '7 days'),
	    ('x waits',               'pending',   '30 days', 'never',    '7 days'),
	    ('x tried again',         'retry',     '30 days', '8 days',   '7 days'),
	    ('x due without a time',  'failed',    '1 day',   'never',    '7 days'),
	    ('x for ever',            'processed', '30 days', 'at last',  '7 days'),
	    ('x longer than time is', 'processed', '30 days', '8 days',   '178000000 years')
	  ) AS job (id, status, run_ago, ran, kept)`)

	startCleanup(t, &server{query: query})
	awaitJobs(
		t, db,
		"x due without a time", "x for ever", "x longer than time is", "x tried again", "x under", "x waits",
	)
}

// After a pause there can be more to delete than one statement gets done before its time is over.
// Here each statement that deletes more than 1000 jobs fails.
func TestCleanupGetsThroughABacklog(t *testing.T) {
	t.Parallel()

	query := newIntegrationQuery(t)
	db := query.QueueJob.UnderlyingDB()

	mustExec(t, db, `CREATE FUNCTION too_much() RETURNS trigger LANGUAGE plpgsql AS $$
	  BEGIN
	    IF (SELECT count(*) FROM deleted) > 1000 THEN
	      RAISE EXCEPTION 'canceling statement due to statement timeout' USING ERRCODE = '57014';
	    END IF;
	    RETURN NULL;
	  END $$`)
	mustExec(t, db, `CREATE TRIGGER too_much AFTER DELETE ON queue_jobs REFERENCING OLD TABLE AS deleted
	  FOR EACH STATEMENT EXECUTE FUNCTION too_much()`)
	mustExec(t, db, insertFinishedJobs+`
	  SELECT i, i, 'process_torrent', 'processed', '{}', now() - interval '9 days',
	    now() - interval '8 days', '7 days', now() - interval '9 days' FROM generate_series(1, 2500) AS i`)

	startCleanup(t, &server{query: query})
	awaitJobs(t, db)
}

// The other jobs go while somebody has locked one, such as a second cleaner.
func TestCleanupLeavesALockedJob(t *testing.T) {
	t.Parallel()

	query := newIntegrationQuery(t)
	db := query.QueueJob.UnderlyingDB()

	mustExec(t, db, insertFinishedJobs+`
	  SELECT i, i, 'process_torrent', 'processed', '{}', now() - interval '9 days',
	    now() - interval '8 days', '7 days', now() - interval '9 days' FROM generate_series(1, 3) AS i`)

	lock := db.Begin()
	mustExec(t, lock, "SELECT FROM queue_jobs WHERE id = '2' FOR UPDATE")

	startCleanup(t, &server{query: query})
	awaitJobs(t, db, "2")

	if err := lock.Rollback().Error; err != nil {
		t.Fatal(err)
	}

	awaitJobs(t, db)
}
