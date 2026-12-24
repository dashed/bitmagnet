//go:build integration

package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

// The server claims a job before the handler reads the job's torrents.
//
// A change of a torrent relies on that order: ensure_process_torrent_jobs adds no job if one waits.
// bitmagnet-lean/Bitmagnet/Queue/EnsureJob.lean assumes the order of any worker, and shows in
// without_a_claim_first_a_change_is_lost how a change gets lost without it. The Rust worker has the
// same two tests in bitmagnet-processor/tests/worker_pg/claims_first.rs.
const (
	claimsFirstHash   = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
	claimsFirstBefore = "Synthetic Story.m4b"
	claimsFirstAfter  = "Synthetic Story.epub"
)

// claimsFirst is a torrent, a job for it that is due, and the server with the real handler.
type claimsFirst struct {
	db      *gorm.DB
	handler serverHandler
}

func newClaimsFirst(t *testing.T) claimsFirst {
	t.Helper()

	dsn := databasetest.New(t, "bitmagnet_claims_first")
	query := openDriveQuery(t, dsn)
	db := openDriveQuery(t, dsn).QueueJob.UnderlyingDB()
	work := NewProcessTorrent(t, dsn, func() {})
	now := time.Now()

	require.NoError(t, db.Exec(
		`INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at)
		 VALUES (decode(?, 'hex'), ?, 60000000, false, 'single', ?, ?)`,
		claimsFirstHash, claimsFirstBefore, now, now,
	).Error)

	payload, err := work.Payload(claimsFirstHash)
	require.NoError(t, err)
	require.NoError(t, db.Exec(
		`INSERT INTO queue_jobs
		 (id, fingerprint, queue, status, payload, max_retries, run_after, archival_duration, created_at)
		 VALUES ('job', 'job', ?, ?, ?, 2, ?, ?, ?)`,
		driveQueue, model.QueueJobStatusPending, payload, now.Add(-time.Second),
		model.Duration(7*24*time.Hour), now,
	).Error)

	srv := server{query: query, jobsClaimed: newJobsClaimedTotal(), logger: zap.NewNop().Sugar()}

	return claimsFirst{
		db:      db,
		handler: srv.newServerHandler(handler.New(driveQueue, work.Handler), nil),
	}
}

// runBehind starts the job while a transaction has locked the table, and calls meanwhile once the
// worker waits for that table. The transaction then commits, and the job must succeed. It returns
// the content types that the torrent has in the end.
func (c *claimsFirst) runBehind(t *testing.T, table string, meanwhile func(tx *gorm.DB)) []string {
	t.Helper()

	holder := c.db.Begin()
	require.NoError(t, holder.Error)

	defer holder.Rollback()

	require.NoError(t, holder.Exec("LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE").Error)

	done := make(chan error, 1)

	go func() {
		_, processed, err := c.handler.handleJob(context.Background())
		if err == nil && !processed {
			err = errors.New("the job was not processed")
		}

		done <- err
	}()

	require.Eventually(t, func() bool {
		var waits bool

		return c.db.Raw(
			`SELECT EXISTS (
			   SELECT 1 FROM pg_locks JOIN pg_database ON pg_database.oid = pg_locks.database
			   WHERE datname = current_database() AND relation = ?::regclass AND NOT granted
			 )`, table,
		).Scan(&waits).Error == nil && waits
	}, bothTimeout, 10*time.Millisecond, "the worker never asked for %s", table)

	meanwhile(holder)
	require.NoError(t, holder.Commit().Error)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(bothTimeout):
		require.Fail(t, "the job did not end")
	}

	var types []string

	require.NoError(t, c.db.Raw("SELECT content_type FROM torrent_contents ORDER BY id").Scan(&types).Error)

	return types
}

func TestAJobIsClaimedBeforeItsTorrentsAreRead(t *testing.T) {
	t.Parallel()

	c := newClaimsFirst(t)

	types := c.runBehind(t, "torrents", func(*gorm.DB) {
		var free []string

		require.NoError(t, c.db.Raw("SELECT id FROM queue_jobs FOR UPDATE SKIP LOCKED").Scan(&free).Error)
		require.Empty(t, free, "it reads the torrent of a job that it hasn't claimed")
	})
	require.Equal(t, []string{"audiobook"}, types)
}

// The server is at its claim, and the torrent changes. It may have asked the database for other
// things already, but nothing may have read the torrent, or have a snapshot from then.
func TestAChangeThatCommitsBeforeTheClaimIsRead(t *testing.T) {
	t.Parallel()

	c := newClaimsFirst(t)

	types := c.runBehind(t, "queue_jobs", func(tx *gorm.DB) {
		require.NoError(t, tx.Exec("UPDATE torrents SET name = ?, updated_at = now()", claimsFirstAfter).Error)
	})
	require.Equal(t, []string{"ebook"}, types)
}
