//go:build integration

package blocking

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/require"
)

// An ordinary flush is ready to commit. A classified deletion reaches the same
// lock while that flush is still hidden. A snapshot taken before the wait would
// see the old pages and lose the ordinary deletion.
func TestClassifiedDeletionReadsAfterTheOrdinaryCommit(t *testing.T) {
	d := newClassificationDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	// Different cells in the same pages. With only two additions after the
	// first, even a decrement on each addition cannot clear a two-bit cell.
	first, ordinary, classified, kept := testHash(40), testHash(41), testHash(42), testHash(43)
	all := []protocol.ID{first, ordinary, classified, kept}
	seedTorrents(t, d.pool, all...)
	require.NoError(t, d.m.Block(ctx, all[:1], true))
	before := observeClassified(ctx, t, d.pool)

	_, err := d.pool.Exec(ctx, `CREATE FUNCTION hold_flush() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(41,42); RETURN OLD; END; $$;
		CREATE CONSTRAINT TRIGGER hold_flush AFTER DELETE ON torrents
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
		WHEN (OLD.info_hash = '\x`+ordinary.String()+`') EXECUTE FUNCTION hold_flush()`)
	require.NoError(t, err)
	gate, err := d.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = gate.Rollback(ctx) }()
	_, err = gate.Exec(ctx, "SELECT pg_advisory_xact_lock(41,42)")
	require.NoError(t, err)

	// Only the session behind the test gate may count as the holder. When
	// there is a waiter, require its own backend on the very same lock.
	waitFor := func(pid int, limit time.Duration) error {
		end := time.Now().Add(limit)
		for {
			var matched bool
			err := gate.QueryRow(ctx, `SELECT EXISTS (
				SELECT FROM pg_locks AS h
				WHERE h.locktype='advisory' AND h.granted AND h.mode='ExclusiveLock' AND h.objsubid=1
				AND ((h.classid::bigint << 32) | h.objid::bigint)
				    = hashtextextended('bloom_filters:blocked_torrents',0)
				AND pg_backend_pid() = ANY(pg_blocking_pids(h.pid))
				AND ($1::integer=0 OR EXISTS (
					SELECT FROM pg_locks AS w
					WHERE w.pid=$1 AND NOT w.granted AND w.mode=h.mode
					AND (w.locktype,w.database,w.classid,w.objid,w.objsubid)
					  = (h.locktype,h.database,h.classid,h.objid,h.objsubid)
					AND h.pid = ANY(pg_blocking_pids(w.pid)))))`, pid).Scan(&matched)
			if err != nil || matched {
				return err
			}
			if time.Now().After(end) {
				return fmt.Errorf("missing filter lock at the ordinary commit, waiter %d", pid)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	flushed := make(chan error, 1)
	go func() { flushed <- newTestManager(d.pool).Block(ctx, []protocol.ID{ordinary}, true) }()
	require.NoError(t, waitFor(0, 15*time.Second))

	ok, err := WithClassifiedDeletion(d.m, func(remove DeleteHeld) (bool, error) {
		tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return false, err
		}
		defer func() { _ = tx.Rollback() }()
		var pid int
		if err := tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
			return false, err
		}
		unlocked := make(chan error, 1)
		go func() {
			waitErr := waitFor(pid, 3*time.Second)
			unlocked <- errors.Join(waitErr, gate.Rollback(ctx))
		}()
		err = remove(ctx, tx, []protocol.ID{classified})
		require.NoError(t, <-unlocked)
		require.NoError(t, <-flushed)
		if err != nil {
			return false, err
		}
		err = tx.Commit()

		return err == nil, err
	})
	require.NoError(t, err)
	require.True(t, ok)
	after := observeClassified(ctx, t, d.pool)
	require.Equal(t, before.oid, after.oid)
	require.Equal(t, before.objects, after.objects)
	require.Equal(t, 3, after.deleted)
	require.Equal(t, []protocol.ID{kept}, torrentsIn(t, d.pool))
	allowed, err := newTestManager(d.pool).Filter(ctx, all)
	require.NoError(t, err)
	require.Equal(t, []protocol.ID{kept}, allowed, "the classified write lost the ordinary mark")
	requireAllowed(t, d.m, all, []protocol.ID{kept})
}
