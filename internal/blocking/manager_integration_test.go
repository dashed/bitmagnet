//go:build integration

package blocking

import (
	"context"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// Someone deletes a torrent and is told that it failed. Whatever is deleted later, this torrent has to
// be there, and must not be blocked.
func TestFailedDeletionIsForgotten(t *testing.T) {
	ctx := context.Background()
	pool := newTestPool(t)
	refused, other, third := testHash(1), testHash(2), testHash(3)
	seedTorrents(t, pool, refused, other, third)
	refuseDeletion(t, pool, refused)

	m := newTestManager(pool)
	require.ErrorContains(t, m.Block(ctx, []protocol.ID{refused}, true), "refused")

	// The database still refuses that one, and only that one.
	t.Run("the next deletion works", func(t *testing.T) {
		require.NoError(t, m.Block(ctx, []protocol.ID{other}, true))
	})

	allowDeletions(t, pool)
	require.NoError(t, m.Block(ctx, []protocol.ID{third}, true))

	t.Run("the torrent is still there", func(t *testing.T) {
		require.Equal(t, []protocol.ID{refused}, torrentsIn(t, pool))
	})
	t.Run("the torrent is not blocked", func(t *testing.T) {
		requireAllowed(t, m, []protocol.ID{refused, other, third}, []protocol.ID{refused})
		// One that has just started knows only what the database has.
		requireAllowed(t, newTestManager(pool), []protocol.ID{refused, other, third}, []protocol.ID{refused})
	})
}

// The classifier and the crawler don't wait for a flush, so they rely on the hash staying.
func TestHashesThatCanWaitSurviveAFailedDeletion(t *testing.T) {
	ctx := context.Background()
	pool := newTestPool(t)
	refused, before, both, during := testHash(1), testHash(2), testHash(3), testHash(4)
	seedTorrents(t, pool, refused, before, both, during)
	refuseDeletion(t, pool, refused)

	m := newTestManager(pool)
	// Otherwise it is time for a flush at once.
	m.lastFlushedAt = time.Now()
	require.NoError(t, m.Block(ctx, []protocol.ID{before, both}, false))

	// A flush holds the manager until this row is free, so what comes meanwhile waits for its failure.
	holder, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = holder.Exec(ctx, "SELECT FROM torrents WHERE info_hash = $1 FOR UPDATE", refused)
	require.NoError(t, err)

	failed, waited := make(chan error, 1), make(chan error, 1)
	go func() { failed <- m.Block(ctx, []protocol.ID{refused, both}, true) }()
	require.Eventually(t, func() bool {
		var waits bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waits)

		return err == nil && waits
	}, 10*time.Second, 10*time.Millisecond)

	go func() { waited <- m.Block(ctx, []protocol.ID{during}, false) }()
	require.NoError(t, holder.Rollback(ctx))
	require.ErrorContains(t, <-failed, "refused")
	require.NoError(t, <-waited)

	require.NoError(t, m.Flush(ctx))
	require.Equal(t, []protocol.ID{refused}, torrentsIn(t, pool))
	requireAllowed(t, newTestManager(pool),
		[]protocol.ID{refused, before, both, during}, []protocol.ID{refused})
}

// Everybody who filters waits for a flush. If it never ended, the crawler would stand still without an error.
func TestAFlushWithoutAConnectionEnds(t *testing.T) {
	ctx := context.Background()
	pool := newTestPool(t)
	hashes := []protocol.ID{testHash(1)}

	m := newTestManager(pool)
	m.maxFlushTime = 100 * time.Millisecond

	taken := pool.AcquireAllIdle(ctx)
	for len(taken) < int(pool.Config().MaxConns) {
		conn, err := pool.Acquire(ctx)
		require.NoError(t, err)

		taken = append(taken, conn)
	}

	_, err := m.Filter(ctx, hashes)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	for _, conn := range taken {
		conn.Release()
	}

	m.maxFlushTime = time.Minute

	requireAllowed(t, m, hashes, hashes)
}

// The filter is large. It is read at each interval, because others add to it, and written only if a hash is to be saved.
func TestNothingIsWrittenIfNothingWasBlocked(t *testing.T) {
	pool := newTestPool(t)
	mine, others, waits := testHash(1), testHash(2), testHash(3)
	all := []protocol.ID{mine, others, waits}
	seedTorrents(t, pool, all...)

	m := newTestManager(pool)
	// Each question comes after the interval.
	m.maxFlushWait = 0

	requireAllowed(t, m, all, all)
	require.Equal(t, "0 pages by ", filterPages(t, pool), "a filter without a hash was saved")

	require.NoError(t, m.Block(context.Background(), []protocol.ID{mine}, true))
	requireAllowed(t, m, all, []protocol.ID{others, waits})
	require.NoError(t, newTestManager(pool).Block(context.Background(), []protocol.ID{others}, true))

	saved := filterPages(t, pool)

	t.Run("it reads what others have blocked", func(t *testing.T) {
		requireAllowed(t, m, all, []protocol.ID{waits})
		require.NoError(t, m.Block(context.Background(), nil, false))
		require.NoError(t, m.Block(context.Background(), nil, true))
		require.Equal(t, saved, filterPages(t, pool))
	})

	t.Run("a write that failed is made up for", func(t *testing.T) {
		refuseDeletion(t, pool, waits)
		require.ErrorContains(t, m.Block(context.Background(), []protocol.ID{waits}, false), "refused")

		_, err := m.Filter(context.Background(), all)
		require.ErrorContains(t, err, "refused")
		require.Equal(t, saved, filterPages(t, pool))

		allowDeletions(t, pool)
		// Nobody blocks anything more.
		requireAllowed(t, m, all, []protocol.ID{})
		require.NotEqual(t, saved, filterPages(t, pool))
		requireAllowed(t, newTestManager(pool), all, []protocol.ID{})
		require.Empty(t, torrentsIn(t, pool))
	})
}

// filterPages says how many pages the filter has, and which transactions wrote them.
func filterPages(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()

	var pages string

	err := pool.QueryRow(context.Background(),
		"SELECT format('%s pages by %s', count(*), string_agg(DISTINCT xmin::text, ' ')) FROM pg_largeobject",
	).Scan(&pages)
	require.NoError(t, err)

	return pages
}

func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	pool, err := pgxpool.New(context.Background(), databasetest.New(t, "bitmagnet_blocking_test"))
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}

func newTestManager(pool *pgxpool.Pool) *manager {
	return &manager{
		pool:          pool,
		buffer:        make(map[protocol.ID]struct{}),
		maxBufferSize: 1000,
		maxFlushWait:  time.Hour,
		maxFlushTime:  time.Minute,
	}
}

func testHash(n byte) protocol.ID {
	var hash protocol.ID
	hash[19] = n

	return hash
}

func seedTorrents(t *testing.T, pool *pgxpool.Pool, hashes ...protocol.ID) {
	t.Helper()

	for _, hash := range hashes {
		_, err := pool.Exec(context.Background(), `INSERT INTO torrents
			(info_hash, name, size, private, created_at, updated_at, files_status)
			VALUES ($1, 'a torrent', 1, false, now(), now(), 'single')`, hash)
		require.NoError(t, err)
	}
}

func refuseDeletion(t *testing.T, pool *pgxpool.Pool, hash protocol.ID) {
	t.Helper()

	_, err := pool.Exec(context.Background(), `
		CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'refused'; END $$;
		CREATE TRIGGER refuse BEFORE DELETE ON torrents FOR EACH ROW
			WHEN (OLD.info_hash = '\x`+hash.String()+`') EXECUTE FUNCTION refuse()`)
	require.NoError(t, err)
}

func allowDeletions(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	_, err := pool.Exec(context.Background(), "DROP TRIGGER refuse ON torrents")
	require.NoError(t, err)
}

func torrentsIn(t *testing.T, pool *pgxpool.Pool) []protocol.ID {
	t.Helper()

	rows, err := pool.Query(context.Background(), "SELECT info_hash FROM torrents ORDER BY info_hash")
	require.NoError(t, err)

	defer rows.Close()

	var hashes []protocol.ID

	for rows.Next() {
		var hash protocol.ID
		require.NoError(t, rows.Scan(&hash))
		hashes = append(hashes, hash)
	}

	require.NoError(t, rows.Err())

	return hashes
}

func requireAllowed(t *testing.T, m *manager, asked, expected []protocol.ID) {
	t.Helper()

	allowed, err := m.Filter(context.Background(), asked)
	require.NoError(t, err)
	require.Equal(t, expected, allowed)
}
