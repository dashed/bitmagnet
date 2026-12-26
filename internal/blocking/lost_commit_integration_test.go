//go:build integration

package blocking

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// The answer to a COMMIT doesn't come, so nobody knows whether the torrent is deleted. Whoever wanted it is told that
// it failed. The next deletion has to work, and a hash has to be blocked exactly if its torrent is gone.
func TestTheNextFlushWorksAfterALostCommit(t *testing.T) {
	first, second, other := testHash(1), testHash(2), testHash(3)
	all := []protocol.ID{first, second, other}

	for name, test := range map[string]struct {
		loss loss
		left []protocol.ID
	}{
		"committed, and the connection is cut":             {loss{arrives: true}, []protocol.ID{other}},
		"committed, and the time is over":                  {loss{arrives: true, silent: true}, []protocol.ID{other}},
		"not committed, and the connection is cut":         {loss{}, []protocol.ID{first, other}},
		"not committed, and the time is over":              {loss{silent: true}, []protocol.ID{first, other}},
		"not committed, and PostgreSQL doesn't know of it": {loss{silent: true, stays: true}, []protocol.ID{first, other}},
	} {
		t.Run(name, func(t *testing.T) {
			dsn := databasetest.New(t, "bitmagnet_blocking_test")
			direct := openPool(t, dsn)
			seedTorrents(t, direct, all...)

			link := newLink(t, dsn)
			m := newTestManager(openPool(t, link.dsn))

			// The flush's own limit ends the same context. This way the test needs no clock.
			ctx, timeIsOver := context.WithCancel(context.Background())
			defer timeIsOver()

			link.next.Store(&test.loss)

			go func() {
				<-link.lost

				if test.loss.silent {
					timeIsOver()
				}
			}()

			require.Error(t, m.Block(ctx, []protocol.ID{first}, true))
			require.Nil(t, link.next.Load(), "it failed before the COMMIT")
			require.Empty(t, m.buffer)

			if test.loss.stays {
				// The session of the lost COMMIT still has the lock, so the next flush runs into its limit. PostgreSQL
				// ends that session by itself, and only then the one after it gets the lock.
				m.maxFlushTime = time.Second
				require.ErrorIs(t, m.Block(context.Background(), []protocol.ID{second}, true), context.DeadlineExceeded)
				require.Empty(t, m.buffer)

				m.maxFlushTime = time.Minute
			}

			require.NoError(t, m.Block(context.Background(), []protocol.ID{second}, true))
			require.Equal(t, test.left, torrentsIn(t, direct))
			requireAllowed(t, m, all, test.left)
			// One that has just started knows only what the database has.
			requireAllowed(t, newTestManager(direct), all, test.left)
		})
	}
}

// Each flush reads the filter, adds its hashes, and writes it. If two did so at once, the hashes of one would be lost.
// The Rust manager takes this lock too, so its name is written out here.
func TestFlushesWaitForTheLockOfTheFilter(t *testing.T) {
	ctx := context.Background()
	pool := newTestPool(t)
	hashes := []protocol.ID{testHash(1), testHash(2), testHash(3)}
	seedTorrents(t, pool, hashes...)

	holder, err := pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback(ctx) }()

	_, err = holder.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('bloom_filters:blocked_torrents', 0))")
	require.NoError(t, err)

	done := make(chan error, 2)

	for _, hash := range hashes[:2] {
		go func() { done <- newTestManager(pool).Block(ctx, []protocol.ID{hash}, true) }()
	}

	require.Eventually(t, func() bool {
		var waiting int
		queryErr := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND wait_event = 'advisory'`).Scan(&waiting)

		return queryErr == nil && waiting == 2
	}, 10*time.Second, 10*time.Millisecond)

	require.NoError(t, holder.Rollback(ctx))
	require.NoError(t, <-done)
	require.NoError(t, <-done)
	requireAllowed(t, newTestManager(pool), hashes, hashes[2:])
}

// loss says what happens to a COMMIT.
type loss struct {
	arrives bool // PostgreSQL commits, and only its answer is lost
	silent  bool // the connection stays open, so nobody notices before the time is over
	stays   bool // PostgreSQL isn't told that the client has gone
}

// link passes everything on between a pool and PostgreSQL, but for the next COMMIT after next is set.
type link struct {
	dsn    string
	server string
	next   atomic.Pointer[loss]
	lost   chan struct{}
}

func newLink(t *testing.T, dsn string) *link {
	t.Helper()

	to, err := url.Parse(dsn)
	require.NoError(t, err)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	l := &link{server: to.Host, lost: make(chan struct{})}
	to.Host = listener.Addr().String()
	l.dsn = to.String()

	go func() {
		for {
			client, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			go l.serve(client)
		}
	}()

	return l
}

func (l *link) serve(client net.Conn) {
	defer func() { _ = client.Close() }()

	server, err := net.Dial("tcp", l.server)
	if err != nil {
		return
	}

	defer func() { _ = server.Close() }()

	var isLost atomic.Bool

	answered := make(chan struct{})

	go func() {
		// Whoever waits for the answer of a session that has ended waits for nothing.
		defer close(answered)

		answer := make([]byte, 1<<16)

		for {
			n, readErr := server.Read(answer)
			if isLost.Load() {
				return
			}

			if _, writeErr := client.Write(answer[:n]); readErr != nil || writeErr != nil {
				_ = client.Close()

				return
			}
		}
	}()

	question := make([]byte, 1<<16)

	for {
		n, readErr := client.Read(question)
		if readErr != nil {
			return
		}

		if bytes.Contains(question[:n], []byte("commit\x00")) {
			if how := l.next.Swap(nil); how != nil {
				isLost.Store(true)

				if how.arrives {
					_, _ = server.Write(question[:n])
					<-answered
				}

				close(l.lost)

				if how.silent {
					_, _ = io.Copy(io.Discard, client)
				}

				if how.stays {
					// Until PostgreSQL ends the session.
					<-answered
				}

				return
			}
		}

		if _, writeErr := server.Write(question[:n]); writeErr != nil {
			return
		}
	}
}

func openPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()

	pool, err := pgxpool.New(context.Background(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}
