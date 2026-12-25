//go:build integration

package postgres

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func newLimitedPool(t *testing.T, limits patience, change func(*pgxpool.Config)) *pgxpool.Pool {
	t.Helper()

	config, err := pgxpool.ParseConfig(databasetest.New(t, "pool_silence"))
	require.NoError(t, err)

	config.MaxConns = 1
	change(config)
	limitSilence(config, limits)

	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}

// The statements end before the server is done with them, and the only place of the pool can be used again.
func TestAStatementEndsAtTheLimitUnlessItsContextLiftsIt(t *testing.T) {
	pool := newLimitedPool(t, patience{atWork: time.Second, atRest: time.Second}, func(*pgxpool.Config) {})

	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()

	ways := map[string]func(ctx context.Context, sql string) error{
		"the pool": func(ctx context.Context, sql string) error {
			_, err := pool.Exec(ctx, sql)
			return err
		},
		"database/sql": func(ctx context.Context, sql string) error {
			_, err := db.ExecContext(ctx, sql)
			return err
		},
	}

	for name, exec := range ways {
		began := time.Now()

		require.ErrorIs(t, exec(context.Background(), "SELECT pg_sleep(30)"), errSilent, name)
		require.Less(t, time.Since(began), 10*time.Second, name)
		require.NoError(t, exec(WithoutLimit(context.Background()), "SELECT pg_sleep(2)"), name)
		// It is lifted for that statement only.
		require.ErrorIs(t, exec(context.Background(), "SELECT pg_sleep(30)"), errSilent, name)
		require.NoError(t, exec(context.Background(), "SELECT 1"), name)
		// The rows come one after the other. All of them take longer than the limit.
		require.NoError(t, exec(context.Background(),
			"SELECT repeat('x', 10000), pg_sleep(0.2) FROM generate_series(1, 10)"), name)
	}
}

// After an outage, all connections that rest in the pool may be silent for ever. Whoever asks next must not wait for
// each of them as long as for a statement.
func TestSilentConnectionsInThePoolAreNoticedQuickly(t *testing.T) {
	const connections = 5

	var silent atomic.Pointer[atomic.Bool]

	silent.Store(new(atomic.Bool))

	pool := newLimitedPool(t, patience{atWork: time.Hour, atRest: 500 * time.Millisecond}, func(config *pgxpool.Config) {
		config.MaxConns = connections
		dial := config.ConnConfig.DialFunc
		config.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := dial(ctx, network, address)
			if err != nil {
				return nil, err
			}

			return throughProxy(t, conn, silent.Load()), nil
		}
	})

	taken := make([]*pgxpool.Conn, 0, connections)

	for range connections {
		conn, err := pool.Acquire(context.Background())
		require.NoError(t, err)

		taken = append(taken, conn)
	}

	for _, conn := range taken {
		conn.Release()
	}

	// The pool only asks on a connection that has rested for a second.
	time.Sleep(1500 * time.Millisecond)

	// Those that are there fall silent, and new ones don't.
	silent.Swap(new(atomic.Bool)).Store(true)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	_, err := pool.Exec(ctx, "SELECT 1")
	require.NoError(t, err)
	require.Equal(t, int64(connections+1), pool.Stat().NewConnsCount())
}

// If the server isn't told that we have given up, it must not keep our locks for ever.
func TestASilentTransactionLosesItsLocks(t *testing.T) {
	var silent atomic.Bool

	limits := patience{atWork: time.Second, atRest: time.Second, inTransaction: 2 * time.Second}
	pool := newLimitedPool(t, limits, func(config *pgxpool.Config) {
		dial := config.ConnConfig.DialFunc
		config.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := dial(ctx, network, address)
			if err != nil || silent.Load() {
				return conn, err
			}

			return throughProxy(t, conn, &silent), nil
		}
	})
	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(1)")
	require.NoError(t, err)

	silent.Store(true)

	_, err = tx.Exec(ctx, "SELECT 1")
	// The transaction has the pool's only place until somebody ends it, as gorm does after an error. The pool can't be
	// closed before that, so this comes before anything that may end the test.
	require.Error(t, tx.Rollback(ctx))
	require.ErrorIs(t, err, errSilent)

	isFree := func() (free bool) {
		require.NoError(t, pool.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(1)").Scan(&free))
		return free
	}

	require.False(t, isFree(), "the server knows that the client has gone, so this shows nothing")
	require.Eventually(t, isFree, 15*time.Second, 100*time.Millisecond)
}

// throughProxy stands for a proxy that takes everything, and passes on nothing once it is silent, not even that somebody
// has gone.
func throughProxy(t *testing.T, server net.Conn, silent *atomic.Bool) net.Conn {
	t.Helper()

	ours, proxy := net.Pipe()

	t.Cleanup(func() {
		_ = server.Close()
		_ = proxy.Close()
	})

	pass := func(to, from net.Conn) {
		defer func() {
			if !silent.Load() {
				_ = to.Close()
			}
		}()

		buffer := make([]byte, 64*1024)

		for {
			n, err := from.Read(buffer)
			if err != nil {
				return
			}

			if silent.Load() {
				continue
			}

			if _, err = to.Write(buffer[:n]); err != nil {
				return
			}
		}
	}

	go pass(server, proxy)
	go pass(proxy, server)

	return ours
}

func TestTheAppsPoolHasTheLimits(t *testing.T) {
	made, err := New(Params{
		Config: Config{DSN: databasetest.New(t, "pool_silence")},
		Logger: zap.NewNop().Sugar(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, made.AppHook.OnStop(context.Background())) })

	pool, err := made.PgxPool.Get()
	require.NoError(t, err)

	conn, err := pool.Acquire(context.Background())
	require.NoError(t, err)

	limited, ok := underTLS(conn.Conn().PgConn().Conn()).(*limitedConn)
	require.True(t, ok)

	limit := func() time.Duration {
		limited.mutex.Lock()
		defer limited.mutex.Unlock()

		return limited.limit
	}

	require.Equal(t, defaultPatience.atWork, limit())
	database := conn.Conn().Config().Database

	conn.Release()
	require.Eventually(t, func() bool { return limit() == defaultPatience.atRest }, 5*time.Second, 10*time.Millisecond)

	// PostgreSQL keeps the third one, unless it has a shorter one of its own.
	shown := func() (limit string) {
		require.NoError(t, pool.QueryRow(context.Background(), "SHOW idle_in_transaction_session_timeout").Scan(&limit))
		return limit
	}

	require.Equal(t, "15min", shown())

	for own, want := range map[string]string{"7s": "7s", "1h": "15min"} {
		_, err = pool.Exec(context.Background(),
			"ALTER DATABASE "+database+" SET idle_in_transaction_session_timeout = '"+own+"'")
		require.NoError(t, err)
		pool.Reset()
		require.Equal(t, want, shown(), own)
	}
}
