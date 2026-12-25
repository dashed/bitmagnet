//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/database/postgres"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// The blocking manager takes its connections from the pool, and everything else asks through database/sql, which
// takes them from the same pool. Once as many have asked at the same time as there are connections, all of them have
// been with database/sql. They must come back, or the blocking manager waits for ever, and the crawler with it.
func TestDatabaseSQLGivesItsConnectionsBack(t *testing.T) {
	const connections = 2

	server, err := url.Parse(databasetest.New(t, "pool_places"))
	require.NoError(t, err)
	port, err := strconv.ParseUint(server.Port(), 10, 16)
	require.NoError(t, err)

	password, _ := server.User.Password()

	made, err := postgres.New(postgres.Params{
		Config: postgres.Config{
			Host:         server.Hostname(),
			Port:         uint(port),
			User:         server.User.Username(),
			Password:     password,
			Name:         server.Path[1:],
			SSLMode:      "disable",
			PoolMaxConns: connections,
		},
		Logger: zap.NewNop().Sugar(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, made.AppHook.OnStop(context.Background())) })

	pool, err := made.PgxPool.Get()
	require.NoError(t, err)
	db, err := made.SQLDB.Get()
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// It costs no new connections, since the pool keeps them open.
	for range 1_000 {
		_, err = db.ExecContext(ctx, "SELECT 1")
		require.NoError(t, err)
	}

	opened := pool.Stat().NewConnsCount()
	t.Logf("%d connections opened for 1,000 questions", opened)
	require.LessOrEqual(t, opened, int64(connections))

	all := make([]*sql.Conn, 0, connections)

	for range connections {
		conn, connErr := db.Conn(ctx)
		require.NoError(t, connErr)

		all = append(all, conn)
	}

	for _, conn := range all {
		require.NoError(t, conn.Close())
	}

	t.Logf("%d of %d connections are taken", pool.Stat().AcquiredConns(), pool.Stat().MaxConns())

	conn, err := pool.Acquire(ctx)
	require.NoError(t, err, "nobody asks anything, and still there is no connection left")
	conn.Release()
}
