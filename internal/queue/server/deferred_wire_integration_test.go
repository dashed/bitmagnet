//go:build integration

package server

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Cut one connection on either side of the actual COMMIT. The observer
// uses a separate pool, and checks whether the update took effect.
type settlementWire struct {
	cut   string
	armed atomic.Bool
	hit   atomic.Bool
}

type settlementConn struct {
	net.Conn
	wire     *settlementWire
	awaiting atomic.Bool
}

func (c *settlementConn) Write(data []byte) (int, error) {
	// pgx sends a simple Query message for COMMIT, without parameters.
	if bytes.EqualFold(data, []byte("Q\x00\x00\x00\x0bcommit\x00")) && c.wire.armed.CompareAndSwap(true, false) {
		if c.wire.cut == lostBefore {
			c.wire.hit.Store(true)
			_ = c.Close()

			return 0, errors.New("test disconnected before sending commit")
		}
		c.awaiting.Store(true)
	}

	return c.Conn.Write(data)
}

func (c *settlementConn) Read(data []byte) (int, error) {
	n, err := c.Conn.Read(data)
	if n > 0 && c.awaiting.Swap(false) {
		c.wire.hit.Store(true)
		_ = c.Close()

		return 0, errors.New("test discarded the commit reply")
	}

	return n, err
}

func observingServer(t *testing.T, dsn string, wire *settlementWire) server {
	t.Helper()

	cfg, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	cfg.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}

		return &settlementConn{Conn: conn, wire: wire}, nil
	}
	pool := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: pool}), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)

	return server{query: dao.Use(db), jobsClaimed: newJobsClaimedTotal(), logger: zap.NewNop().Sugar()}
}
