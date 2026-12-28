//go:build integration

package server

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/worker"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// TestCleanupOnlyStartup serves worker_pg. Both handlers are off. Start the real
// queue server through its registry and keep it alive until the parent closes
// stdin. The parent checks which process actually deleted each row.
func TestCleanupOnlyStartup(t *testing.T) {
	t.Parallel()
	if os.Getenv("BITMAGNET_START_CLEANUP_ONLY") != "1" {
		t.Skip("started by worker_pg to check the cleanup handoff")
	}

	config := NewDefaultConfig()
	config.DisabledQueues = []string{"process_torrent", "process_torrent_batch"}
	calls := make(map[string]int)
	ServeQueueStartup(t, config, func(_ string, _ lazy.Lazy[*dao.Query]) []RegisteredHandler {
		return []RegisteredHandler{
			testRegistration("process_torrent", calls),
			testRegistration("process_torrent_batch", calls),
		}
	})
	require.Empty(t, calls)
}

// ServeQueueStartup keeps the queue server alive until its parent closes stdin.
// The other test package can supply real handlers without an import cycle.
func ServeQueueStartup(t *testing.T, config Config, register func(string, lazy.Lazy[*dao.Query]) []RegisteredHandler) {
	t.Helper()

	dsn := os.Getenv("BITMAGNET_PROCESSOR_TEST_DATABASE_URL")
	require.NotEmpty(t, dsn)
	db := databasetest.Open(t, dsn)
	var name string
	require.NoError(t, db.Raw("SELECT current_database()").Scan(&name).Error)
	require.Equal(t, "bitmagnet_processor_writer_load_test", name)

	query := lazy.New(func() (*dao.Query, error) { return dao.Use(db), nil })
	registrations := register(dsn, query)
	logger := zap.NewNop().Sugar()
	server := New(Params{
		Config:   config,
		Logger:   logger,
		Query:    query,
		Handlers: registrations,
	})
	result, err := worker.NewRegistry(worker.RegistryParams{
		Workers: []worker.Worker{server.Worker}, Logger: logger,
	})
	require.NoError(t, err)
	registry := result.Registry
	require.NoError(t, registry.Enable("queue_server"))
	require.NoError(t, registry.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, registry.Stop(context.Background())) })
	require.Equal(t, len(registrations)-len(config.DisabledQueues), testutil.CollectAndCount(server.JobsClaimedTotal))
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(server.CleanupLastSuccess) > 0
	}, 30*time.Second, 10*time.Millisecond, "the first sweep")

	_, err = io.WriteString(os.Stdout, "swept\n")
	require.NoError(t, err)
	n, err := io.Copy(io.Discard, os.Stdin)
	require.NoError(t, err)
	require.Zero(t, n)
}
