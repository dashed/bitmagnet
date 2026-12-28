//go:build integration

package server_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	batchqueue "github.com/bitmagnet-io/bitmagnet/internal/processor/batch/queue"
	"github.com/bitmagnet-io/bitmagnet/internal/processor/processortest"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/server"
)

// TestQueueOwnerStartup is the Go end of the worker_pg handoff. The single
// handler polls often enough for a test. All requests disable external lookups.
func TestQueueOwnerStartup(t *testing.T) {
	t.Parallel()
	config := server.NewDefaultConfig()
	switch os.Getenv("BITMAGNET_QUEUE_OWNER") {
	case "":
		t.Skip("started by worker_pg")
	case "first":
		config.DisabledQueues = []string{"process_torrent_batch"}
	case "standby":
		config.DisabledQueues = []string{"process_torrent_batch"}
		config.StandbyQueues = []string{"process_torrent"}
	case "back":
	default:
		t.Fatal("unknown queue assignment")
	}
	server.ServeQueueStartup(t, config, func(dsn string, query lazy.Lazy[*dao.Query]) []server.RegisteredHandler {
		return []server.RegisteredHandler{
			{Name: "process_torrent", Handler: lazy.New(func() (handler.Handler, error) {
				handle := processortest.NewHandler(context.Background(), t, dsn, "disabled://offline")
				return handler.New("process_torrent", handle, handler.Concurrency(1), handler.CheckInterval(50*time.Millisecond)), nil
			})},
			batchqueue.New(batchqueue.Params{Dao: query}).Handler,
		}
	})
}
