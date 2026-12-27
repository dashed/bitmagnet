//go:build integration

package server

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestChangedJobPoll runs one unfiltered poll of the Go server, using the
// same handler as both_workers. The Rust test checks what committed.
func TestChangedJobPoll(t *testing.T) {
	t.Parallel()

	config := NewDefaultConfig()

	switch os.Getenv("BITMAGNET_CHANGED_JOB_POLL") {
	case "":
		t.Skip("started by worker_pg after a Rust worker splits a job")
	case bothModeActive:
	case bothModeStandby:
		config.StandbyQueues = []string{driveQueue}
	default:
		t.Fatal("expected Active or Standby")
	}

	dsn := os.Getenv("BITMAGNET_PROCESSOR_TEST_DATABASE_URL")
	require.NotEmpty(t, dsn)
	g := goSide{claims: openDriveQuery(t, dsn)}

	var name string
	require.NoError(t, g.claims.QueueJob.UnderlyingDB().Raw("SELECT current_database()").Scan(&name).Error)
	require.Equal(t, "bitmagnet_processor_writer_load_test", name)

	g.work = NewProcessTorrent(t, dsn, g.askedTmdb)
	require.NoError(t, g.restart(config))
	require.NotNil(t, g.handler)
	require.NoError(t, g.poll())

	id := g.held
	if id != "" {
		require.NoError(t, g.finish(true))
	}

	require.NoError(t, json.NewEncoder(os.Stdout).Encode(id))
}
