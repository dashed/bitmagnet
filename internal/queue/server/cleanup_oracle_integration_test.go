//go:build integration

package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const cleanupOracleEnv = "BITMAGNET_CLEANUP_ORACLE_SERVE"

// TestCleanupOracle has the real cleaner sweep once for each line on stdin, and answers with the error that
// it logged, or null. The first line on stdout is the URL of its database. The property test
// bitmagnet-rs/crates/bitmagnet-live-parity/tests/cleanup_parity.rs fills that, and has Rust sweep it too.
//
// The cleaner finds clock.now() before PostgreSQL's own. The property test creates that.
func TestCleanupOracle(t *testing.T) {
	if os.Getenv(cleanupOracleEnv) == "" {
		t.Skipf("set %s to serve", cleanupOracleEnv)
	}

	var name string

	require.NoError(t, newIntegrationQuery(t).QueueJob.UnderlyingDB().
		Raw("SELECT current_database()").Scan(&name).Error)

	database := driveDSN(t, name, "cleanup-parity")
	dsn, err := url.Parse(database)
	require.NoError(t, err)

	dsn.RawQuery += "&options=-c%20search_path%3Dclock,public,pg_catalog"
	query := openDriveQuery(t, dsn.String())

	in := bufio.NewReader(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	require.NoError(t, out.Encode(database))

	for {
		if _, err := in.ReadString('\n'); errors.Is(err, io.EOF) {
			return
		} else if err != nil {
			t.Fatal(err)
		}

		core, logged := observer.New(zap.ErrorLevel)
		srv := &server{
			query:              query,
			gcInterval:         time.Hour,
			cleanupLastSuccess: newCleanupLastSuccess(),
			logger:             zap.New(core).Sugar(),
		}
		ctx, cancel := context.WithCancel(context.Background())
		ended := make(chan struct{})

		go func() {
			defer close(ended)

			srv.runGarbageCollection(ctx)
		}()

		for testutil.ToFloat64(srv.cleanupLastSuccess) == 0 && logged.Len() == 0 {
			time.Sleep(100 * time.Microsecond)
		}

		cancel()
		<-ended

		var failure *string

		for _, entry := range logged.All() {
			text := fmt.Sprint(entry.ContextMap()["error"])
			failure = &text
		}

		require.NoError(t, out.Encode(failure))
	}
}
