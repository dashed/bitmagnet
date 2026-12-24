//go:build integration

package torznab_test

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/torznab"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// feedOracleEnv holds the profiles to serve, as JSON, and makes the test binary serve the feed
// instead of testing it.
const feedOracleEnv = "BITMAGNET_FEED_ORACLE_PROFILES"

// TestFeedOracle serves the real Go feed, so that the Rust server's property test
// (bitmagnet-rs/crates/bitmagnet-live-parity/tests/feed_parity) can send both the same request.
// It creates the database that both read, and names it and its own address on its first line. It
// ends when its input does.
func TestFeedOracle(t *testing.T) {
	profiles := os.Getenv(feedOracleEnv)
	if profiles == "" {
		t.Skipf("set %s to serve", feedOracleEnv)
	}

	var config torznab.Config
	//nolint:musttag // The other side writes the names of the fields.
	require.NoError(t, json.Unmarshal([]byte(profiles), &config.Profiles))

	// Otherwise gin writes its routes to the output, where the test on the other side reads.
	gin.SetMode(gin.TestMode)

	database := databasetest.New(t, "bitmagnet_feed_parity")
	server := httptest.NewServer(newTorznabEngine(t, databasetest.Open(t, database), config))
	t.Cleanup(server.Close)

	require.NoError(t, json.NewEncoder(os.Stdout).Encode(map[string]string{
		"database": database,
		"server":   server.URL,
	}))

	_, err := io.Copy(io.Discard, os.Stdin)
	require.NoError(t, err)
}
