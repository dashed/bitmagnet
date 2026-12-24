//go:build integration

package torznab_test

import (
	"bufio"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/config"
	"github.com/bitmagnet-io/bitmagnet/internal/config/configresolver"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/torznab"
	"github.com/gin-gonic/gin"
	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/require"
)

// feedOracleEnv names the config.yml to serve the profiles of, and makes the test binary serve the
// feed instead of testing it.
const feedOracleEnv = "BITMAGNET_FEED_ORACLE_CONFIG"

// readTorznabConfig reads a config.yml as the app does.
func readTorznabConfig(path string) (torznab.Config, error) {
	validate := validator.New()

	resolver, err := configresolver.NewFromYamlFile(path, false, validate)
	if err != nil {
		return torznab.Config{}, err
	}

	result, err := config.New(config.Params{
		Specs:     []config.Spec{{Key: "torznab", DefaultValue: torznab.NewDefaultConfig()}},
		Resolvers: []configresolver.Resolver{resolver},
		Validate:  validate,
	})
	if err != nil {
		return torznab.Config{}, err
	}

	return result.Resolved.NodeMap["torznab"].Value.(torznab.Config).MergeDefaults(), nil
}

// TestFeedOracle serves the real Go feed, so that the Rust server's property tests
// (bitmagnet-rs/crates/bitmagnet-live-parity/tests/feed_parity) can send both the same request.
//
// It creates the database that both read, and names it and its own address on its first line. After
// that it takes a config.yml on each line, as a JSON string, and answers with its profiles, or with
// null if the app would not start with it. It ends when its input does.
func TestFeedOracle(t *testing.T) {
	path := os.Getenv(feedOracleEnv)
	if path == "" {
		t.Skipf("set %s to serve", feedOracleEnv)
	}

	torznabConfig, err := readTorznabConfig(path)
	require.NoError(t, err)

	// Otherwise gin writes its routes to the output, where the test on the other side reads.
	gin.SetMode(gin.TestMode)

	database := databasetest.New(t, "bitmagnet_feed_parity")
	server := httptest.NewServer(newTorznabEngine(t, databasetest.Open(t, database), torznabConfig))
	t.Cleanup(server.Close)

	answers := json.NewEncoder(os.Stdout)
	require.NoError(t, answers.Encode(map[string]string{
		"database": database,
		"server":   server.URL,
	}))

	asked := filepath.Join(t.TempDir(), "config.yml")
	lines := bufio.NewScanner(os.Stdin)

	for lines.Scan() {
		var yaml string
		require.NoError(t, json.Unmarshal(lines.Bytes(), &yaml))
		require.NoError(t, os.WriteFile(asked, []byte(yaml), 0o600))

		read, err := readTorznabConfig(asked)
		if err != nil {
			require.NoError(t, answers.Encode(nil))
		} else {
			//nolint:musttag // The other side reads the names of the fields.
			require.NoError(t, answers.Encode(append([]torznab.Profile{}, read.Profiles...)))
		}
	}

	require.NoError(t, lines.Err())
}
