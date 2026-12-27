//go:build integration

package processortest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/stretchr/testify/require"
)

// jobOracleEnv names the TMDB to use, and makes the test binary run jobs instead of testing.
const jobOracleEnv = "BITMAGNET_JOB_ORACLE_TMDB"

// TestJobOracle runs process_torrent jobs with the real Go code, so that the Rust worker's
// property test (bitmagnet-rs/crates/bitmagnet-live-parity/tests/job_parity) can compare what the
// two commit. It creates a database for each side and names them on its first line. Each further
// line answers one line of input: a job's payload in, its error or null out.
func TestJobOracle(t *testing.T) {
	tmdbURL := os.Getenv(jobOracleEnv)
	if tmdbURL == "" {
		t.Skipf("set %s to serve", jobOracleEnv)
	}

	databases := map[string]string{
		"go":   databasetest.New(t, "bitmagnet_job_parity_go"),
		"rust": databasetest.New(t, "bitmagnet_job_parity_rust"),
	}
	ctx := context.Background()
	handle := NewHandler(ctx, t, databases["go"], tmdbURL)

	in := bufio.NewReader(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	require.NoError(t, out.Encode(databases))

	for {
		payload, err := in.ReadString('\n')
		if errors.Is(err, io.EOF) {
			return
		}

		require.NoError(t, err)

		var jobError *string
		if handleErr := handle(ctx, model.QueueJob{
			Queue:   processor.MessageName,
			Payload: payload,
		}); handleErr != nil {
			text := handleErr.Error()
			jobError = &text
		}

		require.NoError(t, out.Encode(jobError))
	}
}
