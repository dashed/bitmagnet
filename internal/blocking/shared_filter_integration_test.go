//go:build integration

package blocking

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestSharedFilterProcess isn't a test of its own. bitmagnet-rs/crates/bitmagnet-blocking's
// shared_filter_drive starts it as one of the processes that share the filter, and kills it. It
// blocks the hashes on each line of stdin, and says when that is done.
func TestSharedFilterProcess(t *testing.T) {
	url := os.Getenv("SHARED_FILTER_URL")
	if url == "" {
		t.Skip("SHARED_FILTER_URL not set, run by shared_filter_drive")
	}

	ctx := context.Background()

	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	m := &manager{
		pool:          pool,
		buffer:        make(map[protocol.ID]struct{}),
		maxBufferSize: 1000,
		maxFlushWait:  time.Hour,
		maxFlushTime:  time.Minute,
	}

	for in := bufio.NewScanner(os.Stdin); in.Scan(); {
		var hashes []protocol.ID
		for _, hash := range strings.Fields(in.Text()) {
			hashes = append(hashes, protocol.MustParseID(hash))
		}

		answer := "done"
		if err := m.Block(ctx, hashes, true); err != nil {
			answer = strings.ReplaceAll(err.Error(), "\n", " ")
		}

		_, _ = fmt.Fprintln(os.Stdout, answer)
	}
}
