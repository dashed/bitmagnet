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
// answers each line of stdin with one line: how it went, and which hashes the manager still has to block.
//
//	HASH...        blocks them now
//	can-wait HASH  blocks it later
//	(empty)        the interval between two flushes is over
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

	m := newTestManager(pool)
	// Otherwise it is time for a flush at once.
	m.lastFlushedAt = time.Now()

	// What the manager must not do, see bug_skips_the_write_after_a_failure.
	skips, failed := os.Getenv("SHARED_FILTER_MISTAKE") == "skips-after-a-failure", false

	for in := bufio.NewScanner(os.Stdin); in.Scan(); {
		words := strings.Fields(in.Text())
		canWait := len(words) > 0 && words[0] == "can-wait"

		if canWait {
			words = words[1:]
		}

		var hashes []protocol.ID
		for _, hash := range words {
			hashes = append(hashes, protocol.MustParseID(hash))
		}

		var err error

		switch {
		case len(hashes) > 0:
			err = m.Block(ctx, hashes, !canWait)
			failed = err != nil
		case skips && failed:
		default:
			m.lastFlushedAt = time.Time{}
			_, err = m.Filter(ctx, nil)
			m.lastFlushedAt = time.Now()
			failed = err != nil
		}

		answer := "done"
		if err != nil {
			answer = strings.Join(strings.Fields(err.Error()), " ")
		}

		owed := make([]string, 0, len(m.buffer))
		for hash := range m.buffer {
			owed = append(owed, hash.String())
		}

		_, _ = fmt.Fprintf(os.Stdout, "%s\t%s\n", answer, strings.Join(owed, " "))
	}
}
