//go:build integration

package blocking

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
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

	var classified *sql.DB
	if os.Getenv("SHARED_FILTER_CLASSIFIED") == "1" {
		classified = stdlib.OpenDBFromPool(pool)
		defer func() { _ = classified.Close() }()
	}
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
		case classified != nil:
			if canWait || len(hashes) != 1 {
				t.Fatal("expected one immediate classified deletion")
			}
			err = blockClassified(ctx, m, classified, hashes)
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

		if classified != nil {
			answer = "classified " + answer
		}
		owed := make([]string, 0, len(m.buffer))
		for hash := range m.buffer {
			owed = append(owed, hash.String())
		}

		_, _ = fmt.Fprintf(os.Stdout, "%s\t%s\n", answer, strings.Join(owed, " "))
	}
}

// The caller holds the one row that it has decided to delete. The separate
// processor tests cover the version check that allows it to reach this point.
func blockClassified(ctx context.Context, m *manager, db *sql.DB, hashes []protocol.ID) error {
	committed, err := WithClassifiedDeletion(m, func(remove DeleteHeld) (bool, error) {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return false, err
		}
		defer func() { _ = tx.Rollback() }()
		row, err := tx.ExecContext(ctx, "SELECT FROM torrents WHERE info_hash=$1 FOR UPDATE", hashes[0].Bytes())
		if err != nil {
			return false, err
		}
		if err := requireChanges(row, 1); err != nil {
			return false, err
		}
		if err := remove(ctx, tx, hashes); err != nil {
			return false, err
		}
		err = tx.Commit()

		return err == nil, err
	})
	if err == nil && !committed {
		return errors.New("the held deletion did not commit")
	}

	return err
}

// TestClassifiedFilterDriver lends a migrated template to the Rust observer.
// Other integration tests may be using the usual template at the same time.
// PostgreSQL can't copy a database while anyone is connected to it.
func TestClassifiedFilterDriver(t *testing.T) {
	observer := os.Getenv("SHARED_FILTER_OBSERVER")
	if observer == "" {
		t.Skip("run by drive-shared-filter.sh classified")
	}
	template := databasetest.New(t, "bitmagnet_classified_filter")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	driver := exec.CommandContext(ctx, observer)
	driver.Env = append(os.Environ(), "BITMAGNET_PROCESSOR_TEST_DATABASE_URL="+template)
	driver.Stdin, driver.Stdout, driver.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := driver.Run(); err != nil {
		t.Fatal(err)
	}
}
