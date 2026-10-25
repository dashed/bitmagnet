package main

// flagson-bloom-init: have Go's own blocking manager create the
// blocked_torrents bloom filter, as the Go DHT crawler does in production on
// its first Filter call, so a Rust phase finds the large object already there
// and owned by the Go side's role. flags_on.sh runs it on each seed under
// RUST_ROLE_SQL, where the worker's role holds grants on that object only.

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"

	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func runFlagsOnBloomInit(args []string) error {
	fs := flag.NewFlagSet("flagson-bloom-init", flag.ExitOnError)
	dsn := fs.String("dsn", "", "PostgreSQL DSN")

	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx := context.Background()

	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	var existing int64

	err = pool.QueryRow(ctx, "SELECT count(*) FROM bloom_filters WHERE key = 'blocked_torrents'").Scan(&existing)
	if err != nil {
		return err
	}

	if existing != 0 {
		return errors.New("the seed already has a blocked_torrents bloom filter")
	}

	manager, err := blocking.New(blocking.Params{
		Pool:        lazy.New(func() (*pgxpool.Pool, error) { return pool, nil }),
		PgxPoolWait: &sync.WaitGroup{},
	}).Manager.Get()
	if err != nil {
		return err
	}

	if _, err := manager.Filter(ctx, nil); err != nil {
		return fmt.Errorf("go blocking manager: %w", err)
	}

	var (
		oid   uint32
		owner string
		bytes int64
	)

	err = pool.QueryRow(ctx, `SELECT bf.oid, pg_catalog.pg_get_userbyid(m.lomowner), octet_length(pg_catalog.lo_get(bf.oid))
		FROM bloom_filters bf JOIN pg_catalog.pg_largeobject_metadata m ON m.oid = bf.oid
		WHERE bf.key = 'blocked_torrents'`).Scan(&oid, &owner, &bytes)
	if errors.Is(err, pgx.ErrNoRows) {
		return errors.New("go blocking manager left no blocked_torrents large object")
	}

	if err != nil {
		return err
	}

	_, _ = fmt.Fprintf(os.Stdout, "blocked_torrents large object %d, owner %s, %d bytes\n", oid, owner, bytes)

	return nil
}
