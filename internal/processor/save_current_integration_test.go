//go:build integration

package processor

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func classifiedWriter(t *testing.T, connections int) (*dao.Query, *sql.DB, *sql.Conn) {
	t.Helper()
	db, err := gorm.Open(postgres.Open(databasetest.New(t, "save_inputs")), &gorm.Config{})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(connections)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	observer, err := pool.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, observer.Close()) })

	return dao.Use(db), pool, observer
}

func TestClassifiedSaveHoldsEveryInputUntilTheBatchEnds(t *testing.T) {
	q, pool, observer := classifiedWriter(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Only one other connection. The writer must select its own isolation.
	_, err := pool.ExecContext(ctx, "SET default_transaction_isolation = 'repeatable read'")
	require.NoError(t, err)
	a, z := protocol.ID{}, protocol.ID{2}
	targets := classifiedTargets{saves: []protocol.ID{z, a}}
	xmin := func(id protocol.ID, sql string) string {
		t.Helper()
		var value string
		require.NoError(t, observer.QueryRowContext(ctx, sql, id.Bytes()).Scan(&value))
		return value
	}
	const add = `INSERT INTO torrents (info_hash,name,size,private,created_at,updated_at)
	    VALUES ($1,'story',42,false,now(),now()) RETURNING xmin::text`
	first, other := xmin(a, add), xmin(z, add)
	hint := xmin(z, `INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at)
	    VALUES ($1,'movie',now(),now()) RETURNING xmin::text`)
	movie := xmin(z, `INSERT INTO torrent_contents (info_hash, content_type, created_at, updated_at)
	    VALUES ($1,'movie',now(),now()) RETURNING xmin::text`)
	book := xmin(z, `INSERT INTO torrent_contents (info_hash, content_type, created_at, updated_at)
	    VALUES ($1,'ebook',now(),now()) RETURNING xmin::text`)
	read := map[protocol.ID]search.InputVersion{a: {Torrent: first}}
	refresh := func() {
		contents := z.String() + ":ebook:?:?=" + book + " " + z.String() + ":movie:?:?=" + movie
		read[z] = search.InputVersion{Torrent: other, Hint: hint, Contents: contents}
	}
	refresh()
	count := func(sql string) int {
		t.Helper()
		var n int
		require.NoError(t, observer.QueryRowContext(ctx, sql).Scan(&n))
		return n
	}
	const tags = "SELECT count(*) FROM torrent_tags"
	const parents = "SELECT count(*) FROM (SELECT 1 FROM torrents FOR NO KEY UPDATE SKIP LOCKED) available"
	const contents = "SELECT count(*) FROM (SELECT 1 FROM torrent_contents FOR KEY SHARE SKIP LOCKED) available"
	released := func() {
		t.Helper()
		require.Equal(t, 2, count(parents), "a parent lock survived the attempt")
		require.Equal(t, 2, count(contents), "a match lock survived the attempt")
	}

	decline := func(reason string) {
		t.Helper()
		wrote := false
		ok, err := writeIfCurrent(ctx, q, targets, read, func(context.Context, *dao.Query) error {
			wrote = true
			return nil
		}, nil)
		require.NoError(t, err)
		require.False(t, wrote, reason)
		require.False(t, ok)
	}
	for _, hold := range []struct{ sql, reason string }{
		{"SELECT 1 FROM torrent_contents WHERE info_hash=$1 AND content_type='movie' FOR UPDATE", "a skipped match was accepted"},
		{"SELECT 1 FROM torrents WHERE info_hash=$1 FOR NO KEY UPDATE", "a skipped parent was accepted"},
	} {
		blocker, err := observer.BeginTx(ctx, nil)
		require.NoError(t, err)
		var locked int
		require.NoError(t, blocker.QueryRowContext(ctx, hold.sql, z.Bytes()).Scan(&locked))
		decline(hold.reason)
		require.NoError(t, blocker.Rollback())
		released()
	}

	require.Zero(t, count(tags))
	other = xmin(z, "UPDATE torrents SET name=name WHERE info_hash=$1 RETURNING xmin::text")
	decline("a rewritten parent was accepted")
	refresh()
	hint = xmin(z, "UPDATE torrent_hints SET content_type=content_type WHERE info_hash=$1 RETURNING xmin::text")
	decline("a rewritten hint was accepted")
	refresh()
	movie = xmin(z, `UPDATE torrent_contents SET content_type=content_type
	    WHERE info_hash=$1 AND content_type='movie' RETURNING xmin::text`)
	decline("a rewritten match was accepted")
	refresh()
	released()

	nested := q.Begin()
	require.NoError(t, nested.Error)
	ok, err := writeIfCurrent(ctx, nested.Query, targets, read, func(context.Context, *dao.Query) error {
		return errors.New("unexpected work inside a savepoint")
	}, nil)
	require.NoError(t, nested.Rollback())
	require.ErrorIs(t, err, gorm.ErrInvalidTransaction)
	require.False(t, ok)

	write := func(work context.Context, tx *dao.Query) error {
		p := tx.Torrent.UnderlyingDB().Statement.ConnPool
		var isolation string
		require.NoError(t, p.QueryRowContext(work, "SHOW transaction_isolation").Scan(&isolation))
		require.Equal(t, "read committed", isolation)
		require.Zero(t, count(parents), "a parent was not held while writing")
		require.Zero(t, count(contents), "a match was not held while writing")
		require.Equal(t, 2, count("SELECT count(*) FROM (SELECT 1 FROM torrents FOR KEY SHARE SKIP LOCKED) available"))
		require.Equal(t, 1, count("SELECT count(*) FROM (SELECT 1 FROM torrent_hints FOR UPDATE SKIP LOCKED) available"))
		_, err := p.ExecContext(work, `INSERT INTO torrent_tags(info_hash,name,created_at,updated_at)
			SELECT info_hash,'saved',now(),now() FROM torrents`)
		require.NoError(t, err)
		require.Zero(t, count(tags), "the batch was visible before commit")
		return nil
	}
	refuse := errors.New("reject both tags")
	ok, err = writeIfCurrent(ctx, q, targets, read, func(work context.Context, tx *dao.Query) error {
		require.NoError(t, write(work, tx))
		return refuse
	}, nil)
	require.ErrorIs(t, err, refuse)
	require.False(t, ok)
	require.Zero(t, count(tags))
	released()

	ok, err = writeIfCurrent(ctx, q, targets, read, write, nil)
	require.NoError(t, err)
	require.True(t, ok, "the fresh batch was refused")
	require.Equal(t, 2, count(tags), "the batch did not commit")
	released()

	interrupted, stop := context.WithCancel(ctx)
	defer stop()
	ok, err = writeIfCurrent(interrupted, q, targets, read, func(work context.Context, tx *dao.Query) error {
		_, err := tx.Torrent.UnderlyingDB().Statement.ConnPool.ExecContext(work, "DELETE FROM torrent_tags")
		require.NoError(t, err)
		stop()
		return nil
	}, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ok)
	require.Equal(t, 2, count(tags), "a canceled write committed")

	_, err = observer.ExecContext(ctx, "DELETE FROM torrents WHERE info_hash=$1", a.Bytes())
	require.NoError(t, err)
	decline("a missing parent was accepted")
}

// This exercises authorization to delete. Marker rows let an independent
// session distinguish an uncommitted callback from a committed batch.
func TestClassifiedDeletionSharesTheWholeTransaction(t *testing.T) {
	q, pool, observer := classifiedWriter(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, b, c, d := protocol.ID{1}, protocol.ID{2}, protocol.ID{3}, protocol.ID{4}
	xmin := func(id protocol.ID, sql string) string {
		t.Helper()
		var value string
		require.NoError(t, observer.QueryRowContext(ctx, sql, id.Bytes()).Scan(&value))
		return value
	}
	read := map[protocol.ID]search.InputVersion{}
	for _, id := range []protocol.ID{a, b, c, d} {
		read[id] = search.InputVersion{Torrent: xmin(id, `INSERT INTO torrents(info_hash,name,size,private,created_at,updated_at)
	        VALUES ($1,'story',42,false,now(),now()) RETURNING xmin::text`)}
	}
	v := read[b]
	v.Hint = xmin(b, `INSERT INTO torrent_hints(info_hash,content_type,created_at,updated_at)
	    VALUES ($1,'movie',now(),now()) RETURNING xmin::text`)
	v.Contents = b.String() + ":movie:?:?=" + xmin(b, `INSERT INTO torrent_contents(info_hash,content_type,created_at,updated_at)
	    VALUES ($1,'movie',now(),now()) RETURNING xmin::text`)
	read[b] = v

	// Skip (b,dht). Both b and dht occur in the locked pairs, but not together.
	_, err := observer.ExecContext(ctx, `INSERT INTO torrents_torrent_sources (info_hash,source,created_at,updated_at)
	    VALUES ($1,'dht',now(),now()),($2,'dht',now(),now()),($2,'rarbg',now(),now()),($3,'dht',now(),now())`,
		a.Bytes(), b.Bytes(), c.Bytes())
	require.NoError(t, err)
	_, err = observer.ExecContext(ctx, "CREATE TABLE stages (id bytea PRIMARY KEY)")
	require.NoError(t, err)
	count := func(sql string) int {
		t.Helper()
		var n int
		require.NoError(t, observer.QueryRowContext(ctx, sql).Scan(&n))
		return n
	}
	const stages = "SELECT count(*) FROM stages"
	const sources = "SELECT count(*) FROM (SELECT 1 FROM torrents_torrent_sources FOR UPDATE SKIP LOCKED) available"
	const parents = "SELECT count(*) FROM (SELECT 1 FROM torrents FOR KEY SHARE SKIP LOCKED) available"
	targets := classifiedTargets{saves: []protocol.ID{a}, deletes: []protocol.ID{c, b}}
	staged, removed := 0, 0
	save := func(work context.Context, tx *dao.Query) error {
		staged++
		require.Equal(t, 2, count(parents), "delete parents still admit references")
		require.Zero(t, count("SELECT count(*) FROM (SELECT 1 FROM torrent_hints FOR KEY SHARE SKIP LOCKED) available"))
		require.Zero(t, count("SELECT count(*) FROM (SELECT 1 FROM torrent_contents FOR KEY SHARE SKIP LOCKED) available"))
		_, err := tx.Torrent.UnderlyingDB().Statement.ConnPool.ExecContext(work, "INSERT INTO stages VALUES ($1)", a.Bytes())
		return err
	}
	drop := func(work context.Context, tx *dao.Query, ids []protocol.ID) error {
		removed++
		require.Equal(t, []protocol.ID{c, b}, ids, "the delete list changed")
		require.Equal(t, 1, count(sources), "the sources of the deletes were not held exclusively")
		require.Zero(t, count(stages))
		p := tx.Torrent.UnderlyingDB().Statement.ConnPool
		var own int
		require.NoError(t, p.QueryRowContext(work, stages).Scan(&own))
		require.Equal(t, 1, own, "the callbacks did not share a transaction")
		_, err := p.ExecContext(work, "INSERT INTO stages VALUES ($1),($2)", ids[0].Bytes(), ids[1].Bytes())
		return err
	}

	for _, hold := range []struct {
		sql    string
		before int
		reason string
	}{
		{"SELECT 1 FROM torrent_hints WHERE info_hash=$1 FOR UPDATE", 0, "a busy hint reached the save"},
		{"SELECT 1 FROM torrent_contents WHERE info_hash=$1 FOR UPDATE", 0, "a busy association reached the save"},
		{"SELECT 1 FROM torrents WHERE info_hash=$1 FOR KEY SHARE", 0, "a busy delete parent reached the save"},
		{"SELECT 1 FROM torrents_torrent_sources WHERE info_hash=$1 AND source='dht' FOR UPDATE", 1, "a scrape must be checked after saving"},
	} {
		staged, removed = 0, 0
		blocker, err := pool.BeginTx(ctx, nil)
		require.NoError(t, err)
		var locked int
		require.NoError(t, blocker.QueryRowContext(ctx, hold.sql, b.Bytes()).Scan(&locked))
		ok, err := writeIfCurrent(ctx, q, targets, read, save, drop)
		require.NoError(t, blocker.Rollback())
		require.NoError(t, err)
		require.Equal(t, hold.before, staged, hold.reason)
		require.Zero(t, removed, "a busy source pair reached deletion")
		require.False(t, ok)
		require.Zero(t, count(stages), "a refused batch left a save")
		require.Equal(t, 4, count(sources))
		require.Equal(t, 4, count(parents))
	}

	staged, removed = 0, 0
	changed := xmin(b, "UPDATE torrent_hints SET content_type=content_type WHERE info_hash=$1 RETURNING xmin::text")
	ok, err := writeIfCurrent(ctx, q, targets, read, save, drop)
	require.NoError(t, err)
	require.False(t, ok)
	require.Zero(t, staged, "a stale deletion reached the save")
	require.Zero(t, removed)
	v.Hint = changed
	read[b] = v

	reject := errors.New("reject both stages")
	ok, err = writeIfCurrent(ctx, q, targets, read, save, func(work context.Context, tx *dao.Query, ids []protocol.ID) error {
		require.NoError(t, drop(work, tx, ids))
		return reject
	})
	require.ErrorIs(t, err, reject)
	require.False(t, ok)
	require.Zero(t, count(stages))

	// A caller changing the slice after the check cannot redirect the delete.
	ok, err = writeIfCurrent(ctx, q, targets, read, func(work context.Context, tx *dao.Query) error {
		targets.deletes[0] = d
		return save(work, tx)
	}, drop)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 3, count(stages), "mixed work did not commit")

	// Deletion also works alone, with an empty set of sources and no hint.
	ok, err = writeIfCurrent(ctx, q, classifiedTargets{deletes: []protocol.ID{d}}, read, nil,
		func(work context.Context, tx *dao.Query, ids []protocol.ID) error {
			require.Equal(t, []protocol.ID{d}, ids)
			require.Equal(t, 3, count(parents))
			_, err := tx.Torrent.UnderlyingDB().Statement.ConnPool.ExecContext(work, "INSERT INTO stages VALUES ($1)", ids[0].Bytes())
			return err
		})
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 4, count(stages), "delete-only work did not commit")
}
