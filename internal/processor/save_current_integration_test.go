//go:build integration

package processor

import (
	"context"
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

func TestClassifiedSaveHoldsEveryInputUntilTheBatchEnds(t *testing.T) {
	db, err := gorm.Open(postgres.Open(databasetest.New(t, "save_inputs")), &gorm.Config{})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(2)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	observer, err := pool.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, observer.Close()) })

	// Only one other connection. The writer must select its own isolation.
	_, err = pool.ExecContext(ctx, "SET default_transaction_isolation = 'repeatable read'")
	require.NoError(t, err)
	q := dao.Use(db)
	a, z := protocol.ID{}, protocol.ID{2}
	hashes := []protocol.ID{z, a}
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
		ok, err := saveIfCurrent(ctx, q, hashes, read, func(*dao.Query) error {
			wrote = true
			return nil
		})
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
	ok, err := saveIfCurrent(ctx, nested.Query, hashes, read, func(*dao.Query) error {
		return errors.New("unexpected work inside a savepoint")
	})
	require.NoError(t, nested.Rollback())
	require.ErrorIs(t, err, gorm.ErrInvalidTransaction)
	require.False(t, ok)

	write := func(tx *dao.Query) error {
		p := tx.Torrent.UnderlyingDB().Statement.ConnPool
		var isolation string
		require.NoError(t, p.QueryRowContext(ctx, "SHOW transaction_isolation").Scan(&isolation))
		require.Equal(t, "read committed", isolation)
		require.Zero(t, count(parents), "a parent was not held while writing")
		require.Zero(t, count(contents), "a match was not held while writing")
		require.Equal(t, 2, count("SELECT count(*) FROM (SELECT 1 FROM torrents FOR KEY SHARE SKIP LOCKED) available"))
		require.Equal(t, 1, count("SELECT count(*) FROM (SELECT 1 FROM torrent_hints FOR UPDATE SKIP LOCKED) available"))
		_, err := p.ExecContext(ctx, `INSERT INTO torrent_tags(info_hash,name,created_at,updated_at)
			SELECT info_hash,'saved',now(),now() FROM torrents`)
		require.NoError(t, err)
		require.Zero(t, count(tags), "the batch was visible before commit")
		return nil
	}
	refuse := errors.New("reject both tags")
	ok, err = saveIfCurrent(ctx, q, hashes, read, func(tx *dao.Query) error {
		require.NoError(t, write(tx))
		return refuse
	})
	require.ErrorIs(t, err, refuse)
	require.False(t, ok)
	require.Zero(t, count(tags))
	released()

	ok, err = saveIfCurrent(ctx, q, hashes, read, write)
	require.NoError(t, err)
	require.True(t, ok, "the fresh batch was refused")
	require.Equal(t, 2, count(tags), "the batch did not commit")
	released()

	interrupted, stop := context.WithCancel(ctx)
	defer stop()
	ok, err = saveIfCurrent(interrupted, q, hashes, read, func(tx *dao.Query) error {
		_, err := tx.Torrent.UnderlyingDB().Statement.ConnPool.ExecContext(interrupted, "DELETE FROM torrent_tags")
		require.NoError(t, err)
		stop()
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ok)
	require.Equal(t, 2, count(tags), "a canceled write committed")

	_, err = observer.ExecContext(ctx, "DELETE FROM torrents WHERE info_hash=$1", a.Bytes())
	require.NoError(t, err)
	decline("a missing parent was accepted")
}
