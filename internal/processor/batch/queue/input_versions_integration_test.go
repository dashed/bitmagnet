//go:build integration

package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/require"
	"gorm.io/gen/field"
	"gorm.io/gorm"
)

func TestTheVersionsComeFromTheSameReadAsThePage(t *testing.T) {
	b := newBatches(t, "page_versions", 2)
	a, z := protocol.MustParseID(b.hashes[0]), protocol.MustParseID(b.hashes[1])
	missing := protocol.MustParseID(fmt.Sprintf("%040x", 3))
	ids := []protocol.ID{z, missing, a, missing, a}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := b.db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(2)
	writer, err := pool.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Close()) })

	// Record the actual row versions at insertion, in reverse order of match ID.
	xmin := func(stmt string, id protocol.ID) string {
		t.Helper()
		var x string
		require.NoError(t, writer.QueryRowContext(ctx, stmt, id.Bytes()).Scan(&x))
		return x
	}
	const parent = `SELECT xmin::text FROM torrents WHERE info_hash=$1`
	first, other := xmin(parent, a), xmin(parent, z)
	hint := xmin(`INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at)
        VALUES ($1,'movie',now(),now()) RETURNING xmin::text`, a)
	movie := xmin(`INSERT INTO torrent_contents (info_hash, content_type, created_at, updated_at)
        VALUES ($1,'movie',now(),now()) RETURNING xmin::text`, a)
	book := xmin(`INSERT INTO torrent_contents (info_hash, content_type, created_at, updated_at)
        VALUES ($1,'ebook',now(),now()) RETURNING xmin::text`, a)
	versions := func(torrent, hintVersion, movieVersion string) map[protocol.ID]search.InputVersion {
		return map[protocol.ID]search.InputVersion{
			a: {
				Torrent:  torrent,
				Hint:     hintVersion,
				Contents: a.String() + ":ebook:?:?=" + book + " " + a.String() + ":movie:?:?=" + movieVersion,
			},
			z: {Torrent: other},
		}
	}

	// Write the same values. Only three of the rows have new versions.
	var once atomic.Bool
	var next, nextHint, nextMovie string
	change := func(tx *gorm.DB) {
		if tx.Statement.Table != model.TableNameTorrent || !once.CompareAndSwap(false, true) {
			return
		}

		err := writer.QueryRowContext(tx.Statement.Context, `
            WITH t AS (UPDATE torrents SET name=name WHERE info_hash=$1 RETURNING xmin::text AS v),
                 h AS (UPDATE torrent_hints SET content_type=content_type WHERE info_hash=$1 RETURNING xmin::text AS v),
                 m AS (UPDATE torrent_contents SET content_type=content_type
                       WHERE info_hash=$1 AND content_type='movie' RETURNING xmin::text AS v)
            SELECT t.v,h.v,m.v FROM t,h,m`, a.Bytes()).Scan(&next, &nextHint, &nextMovie)
		if err != nil {
			_ = tx.AddError(err)
		}
	}
	callbacks := b.db.Callback().Query().After("gorm:query").Before("gorm:preload")
	require.NoError(t, callbacks.Register("rewrite_input", change))
	reader, err := search.New(search.Params{Query: b.dao}).Search.Get()
	require.NoError(t, err)
	preloads := func(q *dao.Query) []field.RelationField { return []field.RelationField{q.Torrent.Hint.RelationField} }
	page, err := reader.TorrentsForProcessing(ctx, ids, preloads)
	require.NoError(t, err)
	require.True(t, once.Load())
	require.NotEqual(t, first, next)
	require.NotEqual(t, hint, nextHint)
	require.NotEqual(t, movie, nextMovie)
	require.Equal(t, []protocol.ID{missing, missing}, page.MissingInfoHashes)
	require.Equal(t, versions(first, hint, movie), page.Versions, "the page did not carry its original versions")

	// Use the handle that a transaction of the writer supplies. Observe an
	// uncommitted removal on it, then have the caller roll it back.
	q, err := b.dao.Get()
	require.NoError(t, err)
	var handle *gorm.DB
	undo := errors.New("undo the change to the hint")
	require.ErrorIs(t, q.Transaction(func(tx *dao.Query) error {
		handle = tx.Torrent.WithContext(ctx).UnderlyingDB()
		current, err := search.ReadInputVersions(ctx, handle, ids)
		require.NoError(t, err)
		require.Equal(t, versions(next, nextHint, nextMovie), current, "the next read missed a rewrite")

		_, err = handle.Statement.ConnPool.ExecContext(ctx, "DELETE FROM torrent_hints WHERE info_hash=$1", a.Bytes())
		require.NoError(t, err)
		changed, err := search.ReadInputVersions(ctx, handle, ids)
		require.NoError(t, err)
		require.Equal(t, versions(next, "", nextMovie), changed, "the version reader left its caller's transaction")
		return undo
	}), undo)
	_, err = search.ReadInputVersions(ctx, handle, ids)
	require.ErrorIs(t, err, sql.ErrTxDone)
	_, err = search.ReadInputVersions(ctx, nil, ids)
	require.ErrorIs(t, err, gorm.ErrInvalidTransaction)
	_, err = search.ReadInputVersions(ctx, b.db, ids)
	require.ErrorIs(t, err, gorm.ErrInvalidTransaction, "an unbound read supplied a version")

	_, err = writer.ExecContext(ctx, `INSERT INTO torrents_torrent_sources (source,info_hash,seeders,created_at,updated_at)
        VALUES ('dht',$1,2,now(),now())`, a.Bytes())
	require.NoError(t, err)
	reread, err := reader.TorrentsForProcessing(ctx, ids, preloads)
	require.NoError(t, err)
	require.Equal(t, versions(next, nextHint, nextMovie), reread.Versions, "an undone edit or scrape changed the version")
}
