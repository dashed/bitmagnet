//go:build integration

package queue

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier/classification"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	processorqueue "github.com/bitmagnet-io/bitmagnet/internal/processor/queue"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type classifierInput struct {
	name     string
	hint     model.ContentType
	seeders  model.NullUint
	contents []string
}

type observeInputs struct {
	pool *sql.DB
	seen chan classifierInput
	stop error
}

func (r *observeInputs) Run(
	_ context.Context, _ string, _ classifier.Flags, torrent model.Torrent,
) (classification.Result, error) {
	if r.pool.Stats().InUse != 1 {
		return classification.Result{}, errors.New("the processor held a connection while classifying")
	}

	contents := make([]string, 0, len(torrent.Contents))
	for _, tc := range torrent.Contents {
		contents = append(contents, tc.ID+"="+tc.Content.Title)
	}
	slices.Sort(contents)
	r.seen <- classifierInput{torrent.Name, torrent.Hint.ContentType, torrent.Seeders(), contents}
	if r.stop != nil {
		return classification.Result{}, r.stop
	}

	return classification.Result{ContentAttributes: classification.ContentAttributes{
		ContentType: model.NewNullContentType(torrent.Hint.ContentType),
	}}, nil
}

func TestAPageReadsEachTorrentFromOneSnapshot(t *testing.T) {
	b := newBatches(t, "page_snapshot", 1)
	b.request(t, time.Now())
	page := b.pending(t, processor.MessageName)
	hash := b.hashes[0]
	require.NoError(t, b.db.Exec(`INSERT INTO content (type, source, id, title, tsv, created_at, updated_at)
		VALUES ('movie', 'tmdb', '7', 'Original', to_tsvector('simple', 'Original'), now(), now())`).Error)
	for _, statement := range []string{
		`INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at)
		 VALUES (decode(?, 'hex'), 'movie', now(), now())`,
		`INSERT INTO torrents_torrent_sources (source, info_hash, seeders, created_at, updated_at)
		 VALUES ('dht', decode(?, 'hex'), 1, now(), now())`,
		`INSERT INTO torrent_contents (info_hash, content_type, content_source, content_id, created_at, updated_at)
		 VALUES (decode(?, 'hex'), 'movie', 'tmdb', '7', now(), now())`,
	} {
		require.NoError(t, b.db.Exec(statement, hash).Error)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := b.db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(2)
	writer, err := pool.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Close()) })

	// Commit on the other connection after the first SELECT, before any
	// preload. Only one connection is available to read this entire page.
	var once atomic.Bool
	var isolation string
	change := func(tx *gorm.DB) {
		if tx.Statement.Table != model.TableNameTorrent || !once.CompareAndSwap(false, true) {
			return
		}

		readCtx := tx.Statement.Context
		if err := tx.Statement.ConnPool.QueryRowContext(readCtx, `
			SELECT current_setting('transaction_isolation') || '/' || current_setting('transaction_read_only')`,
		).Scan(&isolation); err != nil {
			_ = tx.AddError(err)
			return
		}

		_, err := writer.ExecContext(readCtx, `
			WITH renamed AS (UPDATE torrents SET name = 'replacement' WHERE info_hash = decode($1, 'hex') RETURNING info_hash),
			     hint AS (UPDATE torrent_hints SET content_type = 'tv_show' WHERE info_hash = decode($1, 'hex')),
			     scrape AS (UPDATE torrents_torrent_sources SET seeders = 2 WHERE info_hash = decode($1, 'hex')),
			     title AS (UPDATE content SET title = 'Current' WHERE type = 'movie' AND source = 'tmdb' AND id = '7')
			INSERT INTO torrent_contents (info_hash, content_type, created_at, updated_at)
			SELECT info_hash, 'ebook', now(), now() FROM renamed`, hash)
		if err != nil {
			_ = tx.AddError(err)
		}
	}
	require.NoError(t, b.db.Callback().Query().After("gorm:query").Before("gorm:preload").Register("change_input", change))

	// Stop the old answer at the classifier. Saving it after the other writer
	// commits is a separate decision.
	stop := errors.New("stop after observing the classifier input")
	observer := &observeInputs{pool: pool, seen: make(chan classifierInput, 2), stop: stop}
	p := processor.New(processor.Params{
		Dao:             b.dao,
		Search:          search.New(search.Params{Query: b.dao}).Search,
		Workflow:        lazy.New(func() (classifier.Runner, error) { return observer, nil }),
		BlockingManager: lazy.New(func() (blocking.Manager, error) { return noBlocking{}, nil }),
	})
	work, err := processorqueue.New(processorqueue.Params{Processor: p.Processor}).Handler.Handler.Get()
	require.NoError(t, err)
	require.ErrorIs(t, handler.Exec(ctx, work, page), stop)
	require.True(t, once.Load(), "the second writer must run")
	require.Len(t, observer.seen, 1)
	require.Equal(t, classifierInput{
		"a torrent", model.ContentTypeMovie, model.NewNullUint(1), []string{hash + ":movie:tmdb:7=Original"},
	}, <-observer.seen, "the classifier received rows from different commits")
	require.Equal(t, "repeatable read/on", isolation, "the read needs a read-only repeatable snapshot")

	observer.stop = nil
	require.NoError(t, handler.Exec(ctx, work, page))
	require.Len(t, observer.seen, 1)
	require.Equal(t, classifierInput{
		"replacement", model.ContentTypeTvShow, model.NewNullUint(2),
		[]string{hash + ":ebook:?:?=", hash + ":movie:tmdb:7=Current"},
	}, <-observer.seen, "the next request must read the new commit")

	var id string
	require.NoError(t, writer.QueryRowContext(ctx, "SELECT string_agg(id, ',') FROM torrent_contents").Scan(&id))
	require.Equal(t, hash+":tv_show:?:?", id)
	cancel()
	require.ErrorIs(t, work.Handle(ctx, page), context.Canceled)
	require.Empty(t, observer.seen)
}
