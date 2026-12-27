//go:build integration

package queue

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier/classification"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/processor/batch"
	processorqueue "github.com/bitmagnet-io/bitmagnet/internal/processor/queue"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
)

// Only classification is scripted. Both jobs use their real handlers.
type pageAnswers map[string]model.ContentType

func (a pageAnswers) Run(
	_ context.Context, _ string, _ classifier.Flags, torrent model.Torrent,
) (classification.Result, error) {
	kind, ok := a[torrent.InfoHash.String()]
	if !ok {
		return classification.Result{}, fmt.Errorf("unexpected torrent %s", torrent.InfoHash)
	}

	tag := strings.ReplaceAll(kind.String(), "_", "-")

	return classification.Result{
		ContentAttributes: classification.ContentAttributes{ContentType: model.NewNullContentType(kind)},
		Tags:              map[string]struct{}{tag: {}, "shared": {}},
	}, nil
}

// Neither answer asks to block a torrent.
type noBlocking struct{ blocking.Manager }

func TestAPageKeepsTheEditsOfEachTorrentTogether(t *testing.T) {
	b := newBatches(t, "page_edits", 2)
	a, z := b.hashes[0], b.hashes[1]
	ctx := context.Background()
	parent, err := batch.NewQueueJob(batch.MessageParams{UpdatedBefore: time.Now()})
	require.NoError(t, err)
	require.NoError(t, handler.Exec(ctx, b.handler, parent))
	require.EqualValues(t, 1, b.count(t, "TRUE"))
	page := b.pending(t, processor.MessageName)

	answers := pageAnswers{a: model.ContentTypeMovie, z: model.ContentTypeTvShow}
	p := processor.New(processor.Params{
		Dao:             b.dao,
		Search:          search.New(search.Params{Query: b.dao}).Search,
		Workflow:        lazy.New(func() (classifier.Runner, error) { return answers, nil }),
		BlockingManager: lazy.New(func() (blocking.Manager, error) { return noBlocking{}, nil }),
	})
	work, err := processorqueue.New(processorqueue.Params{Processor: p.Processor}).Handler.Handler.Get()
	require.NoError(t, err)

	require.NoError(t, b.db.Exec(
		`INSERT INTO torrent_contents (info_hash, content_type, published_at, created_at, updated_at)
		VALUES (decode(?, 'hex'), 'movie', '2017-05-04 00:00:00+00', now(), now()),
		       (decode(?, 'hex'), 'ebook', now(), now(), now()),
		       (decode(?, 'hex'), 'ebook', now(), now(), now())`, a, a, z,
	).Error)
	require.NoError(t, b.db.Exec(
		`INSERT INTO torrent_tags (info_hash, name, created_at, updated_at)
		VALUES (decode(?, 'hex'), 'user', now(), now())`, a,
	).Error)

	// Hold another connection throughout. Even a delete followed by reinserting
	// the same movie would lose its original publication time.
	pool, err := b.db.DB()
	require.NoError(t, err)
	observer, err := pool.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, observer.Close()) })
	check := func(ids, tags string) {
		t.Helper()

		var rows, labels string
		var original bool
		require.NoError(t, observer.QueryRowContext(ctx, `
			SELECT (SELECT string_agg(id, ',' ORDER BY id) FROM torrent_contents),
			       (SELECT string_agg(encode(info_hash, 'hex') || ':' || name, ',' ORDER BY info_hash, name)
			        FROM torrent_tags),
			       (SELECT published_at = '2017-05-04 00:00:00+00'
			        FROM torrent_contents WHERE content_type = 'movie')`).Scan(&rows, &labels, &original))
		require.Equal(t, ids, rows, "content IDs after the page")
		require.Equal(t, tags, labels, "tags after the page")
		require.True(t, original, "the page removed and reinserted its current movie")
	}

	before := a + ":ebook:?:?," + a + ":movie:?:?," + z + ":ebook:?:?"
	check(before, a+":user")
	require.NoError(t, b.db.Exec("ALTER TABLE torrent_tags ADD CONSTRAINT refuse_tv CHECK (name <> 'tv-show')").Error)
	require.ErrorContains(t, handler.Exec(ctx, work, page), "refuse_tv")
	check(before, a+":user")
	require.NoError(t, b.db.Exec("ALTER TABLE torrent_tags DROP CONSTRAINT refuse_tv").Error)

	// Replaying the same page also exercises tags that already exist.
	for range 2 {
		require.NoError(t, handler.Exec(ctx, work, page))
		check(a+":movie:?:?,"+z+":tv_show:?:?", a+":movie,"+a+":shared,"+a+":user,"+z+":shared,"+z+":tv-show")
	}
}
