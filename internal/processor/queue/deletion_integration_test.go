//go:build integration

package queue

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier/classification"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type deletionAnswers struct {
	drop protocol.ID
	seen chan protocol.ID
}

func (d deletionAnswers) Run(
	_ context.Context, _ string, _ classifier.Flags, t model.Torrent,
) (classification.Result, error) {
	d.seen <- t.InfoHash
	if t.InfoHash == d.drop {
		return classification.Result{}, classification.ErrDeleteTorrent
	}

	return classification.Result{
		ContentAttributes: classification.ContentAttributes{ContentType: model.NewNullContentType(model.ContentTypeMovie)},
		Tags:              map[string]struct{}{"movie": {}},
	}, nil
}

type deletionView struct {
	names, matches, tags, audit string
	filters, jobs               int
}

func TestACommittedBatchCanSaveAndDelete(t *testing.T) {
	runDeletion(t, true, false, false)
}

func TestGoSkipsADeletionWithoutASavedSibling(t *testing.T) {
	runDeletion(t, false, false, false)
}

func TestARejectedBatchCannotDeleteInAdvance(t *testing.T) {
	runDeletion(t, true, true, false)
}

func TestARejectedBatchCannotDeleteOnStop(t *testing.T) {
	runDeletion(t, true, true, true)
}

func runDeletion(t *testing.T, save, refuse, warm bool) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, databasetest.New(t, "page_deletion"))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	sqlDB := stdlib.OpenDBFromPool(pool)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	db, err := gorm.Open(
		postgres.New(postgres.Config{Conn: sqlDB}),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)},
	)
	require.NoError(t, err)
	observer, err := pool.Acquire(ctx)
	require.NoError(t, err)
	t.Cleanup(observer.Release)
	view := func() deletionView {
		t.Helper()
		var got deletionView
		require.NoError(t, observer.QueryRow(ctx, `
            SELECT (SELECT string_agg(encode(info_hash,'hex')||':'||name,',' ORDER BY info_hash) FROM torrents),
                   coalesce((SELECT string_agg(id,',' ORDER BY id) FROM torrent_contents),''),
                   coalesce((SELECT string_agg(encode(info_hash,'hex')||':'||name,',' ORDER BY info_hash,name)
                             FROM torrent_tags),''),
                   coalesce((SELECT string_agg(encode(info_hash,'hex'),',' ORDER BY info_hash) FROM deleted_torrents),''),
                   (SELECT count(*) FROM bloom_filters WHERE key='blocked_torrents' AND oid IS NOT NULL),
                   (SELECT count(*) FROM queue_jobs)`).Scan(
			&got.names, &got.matches, &got.tags, &got.audit, &got.filters, &got.jobs))
		return got
	}
	var keep, drop protocol.ID
	keep[19], drop[19] = 1, 2
	a, z := keep.String(), drop.String()
	_, err = observer.Exec(ctx, `INSERT INTO torrents (info_hash,name,size,private,created_at,updated_at)
        VALUES ($1,'kept',42,false,now(),now()),($2,'original',42,false,now(),now())`, keep.Bytes(), drop.Bytes())
	require.NoError(t, err)
	initial := deletionView{names: a + ":kept," + z + ":original"}
	require.Equal(t, initial, view())
	if refuse {
		_, err = observer.Exec(ctx, `CREATE TABLE allowed (name text PRIMARY KEY);
            ALTER TABLE torrent_tags ADD CONSTRAINT refuse_mixed_commit FOREIGN KEY(name)
            REFERENCES allowed(name) DEFERRABLE INITIALLY DEFERRED`)
		require.NoError(t, err)
	}

	manager := func() blocking.Result {
		return blocking.New(blocking.Params{
			Pool:        lazy.New(func() (*pgxpool.Pool, error) { return pool, nil }),
			PgxPoolWait: &sync.WaitGroup{},
		})
	}
	factory := manager()
	if warm {
		m, err := factory.Manager.Get()
		require.NoError(t, err)
		allowed, err := m.Filter(ctx, []protocol.ID{keep, drop})
		require.NoError(t, err)
		require.Equal(t, []protocol.ID{keep, drop}, allowed)
	}
	answers := deletionAnswers{drop, make(chan protocol.ID, 3)}
	query := lazy.New(func() (*dao.Query, error) { return dao.Use(db), nil })
	p := processor.New(processor.Params{
		Dao:             query,
		Search:          search.New(search.Params{Query: query}).Search,
		Workflow:        lazy.New(func() (classifier.Runner, error) { return answers, nil }),
		BlockingManager: factory.Manager,
	})
	work, err := New(Params{Processor: p.Processor}).Handler.Handler.Get()
	require.NoError(t, err)
	ids := []protocol.ID{drop, drop}
	if save {
		ids = append(ids, keep)
	}
	job, err := processor.NewQueueJob(processor.MessageParams{InfoHashes: ids})
	require.NoError(t, err)
	err = handler.Exec(ctx, work, job)
	if refuse {
		require.ErrorContains(t, err, "refuse_mixed_commit")
	} else {
		require.NoError(t, err)
	}
	asked := make([]protocol.ID, 0, len(answers.seen))
	for len(answers.seen) > 0 {
		asked = append(asked, <-answers.seen)
	}
	require.ElementsMatch(t, ids[1:], asked)

	expected := initial
	allowed := []protocol.ID{keep, drop}
	switch {
	case warm:
		require.Equal(t, initial, view(), "the rejected transaction left a visible change")
		_, err = observer.Exec(ctx, `WITH replaced AS (
            UPDATE torrents SET name='replacement' WHERE info_hash=$1 RETURNING info_hash
        ) INSERT INTO torrent_contents (info_hash, content_type,created_at,updated_at)
          SELECT info_hash,'tv_show',now(),now() FROM replaced`, drop.Bytes())
		require.NoError(t, err)
		expected = deletionView{names: a + ":kept," + z + ":replacement", matches: z + ":tv_show:?:?"}
	case refuse:
		require.Equal(t, initial, view(), "a rejected batch committed its deletion")
	case save:
		expected = deletionView{names: a + ":kept", matches: a + ":movie:?:?", tags: a + ":movie", audit: z, filters: 1}
		allowed = []protocol.ID{keep}
	}
	require.Equal(t, expected, view())
	require.NoError(t, factory.AppHook.OnStop(ctx))
	require.Equal(t, expected, view(), "a later flush deleted the replacement")

	fresh := manager()
	after, err := fresh.Manager.Get()
	require.NoError(t, err)
	filtered, err := after.Filter(ctx, []protocol.ID{keep, drop})
	require.NoError(t, err)
	require.Equal(t, allowed, filtered)
	require.NoError(t, fresh.AppHook.OnStop(ctx))
}
