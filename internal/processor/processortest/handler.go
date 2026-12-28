//go:build integration

// Package processortest runs the real process_torrent handler in tests.
package processortest

import (
	"context"
	"sync"
	"testing"
	"time"

	_ "github.com/bitmagnet-io/bitmagnet/internal/blobmigration" // decodes stored file lists, as in the app
	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	processorqueue "github.com/bitmagnet-io/bitmagnet/internal/processor/queue"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/bitmagnet-io/bitmagnet/internal/tmdb"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx/fxtest"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// NewHandler wires the process_torrent handler the way the app does, from the real processor,
// classifier, search and TMDB client, over the given database and TMDB.
func NewHandler(ctx context.Context, t *testing.T, dsn, tmdbURL string) handler.Func {
	t.Helper()

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(func() {
		pool.Close()

		if sqlDB, dbErr := db.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	})

	tmdbConfig := tmdb.NewDefaultConfig()
	tmdbConfig.BaseURL = tmdbURL
	tmdbConfig.APIKey = "test"
	tmdbConfig.RateLimit = time.Microsecond

	nop := zap.NewNop().Sugar()
	query := lazy.New(func() (*dao.Query, error) { return dao.Use(db), nil })
	searcher := search.New(search.Params{Query: query}).Search
	classify := classifier.New(classifier.Params{
		Config:     classifier.NewDefaultConfig(),
		TmdbConfig: tmdbConfig,
		Search:     searcher,
		TmdbClient: tmdb.New(tmdb.Params{Config: tmdbConfig, Logger: nop}).Client,
		Lifecycle:  fxtest.NewLifecycle(t),
		Logger:     nop,
	})
	registered := processorqueue.New(processorqueue.Params{
		Processor: processor.New(processor.Params{
			ClassifierConfig: classifier.NewDefaultConfig(),
			Search:           searcher,
			Workflow:         classify.Runner,
			Dao:              query,
			BlockingManager: blocking.New(blocking.Params{
				Pool:        lazy.New(func() (*pgxpool.Pool, error) { return pool, nil }),
				PgxPoolWait: &sync.WaitGroup{},
			}).Manager,
			Logger: nop,
		}).Processor,
	}).Handler

	processTorrent, err := registered.Handler.Get()
	require.NoError(t, err)

	return processTorrent.Handle
}
