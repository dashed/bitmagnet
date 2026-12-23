//go:build integration

package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	processorqueue "github.com/bitmagnet-io/bitmagnet/internal/processor/queue"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/server"
	"github.com/bitmagnet-io/bitmagnet/internal/tmdb"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx/fxtest"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func init() {
	server.NewProcessTorrent = newProcessTorrent
}

// newProcessTorrent wires the process_torrent handler the way the app does, from the real
// processor, classifier and search, over a TMDB that knows no title.
func newProcessTorrent(t *testing.T, dsn string, askedTmdb func()) server.ProcessTorrent {
	t.Helper()

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)

	pool, err := pgxpool.New(context.Background(), dsn)
	require.NoError(t, err)
	t.Cleanup(func() {
		pool.Close()

		if sqlDB, dbErr := db.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	})

	noTitles := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		askedTmdb()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[]}`))
	}))
	t.Cleanup(noTitles.Close)

	tmdbConfig := tmdb.NewDefaultConfig()
	tmdbConfig.BaseURL = noTitles.URL
	tmdbConfig.APIKey = "drive"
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

	handler, err := registered.Handler.Get()
	require.NoError(t, err)

	return server.ProcessTorrent{
		Handler: handler.Handle,
		Payload: func(infoHash string) (string, error) {
			id, err := protocol.ParseID(infoHash)
			if err != nil {
				return "", err
			}

			job, err := processor.NewQueueJob(processor.MessageParams{InfoHashes: []protocol.ID{id}})

			return job.Payload, err
		},
	}
}
