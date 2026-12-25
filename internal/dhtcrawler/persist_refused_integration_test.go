//go:build integration

package dhtcrawler

import (
	"context"
	"encoding/hex"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/logger"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	pmetainfo "github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TestRunPersistTorrentsRefused has one torrent in each batch that the database refuses. All the others
// are persisted, and the log has the hash of the refused one and nothing else of it.
//
//nolint:paralleltest // the tests here share a database
func TestRunPersistTorrentsRefused(t *testing.T) {
	db := setupV2TestDB(t)

	// An index can't take more than about 2,700 bytes after compression, and these don't compress much.
	bytes := make([]byte, 5_000)
	_, _ = rand.New(rand.NewSource(1)).Read(bytes)
	long := hex.EncodeToString(bytes)

	counter := func(label string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: "total"}, []string{label})
	}

	for n, refused := range []struct{ value, name, path, sqlState string }{
		{"a path with a zero byte", "some name", "a\x00b", "22021"},
		{"a path that is not UTF-8", "some name", "a\xffb", "22021"},
		{"a long path", "some name", long, "54000"},
		{"a long extension of a file", "some name", "a." + long, "54000"},
		{"a long name", long, "a file", "54000"},
		{"a long extension of the name", "a." + long, "a file", "54000"},
	} {
		t.Run(refused.value, func(t *testing.T) {
			const size, bad = 25, 7

			core, logs := observer.New(zap.WarnLevel)
			log := zap.New(core).Sugar()
			scrape := concurrency.NewBufferedConcurrentChannel[nodeHasPeersForHash](size, 1)
			c := &crawler{
				persistTorrents: concurrency.NewBatchingChannel[infoHashWithMetaInfo](
					size, size, time.Hour,
				),
				scrape:             scrape,
				blockingManager:    &blockedHashes{},
				saveFilesThreshold: 1000,
				dao: dao.Use(db.Session(&gorm.Session{Logger: logger.New(logger.Params{
					Config:    logger.Config{LogLevel: gormlogger.Warn},
					ZapLogger: log,
				}).GormLogger})),
				persistedTotal:  counter("entity"),
				torrentsDropped: counter("reason"),
				logger:          log,
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			go c.runPersistTorrents(ctx)

			var hashes []protocol.ID

			budget := untrusted.NewBudget(1_000_000)

			for i := range size {
				var hash protocol.ID

				copy(hash[:], fmt.Sprintf("batch %d, torrent %02d", n, i))
				hashes = append(hashes, hash)

				name, path := "some name", "a file"
				if i == bad {
					name, path = refused.name, refused.path
				}

				held := budget.Share()
				require.NoError(t, held.Resize(ctx, 1_000))

				c.persistTorrents.In() <- infoHashWithMetaInfo{
					held:                held,
					nodeHasPeersForHash: nodeHasPeersForHash{infoHash: hash},
					metaInfo: pmetainfo.ParsedInfo{MetaVersion: 1, Info: metainfo.Info{
						Name:        name,
						PieceLength: 256 * 1024,
						Files: []metainfo.FileInfo{
							{Length: 1_000, Path: []string{path}},
							{Length: 100, Path: []string{"another"}},
						},
					}},
				}
			}

			dropped := c.torrentsDropped.WithLabelValues("refused_by_database")
			persisted := c.persistedTotal.WithLabelValues("Torrent")

			if !assert.Eventually(t, func() bool {
				return testutil.ToFloat64(dropped)+testutil.ToFloat64(persisted) >= size
			}, 2*time.Minute, 20*time.Millisecond) {
				t.Fatalf("logged: %v", logs.All())
			}

			assert.InDelta(t, 1, testutil.ToFloat64(dropped), 0)

			// All are released, whether they were persisted or not.
			require.Eventually(t, func() bool {
				return budget.Held() == 0
			}, 10*time.Second, 10*time.Millisecond)

			for i, hash := range hashes {
				var torrents, files, jobs int64

				require.NoError(t, db.Table(model.TableNameTorrent).
					Where("info_hash = ?", hash[:]).Count(&torrents).Error)
				require.NoError(t, db.Table(model.TableNameTorrentFile).
					Where("info_hash = ?", hash[:]).Count(&files).Error)
				require.NoError(t, db.Table(model.TableNameQueueJob).
					Where("payload::text like ?", "%"+hash.String()+"%").Count(&jobs).Error)

				if i == bad {
					assert.Zero(t, torrents+files+jobs)
				} else {
					assert.Equal(t, []int64{1, 2, 1}, []int64{torrents, files, jobs}, "torrent %d", i)
				}
			}

			require.Equal(t, 1, logs.Len(), "%v", logs.All())
			assert.Equal(t, map[string]any{
				"infoHash": hashes[bad].String(),
				"sqlState": refused.sqlState,
			}, map[string]any{
				"infoHash": fmt.Sprint(logs.All()[0].ContextMap()["infoHash"]),
				"sqlState": logs.All()[0].ContextMap()["sqlState"],
			})
		})
	}
}
