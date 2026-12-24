//go:build integration

package dhtcrawler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	pmetainfo "github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// These tests record what this crawler does. The Rust crawler differs on purpose: see
// docs/dev/rust-rewrite/spec/crawler_save.spock.

// A job is one row for up to 100 torrents, and the queue takes no second active row with the same
// torrents. One such row that waits already costs the crawler its whole batch.
func TestKnownLimitAWaitingJobLosesTheWholeBatch(t *testing.T) {
	db := openGorm(t, databasetest.New(t, "crawler_conflict"), nil)

	batch := make([]infoHashWithMetaInfo, 0, 250)
	for i := range 250 {
		batch = append(batch, crawled(i))
	}

	last := make([]protocol.ID, 0, 50)
	for _, torrent := range batch[200:] {
		last = append(last, torrent.infoHash)
	}

	job, err := processor.NewQueueJob(processor.MessageParams{InfoHashes: last})
	require.NoError(t, err)
	require.NoError(t, db.Create(&job).Error)

	c, logged := newPersistingCrawler(db, len(batch))
	persistBatch(t, c, batch)

	requireLoggedPersistError(t, logged, "queue_jobs_fingerprint_idx")
	require.Zero(t, countRows(t, db, model.TableNameTorrent))
	require.EqualValues(t, 1, countRows(t, db, model.TableNameQueueJob), "only the job that waited")
	require.Zero(t, testutil.CollectAndCount(c.persistedTotal))

	// Nothing tries again. Once the job has ended, the same batch is saved, but the crawler asks for
	// a hash that it has sampled only once: ignoreHashes has it from then on.
	require.NoError(t, db.Exec("UPDATE queue_jobs SET status = 'processed'").Error)
	persistBatch(t, c, batch)
	require.Eventually(t, func() bool {
		return countRows(t, db, model.TableNameTorrent) == int64(len(batch))
	}, 30*time.Second, 20*time.Millisecond)
}

// A commit whose reply is lost is logged as an error like one that failed, although all of it is
// saved.
func TestKnownLimitALostCommitReplyIsReportedAsAnError(t *testing.T) {
	dsn := databasetest.New(t, "crawler_lost_reply")
	dialer := &replyLosingDialer{}
	c, logged := newPersistingCrawler(openGorm(t, dsn, dialer), 3)

	dialer.armed.Store(true)
	persistBatch(t, c, []infoHashWithMetaInfo{crawled(0), crawled(1), crawled(2)})
	requireLoggedPersistError(t, logged, "")

	db := openGorm(t, dsn, nil)
	require.EqualValues(t, 3, countRows(t, db, model.TableNameTorrent))
	require.EqualValues(t, 1, countRows(t, db, model.TableNameQueueJob))
	require.Zero(t, testutil.CollectAndCount(c.persistedTotal))
}

func crawled(i int) infoHashWithMetaInfo {
	var infoHash protocol.ID

	copy(infoHash[:], fmt.Sprintf("known-limit-%08d", i))

	return infoHashWithMetaInfo{
		nodeHasPeersForHash: nodeHasPeersForHash{infoHash: infoHash},
		metaInfo: pmetainfo.ParsedInfo{
			MetaVersion: 1,
			Info: metainfo.Info{
				Name:        fmt.Sprintf("Synthetic Story %d", i),
				PieceLength: 256 * 1024,
				Files:       []metainfo.FileInfo{{Length: 1_000, Path: []string{"story.mkv"}}},
			},
		},
	}
}

func newPersistingCrawler(db *gorm.DB, batch int) (*crawler, *observer.ObservedLogs) {
	core, logged := observer.New(zapcore.ErrorLevel)
	counter := func(name string, label string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: name}, []string{label})
	}

	return &crawler{
		persistTorrents:    concurrency.NewBatchingChannel[infoHashWithMetaInfo](batch, batch, time.Hour),
		scrape:             concurrency.NewBufferedConcurrentChannel[nodeHasPeersForHash](2*batch, 1),
		saveFilesThreshold: 1000,
		dao:                dao.Use(db),
		persistedTotal:     counter("persisted_total", "entity"),
		torrentsDropped:    counter("torrents_dropped_total", "reason"),
		logger:             zap.New(core).Sugar(),
	}, logged
}

func persistBatch(t *testing.T, c *crawler, batch []infoHashWithMetaInfo) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go c.runPersistTorrents(ctx)

	for _, torrent := range batch {
		c.persistTorrents.In() <- torrent
	}
}

func requireLoggedPersistError(t *testing.T, logged *observer.ObservedLogs, part string) {
	t.Helper()
	require.Eventually(t, func() bool { return logged.Len() > 0 }, 30*time.Second, 20*time.Millisecond)

	entries := logged.TakeAll()
	require.Len(t, entries, 1)
	require.Contains(t, entries[0].Message, "error persisting torrents")
	require.Contains(t, entries[0].Message, part)
}

func openGorm(t *testing.T, dsn string, dialer *replyLosingDialer) *gorm.DB {
	t.Helper()

	config, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)

	if dialer != nil {
		config.DialFunc = dialer.dial
	}

	db, err := gorm.Open(postgres.New(postgres.Config{Conn: stdlib.OpenDB(*config)}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		if sqlDB, dbErr := db.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	})

	return db
}

func countRows(t *testing.T, db *gorm.DB, table string) int64 {
	t.Helper()

	var count int64
	require.NoError(t, db.Table(table).Count(&count).Error)

	return count
}

// replyLosingDialer breaks a connection between the server's reply to a COMMIT and the program.
type replyLosingDialer struct{ armed atomic.Bool }

func (d *replyLosingDialer) dial(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}

	return &replyLosingConn{Conn: conn, dialer: d}, nil
}

type replyLosingConn struct {
	net.Conn
	dialer    *replyLosingDialer
	committed atomic.Bool
}

func (c *replyLosingConn) Write(b []byte) (int, error) {
	if bytes.Contains(bytes.ToLower(b), []byte("commit")) && c.dialer.armed.CompareAndSwap(true, false) {
		c.committed.Store(true)
	}

	return c.Conn.Write(b)
}

func (c *replyLosingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err == nil && c.committed.Load() {
		_ = c.Conn.Close()

		return 0, errors.New("the connection broke before the reply")
	}

	return n, err
}
