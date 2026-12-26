//go:build integration

package dhtcrawler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"strings"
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

// A job is one row for up to 100 torrents, and the queue takes no second active row with the same
// torrents. One such row must not cost the crawler its batch, and one that runs is not enough: it
// may have read the torrents before the crawler changed them.
func TestABatchThatMeetsAnActiveJob(t *testing.T) {
	for name, test := range map[string]struct {
		runs bool
		jobs []string
	}{
		"that waits": {jobs: []string{""}},
		"that runs":  {runs: true, jobs: []string{"", "#2"}},
	} {
		t.Run(name, func(t *testing.T) {
			db := openGorm(t, databasetest.New(t, "crawler_active_job"), nil)
			batch := make([]infoHashWithMetaInfo, 0, 250)
			last := make([]protocol.ID, 0, 50)

			for i := range 250 {
				batch = append(batch, crawled(i))

				if i >= 200 {
					last = append(last, batch[i].infoHash)
				}
			}

			active, err := processor.NewQueueJob(processor.MessageParams{InfoHashes: last})
			require.NoError(t, err)
			require.NoError(t, db.Create(&active).Error)

			if test.runs {
				claim := db.Begin()
				t.Cleanup(func() { claim.Rollback() })
				require.NoError(t, claim.Exec("SELECT FROM queue_jobs FOR UPDATE").Error)
			}

			c, logged := newPersistingCrawler(db, len(batch))
			persistBatch(t, c, batch)
			requireCounted(t, c, len(batch))
			require.Zero(t, logged.Len())
			require.EqualValues(t, len(batch), countRows(t, db, model.TableNameTorrent))

			fingerprints := make([]string, 0, len(test.jobs))
			for _, suffix := range test.jobs {
				fingerprints = append(fingerprints, fmt.Sprintf("%x", sha256.Sum256([]byte(active.Queue+active.Payload+suffix))))
			}

			var same []string

			require.NoError(t, db.Raw("SELECT fingerprint FROM queue_jobs WHERE payload = ?::jsonb", active.Payload).
				Scan(&same).Error)
			require.ElementsMatch(t, fingerprints, same)
			require.EqualValues(t, 2+len(test.jobs), countRows(t, db, model.TableNameQueueJob))
		})
	}
}

// The torrents are saved, whatever the crawler heard of it. It asks once more, and that changes nothing.
func TestALostCommitReplyIsNoLostBatch(t *testing.T) {
	dsn := databasetest.New(t, "crawler_lost_reply")
	dialer := &replyLosingDialer{}
	c, logged := newPersistingCrawler(openGorm(t, dsn, dialer), 3)

	dialer.armed.Store(true)
	persistBatch(t, c, []infoHashWithMetaInfo{crawled(0), crawled(1), crawled(2)})
	requireCounted(t, c, 3)
	require.False(t, dialer.armed.Load(), "no reply was lost")
	require.Zero(t, logged.Len())

	db := openGorm(t, dsn, nil)
	require.EqualValues(t, 3, countRows(t, db, model.TableNameTorrent))
	require.EqualValues(t, 1, countRows(t, db, model.TableNameQueueJob))
}

// Two transactions that make sure of the same jobs can deadlock, and PostgreSQL ends one of them. The
// other goes on, so the same batch succeeds the next time.
func TestADeadlockIsNoLostBatch(t *testing.T) {
	db := openGorm(t, databasetest.New(t, "crawler_deadlock"), nil)
	// A rollback does not take back what a sequence has counted.
	require.NoError(t, db.Exec(`
		CREATE SEQUENCE attempts;
		CREATE FUNCTION deadlock_once() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('public.attempts') = 1 THEN
				RAISE deadlock_detected;
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER deadlock_once BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION deadlock_once();
	`).Error)

	c, logged := newPersistingCrawler(db, 3)
	persistBatch(t, c, []infoHashWithMetaInfo{crawled(0), crawled(1), crawled(2)})
	requireCounted(t, c, 3)
	require.Zero(t, logged.Len())
	require.EqualValues(t, 3, countRows(t, db, model.TableNameTorrent))
	require.EqualValues(t, 1, countRows(t, db, model.TableNameQueueJob))

	var attempts int64
	require.NoError(t, db.Raw("SELECT last_value FROM attempts").Scan(&attempts).Error)
	require.EqualValues(t, 2, attempts)
}

// Nobody would classify a torrent that is saved without its job.
func TestATorrentWithoutItsJobIsNotSaved(t *testing.T) {
	db := openGorm(t, databasetest.New(t, "crawler_no_job"), nil)
	require.NoError(t, db.Exec(`
		CREATE FUNCTION no_job() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE disk_full;
		END $$;
		CREATE TRIGGER no_job BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION no_job();
	`).Error)

	c, logged := newPersistingCrawler(db, 3)
	persistBatch(t, c, []infoHashWithMetaInfo{crawled(0), crawled(1), crawled(2)})
	require.Eventually(t, func() bool { return logged.Len() > 0 }, 30*time.Second, 20*time.Millisecond)

	for _, table := range []string{
		model.TableNameTorrent, model.TableNameTorrentFile, model.TableNameTorrentFileSummary,
		model.TableNameTorrentsTorrentSource, model.TableNameQueueJob,
	} {
		require.Zero(t, countRows(t, db, table), table)
	}

	requireCounted(t, c, 0)

	require.NoError(t, db.Exec("DROP TRIGGER no_job ON queue_jobs").Error)

	for i := 3; i < 6; i++ {
		c.persistTorrents.In() <- crawled(i)
	}

	requireCounted(t, c, 3)
	require.EqualValues(t, 3, countRows(t, db, model.TableNameTorrent))
	require.EqualValues(t, 1, countRows(t, db, model.TableNameQueueJob))
}

// A torrent that has only version 2 keeps the hashes of its pieces apart from its info dictionary, so
// there are none to save. PostgreSQL refused the NULL that stood for them.
func TestPiecesOfATorrentWithOnlyVersion2(t *testing.T) {
	raw := []byte("d9:file treed9:some named0:d6:lengthi1000e11:pieces root32:" + strings.Repeat("r", 32) +
		"eee12:meta versioni2e4:name9:some name12:piece lengthi16384ee")
	digest := sha256.Sum256(raw)
	infoHash := protocol.ID(digest[:20])
	parsed, err := pmetainfo.ParseMetaInfoBytes(infoHash, raw)
	require.NoError(t, err)
	require.Nil(t, parsed.InfoHashV1)

	db := openGorm(t, databasetest.New(t, "crawler_pieces"), nil)
	c, logged := newPersistingCrawler(db, 1)
	c.savePieces = true
	persistBatch(t, c, []infoHashWithMetaInfo{{
		nodeHasPeersForHash: nodeHasPeersForHash{infoHash: infoHash},
		metaInfo:            parsed,
	}})
	requireCounted(t, c, 1)
	require.Zero(t, logged.Len())

	var saved []model.TorrentPieces

	require.NoError(t, db.Find(&saved).Error)
	require.Len(t, saved, 1)
	require.Equal(t, infoHash, saved[0].InfoHash)
	require.EqualValues(t, 16_384, saved[0].PieceLength)
	require.NotNil(t, saved[0].Pieces)
	require.Empty(t, saved[0].Pieces)
}

func requireCounted(t *testing.T, c *crawler, torrents int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(c.persistedTotal.WithLabelValues("Torrent")) == float64(torrents)
	}, 30*time.Second, 20*time.Millisecond)
}

func crawled(i int) infoHashWithMetaInfo {
	var infoHash protocol.ID

	copy(infoHash[:], fmt.Sprintf("crawled-hash-%07d", i))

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
		blockingManager:    &blockedHashes{},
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
		_ = c.Close()

		return 0, errors.New("the connection broke before the reply")
	}

	return n, err
}
