//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

const (
	movieType = "movie"
	showType  = "tv_show"
	jobADone  = "a:processed"
)

// The first consumer pauses at the resolver, after it has loaded the torrent.
func readingMovie(t *testing.T, dsn string) *sameTorrentDrive {
	t.Helper()

	g := movieConsumer(t, dsn)
	g.pausesAtTmdb = true
	d := &sameTorrentDrive{&bothDrive{
		db:     openDriveQuery(t, dsn).QueueJob.UnderlyingDB(),
		goSide: g,
	}}
	require.NoError(t, d.torrentArrives(sameTorrent))
	require.NoError(t, d.importHint("a", "Movie"))
	require.NoError(t, g.poll())
	require.Equal(t, "a", g.held, "the movie must reach the resolver before the second claim")
	d.checkMovie(t, movieType, []string{"a:pending"}, nil)
	d.claimsForMovie(t, "a")

	return d
}

func movieConsumer(t *testing.T, dsn string) *goSide {
	t.Helper()

	g := &goSide{claims: openDriveQuery(t, dsn)}
	g.work = NewProcessTorrent(t, dsn, g.askedTmdb)
	require.NoError(t, g.restart(NewDefaultConfig()))
	t.Cleanup(func() {
		if g.held != "" {
			require.NoError(t, g.finish(true))
		}
	})

	return g
}

func (d *sameTorrentDrive) claimsForMovie(t *testing.T, ids ...string) {
	t.Helper()

	held, err := d.locked()
	require.NoError(t, err)
	require.ElementsMatch(t, ids, held)
}

// Read committed effects through the observer's own connection. In particular,
// one movie after a TV hint is just as wrong as a movie beside the TV show.
func (d *sameTorrentDrive) checkMovie(t *testing.T, hint string, jobs, kinds []string) {
	t.Helper()

	read := func(query string) []string {
		t.Helper()

		var rows []string
		require.NoError(t, d.db.Raw(query).Scan(&rows).Error)

		return rows
	}
	hash := bothInfoHash(sameTorrent)
	var hints []string
	if hint != "" {
		hints = []string{hash + ":" + hint}
	}
	ids := make([]string, len(kinds))
	for i, kind := range kinds {
		ids[i] = hash + ":" + kind + ":?:?"
	}
	require.ElementsMatch(t, hints, read("SELECT encode(info_hash, 'hex') || ':' || content_type FROM torrent_hints"))
	require.Equal(t, []string{hash + ":dht"}, read("SELECT encode(info_hash, 'hex') || ':' || source FROM torrents_torrent_sources"))
	require.ElementsMatch(t, ids, read("SELECT id FROM torrent_contents ORDER BY id"))
	require.Equal(t, jobs, read("SELECT id || ':' || status::text FROM queue_jobs ORDER BY id"))
	require.Empty(t, read("SELECT job_id FROM queue_job_starts"))
}

func TestGoSavesTheCurrentClassification(t *testing.T) {
	t.Parallel()

	dsn := databasetest.New(t, "queue_movie")
	b := movieConsumer(t, dsn)
	d := readingMovie(t, dsn)
	require.NoError(t, d.goSide.finish(true))
	d.checkMovie(t, movieType, []string{jobADone}, []string{movieType})
	d.claimsForMovie(t)

	// A later request reads the new filename, without a hint. It really
	// replaces the old classification. Refusing every save would fail here.
	require.NoError(t, d.db.Transaction(func(tx *gorm.DB) error {
		hash := bothInfoHash(sameTorrent)
		if err := tx.Exec("DELETE FROM torrent_hints WHERE info_hash = decode(?, 'hex')", hash).Error; err != nil {
			return err
		}

		if err := tx.Exec(
			"UPDATE torrents SET name = 'Synthetic Story.m4b', size = 60000000 WHERE info_hash = decode(?, 'hex')",
			hash,
		).Error; err != nil {
			return err
		}

		changed := bothDrive{db: tx, goSide: d.goSide}

		return changed.enqueue(sameTorrent, 0, true)
	}))

	var name string
	require.NoError(t, d.db.Raw("SELECT name FROM torrents WHERE info_hash = decode(?, 'hex')",
		bothInfoHash(sameTorrent)).Row().Scan(&name))
	require.Equal(t, "Synthetic Story.m4b", name)

	require.NoError(t, b.poll())
	require.Equal(t, sameTorrent, b.held)
	require.NoError(t, b.finish(true))
	d.checkMovie(t, "", []string{jobADone, "same:processed"}, []string{"audiobook"})
	d.claimsForMovie(t)
}

// A newer answer wins while the first worker waits at the resolver. The
// delayed worker may only save after it has claimed the same job again.
func TestGoReadsAgainAfterAnotherWorkerSaves(t *testing.T) {
	t.Parallel()
	dsn := databasetest.New(t, "queue_movie")
	b := movieConsumer(t, dsn)
	d := readingMovie(t, dsn)
	require.NoError(t, d.importHint("b", "Show"))
	require.NoError(t, b.poll())
	require.Equal(t, "b", b.held)
	d.claimsForMovie(t, "a", "b")
	require.NoError(t, b.finish(true))
	waiting := []string{"a:pending", "b:processed"}
	d.checkMovie(t, showType, waiting, []string{showType})
	d.claimsForMovie(t, "a")

	version := func() string {
		t.Helper()
		var xmin string
		require.NoError(t, d.db.Raw("SELECT xmin::text FROM torrent_contents WHERE content_type = 'tv_show'").Row().Scan(&xmin))

		return xmin
	}
	show := version()
	start := time.Now()
	require.NoError(t, d.goSide.finish(true))
	d.checkMovie(t, showType, waiting, []string{showType})
	d.claimsForMovie(t)
	require.Equal(t, show, version())

	var deferred bool
	require.NoError(t, d.db.Raw(
		`SELECT fingerprint='a' AND retries=0 AND ran_at IS NULL AND error IS NULL
            AND run_after > ? FROM queue_jobs WHERE id='a'`, start,
	).Row().Scan(&deferred))
	require.True(t, deferred)
	require.NoError(t, d.db.Exec("UPDATE queue_jobs SET run_after = now() - interval '1 second' WHERE id='a'").Error)
	require.NoError(t, b.poll())
	require.Equal(t, "a", b.held)
	d.claimsForMovie(t, "a")
	require.NoError(t, b.finish(true))
	d.checkMovie(t, showType, []string{jobADone, "b:processed"}, []string{showType})
	d.claimsForMovie(t)
}
