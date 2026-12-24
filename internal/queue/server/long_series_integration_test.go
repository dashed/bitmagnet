//go:build integration

package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/processor/processortest"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/require"
)

// An import can name any number of episodes. The real handler saves them all, and could not when
// torrent_contents had a btree index on them (migration 42).
// The Rust worker has the same test: worker_pg.rs, a_series_of_a_thousand_episodes_is_saved.
func TestASeriesOfAThousandEpisodesIsSaved(t *testing.T) {
	const infoHash = "a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0"

	dsn := databasetest.New(t, "long_series")
	db := databasetest.Open(t, dsn)

	noTitles := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[]}`))
	}))
	t.Cleanup(noTitles.Close)

	handle := processortest.NewHandler(t, dsn, noTitles.URL)

	id, err := protocol.ParseID(infoHash)
	require.NoError(t, err)
	job, err := processor.NewQueueJob(processor.MessageParams{InfoHashes: []protocol.ID{id}})
	require.NoError(t, err)

	require.NoError(t, db.Exec(
		`INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at)
		 VALUES (decode(?, 'hex'), 'Long Series', 4000000000, false, 'no_info', now(), now())`,
		infoHash,
	).Error)
	require.NoError(t, db.Exec(
		`INSERT INTO torrent_hints (info_hash, content_type, episodes, created_at, updated_at)
		 SELECT decode(?, 'hex'), 'tv_show',
		        jsonb_build_object('1', jsonb_object_agg(n::text, '{}'::jsonb)), now(), now()
		 FROM generate_series(1, 1000) AS n`,
		infoHash,
	).Error)

	require.NoError(t, db.Exec("CREATE INDEX before_42 ON torrent_contents (episodes)").Error)
	require.ErrorContains(t, handle(context.Background(), job), `for index "before_42"`)

	require.NoError(t, db.Exec("DROP INDEX before_42").Error)
	require.NoError(t, handle(context.Background(), job))

	var saved int
	require.NoError(t, db.Raw(
		`SELECT count(*) FROM torrent_contents, jsonb_object_keys(episodes->'1')
		 WHERE info_hash = decode(?, 'hex')`,
		infoHash,
	).Scan(&saved).Error)
	require.Equal(t, 1000, saved)
}
