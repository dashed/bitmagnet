//go:build integration

package dhtcrawler

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	pmetainfo "github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// neighbours returns the hash itself, and those right before and after it.
func neighbours(hash protocol.ID) []protocol.ID {
	before, after := hash, hash

	for i := len(before) - 1; i >= 0; i-- {
		before[i]--

		if before[i] != 0xff {
			break
		}
	}

	for i := len(after) - 1; i >= 0; i-- {
		after[i]++

		if after[i] != 0 {
			break
		}
	}

	return []protocol.ID{before, hash, after}
}

// A torrent with two hashes is found by the one that it isn't saved under, and by none that is close to it.
//
//nolint:paralleltest // the tests here share a database
func TestSavedUnderOtherHash(t *testing.T) {
	for _, savedAsV2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("saved as v2: %t", savedAsV2), func(t *testing.T) {
			db := setupV2TestDB(t)
			c := newDedupTestCrawler(db)
			v1, _, short, parsed := hybridIdentities(t)

			savedAs, other := v1, short
			if savedAsV2 {
				savedAs, other = short, v1
			}

			hashes := append(neighbours(v1), neighbours(short)...)
			hashes = append(hashes, protocol.ID{}, mkPK(0xff))

			found, err := c.savedUnderOtherHash(context.Background(), hashes)
			require.NoError(t, err)
			assert.Empty(t, found)

			row, err := createTorrentModel(savedAs, parsed, false, 1000)
			require.NoError(t, err)
			require.NoError(t, insertTorrentModel(db, &row))

			found, err = c.savedUnderOtherHash(context.Background(), hashes)
			require.NoError(t, err)
			assert.Contains(t, found, other)
			delete(found, other)
			// The triage doesn't ask for this one, because it has found the row already.
			delete(found, savedAs)
			assert.Empty(t, found)

			found, err = c.savedUnderOtherHash(context.Background(), nil)
			require.NoError(t, err)
			assert.Empty(t, found)
		})
	}
}

// For each hash it reads an entry of an index, and never the whole table.
//
//nolint:paralleltest // the tests here share a database
func TestSavedUnderOtherHashUsesTheIndexes(t *testing.T) {
	db := setupV2TestDB(t)
	c := newDedupTestCrawler(db)

	// As it is in a large database, few of them have a hash of version 2.
	require.NoError(t, db.Exec(`
		INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, name, size, private, files_status,
			created_at, updated_at)
		SELECT substring(sha256(i::text::bytea) FROM 1 FOR 20), substring(sha256(i::text::bytea) FROM 1 FOR 20),
			CASE WHEN i % 500 = 0 THEN sha256(('v2' || i)::bytea) END,
			'torrent ' || i, i, false, 'single', now(), now()
		FROM generate_series(1, 30000) AS i`).Error)
	require.NoError(t, db.Exec("ANALYZE torrents").Error)

	const asked = 1000

	args := make([]any, 0, asked)
	for i := range asked {
		args = append(args, protocol.ID{byte(i), byte(i >> 8), 7})
	}

	var plan []string

	require.NoError(t, c.dao.Torrent.WithContext(context.Background()).UnderlyingDB().
		Raw("EXPLAIN "+savedUnderOtherHashSQL(asked), args...).Scan(&plan).Error)

	text := strings.Join(plan, "\n")
	assert.Contains(t, text, "torrents_info_hash_v1_idx")
	assert.Contains(t, text, "torrents_info_hash_v2_idx")
	assert.NotContains(t, text, "Seq Scan", text)
}

// Somebody has deleted and blocked a torrent, and it doesn't come back under its other hash.
//
//nolint:paralleltest // the tests here share a database
func TestBlockedTorrentIsNotSavedUnderItsOtherHash(t *testing.T) {
	for _, test := range []struct {
		name            string
		blockedOther    bool
		hasRow          bool
		kept            bool
		blockedInTheEnd bool
	}{
		{name: "nobody has blocked it", kept: true},
		{name: "blocked under its other hash", blockedOther: true, blockedInTheEnd: true},
		{name: "blocked under its other hash, but we have it", blockedOther: true, hasRow: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := setupV2TestDB(t)
			c := newDedupTestCrawler(db)
			v1, _, short, parsed := hybridIdentities(t)

			blocked := &blockedHashes{}
			c.blockingManager = blocked

			if test.blockedOther {
				blocked.hashes = []protocol.ID{short}
			}

			if test.hasRow {
				row, err := createTorrentModel(v1, parsed, false, 1000)
				require.NoError(t, err)
				require.NoError(t, insertTorrentModel(db, &row))
			}

			ordinary := infoHashWithMetaInfo{
				nodeHasPeersForHash: nodeHasPeersForHash{infoHash: protocol.ID{1}},
				metaInfo:            pmetainfo.ParsedInfo{MetaVersion: 1, Info: metainfo.Info{Name: "ordinary"}},
			}

			kept := c.withoutBlocked(context.Background(), []infoHashWithMetaInfo{itemDiscoveredAs(v1, parsed), ordinary})

			want, dropped := []protocol.ID{{1}}, 1.0
			if test.kept {
				want, dropped = []protocol.ID{v1, {1}}, 0
			}

			got := make([]protocol.ID, 0, len(kept))
			for _, i := range kept {
				got = append(got, i.infoHash)
			}

			assert.Equal(t, want, got)
			assert.InDelta(t, dropped, testutil.ToFloat64(c.torrentsDropped.WithLabelValues("blocked")), 0)

			wantBlocked := blocked.hashes[:0:0]
			if test.blockedOther {
				wantBlocked = append(wantBlocked, short)
			}

			if test.blockedInTheEnd {
				wantBlocked = append(wantBlocked, v1)
			}

			assert.ElementsMatch(t, wantBlocked, blocked.hashes)
			assert.Equal(t, test.hasRow, isSaved(t, db, v1))
		})
	}
}

func isSaved(t *testing.T, db *gorm.DB, hash protocol.ID) bool {
	t.Helper()

	var count int64

	require.NoError(t, db.Table(model.TableNameTorrent).Where("info_hash = ?", hash[:]).Count(&count).Error)

	return count > 0
}
