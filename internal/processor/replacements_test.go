package processor

import (
	"context"
	"slices"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/classifier/classification"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/require"
)

func TestReplacementRowsFollowTheSelectedTorrents(t *testing.T) {
	t.Parallel()

	// Two answers share a metadata key. Only the first selected title is
	// inserted, while each sidecar document still gets its full input.
	save := func(hash protocol.ID, title string) replacement {
		torrent := model.Torrent{InfoHash: hash, Name: "release " + title}
		result := classification.Result{
			Content: &model.Content{Type: model.ContentTypeMovie, Source: "tmdb", ID: "7", Title: title},
			Tags:    map[string]struct{}{title: {}},
		}
		before := []string{hash.String() + ":movie:tmdb:7", hash.String() + ":ebook:?:?"}

		return newReplacement(torrent, result, slices.Values(before))
	}

	const first, second = "first", "second"

	a, b, c := testInfoHash(1), testInfoHash(2), testInfoHash(3)
	one, two := save(a, first), save(b, second)
	bare := newReplacement(model.Torrent{InfoHash: c}, classification.Result{}, slices.Values([]string{}))

	check := func(saves []replacement, hashes []protocol.ID, title string, ids []string, tags []*model.TorrentTag) {
		t.Helper()

		payload := persistPayload{saves: saves}
		rows := payload.rows()
		require.Len(t, rows.contents, 1, "one shared metadata row")
		require.Equal(t, title, rows.contents[0].Title, "metadata from the first selected answer")
		require.Equal(t, ids, rows.deleteIDs, "only obsolete IDs for selected hashes")
		require.ElementsMatch(t, tags, rows.tags, "each tag keeps its hash")
		require.Len(t, rows.torrentContents, len(hashes))

		index := &fakeSearchIndexer{}
		processor{searchIndexer: index}.indexBatch(context.Background(), payload)
		require.Len(t, index.indexed, len(hashes))
		for i, hash := range hashes {
			row, doc := rows.torrentContents[i], index.indexed[i]
			require.Equal(t, hash, row.InfoHash, "preserve answer order")
			require.Empty(t, row.Torrent.Name)
			require.Empty(t, row.Content.Title)
			require.Equal(t, hash.Bytes(), doc.GetInfoHash())
			if hash != c {
				want := map[protocol.ID]string{a: first, b: second}[hash]
				require.Equal(t, want, doc.GetContentTitle())
				require.Equal(t, "release "+want, doc.GetTorrentName())
			}
		}
	}

	oldA, oldB := a.String()+":ebook:?:?", b.String()+":ebook:?:?"
	tagA, tagB := &model.TorrentTag{InfoHash: a, Name: first}, &model.TorrentTag{InfoHash: b, Name: second}
	check([]replacement{one, two, bare}, []protocol.ID{a, b, c}, first, []string{oldA, oldB}, []*model.TorrentTag{tagA, tagB})
	check([]replacement{bare, one}, []protocol.ID{c, a}, first, []string{oldA}, []*model.TorrentTag{tagA})
	check([]replacement{two}, []protocol.ID{b}, second, []string{oldB}, []*model.TorrentTag{tagB})
	require.Empty(t, (persistPayload{}).rows().torrentContents)
}
