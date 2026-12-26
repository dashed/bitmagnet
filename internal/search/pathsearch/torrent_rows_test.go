package pathsearch

import (
	"context"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/search/tantivy/pb"
)

// composerOfOneTorrent finds a torrent with three contents. It has a row for each, with the same files.
func composerOfOneTorrent() *Composer {
	row := func(id string, saved int64) search.TorrentContentResultItem {
		row := item(1, tf("movie-1.mkv", "mkv", 2), tf("movie-2.mkv", "mkv", 1))
		row.ID = id
		row.UpdatedAt = time.Unix(saved, 0)

		return row
	}
	l3 := &fakeL3{resp: &pb.PathCandidatesResponse{
		Candidates:     []*pb.PathCandidate{candidate(1)},
		CandidateTotal: 1,
	}}
	pg := &fakePG{result: search.TorrentContentResult{Items: []search.TorrentContentResultItem{
		row("first", 1), row("last", 3), row("second", 2),
	}}}

	return newTestComposer(l3, pg)
}

func TestComposer_CollapsePaths_NamesEachTorrentOnce(t *testing.T) {
	t.Parallel()

	groups, served, err := composerOfOneTorrent().CollapsePaths(
		context.Background(), Filters{Query: "movie"}, QueryOptions{}, 10, 0, nil,
	)
	if err != nil || !served {
		t.Fatalf("served=%v err=%v", served, err)
	}

	if len(groups) != 2 {
		t.Fatalf("%d groups for two paths", len(groups))
	}

	for _, group := range groups {
		if len(group.InfoHashes) != 1 {
			t.Errorf("%s has %d torrents, and there is one", group.Path, len(group.InfoHashes))
		}
	}
}

func TestComposer_SearchFileRows_ListsEachFileOnce(t *testing.T) {
	t.Parallel()

	res, served, err := composerOfOneTorrent().SearchFileRows(
		context.Background(), Filters{Query: "movie"}, QueryOptions{}, 10, 0, nil,
	)
	if err != nil || !served {
		t.Fatalf("served=%v err=%v", served, err)
	}

	if len(res.Rows) != 2 {
		t.Fatalf("%d rows for two files", len(res.Rows))
	}

	for i, path := range []string{"movie-1.mkv", "movie-2.mkv"} {
		if res.Rows[i].Path != path || res.Rows[i].TorrentContent.ID != "last" {
			t.Errorf("row %d is %s of %s", i, res.Rows[i].Path, res.Rows[i].TorrentContent.ID)
		}
	}
}

func TestOneRowForEachTorrentKeepsOrderAndBreaksTiesByID(t *testing.T) {
	t.Parallel()

	row := func(hash byte, id string, saved int64) search.TorrentContentResultItem {
		result := item(hash)
		result.ID = id
		result.UpdatedAt = time.Unix(saved, 0)

		return result
	}
	for _, rows := range [][]search.TorrentContentResultItem{
		{row(2, "c", 2), row(1, "z", 1), row(2, "b", 2), row(2, "a", 1)},
		{row(2, "a", 1), row(2, "b", 2), row(1, "z", 1), row(2, "c", 2)},
	} {
		got := OneRowForEachTorrent(rows)
		if len(got) != 2 || got[0].ID != "b" || got[1].ID != "z" {
			t.Fatalf("want two torrents in order b, z, got %v", got)
		}
	}
}
