package pathsearch

import (
	"context"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/search/tantivy/pb"
)

// A torrent with two contents has a row for each, with the same files.
func TestComposer_SearchFileRows_ListsEachFileOnce(t *testing.T) {
	t.Parallel()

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

	res, served, err := newTestComposer(l3, pg).SearchFileRows(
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
