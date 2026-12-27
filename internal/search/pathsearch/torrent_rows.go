package pathsearch

import (
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
)

// OneRowForEachTorrent keeps the order in which the torrents come. A torrent has a row for each content
// that the classifier took it for. Where only the torrent matters, the row counts that was saved last.
func OneRowForEachTorrent(rows []search.TorrentContentResultItem) []search.TorrentContentResultItem {
	places := make(map[protocol.ID]int, len(rows))
	kept := make([]search.TorrentContentResultItem, 0, len(rows))

	for _, row := range rows {
		place, known := places[row.InfoHash]
		if !known {
			places[row.InfoHash] = len(kept)

			kept = append(kept, row)

			continue
		}

		if savedAfter(row, kept[place]) {
			kept[place] = row
		}
	}

	return kept
}

func savedAfter(row, other search.TorrentContentResultItem) bool {
	if !row.UpdatedAt.Equal(other.UpdatedAt) {
		return row.UpdatedAt.After(other.UpdatedAt)
	}

	return row.ID < other.ID
}
