package adapter

import (
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/torznab"
	"github.com/stretchr/testify/assert"
)

// An id is in the feed without its prefix. One that has none, or is no id at all, stays whole.
func TestIMDbIDOfAnItem(t *testing.T) {
	t.Parallel()

	for id, want := range map[string]string{
		"tt0000101": "0000101",
		"0000204":   "0000204",
		"tt":        "",
		"7":         "7",
		"":          "",
	} {
		item := search.TorrentContentResultItem{
			TorrentContent: model.TorrentContent{Content: model.Content{
				Attributes: []model.ContentAttribute{{Source: "imdb", Key: "id", Value: id}},
			}},
		}

		assert.NotPanics(t, func() {
			assert.Contains(
				t,
				torrentContentResultItemToTorznabResultItem(item).TorznabAttrs,
				torznab.SearchResultItemTorznabAttr{AttrName: torznab.AttrImdb, AttrValue: want},
				"%q", id,
			)
		}, "%q", id)
	}
}
