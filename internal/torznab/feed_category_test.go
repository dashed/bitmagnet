//go:build integration

package torznab_test

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/torznab"
	"github.com/stretchr/testify/require"
)

type feedAttr struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

type feedItem struct {
	GUID  string     `xml:"guid"`
	Attrs []feedAttr `xml:"attr"`
}

// feedOf reads a feed, and returns the category of each of its torrents.
func feedOf(t *testing.T, engine http.Handler, query string) map[string]int {
	t.Helper()

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/torznab/?limit=100&"+query, nil))
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())

	var feed struct {
		Items []feedItem `xml:"channel>item"`
	}
	require.NoError(t, xml.Unmarshal(response.Body.Bytes(), &feed))

	categories := make(map[string]int)

	for _, item := range feed.Items {
		for _, attr := range item.Attrs {
			if attr.Name == torznab.AttrCategory {
				category, err := strconv.Atoi(attr.Value)
				require.NoError(t, err)

				categories[item.GUID] = category
			}
		}
	}

	require.Len(t, categories, len(feed.Items))

	return categories
}

// TestCategoriesOfAFeed asks for every category that the server offers, for every two of them, and
// for some that it does not offer.
func TestCategoriesOfAFeed(t *testing.T) {
	db := setupV2TestDB(t, true)
	engine := newTorznabEngine(t, db, torznab.Config{})
	seedTorznabFixtures(t, db)

	feeds := map[int]map[string]int{}

	for _, category := range torznab.TopLevelCategories {
		for _, offered := range append(category.Subcat, torznab.Subcategory{ID: category.ID}) {
			feed := feedOf(t, engine, fmt.Sprintf("t=search&cat=%d", offered.ID))
			require.NotEmpty(t, feed, offered.ID)

			feeds[offered.ID] = feed

			for guid, found := range feed {
				// A torrent whose type is not known can be of any category, and an audiobook is a
				// book too.
				belongs := category.Has(found) || torznab.CategoryOther.Has(found) ||
					torznab.CategoryBooks.Has(offered.ID) && torznab.CategoryAudioAudiobook.Has(found)
				require.True(t, belongs, "cat=%d has %s of category %d", offered.ID, guid, found)
			}
		}
	}

	for one := range feeds {
		for other := range feeds {
			want := map[string]int{}
			for _, feed := range []map[string]int{feeds[one], feeds[other]} {
				for guid, category := range feed {
					want[guid] = category
				}
			}

			require.Equal(t, want, feedOf(t, engine, fmt.Sprintf("t=search&cat=%d,%d", one, other)),
				"cat=%d,%d", one, other)
		}
	}

	for _, function := range []string{
		torznab.FunctionSearch, torznab.FunctionMovie, torznab.FunctionTV, torznab.FunctionMusic, torznab.FunctionBook,
	} {
		for _, unknown := range []string{"1000", "0", "-2000", "4294969296", "1000,9000"} {
			require.Empty(t, feedOf(t, engine, "t="+function+"&cat="+unknown), "t=%s&cat=%s", function, unknown)
		}

		for _, same := range [][2]string{
			// One that is not offered doesn't change what the others find.
			{"2000", "1000,2000,2010"},
			{"2040", "2040,2070"},
			// On its own it stands for its main category.
			{"5000", "5070"},
			{"5000", "1000,5070"},
			{"2000,5000", "5070,2010"},
			// No number is no condition.
			{"", "x"},
		} {
			require.Equal(t, feedOf(t, engine, "t="+function+"&cat="+same[0]),
				feedOf(t, engine, "t="+function+"&cat="+same[1]), "t=%s&cat=%s", function, same[1])
		}

		require.Equal(t, feedOf(t, engine, "t="+function), feedOf(t, engine, "t="+function+"&cat="), function)
	}
}
