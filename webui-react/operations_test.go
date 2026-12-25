package webuireact

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseOperations(t *testing.T) {
	t.Parallel()

	for list, expected := range map[string][]string{
		"":                       nil,
		"version":                {"version"},
		"version,searchTorrents": {"version", "searchTorrents"},
	} {
		operations, err := ParseOperations(list)
		require.NoError(t, err, list)
		assert.Equal(t, expected, operations.names, list)
	}

	for _, list := range []string{
		",",
		" ",
		"version,",
		",version",
		"version,,health",
		"version, health",
		"version health",
		"version,version",
		"version\n",
		`version" /><script>alert(1)</script>`,
		"json=version",
		"vérsion",
	} {
		_, err := ParseOperations(list)
		require.Error(t, err, list)
	}
}

func TestHandlerNamesTheOperations(t *testing.T) {
	t.Parallel()

	const page = `<!doctype html><html><head>` + apiTag + `</head><body>äöü</body></html>`

	files := fstest.MapFS{
		"index.html":      {Data: []byte(page)},
		"assets/index.js": {Data: []byte(apiTag)},
	}
	get := func(t *testing.T, list, method, target string) *httptest.ResponseRecorder {
		t.Helper()

		operations, err := ParseOperations(list)
		require.NoError(t, err)
		handler, err := Handler(files, operations)
		require.NoError(t, err)

		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(method, target, nil))
		require.Equal(t, http.StatusOK, response.Code)

		return response
	}

	// Without a list, the page is the one that was built.
	assert.Equal(t, page, get(t, "", http.MethodGet, "/app/").Body.String())

	named := strings.Replace(page, `"graphql"`, `"graphql json=version,searchTorrents"`, 1)

	for _, target := range []string{"/app/", "/app/some/deep/route"} {
		response := get(t, "version,searchTorrents", http.MethodGet, target)
		assert.Equal(t, named, response.Body.String())
		assert.Equal(t, strconv.Itoa(len(named)), response.Header().Get("Content-Length"))
		assert.Equal(t, "no-cache", response.Header().Get("Cache-Control"))
		// A browser must not take the page from before a change of the list for the same one.
		assert.Empty(t, response.Header().Get("Etag"))
		assert.Empty(t, response.Header().Get("Last-Modified"))
	}

	head := get(t, "version,searchTorrents", http.MethodHead, "/app/")
	assert.Equal(t, strconv.Itoa(len(named)), head.Header().Get("Content-Length"))

	assert.Equal(t, apiTag, get(t, "version", http.MethodGet, "/app/assets/index.js").Body.String())
}

func TestHandlerRefusesAPageWithoutTheTag(t *testing.T) {
	t.Parallel()

	operations, err := ParseOperations("version")
	require.NoError(t, err)

	for _, page := range []string{"<html></html>", apiTag + apiTag} {
		files := fstest.MapFS{"index.html": {Data: []byte(page)}}

		_, err = Handler(files, operations)
		require.ErrorIs(t, err, errNoAPITag)

		// Nothing has to be named there, so it is served as it is.
		_, err = Handler(files, Operations{})
		require.NoError(t, err)
	}
}
