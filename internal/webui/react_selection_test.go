//go:build webuireact

package webui

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// While Go owns /, a React build must still let the same browser return to Angular.
func TestBuiltReactSelectionAtRoot(t *testing.T) {
	for _, test := range []struct {
		configured, cookie, query, location, remember string
	}{
		{"angular", "", "", "/webui", ""},
		{"react", "", "", "/app/", ""},
		{"react", "angular", "", "/webui", ""},
		{"angular", "react", "unknown", "/app/", ""},
		{"react", "unknown", "unknown", "/app/", ""},
		{"angular", "angular", "react", "/app/", "react"},
		{"react", "react", "angular", "/webui", "angular"},
	} {
		engine := gin.New()
		config := Config{DefaultFrontend: test.configured, JSONOperations: "torrent,torrentFiles,jobs,countJobs"}
		require.NoError(t, (&builder{config: config, logger: zap.NewNop().Sugar()}).Apply(engine))
		request := httptest.NewRequest(http.MethodGet, "/?frontend="+test.query, nil)
		if test.cookie != "" {
			request.AddCookie(&http.Cookie{Name: frontendCookieName, Value: test.cookie})
		}
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, request)
		require.Equal(t, http.StatusMovedPermanently, response.Code, test)
		require.Equal(t, test.location, response.Header().Get("Location"), test)
		if test.remember == "" {
			require.Empty(t, response.Header().Values("Set-Cookie"), test)
		} else {
			result := response.Result()
			cookie := findCookie(result.Cookies(), frontendCookieName)
			require.NoError(t, result.Body.Close())
			require.NotNil(t, cookie, test)
			require.Equal(t, test.remember, cookie.Value, test)
		}
		if test.location == "/app/" {
			page := httptest.NewRecorder()
			engine.ServeHTTP(page, httptest.NewRequest(http.MethodGet, test.location, nil))
			require.Equal(t, http.StatusOK, page.Code, test)
			require.Contains(t, page.Body.String(), "graphql json="+config.JSONOperations, test)
			require.Equal(t, "no-cache", page.Header().Get("Cache-Control"), test)
		}
	}
}
