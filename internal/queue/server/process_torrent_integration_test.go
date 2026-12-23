//go:build integration

package server_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/processor/processortest"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/server"
)

func init() {
	server.NewProcessTorrent = newProcessTorrent
}

// newProcessTorrent is the real handler over a TMDB that knows no title.
func newProcessTorrent(t *testing.T, dsn string, askedTmdb func()) server.ProcessTorrent {
	t.Helper()

	noTitles := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		askedTmdb()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[]}`))
	}))
	t.Cleanup(noTitles.Close)

	return server.ProcessTorrent{
		Handler: processortest.NewHandler(t, dsn, noTitles.URL),
		Payload: func(infoHash string) (string, error) {
			id, err := protocol.ParseID(infoHash)
			if err != nil {
				return "", err
			}

			job, err := processor.NewQueueJob(processor.MessageParams{InfoHashes: []protocol.ID{id}})

			return job.Payload, err
		},
	}
}
