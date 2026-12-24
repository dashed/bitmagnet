//go:build integration

package httpserver

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The first counts reach the client after 10,000 lines, while it still sends.
func TestNoLineOfALongImportIsLost(t *testing.T) {
	const all = 10_500

	body := lines(1, all, "s")

	for name, reader := range map[string]io.Reader{
		"with its length": strings.NewReader(body),
		// The client doesn't know the length of such a reader.
		"in chunks": io.MultiReader(strings.NewReader(body)),
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			address, _ := f.serve(t)

			status, answer := post(t, address, reader)
			require.Equal(t, http.StatusOK, status)
			require.True(t, strings.HasSuffix(answer, "\n10500 items imported\nimport complete\n"), answer)
			require.Equal(t, all, f.count(t, links))
			nothingRuns(t)
		})
	}
}

// The client announces three lines, and sends two.
func TestAnImportThatIsCutOffIsNotComplete(t *testing.T) {
	f := newFixture(t)
	address, _ := f.serve(t)

	client, err := net.Dial("tcp", address)
	require.NoError(t, err)

	defer func() { _ = client.Close() }()

	_, err = fmt.Fprintf(client, "POST /import HTTP/1.1\r\nHost: test\r\nContent-Length: %d\r\n\r\n%s",
		len(lines(1, 3, "s")), lines(1, 2, "s"))
	require.NoError(t, err)

	connection, ok := client.(*net.TCPConn)
	require.True(t, ok)
	require.NoError(t, connection.CloseWrite())

	answer, err := io.ReadAll(client)
	require.NoError(t, err)
	require.Contains(t, string(answer), "HTTP/1.1 400 Bad Request")
	require.Contains(t, string(answer), io.ErrUnexpectedEOF.Error())
	require.NotContains(t, string(answer), "complete")
	require.Equal(t, 2, f.count(t, links))
	nothingRuns(t)
}
