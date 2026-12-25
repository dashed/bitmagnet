//go:build integration

package httpserver

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/httpserver"
	"github.com/bitmagnet-io/bitmagnet/internal/importer"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/worker"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const testDeadline = 20 * time.Second

type fixture struct {
	option httpserver.Option
	// Connections of its own, which see only what is committed.
	reader *sql.DB
}

func newFixture(t *testing.T) fixture {
	t.Helper()

	url := databasetest.New(t, "bitmagnet_import_http_test")
	db, err := gorm.Open(postgres.Open(url), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)

	reader, err := sql.Open("pgx", url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close() })

	_, err = reader.Exec("ALTER TABLE torrents ADD CHECK (name <> 'refused')")
	require.NoError(t, err)

	query := dao.Use(db)
	i := importer.New(importer.Params{
		Dao:    lazy.New(func() (*dao.Query, error) { return query, nil }),
		Logger: zap.NewNop().Sugar(),
	})

	return fixture{
		option: New(Params{Importer: i.Importer, Logger: zap.NewNop().Sugar()}).Option,
		reader: reader,
	}
}

// freeAddress returns an address where a server can listen. Nobody else gets the port during the test: a
// socket keeps it that doesn't listen, and with SO_REUSEADDR, as net.Listen sets it, a server may have the
// port as well. Whoever closes a listener to get a free port can lose it before the server has it.
func freeAddress(t *testing.T) string {
	t.Helper()

	socket, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, syscall.Close(socket)) })
	require.NoError(t, syscall.SetsockoptInt(socket, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1))
	require.NoError(t, syscall.Bind(socket, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}))

	name, err := syscall.Getsockname(socket)
	require.NoError(t, err)

	address, ok := name.(*syscall.SockaddrInet4)
	require.True(t, ok)

	return fmt.Sprintf("127.0.0.1:%d", address.Port)
}

// serve starts the server as the application does, and returns its address and how to stop it.
func (f fixture) serve(t *testing.T) (string, func(context.Context) error) {
	t.Helper()

	config := httpserver.NewDefaultConfig()
	config.LocalAddress = freeAddress(t)
	workers, err := worker.NewRegistry(worker.RegistryParams{
		Workers: []worker.Worker{httpserver.New(httpserver.Params{
			Config:  config,
			Options: []httpserver.Option{f.option},
			Logger:  zap.NewNop(),
		}).Worker},
		Logger: zap.NewNop().Sugar(),
	})
	require.NoError(t, err)
	workers.Registry.EnableAll()
	require.NoError(t, workers.Registry.Start(context.Background()))

	return config.LocalAddress, workers.Registry.Stop
}

// serveForwarding starts a server whose requests cancel their import when the client is gone.
// The application's server does not forward this.
func (f fixture) serveForwarding(t *testing.T) (string, func(context.Context) error) {
	t.Helper()

	gin.SetMode(gin.ReleaseMode)

	engine := gin.New()
	engine.ContextWithFallback = true
	require.NoError(t, f.option.Apply(engine))

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := &http.Server{Handler: engine.Handler()}

	go func() { _ = server.Serve(listener) }()

	return listener.Addr().String(), server.Shutdown
}

func (f fixture) count(t *testing.T, query string) (n int) {
	t.Helper()
	require.NoError(t, f.reader.QueryRow("SELECT count(*) FROM "+query).Scan(&n))

	return n
}

const (
	links      = "torrents_torrent_sources JOIN torrents USING (info_hash)"
	jobs       = "queue_jobs WHERE queue = 'process_torrent' AND status = 'pending' AND priority = 20"
	lockWaiter = "pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
)

func lines(from, to int, source string) string {
	var b strings.Builder
	for n := from; n <= to; n++ {
		fmt.Fprintf(&b, `{"Source":%q,"InfoHash":"%040x","Name":"torrent %d","Size":42}`+"\n", source, n, n)
	}

	return b.String()
}

// refusedLine is an item that this test's database does not take.
func refusedLine(source string) string {
	return fmt.Sprintf(`{"Source":%q,"InfoHash":"%040x","Name":"refused","Size":42}`+"\n", source, 1)
}

func post(t *testing.T, address string, body io.Reader) (int, string) {
	t.Helper()

	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+address+"/import", body)
	require.NoError(t, err)

	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	answer, err := io.ReadAll(response.Body)
	require.NoError(t, err)

	return response.StatusCode, string(answer)
}

func stacks() string {
	buf := make([]byte, 1<<22)

	return string(buf[:runtime.Stack(buf, true)])
}

func eventually(t *testing.T, what string, reached func() bool) {
	t.Helper()

	for start := time.Now(); !reached(); time.Sleep(5 * time.Millisecond) {
		if time.Since(start) > testDeadline {
			t.Fatalf("not reached in %s: %s\n%s", testDeadline, what, stacks())
		}
	}
}

// nothingRuns waits until no goroutine is left of any request or import.
func nothingRuns(t *testing.T) {
	t.Helper()
	eventually(t, "every import has ended", func() bool {
		all := stacks()

		return !strings.Contains(all, "importer.(*activeImport)") && !strings.Contains(all, "builder.handle(")
	})
}

func TestImport(t *testing.T) {
	f := newFixture(t)
	address, _ := f.serve(t)

	status, answer := post(t, address, strings.NewReader(lines(1, 101, "s")))
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "101 items imported\nimport complete\n", answer)
	require.Equal(t, 101, f.count(t, links))
	require.Equal(t, 2, f.count(t, jobs))
	nothingRuns(t)
}

// A stream that is sent again, perhaps with better hints, is saved while its first jobs wait.
func TestARepeatedImport(t *testing.T) {
	f := newFixture(t)
	address, _ := f.serve(t)

	for n := 1; n <= 3; n++ {
		status, answer := post(t, address, strings.NewReader(lines(1, 200, "s")))
		require.Equal(t, http.StatusOK, status, answer)
		require.Equal(t, 200, f.count(t, links))
		require.Equal(t, 2, f.count(t, jobs), "import %d", n)
	}
}

func TestABadLineClosesTheImport(t *testing.T) {
	f := newFixture(t)
	address, _ := f.serve(t)

	status, answer := post(t, address, strings.NewReader(lines(1, 2, "s")+"{not json\n"+lines(3, 3, "s")))
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "invalid character 'n' looking for beginning of object key string", answer)
	// The answer comes after the items before the bad line are saved.
	require.Equal(t, 2, f.count(t, links))
	require.Equal(t, 1, f.count(t, jobs))

	// If the group before the bad line fails, the answer says both.
	status, answer = post(t, address, strings.NewReader(refusedLine("s")+"{not json\n"))
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "invalid character 'n' looking for beginning of object key string\n"+
		"one or more items failed to import", answer)
	nothingRuns(t)
}

// Both lines would be the torrent with a hash of zeros, and so would every other line like them. It
// is enough to name the field wrong.
func TestALineWithoutAHashIsRefused(t *testing.T) {
	for name, line := range map[string]string{
		"no hash":         `{"Source":"s","info_hash":"` + strings.Repeat("ab", 20) + `","Name":"a torrent","Size":42}` + "\n",
		"a hash of zeros": lines(0, 0, "s"),
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			address, _ := f.serve(t)

			status, answer := post(t, address, strings.NewReader(lines(1, 2, "s")+line+lines(3, 3, "s")))
			require.Equal(t, http.StatusBadRequest, status)
			require.Equal(t, importer.ErrNoInfoHash.Error(), answer)
			// As with a line that is no JSON, the items before it are saved, and those after it are not read.
			require.Equal(t, 2, f.count(t, links))
			require.Equal(t, 2, f.count(t, "torrents"))
			require.Equal(t, 1, f.count(t, jobs))
			nothingRuns(t)
		})
	}
}

// The first group is rolled back with its new source.
func TestAGroupThatFailsDoesNotFailTheNext(t *testing.T) {
	f := newFixture(t)
	address, _ := f.serve(t)
	body, sender := io.Pipe()

	go func() {
		_, _ = io.WriteString(sender, refusedLine("new"))
		// Longer than the pause that saves a partly filled group.
		time.Sleep(1500 * time.Millisecond)
		_, _ = io.WriteString(sender, lines(2, 2, "new"))
		_ = sender.Close()
	}()

	status, answer := post(t, address, body)
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "one or more items failed to import", answer)
	require.Equal(t, 1, f.count(t, links+" WHERE source = 'new' AND torrents.name = 'torrent 2'"))
	require.Equal(t, 1, f.count(t, links))
	require.Equal(t, 1, f.count(t, jobs))
}

// The client leaves while its first group waits in PostgreSQL, with ten more items to send.
func TestADisconnectEndsTheImport(t *testing.T) {
	for name, test := range map[string]struct {
		forwards bool
		saved    int
	}{
		"as the application serves it": {saved: 110},
		"if it cancels the import":     {forwards: true, saved: 0},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)

			serve := f.serve
			if test.forwards {
				serve = f.serveForwarding
			}

			address, stop := serve(t)

			blocker, err := f.reader.Begin()
			require.NoError(t, err)

			defer func() { _ = blocker.Rollback() }()

			_, err = blocker.Exec("LOCK TABLE torrents IN ACCESS EXCLUSIVE MODE")
			require.NoError(t, err)

			client, err := net.Dial("tcp", address)
			require.NoError(t, err)

			body := lines(1, 110, "s")
			_, err = fmt.Fprintf(client,
				"POST /import HTTP/1.1\r\nHost: test\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
			require.NoError(t, err)

			eventually(t, "the first group waits in PostgreSQL", func() bool { return f.count(t, lockWaiter) == 1 })
			// Let the handler get to the next item, and the server notice the disconnect.
			time.Sleep(200 * time.Millisecond)
			require.NoError(t, client.Close())
			time.Sleep(500 * time.Millisecond)
			require.NoError(t, blocker.Rollback())

			nothingRuns(t)
			require.Equal(t, test.saved, f.count(t, links))

			ctx, cancel := context.WithTimeout(context.Background(), testDeadline)
			defer cancel()

			require.NoError(t, stop(ctx))
		})
	}
}
