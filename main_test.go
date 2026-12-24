package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/version"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// If this is set, the test binary is the real program.
const runMain = "BITMAGNET_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMain) != "" {
		// As in a release. Without it there is no --version.
		version.GitTag = "v1.2.3"

		main()

		return
	}

	os.Exit(m.Run())
}

// program runs in an empty directory, and so without a configuration file. None of the commands
// here needs a database.
func program(t *testing.T, args ...string) (*exec.Cmd, *strings.Builder) {
	t.Helper()

	self, err := os.Executable()
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)

	home, output := t.TempDir(), &strings.Builder{}
	cmd := exec.CommandContext(ctx, self, args...)
	cmd.Dir = home
	cmd.Env = []string{
		runMain + "=1",
		"HOME=" + home,
		"TMDB_ENABLED=false",
		"POSTGRES_HOST=127.0.0.1",
		"POSTGRES_PORT=1",
	}
	cmd.Stdout, cmd.Stderr = output, output

	return cmd, output
}

func exitCode(t *testing.T, err error) int {
	t.Helper()

	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode()
	}

	require.NoError(t, err)

	return 0
}

func TestExitCodeSaysWhetherTheCommandFailed(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		args     []string
		exitCode int
		prints   string
	}{
		{[]string{"worker", "list"}, 0, "http_server"},
		{nil, 0, "COMMANDS"},
		{[]string{"--help"}, 0, "COMMANDS"},
		{[]string{"-h"}, 0, "COMMANDS"},
		{[]string{"help"}, 0, "COMMANDS"},
		{[]string{"worker", "--help"}, 0, "COMMANDS"},
		{[]string{"--version"}, 0, "v1.2.3"},
		{[]string{"worker", "run"}, 1, "no workers enabled"},
		{[]string{"worker", "run", "--keys=nope"}, 1, "worker nope not found"},
		{[]string{"nope"}, 1, "command not found: nope"},
		{[]string{"worker", "nope"}, 1, "command not found: nope"},
		{[]string{"help", "nope"}, 1, "command not found: nope"},
		{[]string{"--nope"}, 1, "flag provided but not defined"},
	} {
		t.Run(strings.Join(test.args, " "), func(t *testing.T) {
			t.Parallel()

			// More than once, since a command can end before the app has started, or after it.
			for range 3 {
				cmd, output := program(t, test.args...)
				assert.Equal(t, test.exitCode, exitCode(t, cmd.Run()))
				assert.Contains(t, output.String(), test.prints)
			}
		})
	}
}

func TestWorkerRunsUntilItsSignal(t *testing.T) {
	t.Parallel()

	taken, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	address := taken.Addr().String()
	worker := func() (*exec.Cmd, *strings.Builder) {
		cmd, output := program(t, "worker", "run", "--keys=http_server")
		cmd.Env = append(cmd.Env, "HTTP_SERVER_OPTIONS=cors", "HTTP_SERVER_LOCAL_ADDRESS="+address)

		return cmd, output
	}

	cmd, output := worker()
	assert.Equal(t, 1, exitCode(t, cmd.Run()))
	assert.Contains(t, output.String(), "address already in use")

	require.NoError(t, taken.Close())

	cmd, output = worker()
	require.NoError(t, cmd.Start())
	require.Eventually(t, func() bool {
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+address, nil)
		require.NoError(t, err)

		response, err := http.DefaultClient.Do(request)
		if err == nil {
			_ = response.Body.Close()
		}

		return err == nil
	}, 30*time.Second, 50*time.Millisecond)

	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	assert.Equal(t, 0, exitCode(t, cmd.Wait()), output)
}
