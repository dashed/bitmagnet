package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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

// The processor parity scripts read this preflight from stdout. A running
// worker reports its own cached source when it starts.
func TestClassifierDigestCommand(t *testing.T) {
	t.Parallel()

	line := regexp.MustCompile("^sha256:[0-9a-f]{64}\n$")
	run := func(xdg, local, workflow string, code int) string {
		t.Helper()

		cmd, stdout := program(t, "classifier", "digest")
		var stderr strings.Builder
		cmd.Stderr = &stderr
		config := filepath.Join(cmd.Dir, "xdg")
		cmd.Env = append(cmd.Env, "LOG_LEVEL=error", "TMDB_API_KEY=", "XDG_CONFIG_HOME="+config)
		if workflow != "" {
			cmd.Env = append(cmd.Env, "CLASSIFIER_WORKFLOW="+workflow)
		}
		for dir, source := range map[string]string{filepath.Join(config, "bitmagnet"): xdg, cmd.Dir: local} {
			if source != "" {
				require.NoError(t, os.MkdirAll(dir, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "classifier.yml"), []byte(source), 0o600))
			}
		}

		require.Equal(t, code, exitCode(t, cmd.Run()))
		if code != 0 {
			both := stdout.String() + stderr.String()
			if !strings.Contains(both, "default workflow 'missing' not found") || strings.Contains(both, "sha256:") {
				t.Fatal("expected a missing workflow and no classifier digest")
			}
			return ""
		}

		if !line.MatchString(stdout.String()) {
			t.Fatal("expected a single classifier digest on stdout")
		}
		return stdout.String()
	}

	base := run("", "", "", 0)
	const off = "flags: {local_search_enabled: false}"
	const on = "flags: {local_search_enabled: true, tmdb_enabled: true}"
	require.NotEqual(t, base, run(off, "", "", 0))
	require.Equal(t, base, run(off, on, "", 0))
	require.Equal(t, base, run("", "flags: {tmdb_enabled: false}", "", 0))

	const extra = "workflows: {alternate: [unmatched]}"
	require.NotEqual(t, run("", extra, "", 0), run("", extra, "alternate", 0))
	run("", "", "missing", 1)
}

// The Go command and bitmagnet-tape-rerun share this synthetic tape and report.
// Check what callers see after each process has exited, including failed attempts.
func TestClassifierTapeRerunCommand(t *testing.T) {
	t.Parallel()

	fixture, err := filepath.Abs("testdata/parity/classifier-tape-rerun/delete-content-types")
	require.NoError(t, err)
	want, err := os.ReadFile(filepath.Join(fixture, "go-report.json"))
	require.NoError(t, err)
	require.NotEmpty(t, want)
	tape := filepath.Join(fixture, "tape")
	dir := t.TempDir()
	report := filepath.Join(dir, "report.json")

	run := func(input, extra string, code int, reason string, published []byte) {
		t.Helper()

		cmd, output := program(t, "classifier", "tape-rerun", "--dir", input, "--output", report)
		cmd.Env = append(cmd.Env, "TMDB_API_KEY=", "EXTRA_CONFIG_FILES="+extra)
		require.Equal(t, code, exitCode(t, cmd.Run()))
		if reason != "" && !strings.Contains(output.String(), reason) {
			t.Fatalf("expected a refusal mentioning %q", reason)
		}

		files, readErr := os.ReadDir(dir)
		require.NoError(t, readErr)
		if published == nil {
			require.Empty(t, files)
			return
		}
		require.Len(t, files, 1)
		require.True(t, files[0].Type().IsRegular())
		got, readErr := os.ReadFile(report)
		require.NoError(t, readErr)
		if !bytes.Equal(got, published) {
			t.Fatal("unexpected report contents")
		}
	}

	const missing = "missing.yml"
	run(tape, missing, 1, missing, nil)
	run(dir, "", 1, "manifest.json", nil)

	previous := []byte("previous report\n")
	require.NoError(t, os.WriteFile(report, previous, 0o600))
	run(tape, "", 1, "publish create-only JSON report", previous)
	require.NoError(t, os.Remove(report))
	run(tape, "", 0, "", want)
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
