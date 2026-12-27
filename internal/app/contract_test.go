package app

import (
	"context"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/app/appfx"
	"github.com/bitmagnet-io/bitmagnet/internal/config/configfx"
	"github.com/bitmagnet-io/bitmagnet/internal/validation/validationfx"
	"github.com/bitmagnet-io/bitmagnet/internal/webui"
	"github.com/bitmagnet-io/bitmagnet/internal/worker"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
	"go.uber.org/fx"
)

// XDG reads the environment at package initialization. Give the app its own
// environment, working directory and home before it can read any settings.
func TestGoAppContract(t *testing.T) {
	const child = "isolated-app-contract"
	if flag.Arg(0) == child {
		t.Run("registrations", checkRegistrations)
		t.Run("settings", checkSettings)
		t.Run("operations", checkOperations)
		return
	}

	home := t.TempDir()
	xdg := filepath.Join(home, "xdg")
	require.NoError(t, os.MkdirAll(filepath.Join(xdg, "bitmagnet"), 0o700))
	for file, data := range map[string]string{
		"xdg/bitmagnet/config.yml": "probe:\n  user: 1\n  local: 1\n",
		"config.yml":               "probe:\n  local: 2\n  first: 2\n",
		"first.yml":                "probe:\n  first: 3\n  second: 3\n",
		"second.yml":               "probe:\n  second: 4\n  value: 4\n",
		"webui.yml":                "webui:\n  json_operations: torrent,torrentFiles\n",
		"broken.yml":               "probe: [",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(home, file), []byte(data), 0o600))
	}

	self, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	cmd := exec.CommandContext(ctx, self, "-test.run=^"+t.Name()+"$", "-test.v", "--", child)
	cmd.Dir = home
	cmd.Env = []string{
		"HOME=" + home, "XDG_CONFIG_HOME=" + xdg,
		"TMDB_ENABLED=false", "POSTGRES_HOST=127.0.0.1", "POSTGRES_PORT=1",
	}
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	require.Contains(t, string(out), "--- PASS: "+t.Name()+"/registrations ")
	require.Contains(t, string(out), "--- PASS: "+t.Name()+"/settings ")
	require.Contains(t, string(out), "--- PASS: "+t.Name()+"/operations ")
}

// Ask the production graph for its registrations without starting a command or worker.
func checkRegistrations(t *testing.T) {
	t.Helper()

	var commands *cli.App
	var registry worker.Registry
	app := fx.New(fx.NopLogger, appfx.New(), fx.Populate(&commands, &registry))
	require.NoError(t, app.Err())

	names := make([]string, 0, len(commands.Commands))
	for _, command := range commands.Commands {
		if len(command.Subcommands) == 0 {
			names = append(names, command.Name)
		}
		for _, sub := range command.Subcommands {
			names = append(names, command.Name+" "+sub.Name)
		}
	}
	require.ElementsMatch(t, []string{
		"blob-migration start", "blob-migration status", "blob-migration pause",
		"blob-migration resume", "blob-migration verify", "blob-migration backfill-ext",
		"blob-migration backfill-bytes", "blob-migration cleanup",
		"classifier show", "classifier digest", "classifier schema",
		"classifier tape-rerun", "classifier tape-parity",
		"config show", "process", "reprocess", "worker run", "worker list", "help",
	}, names)

	workers := registry.Workers()
	keys := make([]string, 0, len(workers))
	for _, w := range workers {
		keys = append(keys, w.Key())
	}
	require.Equal(t, []string{"blob_consistency_checker", "dht_crawler", "http_server", "queue_server"}, keys)
}

func checkSettings(t *testing.T) {
	t.Helper()

	type probe struct {
		Value    int
		Second   int
		First    int
		Local    int
		User     int
		Fallback int
	}

	load := func() (probe, error) {
		var got probe
		app := fx.New(
			fx.NopLogger, configfx.New(), validationfx.New(),
			configfx.NewConfigModule[probe]("probe", probe{Fallback: 6}),
			fx.Populate(&got),
		)
		return got, app.Err()
	}

	// Each layer competes with the one below it on a separate field.
	t.Setenv("PROBE_VALUE", "5")
	t.Setenv("EXTRA_CONFIG_FILES", "first.yml,second.yml")
	got, err := load()
	require.NoError(t, err)
	require.Equal(t, probe{Value: 5, Second: 4, First: 3, Local: 2, User: 1, Fallback: 6}, got)

	t.Setenv("EXTRA_CONFIG_FILES", "missing.yml")
	_, err = load()
	require.ErrorContains(t, err, "missing.yml")
	t.Setenv("EXTRA_CONFIG_FILES", "broken.yml")
	_, err = load()
	require.ErrorContains(t, err, "yaml:")
	t.Setenv("EXTRA_CONFIG_FILES", "second.yml")
	t.Setenv("PROBE_VALUE", "bad")
	_, err = load()
	require.ErrorContains(t, err, "PROBE_VALUE")
}

// A file can keep a JSON selection after an environment override is removed.
// Give the real setting an absent, an empty and then a nonempty override.
func checkOperations(t *testing.T) {
	t.Helper()
	t.Setenv("EXTRA_CONFIG_FILES", "webui.yml")
	read := func() string {
		t.Helper()
		var page webui.Config
		app := fx.New(
			fx.NopLogger, configfx.New(), validationfx.New(),
			configfx.NewConfigModule[webui.Config]("webui", webui.NewDefaultConfig()),
			fx.Populate(&page),
		)
		if app.Err() != nil {
			t.Fatal("could not load the test web UI settings")
		}
		return page.JSONOperations
	}

	if read() != "torrent,torrentFiles" {
		t.Fatal("missing override must leave the file selection")
	}
	t.Setenv("WEBUI_JSON_OPERATIONS", "")
	if read() != "" {
		t.Fatal("empty override must clear the file selection")
	}
	t.Setenv("WEBUI_JSON_OPERATIONS", "version")
	if read() != "version" {
		t.Fatal("nonempty override must replace the file selection")
	}
}
