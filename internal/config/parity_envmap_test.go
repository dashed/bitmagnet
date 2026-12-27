package config_test

// Parity golden: the config env-key → dot-path contract (§01 §2.6, phase0 B2).
//
// Project the real app's registered settings onto testdata/parity/config-env-map.golden.
// Each typed leaf contributes a name and a path. Values never enter the golden.
//
// How the two columns are produced, verbatim from the Go resolver:
//   - dot.path : each leaf ResolvedNode.PathString, i.e.
//     strcase.ToSnake(field) joined by "." from the root spec key down
//     (internal/config/config.go resolveStructNode).
//   - ENV_KEY  : strings.ToUpper(strings.Join(path, "_")) — exactly what
//     envResolver.Resolve keys on (internal/config/configresolver/envresolver.go).
//     Hence ENV_KEY == ToUpper(ReplaceAll(dot.path, ".", "_")).
//
// Format (fixed by phase0-tasks.md §Contracts): sorted unique lines
// "ENV_KEY\tdot.path", LF endings, single trailing newline.
//
// Regenerate after an intentional config-surface change:
//   go test ./internal/config/ -run TestConfigEnvMapGolden -update

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/app/appfx"
	"github.com/bitmagnet-io/bitmagnet/internal/config"
	"go.uber.org/fx"
)

// updateGolden regenerates the golden instead of asserting against it.
var updateGolden = flag.Bool("update", false, "update parity golden files")

const configEnvMapGoldenRel = "testdata/parity/config-env-map.golden"

// Pass back only the public names and counts. Settings and errors may contain secrets.
type envMap struct {
	Specs int      `json:"specs"`
	Roots int      `json:"roots"`
	Lines []string `json:"lines"`
}

const (
	inspectEnvMap = "inspect-env-map"
	envMapFile    = "names.json"
)

func writeEnvMap(t *testing.T) {
	t.Helper()

	// Fx registers all providers before running the modules' invokes in order.
	// Stop in the first module, before the app publishes global settings or
	// constructs the worker registry. A root-level Invoke would run too late.
	var names envMap
	complete := errors.New("collected setting names")
	inspect := fx.Module("env-map", fx.Invoke(func(params config.Params, resolved config.ResolvedConfig) error {
		names.Specs = len(params.Specs)
		names.Roots = len(resolved.NodeMap)
		for _, node := range resolved.Nodes() {
			collectLeafEnvKeys(node, &names.Lines)
		}
		return complete
	}))
	app := fx.New(fx.NopLogger, inspect, appfx.New())
	if !errors.Is(app.Err(), complete) {
		t.Fatal("could not inspect the registered settings")
	}

	data, err := json.Marshal(names)
	if err != nil || os.WriteFile(envMapFile, data, 0o600) != nil {
		t.Fatal("could not write setting names")
	}
}

// XDG reads the environment at initialization. Run the walker in an empty
// directory under a fresh home. Only the parent may update the golden.
func generateEnvMap(t *testing.T) []string {
	t.Helper()

	home := t.TempDir()
	self, err := os.Executable()
	if err != nil {
		t.Fatal("could not locate the test executable")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, self, "-test.run=^TestConfigEnvMapGolden$", "--", inspectEnvMap)
	cmd.Dir = home
	cmd.Env = []string{
		"HOME=" + home, "XDG_CONFIG_HOME=" + filepath.Join(home, "xdg"),
		"TMDB_ENABLED=false", "TMDB_API_KEY=",
	}
	if err := cmd.Run(); err != nil {
		t.Fatalf("isolated settings inspection failed (%v)", err)
	}

	var names envMap
	data, err := os.ReadFile(filepath.Join(home, envMapFile))
	if err != nil || json.Unmarshal(data, &names) != nil || names.Roots == 0 || len(names.Lines) == 0 {
		t.Fatal("missing or invalid registered setting names")
	}
	if names.Specs != names.Roots {
		t.Fatalf("duplicate config root (%d registrations, %d roots)", names.Specs, names.Roots)
	}

	lines := names.Lines
	sort.Strings(lines)

	// Dedupe (paths are unique, but the contract mandates "sorted unique").
	out := lines[:0:0]

	for i, ln := range lines {
		if i == 0 || ln != lines[i-1] {
			out = append(out, ln)
		}
	}

	return out
}

// collectLeafEnvKeys walks a resolved node tree, emitting one line per leaf
// (non-struct) node — the exact nodes envResolver can bind an env var to.
func collectLeafEnvKeys(node config.ResolvedNode, lines *[]string) {
	if node.IsStruct {
		for _, child := range node.Children() {
			collectLeafEnvKeys(child, lines)
		}

		return
	}

	dotPath := node.PathString
	envKey := strings.ToUpper(strings.ReplaceAll(dotPath, ".", "_"))
	*lines = append(*lines, envKey+"\t"+dotPath)
}

func goldenBytes(lines []string) []byte {
	return []byte(strings.Join(lines, "\n") + "\n")
}

// TestConfigEnvMapGolden regenerates (with -update) or asserts the env-map golden.
func TestConfigEnvMapGolden(t *testing.T) {
	t.Parallel()

	if flag.Arg(0) == inspectEnvMap {
		writeEnvMap(t)
		return
	}

	lines := generateEnvMap(t)
	got := goldenBytes(lines)
	path := filepath.Join(repoRoot(t), configEnvMapGoldenRel)

	if *updateGolden {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
		}

		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write golden %s: %v", path, err)
		}

		t.Logf("wrote %d env-key lines to %s", len(lines), path)

		return
	}

	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s (run with -update to create): %v", path, err)
	}

	if string(got) != string(want) {
		t.Errorf(
			"config env-map golden is stale (%d lines generated). "+
				"Re-run: go test ./internal/config/ -run TestConfigEnvMapGolden -update",
			len(lines),
		)
	}
}

// TestConfigEnvMapKnownGood pins load-bearing anchors so the generator can never
// go green while silently dropping a deployed env key. SEARCH_DUAL_WRITE_ENABLED
// is the walker's known-good check from the phase0 brief; the rest sample the
// documented ~25-var deployed surface (§01 §2.6) across several root sections.
func TestConfigEnvMapKnownGood(t *testing.T) {
	t.Parallel()

	byEnv := make(map[string]string)

	lines := generateEnvMap(t)
	for _, ln := range lines {
		parts := strings.SplitN(ln, "\t", 2)
		if len(parts) != 2 {
			t.Fatalf("malformed golden line %q", ln)
		}

		byEnv[parts[0]] = parts[1]
	}

	anchors := map[string]string{
		"SEARCH_DUAL_WRITE_ENABLED":             "search.dual_write_enabled",
		"SEARCH_ENABLED":                        "search.enabled",
		"SEARCH_FILE_SEARCH_ENABLED":            "search.file_search_enabled",
		"SEARCH_PATHSEARCH_ENABLED":             "search.pathsearch_enabled",
		"SEARCH_FEATURES_DROP_COMPATIBLE_READS": "search_features.drop_compatible_reads",
		"GRAPHQL_SHADOW_ENABLED":                "graphql_shadow.enabled",
		"GRAPHQL_SHADOW_ENDPOINT":               "graphql_shadow.endpoint",
		"GRAPHQL_SHADOW_SAMPLE_RATE":            "graphql_shadow.sample_rate",
		"GRAPHQL_SHADOW_TIMEOUT":                "graphql_shadow.timeout",
		"GRAPHQL_SHADOW_MAX_CONCURRENT":         "graphql_shadow.max_concurrent",
		"GRAPHQL_SHADOW_LOG_DISCREPANCIES":      "graphql_shadow.log_discrepancies",
		"POSTGRES_HOST":                         "postgres.host",
		"QUEUE_SERVER_DISABLED_QUEUES":          "queue_server.disabled_queues",
		"QUEUE_SERVER_STANDBY_QUEUES":           "queue_server.standby_queues",
		"QUEUE_SERVER_STANDBY_LAG":              "queue_server.standby_lag",
		"WEBUI_DEFAULT_FRONTEND":                "webui.default_frontend",
	}

	for env, wantPath := range anchors {
		got, ok := byEnv[env]
		if !ok {
			t.Errorf("env key %s missing from env-map (deployed contract regression)", env)
			continue
		}

		if got != wantPath {
			t.Errorf("env key %s resolves to %q, want %q", env, got, wantPath)
		}
	}
}

// repoRoot walks up from this test file to the module root (the dir with go.mod),
// so the golden lives at the shared repo-root testdata/parity/, not a
// package-local testdata dir.
func repoRoot(t *testing.T) string {
	t.Helper()

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}

	dir := filepath.Dir(thisFile)

	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("could not locate repo root (go.mod)")
		}

		dir = parent
	}
}
