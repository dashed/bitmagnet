package queuefx_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/config"
	"github.com/bitmagnet-io/bitmagnet/internal/config/configresolver"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/queuefx"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/server"
	"github.com/go-playground/validator/v10"
	"go.uber.org/fx"
)

// The QUEUE_SERVER_* env names come from the config key queuefx registers
// server.Config under. The env-map golden hardcodes that key, so these tests
// resolve the real module instead: renaming the key fails here.

func TestModuleResolvesQueueServerConfigFromEnv(t *testing.T) {
	t.Parallel()

	got := resolveModuleConfig(t, map[string]string{
		"QUEUE_SERVER_DISABLED_QUEUES": "process_torrent_batch",
		"QUEUE_SERVER_STANDBY_QUEUES":  "process_torrent",
		"QUEUE_SERVER_STANDBY_LAG":     "20m",
	})

	want := server.Config{
		DisabledQueues: []string{"process_torrent_batch"},
		StandbyQueues:  []string{"process_torrent"},
		StandbyLag:     20 * time.Minute,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("queue_server config = %+v, want %+v", got, want)
	}
}

func TestModuleDefaultsQueueServerConfig(t *testing.T) {
	t.Parallel()

	got := resolveModuleConfig(t, map[string]string{})

	if want := server.NewDefaultConfig(); !reflect.DeepEqual(got, want) {
		t.Fatalf("queue_server config = %+v, want the defaults %+v", got, want)
	}
}

// resolveModuleConfig builds queuefx's module with the app's config resolution
// (config.New over the "config_resolvers" group) and an env resolver, and
// returns the server.Config the queue server would be given.
func resolveModuleConfig(t *testing.T, env map[string]string) server.Config {
	t.Helper()

	var cfg server.Config

	app := fx.New(
		fx.NopLogger,
		queuefx.New(),
		fx.Provide(
			config.New,
			validator.New,
			fx.Annotated{
				Group: "config_resolvers",
				Target: func() configresolver.Resolver {
					return configresolver.NewEnv(env)
				},
			},
		),
		fx.Populate(&cfg),
	)
	if err := app.Err(); err != nil {
		t.Fatalf("resolve the queue module's config: %v", err)
	}

	return cfg
}
