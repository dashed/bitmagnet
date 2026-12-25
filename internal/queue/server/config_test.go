package server

import (
	"reflect"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/config"
	"github.com/bitmagnet-io/bitmagnet/internal/config/configresolver"
	"github.com/go-playground/validator/v10"
)

func TestDefaultConfigLeavesEveryQueueEnabled(t *testing.T) {
	t.Parallel()

	if got := NewDefaultConfig().DisabledQueues; len(got) != 0 {
		t.Fatalf("default disabled queues = %v, want empty", got)
	}
}

func TestConfigResolvesDisabledQueuesFromEnv(t *testing.T) {
	t.Parallel()

	result, err := config.New(config.Params{
		Specs: []config.Spec{{
			Key:          "queue_server",
			DefaultValue: NewDefaultConfig(),
		}},
		Resolvers: []configresolver.Resolver{
			configresolver.NewEnv(map[string]string{
				"QUEUE_SERVER_DISABLED_QUEUES": "process_torrent_batch,blob_migration",
			}),
		},
		Validate: validator.New(),
	})
	if err != nil {
		t.Fatalf("resolve queue server config: %v", err)
	}

	got, ok := result.Resolved.NodeMap["queue_server"].Value.(Config)
	if !ok {
		t.Fatalf("resolved queue_server value has type %T, want server.Config", result.Resolved.NodeMap["queue_server"].Value)
	}
	want := []string{"process_torrent_batch", "blob_migration"}
	if !reflect.DeepEqual(got.DisabledQueues, want) {
		t.Fatalf("disabled queues = %v, want %v", got.DisabledQueues, want)
	}
}

func TestDefaultConfigHasNoStandbyQueuesAndAFifteenMinuteLag(t *testing.T) {
	t.Parallel()

	got := NewDefaultConfig()
	if len(got.StandbyQueues) != 0 {
		t.Fatalf("default standby queues = %v, want empty", got.StandbyQueues)
	}

	if got.StandbyLag != 15*time.Minute {
		t.Fatalf("default standby lag = %s, want 15m0s", got.StandbyLag)
	}
}

func TestConfigResolvesStandbyFromEnv(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		env         map[string]string
		wantQueues  []string
		wantLag     time.Duration
		wantDisable []string
	}{
		{
			name: "queues and lag",
			env: map[string]string{
				"QUEUE_SERVER_STANDBY_QUEUES": "process_torrent",
				"QUEUE_SERVER_STANDBY_LAG":    "20m",
			},
			wantQueues: []string{"process_torrent"},
			wantLag:    20 * time.Minute,
		},
		{
			name: "default lag",
			env: map[string]string{
				"QUEUE_SERVER_STANDBY_QUEUES": "process_torrent,blob_migration",
			},
			wantQueues: []string{"process_torrent", "blob_migration"},
			wantLag:    15 * time.Minute,
		},
		{
			name: "alongside disabled",
			env: map[string]string{
				"QUEUE_SERVER_DISABLED_QUEUES": "process_torrent_batch",
				"QUEUE_SERVER_STANDBY_QUEUES":  "process_torrent",
			},
			wantQueues:  []string{"process_torrent"},
			wantLag:     15 * time.Minute,
			wantDisable: []string{"process_torrent_batch"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := resolveQueueServerConfig(t, tt.env)
			if !reflect.DeepEqual(got.StandbyQueues, tt.wantQueues) {
				t.Fatalf("standby queues = %v, want %v", got.StandbyQueues, tt.wantQueues)
			}

			if got.StandbyLag != tt.wantLag {
				t.Fatalf("standby lag = %s, want %s", got.StandbyLag, tt.wantLag)
			}

			if !reflect.DeepEqual(got.DisabledQueues, tt.wantDisable) {
				t.Fatalf("disabled queues = %v, want %v", got.DisabledQueues, tt.wantDisable)
			}
		})
	}
}

func TestConfigRejectsUnparsableStandbyLag(t *testing.T) {
	t.Parallel()

	// A number without a unit would be nanoseconds, and then Go takes every due job.
	for _, lag := range []string{"fifteen minutes", "15"} {
		_, err := config.New(config.Params{
			Specs: []config.Spec{{
				Key:          "queue_server",
				DefaultValue: NewDefaultConfig(),
			}},
			Resolvers: []configresolver.Resolver{
				configresolver.NewEnv(map[string]string{"QUEUE_SERVER_STANDBY_LAG": lag}),
			},
			Validate: validator.New(),
		})
		if err == nil {
			t.Errorf("QUEUE_SERVER_STANDBY_LAG=%q was accepted, want an error", lag)
		}
	}
}

func resolveQueueServerConfig(t *testing.T, env map[string]string) Config {
	t.Helper()

	result, err := config.New(config.Params{
		Specs: []config.Spec{{
			Key:          "queue_server",
			DefaultValue: NewDefaultConfig(),
		}},
		Resolvers: []configresolver.Resolver{configresolver.NewEnv(env)},
		Validate:  validator.New(),
	})
	if err != nil {
		t.Fatalf("resolve queue server config: %v", err)
	}

	value := result.Resolved.NodeMap["queue_server"].Value

	got, ok := value.(Config)
	if !ok {
		t.Fatalf("resolved queue_server value has type %T, want server.Config", value)
	}

	return got
}
