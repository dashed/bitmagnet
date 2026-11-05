package server

import (
	"context"
	"database/sql/driver"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/bitmagnet-io/bitmagnet/internal/worker"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestWorkerStartupGetsQueryBeforeRealizingEnabledHandlers(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("query unavailable")
	queryGets := 0
	handlerGets := make(map[string]int)
	result := New(Params{
		Config: NewDefaultConfig(),
		Query: lazy.New(func() (*dao.Query, error) {
			queryGets++

			return nil, wantErr
		}),
		Handlers: []RegisteredHandler{testRegistration("enabled", handlerGets)},
		Logger:   zap.NewNop().Sugar(),
	})

	err := startWorker(t, result.Worker)
	if !errors.Is(err, wantErr) {
		t.Fatalf("worker start error = %v, want wrapping %v", err, wantErr)
	}
	if queryGets != 1 {
		t.Fatalf("query Get calls = %d, want 1", queryGets)
	}
	if len(handlerGets) != 0 {
		t.Fatalf("handler factories were realized before query Get failed: %v", handlerGets)
	}
}

func TestWorkerStartupValidatesOwnershipBeforeGettingQuery(t *testing.T) {
	t.Parallel()

	queryGets := 0
	handlerGets := make(map[string]int)
	result := New(Params{
		Config: Config{DisabledQueues: []string{"unknown"}},
		Query: lazy.New(func() (*dao.Query, error) {
			queryGets++

			return nil, errors.New("query unexpectedly requested before ownership validation")
		}),
		Handlers: []RegisteredHandler{testRegistration("enabled", handlerGets)},
		Logger:   zap.NewNop().Sugar(),
	})

	err := startWorker(t, result.Worker)
	if err == nil || !strings.Contains(err.Error(), "unknown queue") {
		t.Fatalf("worker start error = %v, want unknown queue", err)
	}
	if queryGets != 0 {
		t.Fatalf("query Get calls = %d, want 0", queryGets)
	}
	if len(handlerGets) != 0 {
		t.Fatalf("handler factories were realized before validation failed: %v", handlerGets)
	}
}

// The series must exist from startup, at zero, for the standby exit criterion
// (no standby claims for 7 days) to be a query on a present series.
func TestWorkerStartupExportsAClaimSeriesPerEnabledQueue(t *testing.T) {
	t.Parallel()

	// No expectations: the handlers' first polls fail and are only logged.
	query, _ := newMockQuery(t)
	result := New(Params{
		Config: Config{
			DisabledQueues: []string{"handed_off"},
			StandbyQueues:  []string{"standby"},
			StandbyLag:     15 * time.Minute,
		},
		Query: lazy.New(func() (*dao.Query, error) {
			return query, nil
		}),
		Handlers: []RegisteredHandler{
			testRegistration("handed_off", make(map[string]int)),
			testRegistration("standby", make(map[string]int)),
			testRegistration("active", make(map[string]int)),
		},
		Logger: zap.NewNop().Sugar(),
	})

	registry, err := worker.NewRegistry(worker.RegistryParams{
		Workers: []worker.Worker{result.Worker},
		Logger:  zap.NewNop().Sugar(),
	})
	if err != nil {
		t.Fatalf("create worker registry: %v", err)
	}

	if err := registry.Registry.Enable("queue_server"); err != nil {
		t.Fatalf("enable queue server worker: %v", err)
	}

	if err := registry.Registry.Start(context.Background()); err != nil {
		t.Fatalf("start queue server worker: %v", err)
	}

	t.Cleanup(func() { _ = registry.Registry.Stop(context.Background()) })

	want := `
# HELP bitmagnet_queue_jobs_claimed_total Number of jobs claimed by this queue server; broken down by queue and mode.
# TYPE bitmagnet_queue_jobs_claimed_total counter
bitmagnet_queue_jobs_claimed_total{mode="active",queue="active"} 0
bitmagnet_queue_jobs_claimed_total{mode="standby",queue="standby"} 0
`
	if err := testutil.CollectAndCompare(result.JobsClaimedTotal, strings.NewReader(want)); err != nil {
		t.Fatalf("exported claims series: %v", err)
	}
}

func startWorker(t *testing.T, w worker.Worker) error {
	t.Helper()

	result, err := worker.NewRegistry(worker.RegistryParams{
		Workers: []worker.Worker{w},
		Logger:  zap.NewNop().Sugar(),
	})
	if err != nil {
		t.Fatalf("create worker registry: %v", err)
	}
	if err := result.Registry.Enable("queue_server"); err != nil {
		t.Fatalf("enable queue server worker: %v", err)
	}

	return result.Registry.Start(context.Background())
}

func TestWorkerStartupValidatesStandbyBeforeGettingQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  Config
		wantErr string
	}{
		{
			name:    "unknown queue",
			config:  Config{StandbyQueues: []string{"unknown"}, StandbyLag: time.Minute},
			wantErr: "unknown queue",
		},
		{
			name: "disabled and standby",
			config: Config{
				DisabledQueues: []string{"enabled"},
				StandbyQueues:  []string{"enabled"},
				StandbyLag:     time.Minute,
			},
			wantErr: "is in both",
		},
		{
			name:    "zero lag",
			config:  Config{StandbyQueues: []string{"enabled"}},
			wantErr: "standby_lag must be positive",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			queryGets := 0
			handlerGets := make(map[string]int)
			result := New(Params{
				Config: tt.config,
				Query: lazy.New(func() (*dao.Query, error) {
					queryGets++

					return nil, errors.New("query unexpectedly requested before standby validation")
				}),
				Handlers: []RegisteredHandler{testRegistration("enabled", handlerGets)},
				Logger:   zap.NewNop().Sugar(),
			})

			err := startWorker(t, result.Worker)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("worker start error = %v, want containing %q", err, tt.wantErr)
			}

			if queryGets != 0 {
				t.Fatalf("query Get calls = %d, want 0", queryGets)
			}

			if len(handlerGets) != 0 {
				t.Fatalf("handler factories were realized before validation failed: %v", handlerGets)
			}
		})
	}
}

// The startup lines are what an install reads back to prove the image honours
// the env, so they are checked through New, not just through the log helpers.
func TestWorkerStartupLogsDisabledAndStandbyQueues(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("stop before the server starts")
	core, logs := observer.New(zap.InfoLevel)
	result := New(Params{
		Config: Config{
			DisabledQueues: []string{"handed_off"},
			StandbyQueues:  []string{"standby"},
			StandbyLag:     15 * time.Minute,
		},
		Query: lazy.New(func() (*dao.Query, error) {
			return &dao.Query{}, nil
		}),
		Handlers: []RegisteredHandler{
			testRegistration("handed_off", make(map[string]int)),
			testRegistration("standby", make(map[string]int)),
			{
				Name: "stop",
				Handler: lazy.New(func() (handler.Handler, error) {
					return handler.Handler{}, wantErr
				}),
			},
		},
		Logger: zap.New(core).Sugar(),
	})

	if err := startWorker(t, result.Worker); !errors.Is(err, wantErr) {
		t.Fatalf("worker start error = %v, want wrapping %v", err, wantErr)
	}

	type line struct {
		logger  string
		message string
		fields  map[string]any
	}

	entries := logs.AllUntimed()
	got := make([]line, 0, len(entries))

	for _, entry := range entries {
		got = append(got, line{entry.LoggerName, entry.Message, entry.ContextMap()})
	}

	want := []line{
		{"queue", "queue handler disabled", map[string]any{"queue": "handed_off"}},
		{"queue", "queue handler on standby", map[string]any{"queue": "standby", "lag": "15m0s"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("startup log lines = %+v, want %+v", got, want)
	}
}

// The lag reaches the claim only through New's wiring of Config into the
// server, so this starts a real worker and reads the cutoff its first poll
// binds.
func TestWorkerStartupClaimsStandbyQueuesWithTheConfiguredLag(t *testing.T) {
	t.Parallel()

	query, mock := newMockQuery(t)
	cutoffs := make(cutoffProbe, 1)

	// The garbage collector also starts with a transaction, in either order.
	mock.MatchExpectationsInOrder(false)
	mock.ExpectBegin()
	mock.ExpectBegin()
	mock.ExpectQuery(exactly(claimSQL)).
		WithArgs("standby", "pending", "retry", cutoffs, 1).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectCommit()
	mock.ExpectCommit()

	result := New(Params{
		Config: Config{StandbyQueues: []string{"standby"}, StandbyLag: 20 * time.Minute},
		Query: lazy.New(func() (*dao.Query, error) {
			return query, nil
		}),
		Handlers: []RegisteredHandler{{
			Name: "standby",
			Handler: lazy.New(func() (handler.Handler, error) {
				// testRegistration's bare Handler has no concurrency, so it would never poll.
				return handler.New("standby", nil, handler.Concurrency(1)), nil
			}),
		}},
		Logger: zap.NewNop().Sugar(),
	})

	registry, err := worker.NewRegistry(worker.RegistryParams{
		Workers: []worker.Worker{result.Worker},
		Logger:  zap.NewNop().Sugar(),
	})
	if err != nil {
		t.Fatalf("create worker registry: %v", err)
	}

	if err := registry.Registry.Enable("queue_server"); err != nil {
		t.Fatalf("enable queue server worker: %v", err)
	}

	before := time.Now()

	if err := registry.Registry.Start(context.Background()); err != nil {
		t.Fatalf("start queue server worker: %v", err)
	}

	t.Cleanup(func() { _ = registry.Registry.Stop(context.Background()) })

	select {
	case cutoff := <-cutoffs:
		lo, hi := before.Add(-20*time.Minute), time.Now().Add(-20*time.Minute)
		if cutoff.Before(lo) || cutoff.After(hi) {
			t.Fatalf("first poll's run_after cutoff = %s, want now - 20m, within [%s, %s]", cutoff, lo, hi)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the standby handler did not poll within 10s")
	}
}

// cutoffProbe matches any time.Time argument and hands the first one to the
// test, from whichever goroutine ran the query.
type cutoffProbe chan time.Time

func (c cutoffProbe) Match(v driver.Value) bool {
	t, ok := v.(time.Time)
	if ok {
		select {
		case c <- t:
		default:
		}
	}

	return ok
}
