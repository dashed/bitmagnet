//go:build integration

package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
)

// Observe the real claim and settlement. The handler decides whether its
// inputs changed. A second connection reads every committed state.
func TestDeferredQueueObservations(t *testing.T) {
	for _, run := range []string{
		"pending", "retry", "retry-zero", "twice", "ordinary", "exhausted", expiredAtSeed,
		"expires", lostBefore, lostAfter, rejectedCommit,
	} {
		t.Run(run, func(t *testing.T) { observeSettlement(t, run) })
	}
}

type settlementState struct {
	Status  string `json:"status"`
	Retries int    `json:"retries"`
	Expired bool   `json:"expired"`
	Pause   string `json:"pause"`
	Problem string `json:"problem"`
	Calls   int    `json:"calls"`
	Ran     int    `json:"ran"`
	Intact  bool   `json:"intact"`
	Child   bool   `json:"child"`
}

type settlementObservation struct {
	Action string          `json:"action"`
	Args   []any           `json:"args"`
	State  settlementState `json:"state"`
}

const (
	expiredAtSeed    = "expired"
	readyToRun       = "Ready"
	currentInput     = "Current"
	changedInput     = "Changed"
	acceptedReply    = "Accepted"
	retryObservation = "Retry"
	lostAfter        = "LostAfter"
	lostBefore       = "LostBefore"
	rejectedCommit   = "RolledBack"
)

func observeSettlement(t *testing.T, run string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	dsn := databasetest.New(t, "bitmagnet_queue_server_test")
	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	wire := &settlementWire{cut: run}
	srv := observingServer(t, dsn, wire)
	var out bytes.Buffer
	if dir := os.Getenv("SPOCK_TRACE_DIR"); dir != "" {
		folder := filepath.Join(dir, "deferred_jobs")
		require.NoError(t, os.MkdirAll(folder, 0o700))
		defer func() { require.NoError(t, os.WriteFile(filepath.Join(folder, run+".jsonl"), out.Bytes(), 0o600)) }()
	}
	record := json.NewEncoder(&out)
	state := settlementState{Status: "Vacant", Pause: readyToRun, Problem: "Clear", Intact: true}

	var count int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM queue_jobs").Scan(&count))
	require.Zero(t, count)
	require.NoError(t, record.Encode(map[string]settlementState{"state": state}))

	status, retries := retryObservation, 1
	switch run {
	case "pending", "ordinary":
		status, retries = "Pending", 0
	case "retry-zero":
		retries = 0
	}

	var expectedIdentity string
	var deadline time.Time
	_, err = db.ExecContext(ctx, `
        INSERT INTO queue_jobs(id,queue,fingerprint,payload,status,retries,max_retries,priority,
            run_after,deadline,ran_at,error,archival_duration,created_at)
        VALUES ('only','process_torrent','original','{"flags":["one","two"]}',$1,$2,2,21,
            now()-interval '2 hours',now() + CASE WHEN $3 THEN -interval '1 hour' ELSE interval '1 hour' END,
            CASE WHEN $4 THEN now()-interval '3 hours' END,CASE WHEN $4 THEN 'old' END,
            $5,now()-interval '4 hours')`,
		strings.ToLower(status), retries, run == expiredAtSeed, status == retryObservation, model.Duration(48*time.Hour))
	require.NoError(t, err)

	var ran sql.NullTime
	var due time.Time
	var written time.Time
	var calls int
	var identity string

	// Only the controlled expiry step may change the deadline. Identify a
	// change to ran_at by its value, independent of the claim counter.
	read := func(action string, args ...any) {
		t.Helper()
		var raw string
		var problem sql.NullString
		var latest sql.NullTime
		var selected time.Time
		require.NoError(t, db.QueryRowContext(ctx, `
            SELECT status,retries,run_after,ran_at,error,deadline,clock_timestamp(),
              (to_jsonb(j)-'{status,retries,run_after,ran_at,error,deadline}'::text[])::text,
              (SELECT count(*) FROM queue_jobs)
            FROM queue_jobs j WHERE j.id='only'`).Scan(&raw, &state.Retries, &due, &latest,
			&problem, &selected, &written, &identity, &count))
		if action == "seed" {
			expectedIdentity, deadline = identity, selected
		} else if latest != ran {
			state.Ran++
		}
		ran = latest
		state.Calls = calls
		state.Intact = identity == expectedIdentity && selected.Equal(deadline)
		state.Child = count != 1
		state.Expired = selected.Before(written)
		state.Status = strings.ToUpper(raw[:1]) + raw[1:]
		switch problem.String {
		case "":
			require.False(t, problem.Valid)
			state.Problem = "Clear"
		case "old":
			state.Problem = "Prior"
		case ErrJobExceededDeadline.Error():
			state.Problem = "Expired"
		case "job failed to process: ordinary failure", "job failed to process: job inputs changed":
			state.Problem = "Ordinary"
		default:
			t.Fatal("unexpected stored error")
		}
		switch {
		case !due.After(written):
			state.Pause = readyToRun
		case ran.Valid && ran.Time.After(written.Add(-time.Hour)):
			state.Pause = "Backoff"
		default:
			state.Pause = "Deferred"
		}
		if args == nil {
			args = []any{}
		}
		require.NoError(t, record.Encode(settlementObservation{action, args, state}))
	}
	read("seed", status, retries, run == expiredAtSeed)
	if run == rejectedCommit {
		_, err = db.ExecContext(ctx, `
            CREATE FUNCTION refuse_pause() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'test rejected deferred settlement'; END; $$;
            CREATE CONSTRAINT TRIGGER refuse_pause AFTER UPDATE ON queue_jobs
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_pause()`)
		require.NoError(t, err)
	}

	poll := func(choice, fate string) {
		t.Helper()
		old := state
		before := due
		previous := ran
		shouldRun := old.Pause == readyToRun && !old.Expired
		lost := fate == lostBefore || fate == lostAfter
		var decision time.Time
		h := srv.newServerHandler(handler.New("process_torrent", func(ctx context.Context, job model.QueueJob) error {
			calls++
			var held bool
			if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM queue_jobs WHERE id=$1)
                AND NOT EXISTS(SELECT 1 FROM queue_jobs WHERE id=$1 FOR UPDATE SKIP LOCKED)`, job.ID).Scan(&held); err != nil {
				return err
			}
			if !held {
				return errors.New("no claim in the handler")
			}
			wire.armed.Store(lost)
			decision = time.Now()
			switch choice {
			case changedInput:
				return handler.ErrInputsChanged
			case currentInput:
				return nil
			default:
				return errors.New("ordinary failure")
			}
		}), nil)
		id, done, err := h.handleJob(ctx)
		returned := time.Now()
		switch fate {
		case acceptedReply:
			require.NoError(t, err)
		case rejectedCommit:
			require.ErrorContains(t, err, "test rejected deferred settlement")
		case lostAfter, lostBefore:
			require.Error(t, err)
			require.True(t, wire.hit.Load())
			require.False(t, wire.armed.Load())
			// A plain read can still see the old row while PostgreSQL
			// releases the interrupted transaction's claim.
			var released string
			wait, stop := context.WithTimeout(ctx, 10*time.Second)
			defer stop()
			require.NoError(t, db.QueryRowContext(wait,
				"SELECT id FROM queue_jobs WHERE id='only' FOR UPDATE").Scan(&released))
			require.Equal(t, "only", released)
		default:
			t.Fatal("unknown commit result")
		}
		read("poll", choice, fate)
		require.True(t, state.Intact)
		require.False(t, state.Child)
		if old.Pause != readyToRun {
			require.True(t, returned.Before(before), "this check needs a poll before the pause elapses")
			require.Empty(t, id)
			require.False(t, done)
			require.Equal(t, old, state)
			require.True(t, due.Equal(before))

			return
		}
		require.Equal(t, "only", id)
		require.Equal(t, shouldRun && choice == currentInput, done)
		if !shouldRun {
			require.Equal(t, old.Calls, calls)
			require.Equal(t, "Expired", state.Problem)
			require.Equal(t, "Failed", state.Status)
			require.Equal(t, old.Retries, state.Retries)

			return
		}
		require.Equal(t, old.Calls+1, calls)
		require.False(t, decision.IsZero())
		switch choice {
		case changedInput:
			if fate == lostBefore || fate == rejectedCommit {
				require.True(t, due.Equal(before))
			} else {
				require.False(t, due.Before(decision.Add(5*time.Second).Truncate(time.Microsecond)))
				require.False(t, due.After(returned.Add(5*time.Second+time.Microsecond)))
				old.Pause = "Deferred"
			}
			old.Calls++
			require.Equal(t, old, state)
			require.Equal(t, previous, ran)
		case currentInput:
			require.Equal(t, "Processed", state.Status)
			require.Equal(t, old.Ran+1, state.Ran)
		default:
			require.Equal(t, "Ordinary", state.Problem)
			require.Equal(t, old.Ran+1, state.Ran)
			if status == retryObservation {
				require.Equal(t, "Failed", state.Status)
				require.Equal(t, 2, state.Retries)
			} else {
				require.Equal(t, retryObservation, state.Status)
				require.Equal(t, "Backoff", state.Pause)
				require.False(t, due.Before(decision.Add(16*time.Second).Truncate(time.Microsecond)))
				require.False(t, due.After(returned.Add(16*time.Second+time.Microsecond)))
			}
		}
	}

	makeDue := func() {
		t.Helper()
		_, err := db.ExecContext(ctx, "UPDATE queue_jobs SET run_after=now()-interval '1 minute' WHERE id='only'")
		require.NoError(t, err)
		read("due")
		require.Equal(t, readyToRun, state.Pause)
	}
	switch run {
	case "ordinary", "exhausted":
		poll("Broken", acceptedReply)
	case expiredAtSeed:
		poll(currentInput, acceptedReply)
	default:
		fate := acceptedReply
		if run == lostBefore || run == lostAfter || run == rejectedCommit {
			fate = run
		}
		poll(changedInput, fate)
		switch run {
		case rejectedCommit:
			_, err = db.ExecContext(ctx, "DROP TRIGGER refuse_pause ON queue_jobs")
			require.NoError(t, err)
		case lostBefore:
			require.Equal(t, readyToRun, state.Pause)
		case "twice":
			makeDue()
			poll(changedInput, acceptedReply)
			makeDue()
		default:
			if run == "expires" {
				require.NoError(t, db.QueryRowContext(ctx, `
                  UPDATE queue_jobs SET deadline=now()-interval '1 hour' WHERE id='only' RETURNING deadline`).Scan(&deadline))
				read("expires")
			}
			poll(currentInput, acceptedReply)
			makeDue()
		}
		poll(currentInput, acceptedReply)
	}
}
