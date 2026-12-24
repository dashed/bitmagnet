//go:build integration

package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// ensureJobRun is a job that the server has claimed. The handler returns what ends says.
type ensureJobRun struct {
	ends chan error
	done chan error
}

// TestEnsureJobWorker is the worker for the driver of ensure_job.spock, which starts it
// (bitmagnet-queue/tests/ensure_job/worker.rs). The claim and the end of a job are the queue
// server's. It reads one request a line on stdin, and answers on stdout:
//
//	{"claim": ID}              whether the server got this job. Its handler then waits
//	{"end": ID, "error": ".."} ends the job, with an error unless that is empty
//	{"abandon": true}          ends all of them, and they go back to the queue
func TestEnsureJobWorker(t *testing.T) {
	t.Parallel()

	dsn := os.Getenv("ENSURE_JOB_WORKER_DSN")
	if dsn == "" {
		t.Skip("ENSURE_JOB_WORKER_DSN not set, started by drive-ensure-job.sh")
	}

	db, err := gorm.Open(
		postgres.Open(dsn),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)},
	)
	require.NoError(t, err)

	worker := ensureJobWorker{running: map[string]ensureJobRun{}}
	worker.ctx, worker.abandon = context.WithCancel(context.Background())
	worker.server = server{
		query:       dao.Use(db),
		jobsClaimed: newJobsClaimedTotal(),
		logger:      zap.NewNop().Sugar(),
	}

	in := bufio.NewScanner(os.Stdin)
	out := json.NewEncoder(os.Stdout)

	for in.Scan() {
		var request ensureJobRequest

		require.NoError(t, json.Unmarshal(in.Bytes(), &request))

		reply := map[string]any{}

		took, err := worker.answer(request)
		if err != nil {
			reply["error"] = err.Error()
		} else {
			reply["took"] = took
		}

		require.NoError(t, out.Encode(reply))
	}

	_, err = worker.answer(ensureJobRequest{Abandon: true})
	require.NoError(t, err)
}

type ensureJobRequest struct {
	Claim   string `json:"claim"`
	End     string `json:"end"`
	Error   string `json:"error"`
	Abandon bool   `json:"abandon"`
}

type ensureJobWorker struct {
	server  server
	running map[string]ensureJobRun
	// Ends the transactions of the jobs that run.
	ctx     context.Context //nolint:containedctx
	abandon context.CancelFunc
}

func (w *ensureJobWorker) answer(request ensureJobRequest) (bool, error) {
	switch {
	case request.Claim != "":
		return w.claim(request.Claim)
	case request.End != "":
		run, ok := w.running[request.End]
		if !ok {
			return false, nil
		}

		delete(w.running, request.End)

		if request.Error != "" {
			run.ends <- errors.New(request.Error)
		} else {
			run.ends <- nil
		}

		return true, <-run.done
	case request.Abandon:
		w.abandon()

		for id, run := range w.running {
			<-run.done
			delete(w.running, id)
		}

		w.ctx, w.abandon = context.WithCancel(context.Background())

		return true, nil
	default:
		return false, errors.New("an unknown request")
	}
}

func (w *ensureJobWorker) claim(id string) (bool, error) {
	entered := make(chan struct{})
	run := ensureJobRun{ends: make(chan error, 1), done: make(chan error, 1)}

	serverHandler := w.server.newServerHandler(
		handler.New("process_torrent", func(ctx context.Context, _ model.QueueJob) error {
			close(entered)

			select {
			case err := <-run.ends:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		}),
		nil,
	)

	go func(ctx context.Context) {
		_, _, err := serverHandler.handleJob(ctx, w.server.query.QueueJob.ID.Eq(id))
		run.done <- err
	}(w.ctx)

	select {
	case <-entered:
		w.running[id] = run

		return true, nil
	case err := <-run.done:
		return false, err
	}
}
