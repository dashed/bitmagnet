package queue

import (
	"context"
	"encoding/json"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/processor/batch"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/server"
	"go.uber.org/fx"
	"gorm.io/gorm/clause"
)

type Params struct {
	fx.In
	Dao lazy.Lazy[*dao.Query]
}

type Result struct {
	fx.Out
	Handler server.RegisteredHandler `group:"queue_handlers"`
}

func New(p Params) Result {
	return Result{
		Handler: server.RegisteredHandler{
			Name: batch.MessageName,
			Handler: lazy.New(func() (handler.Handler, error) {
				d, err := p.Dao.Get()
				if err != nil {
					return handler.Handler{}, err
				}
				return handler.New(
					batch.MessageName,
					func(ctx context.Context, job model.QueueJob) (err error) {
						msg := &batch.MessageParams{}
						if err := json.Unmarshal([]byte(job.Payload), msg); err != nil {
							return err
						}
						planner := batch.NewPlanner(*msg)
						selector := NewPostgresSelector(d)
						var pages []model.QueueJob
						for planner.ShouldQuery() {
							selection := planner.Selection()
							infoHashes, findErr := selector.Select(ctx, selection)
							if findErr != nil {
								return findErr
							}
							spec, planErr := planner.AddPage(infoHashes)
							if planErr != nil {
								return planErr
							}
							if spec != nil {
								queueJob, jobErr := spec.QueueJob()
								if jobErr != nil {
									return jobErr
								}
								pages = append(pages, queueJob)
							}
						}
						plan, planErr := planner.Finalize()
						if planErr != nil {
							return planErr
						}
						// What is left of the plan is the next chunk, if there is one.
						var nextChunk []*model.QueueJob
						for _, spec := range plan.Jobs[len(pages):] {
							job, jobErr := spec.QueueJob()
							if jobErr != nil {
								return jobErr
							}
							nextChunk = append(nextChunk, &job)
						}
						return d.Transaction(func(tx *dao.Query) error {
							return enqueue(ctx, tx, pages, nextChunk)
						})
					},
					handler.JobTimeout(time.Second*60*10),
					handler.Concurrency(1),
				), nil
			}),
		},
	}
}

// enqueue makes sure that a job reads each page after this request, and that there is one for the
// next chunk. For that one an active job is enough even if it runs: it belongs to this batch, and
// asks for the same.
func enqueue(
	ctx context.Context,
	tx *dao.Query,
	pages []model.QueueJob,
	nextChunk []*model.QueueJob,
) error {
	if _, err := processor.EnsureJobs(ctx, tx, pages...); err != nil {
		return err
	}
	if len(nextChunk) == 0 {
		return nil
	}
	return tx.QueueJob.
		WithContext(ctx).
		Clauses(clause.OnConflict{DoNothing: true}).
		Create(nextChunk...)
}
