// the listener connection code has been disabled:
// it would rarely be used anyway since a delay is now added to crawler jobs;
// if re-enabled in the future, some work is needed to gracefully handle disconnection

package server

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/queue"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"
	"gorm.io/gen"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type server struct {
	stopped chan struct{}
	query   *dao.Query
	// pool       *pgxpool.Pool
	handlers []handler.Handler
	// standbyQueues are the handlers that claim a job only once its run_after
	// is standbyLag in the past.
	standbyQueues map[string]struct{}
	standbyLag    time.Duration
	jobsClaimed   *prometheus.CounterVec
	gcInterval    time.Duration
	// cleanupLastSuccess is set after a sweep whose every batch is known to be committed.
	cleanupLastSuccess prometheus.Gauge
	logger             *zap.SugaredLogger
}

func (s *server) Start(ctx context.Context) (err error) {
	ctx, cancel := context.WithCancel(ctx)

	defer func() {
		if err != nil {
			cancel()
		}
	}()
	// pListenerConn, listenerConnErr := s.newListenerConn(ctx)
	// if listenerConnErr != nil {
	// 	err = listenerConnErr
	// 	return
	// }
	// listenerConn := pListenerConn.Conn()
	handlers := make([]serverHandler, len(s.handlers))
	listenerChans := make(map[string]chan pgconn.Notification)

	for i, h := range s.handlers {
		listenerChan := make(chan pgconn.Notification)
		sh := s.newServerHandler(h, listenerChan)
		handlers[i] = sh
		listenerChans[h.Queue] = listenerChan
		// if _, listenErr := listenerConn.Exec(ctx, fmt.Sprintf(`LISTEN %q`, h.Queue)); listenErr != nil {
		//	err = listenErr
		//	return
		//}
		go sh.start(ctx)
	}

	go func() {
		for {
			select {
			case <-s.stopped:
				cancel()
			case <-ctx.Done():
				// pListenerConn.Release()
				return
			}
		}
	}()
	// go func() {
	// 	for {
	// 		select {
	// 		case <-ctx.Done():
	// 			return
	// 		default:
	// 			notification, waitErr := listenerConn.WaitForNotification(ctx)
	// 			if waitErr != nil {
	// 				if !errors.Is(waitErr, context.Canceled) {
	// 					s.logger.Errorf("Error waiting for notification: %s", waitErr)
	// 				}
	// 				continue
	// 			}
	// 			ch, ok := listenerChans[notification.Channel]
	// 			if !ok {
	// 				s.logger.Errorf("Received notification for unknown channel: %s", notification.Channel)
	// 				continue
	// 			}
	// 			select {
	// 			case <-ctx.Done():
	// 				return
	// 			case ch <- *notification:
	// 				continue
	// 			}
	// 		}
	// 	}
	// }()
	go s.runGarbageCollection(ctx)

	return
}

// newServerHandler wires a realized handler into this server. A standby
// queue's handler gets the server's standby lag; any other claims due jobs.
// Either way its claims series exists from here on, at zero until a claim.
func (s *server) newServerHandler(h handler.Handler, listenerChan chan pgconn.Notification) serverHandler {
	mode := claimModeActive

	var standbyLag time.Duration
	if _, isStandby := s.standbyQueues[h.Queue]; isStandby {
		standbyLag = s.standbyLag
		mode = claimModeStandby
	}

	return serverHandler{
		Handler:    h,
		sem:        semaphore.NewWeighted(int64(h.Concurrency)),
		query:      s.query,
		standbyLag: standbyLag,
		claimed:    s.jobsClaimed.WithLabelValues(h.Queue, mode),
		// listenerConn: listenerConn,
		listenerChan: listenerChan,
		logger:       s.logger.With("queue", h.Queue),
	}
}

// func (s *server) newListenerConn(ctx context.Context) (*pgxpool.Conn, error) {
//	conn, err := s.pool.Acquire(ctx)
//	if err != nil {
//		return nil, err
//	}
//	_, err = conn.Exec(ctx, "SET idle_in_transaction_session_timeout = 0")
//	if err != nil {
//		return nil, err
//	}
//	return conn, nil
//}

// cleanupBatch is how many jobs one statement deletes at most.
const cleanupBatch = 1000

// cleanupTimeoutSQL bounds each batch. It is generous, as a sweep that finds nothing reads the whole
// table: that took 0.3 s for 400,000 jobs.
const cleanupTimeoutSQL = "SET LOCAL statement_timeout = '1min'"

// cleanupSQL deletes a batch of the finished jobs that have been kept for their archival_duration.
//
//   - It leaves a job that somebody has locked, such as another cleaner. A later sweep gets it.
//   - A job that was finished by hand can lack a ran_at. It counts from when it could have run first.
//   - ran_at + archival_duration would fail for all jobs if one of them is to be kept until after the
//     last date that PostgreSQL has.
const cleanupSQL = `
WITH overdue AS MATERIALIZED (
  SELECT job.id
  FROM queue_jobs AS job
  CROSS JOIN LATERAL (
    SELECT coalesce(job.ran_at, greatest(job.run_after, job.created_at)) AS at
  ) AS finished
  WHERE job.status IN ('processed', 'failed')
    AND isfinite(finished.at)
    AND now() - finished.at > job.archival_duration
  LIMIT ?
  FOR UPDATE OF job SKIP LOCKED
)
DELETE FROM queue_jobs USING overdue WHERE queue_jobs.id = overdue.id`

func (s *server) runGarbageCollection(ctx context.Context) {
	for {
		count, err := s.deleteOverdueJobs(ctx)
		if err != nil {
			s.logger.Errorw("error deleting old queue jobs", "error", err)
		} else {
			s.cleanupLastSuccess.SetToCurrentTime()
		}

		if count > 0 {
			s.logger.Debugw("deleted old queue jobs", "count", count)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(s.gcInterval):
			continue
		}
	}
}

// deleteOverdueJobs commits each batch by itself, so that a sweep which fails, or is stopped, keeps
// what it has got done. It returns how much that was.
func (s *server) deleteOverdueJobs(ctx context.Context) (int64, error) {
	var deleted int64

	for {
		var batch int64

		if err := s.query.QueueJob.WithContext(ctx).UnderlyingDB().Transaction(func(tx *gorm.DB) error {
			if err := tx.Exec(cleanupTimeoutSQL).Error; err != nil {
				return err
			}

			result := tx.Exec(cleanupSQL, cleanupBatch)
			batch = result.RowsAffected

			return result.Error
		}); err != nil {
			return deleted, err
		}

		deleted += batch

		if batch < cleanupBatch {
			return deleted, nil
		}
	}
}

type serverHandler struct {
	handler.Handler
	sem   *semaphore.Weighted
	query *dao.Query
	// standbyLag is zero for an active queue. A standby queue claims a job
	// only once its run_after is at least standbyLag in the past.
	standbyLag time.Duration
	claimed    prometheus.Counter
	// listenerConn *pgx.Conn
	listenerChan chan pgconn.Notification
	logger       *zap.SugaredLogger
}

func (h *serverHandler) start(ctx context.Context) {
	checkTicker := time.NewTicker(1)

	for {
		select {
		case <-ctx.Done():
			return
		case notification := <-h.listenerChan:
			if semErr := h.sem.Acquire(ctx, 1); semErr != nil {
				return
			}

			go func() {
				defer h.sem.Release(1)
				_, _, _ = h.handleJob(ctx, h.query.QueueJob.ID.Eq(notification.Payload))
			}()
		case <-checkTicker.C:
			if semErr := h.sem.Acquire(ctx, 1); semErr != nil {
				return
			}

			checkTicker.Reset(h.CheckInterval)

			go func() {
				defer h.sem.Release(1)
				jobID, _, err := h.handleJob(ctx)
				// if a job was found, we should check straight away for another job,
				// otherwise we wait for the check interval
				if err == nil && jobID != "" {
					checkTicker.Reset(1)
				}
			}()
		}
	}
}

func (h *serverHandler) handleJob(
	ctx context.Context,
	conds ...gen.Condition,
) (jobID string, processed bool, err error) {
	err = h.query.Transaction(func(tx *dao.Query) error {
		job, findErr := tx.QueueJob.WithContext(ctx).Where(
			append(
				conds,
				h.query.QueueJob.Queue.Eq(h.Queue),
				h.query.QueueJob.Status.In(
					string(model.QueueJobStatusPending),
					string(model.QueueJobStatusRetry),
				),
				// For an active queue the lag is zero, so this is run_after <= now.
				h.query.QueueJob.RunAfter.Lte(time.Now().Add(-h.standbyLag)),
			)...,
		).Order(
			h.query.QueueJob.Status.Eq(string(model.QueueJobStatusRetry)),
			h.query.QueueJob.Priority,
			h.query.QueueJob.RunAfter,
		).Clauses(clause.Locking{
			Strength: "UPDATE",
			Options:  "SKIP LOCKED",
		}).First()
		if findErr != nil {
			if errors.Is(findErr, gorm.ErrRecordNotFound) {
				return nil
			}

			return findErr
		}

		jobID = job.ID

		h.claimed.Inc()

		var jobErr error

		expired := job.Deadline.Valid && job.Deadline.Time.Before(time.Now())
		if expired {
			jobErr = ErrJobExceededDeadline

			h.logger.Debugw("job deadline is in the past, skipping", "job_id", job.ID)
		} else {
			// check if the job is being retried and increment retry count accordingly
			if job.Status != model.QueueJobStatusPending {
				job.Retries++
			}
			// execute the queue handler of this job
			jobErr = handler.Exec(ctx, h.Handler, *job)
			if handler.ShouldDefer(jobErr) {
				// The claim still holds the row. Keep its identity, priority and
				// retry history, including the attempt counted only in memory.
				q := tx.QueueJob
				updated, err := q.WithContext(ctx).Where(q.ID.Eq(job.ID)).
					UpdateColumn(q.RunAfter, time.Now().Add(5*time.Second))
				if err != nil {
					return err
				}
				if updated.RowsAffected != 1 {
					return errors.New("could not defer the claimed job")
				}

				return nil
			}
		}

		job.RanAt = sql.NullTime{Time: time.Now(), Valid: true}

		if jobErr != nil {
			errorText := queue.StoredError(jobErr.Error())
			h.logger.Errorw("job failed", "error", errorText)

			// A deadline doesn't move, so an expired job would be too late on every later try as well.
			if !expired && job.Retries < job.MaxRetries {
				job.Status = model.QueueJobStatusRetry
				job.RunAfter = queue.CalculateBackoff(job.Retries)
			} else {
				job.Status = model.QueueJobStatusFailed
			}

			job.Error = model.NewNullString(errorText)
		} else {
			job.Status = model.QueueJobStatusProcessed
			processed = true
		}

		_, updateErr := tx.QueueJob.WithContext(ctx).Updates(job)

		return updateErr
	})
	if err != nil {
		h.logger.Error("error handling job", "error", err)
	} else if processed {
		h.logger.Debugw("job processed", "job_id", jobID)
	}

	return
}

var ErrJobExceededDeadline = errors.New("the job did not complete before its deadline")
