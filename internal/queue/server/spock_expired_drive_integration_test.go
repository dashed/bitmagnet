//go:build integration

package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/spockdrive"
)

// expiredDrive takes the steps of expired_jobs.spock with the two real workers. A poll is one step,
// so a worker that has stopped at its first request to TMDB goes on at once.
type expiredDrive struct {
	*bothDrive
	// How often a worker has begun with each job. A worker that only settles a job doesn't stop.
	runs map[string]int
}

func (d *expiredDrive) reset() error {
	d.runs = map[string]int{}

	return d.bothDrive.reset()
}

func (d *expiredDrive) step(action string, args []json.RawMessage) error {
	action = strings.TrimPrefix(action, "State::")

	if action == "polls" {
		var (
			worker string
			works  bool
		)

		if err := spockdrive.Args(args, &worker, &works); err != nil {
			return err
		}

		return d.polls(worker, works)
	}

	var job string
	if err := spockdrive.Args(args, &job); err != nil {
		return err
	}

	switch action {
	case stepEnqueue:
		if err := d.torrentArrives(job); err != nil {
			return err
		}

		if err := d.enqueue(job, 0, true); err != nil {
			return err
		}

		return d.exec("UPDATE queue_jobs SET deadline = ? WHERE id = ?", time.Now().Add(time.Hour), job)
	case "expires":
		return d.exec("UPDATE queue_jobs SET deadline = ? WHERE id = ?", time.Now().Add(-time.Second), job)
	case "pause_ends":
		return d.exec("UPDATE queue_jobs SET run_after = ? WHERE id = ?", time.Now().Add(-time.Second), job)
	default:
		return fmt.Errorf("unknown action %q", action)
	}
}

func (d *expiredDrive) polls(worker string, works bool) error {
	var err error

	switch worker {
	case "Go":
		err = d.goPolls(works)
	case "Rust":
		err = d.rustPolls(works)
	default:
		err = fmt.Errorf("unknown worker %q", worker)
	}

	if err != nil {
		return err
	}

	// The first pause is 16 seconds. It must not end while a slow machine takes the next steps.
	now := time.Now()

	return d.exec("UPDATE queue_jobs SET run_after = ? WHERE run_after > ?", now.Add(time.Hour), now)
}

func (d *expiredDrive) goPolls(works bool) error {
	if err := d.goSide.poll(); err != nil || d.goSide.held == "" {
		return err
	}

	d.runs[d.goSide.held]++

	return d.goSide.finish(works)
}

func (d *expiredDrive) rustPolls(works bool) error {
	if err := d.rustAnswers("poll"); err != nil || !d.rust.held {
		return err
	}

	job, _, err := d.rustHolds()
	if err != nil {
		return err
	}

	d.runs[job]++

	return d.rustFinishes(works)
}

// state reads all of it back from PostgreSQL, but for how often a job has run.
func (d *expiredDrive) state() (map[string]any, error) {
	var jobs []model.QueueJob
	if err := d.db.Order("id").Find(&jobs).Error; err != nil {
		return nil, err
	}

	if locked, err := d.locked(); err != nil {
		return nil, err
	} else if len(locked) > 0 {
		return nil, fmt.Errorf("the jobs %q are still locked after a poll", locked)
	}

	now := time.Now()
	status, retries, runs := [][2]any{}, [][2]any{}, [][2]any{}
	pausing, expired := []string{}, []string{}

	for _, job := range jobs {
		name, waiting, err := driveStatus(job.Status)
		if err != nil {
			return nil, err
		}

		if !job.Deadline.Valid {
			return nil, errors.New("job " + job.ID + " has lost its deadline")
		}

		status = append(status, [2]any{job.ID, name})
		retries = append(retries, [2]any{job.ID, job.Retries})
		runs = append(runs, [2]any{job.ID, d.runs[job.ID]})

		if waiting && job.RunAfter.After(now) {
			pausing = append(pausing, job.ID)
		}

		if job.Deadline.Time.Before(now) {
			expired = append(expired, job.ID)
		}
	}

	return map[string]any{
		"status":  status,
		"retries": retries,
		"pausing": pausing,
		"expired": expired,
		"runs":    runs,
	}, nil
}
