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
	"gorm.io/gorm"
)

// sameTorrentDrive takes the steps of same_torrent.spock with the two real workers. Every job is
// for one torrent, and each worker stops between its read of the torrent and its write.
type sameTorrentDrive struct {
	*bothDrive
}

// The one torrent, named like a job so that torrentArrives can add it.
const sameTorrent = "same"

// sameTorrentKinds are the content types that a hint gives the torrent, and their names in the
// spec. The classifier asks TMDB for both.
var sameTorrentKinds = map[string]string{"Movie": "movie", "Show": "tv_show"}

func (d *sameTorrentDrive) reset() error {
	if err := d.bothDrive.reset(); err != nil {
		return err
	}

	if err := d.torrentArrives(sameTorrent); err != nil {
		return err
	}

	return d.hint(d.db, "Movie")
}

func (d *sameTorrentDrive) step(action string, args []json.RawMessage) error {
	action = strings.TrimPrefix(action, "State::")

	if action == "import" {
		var job, kind string
		if err := spockdrive.Args(args, &job, &kind); err != nil {
			return err
		}

		return d.importHint(job, kind)
	}

	var worker string
	if err := spockdrive.Args(args, &worker); err != nil {
		return err
	}

	switch action + " " + worker {
	case "reads Go":
		return d.goSide.poll()
	case "reads Rust":
		return d.rustAnswers("poll")
	case "writes Go", "writes Rust":
		before, err := d.associations()
		if err != nil {
			return err
		}
		if worker == "Go" {
			return d.goWrites(before)
		}

		return d.rustWrites(before)
	default:
		return fmt.Errorf("unknown step %q of %q", action, worker)
	}
}

// No other writer runs during this step. Even an update that leaves the
// kind alone gives an association a different xmin.
func (d *sameTorrentDrive) associations() (string, error) {
	var versions string
	err := d.db.Raw(
		`SELECT coalesce(jsonb_object_agg(id, xmin::text), '{}'::jsonb)::text
         FROM torrent_contents WHERE info_hash = decode(?, 'hex')`,
		bothInfoHash(sameTorrent),
	).Scan(&versions).Error

	return versions, err
}

func (d *sameTorrentDrive) noWrite(before string) error {
	after, err := d.associations()
	if err != nil {
		return err
	}
	if before != after {
		return errors.New("a changed job wrote an association before giving way")
	}

	return nil
}

// goWrites lets Go finish. A changed input leaves the original job waiting.
// Check the committed parent before advancing to the next eligible poll.
func (d *sameTorrentDrive) goWrites(before string) error {
	id, started := d.goSide.held, time.Now()
	if err := d.goSide.finish(true); err != nil {
		return err
	}

	var job model.QueueJob
	if err := d.db.Where("id = ?", id).First(&job).Error; err != nil {
		return err
	}
	if job.Status == model.QueueJobStatusProcessed {
		return nil
	}
	if job.Status != model.QueueJobStatusPending || job.Fingerprint != id || !job.RunAfter.After(started) ||
		job.Retries != 0 || job.RanAt.Valid || job.Error.Valid {
		return fmt.Errorf("job %q was neither processed nor postponed intact", id)
	}

	if err := d.noWrite(before); err != nil {
		return err
	}

	advanced := d.db.Exec(
		"UPDATE queue_jobs SET run_after = ? WHERE id = ? AND run_after = ?",
		time.Now().Add(-time.Second), id, job.RunAfter,
	)
	if advanced.Error != nil {
		return advanced.Error
	}
	if advanced.RowsAffected != 1 {
		return fmt.Errorf("could not advance job %q", id)
	}

	return nil
}

// rustWrites lets the Rust worker end its job. If the torrent was written since the worker read it,
// the worker splits the job: it settles it, and queues a new one for the torrent.
func (d *sameTorrentDrive) rustWrites(before string) error {
	reply, err := d.rust.ask("finish up")
	if err != nil {
		return err
	}

	switch reply.Outcome {
	case "processed":
		return nil
	case "split":
		if err := d.noWrite(before); err != nil {
			return err
		}

		return d.runsAgain(reply.Job)
	default:
		return fmt.Errorf("unexpected outcome %q: %s", reply.Outcome, reply.Error)
	}
}

// runsAgain gives the job that replaces a split one its name and its place: for the spec, the same
// job runs again.
func (d *sameTorrentDrive) runsAgain(job string) error {
	var again []string
	if err := d.db.Raw("SELECT id FROM queue_jobs WHERE id <> fingerprint").Scan(&again).Error; err != nil {
		return err
	}

	return d.db.Transaction(func(tx *gorm.DB) error {
		deleted := tx.Exec("DELETE FROM queue_jobs WHERE id = ? AND status = 'processed'", job)
		if deleted.Error != nil {
			return deleted.Error
		}

		if len(again) != 1 || deleted.RowsAffected != 1 {
			return fmt.Errorf("job %q left the jobs %q", job, again)
		}

		return tx.Exec(
			"UPDATE queue_jobs SET id = ?, fingerprint = ?, run_after = ? WHERE id = ?",
			job, job, time.Now().Add(-time.Second), again[0],
		).Error
	})
}

// importHint does what the importer does for a torrent that exists: the hint and the job commit
// together.
func (d *sameTorrentDrive) importHint(job, kind string) error {
	payload, err := d.goSide.work.Payload(bothInfoHash(sameTorrent))
	if err != nil {
		return err
	}

	now := time.Now()

	return d.db.Transaction(func(tx *gorm.DB) error {
		if err := d.hint(tx, kind); err != nil {
			return err
		}

		return tx.Exec(
			`INSERT INTO queue_jobs
			 (id, fingerprint, queue, status, payload, max_retries, run_after, archival_duration, created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			job, job, driveQueue, model.QueueJobStatusPending, payload, driveMaxRetries,
			now.Add(-time.Second), model.Duration(7*24*time.Hour), now,
		).Error
	})
}

func (*sameTorrentDrive) hint(tx *gorm.DB, kind string) error {
	contentType, ok := sameTorrentKinds[kind]
	if !ok {
		return fmt.Errorf("unknown kind %q", kind)
	}

	now := time.Now()

	return tx.Exec(
		`INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at)
		 VALUES (decode(?, 'hex'), ?, ?, ?)
		 ON CONFLICT (info_hash) DO UPDATE SET content_type = excluded.content_type,
		                                       updated_at = excluded.updated_at`,
		bothInfoHash(sameTorrent), contentType, now, now,
	).Error
}

// state reads all of it back from PostgreSQL, but for which worker has which claim. What a worker
// has read is its own, so `read` and `saw` are left for spock to infer.
func (d *sameTorrentDrive) state() (map[string]any, error) {
	var jobs []model.QueueJob
	if err := d.db.Order("id").Find(&jobs).Error; err != nil {
		return nil, err
	}

	waiting, done := []string{}, []string{}

	for _, job := range jobs {
		switch job.Status {
		case model.QueueJobStatusPending:
			waiting = append(waiting, job.ID)
		case model.QueueJobStatusProcessed:
			done = append(done, job.ID)
		default:
			return nil, fmt.Errorf("job %s is %s: %s", job.ID, job.Status, job.Error.String)
		}
	}

	claimed := [][2]any{}

	locked, err := d.locked()
	if err != nil {
		return nil, err
	}

	for _, job := range locked {
		if job == d.goSide.held {
			claimed = append(claimed, [2]any{"Go", job})
		} else {
			claimed = append(claimed, [2]any{"Rust", job})
		}
	}

	if d.rust.held != (len(locked) > 0 && (d.goSide.held == "" || len(locked) == 2)) {
		return nil, errors.New("a worker works on a job that it has not locked")
	}

	kinds, err := d.kinds("torrent_hints")
	if err != nil {
		return nil, err
	}

	rows, err := d.kinds("torrent_contents")
	if err != nil {
		return nil, err
	}

	return map[string]any{
		"kind":    kinds[0],
		"rows":    rows,
		"waiting": waiting,
		"done":    done,
		"claimed": claimed,
	}, nil
}

func (d *sameTorrentDrive) kinds(table string) ([]string, error) {
	var contentTypes []string
	if err := d.db.Raw(
		"SELECT content_type FROM "+table+" WHERE info_hash = decode(?, 'hex') ORDER BY 1",
		bothInfoHash(sameTorrent),
	).Scan(&contentTypes).Error; err != nil {
		return nil, err
	}

	kinds := []string{}

	for _, contentType := range contentTypes {
		for kind, name := range sameTorrentKinds {
			if name == contentType {
				kinds = append(kinds, kind)
			}
		}
	}

	if len(kinds) != len(contentTypes) || table == "torrent_hints" && len(kinds) != 1 {
		return nil, fmt.Errorf("%s has content types %q", table, contentTypes)
	}

	return kinds, nil
}
