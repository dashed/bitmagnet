package processor

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"gorm.io/gorm"
)

// Follow bitmagnet-blocking's lock order. Take associations before parents.
// A writer adding an association must first hold its parent FOR NO KEY UPDATE
// or stronger. A foreign key check alone cannot exclude a concurrent insert.
const lockSaveContents = `SELECT info_hash, concat(id, '=', xmin) AS version FROM public.torrent_contents
    WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash, id FOR UPDATE SKIP LOCKED`

const lockSaveParents = `SELECT info_hash, xmin::text AS version FROM public.torrents
    WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash FOR NO KEY UPDATE SKIP LOCKED`

const lockDeleteHints = `SELECT info_hash, xmin::text AS version FROM public.torrent_hints
    WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash FOR UPDATE SKIP LOCKED`

const lockDeleteParents = `SELECT info_hash, xmin::text AS version FROM public.torrents
    WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash FOR UPDATE SKIP LOCKED`

const lockDeleteSources = `SELECT info_hash, source FROM public.torrents_torrent_sources
    WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash, source FOR UPDATE SKIP LOCKED`

const allSourcesHeld = `SELECT NOT EXISTS (
    SELECT 1 FROM public.torrents_torrent_sources
    WHERE info_hash = ANY($1::bytea[])
    AND (info_hash, source) NOT IN (SELECT * FROM unnest($2::bytea[], $3::text[])))`

var errSaveInputs = errors.New("invalid inputs for a classified write")

type classifiedTargets struct {
	saves, deletes []protocol.ID
}

type saveLock struct {
	parent, hint string
	contents     strings.Builder
}

// writeIfCurrent owns the transaction for the whole classification. A false
// result without an error means some input was gone, busy or changed and all
// work was rolled back. Only a confirmed commit returns true.
//
// Both callbacks must use the supplied transaction for every write, including
// follow-up jobs. Only writeIfCurrent may end the transaction. A busy source
// can still undo the first callback's work before the second callback deletes
// and blocks the named hashes. A commit error leaves the outcome uncertain.
func writeIfCurrent(
	ctx context.Context,
	q *dao.Query,
	targets classifiedTargets,
	read map[protocol.ID]search.InputVersion,
	save func(context.Context, *dao.Query) error,
	deleteHeld func(context.Context, *dao.Query, []protocol.ID) error,
) (committed bool, err error) {
	if q == nil || !q.Available() {
		return false, gorm.ErrInvalidTransaction
	}
	if len(targets.saves) > 0 && save == nil || (len(targets.deletes) > 0) != (deleteHeld != nil) {
		return false, errSaveInputs
	}
	// A save callback must not be able to change which hashes reach deletion.
	targets.deletes = slices.Clone(targets.deletes)
	held := make(map[protocol.ID]*saveLock, len(targets.saves)+len(targets.deletes))
	for _, hashes := range [][]protocol.ID{targets.saves, targets.deletes} {
		for _, id := range hashes {
			if held[id] != nil || read[id].Torrent == "" {
				return false, errSaveInputs
			}
			held[id] = &saveLock{}
		}
	}
	if len(held) == 0 {
		return false, errSaveInputs
	}

	// Bound pool acquisition as well as work in the transaction, as the
	// Rust writer does. An earlier caller deadline always wins.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	db := q.Torrent.UnderlyingDB().Session(&gorm.Session{Context: ctx, NewDB: true, Initialized: true})
	if db.Error != nil {
		return false, db.Error
	}
	if _, nested := db.Statement.ConnPool.(gorm.TxCommitter); nested {
		return false, gorm.ErrInvalidTransaction
	}

	tx := db.Begin(&sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if tx.Error != nil {
		return false, tx.Error
	}
	// GORM's Transaction discards rollback errors. A failed rollback is
	// never evidence that the caller may defer the job without a failure.
	finished := false
	defer func() {
		if !finished {
			if failure := tx.Rollback().Error; failure != nil {
				err = errors.Join(err, failure)
			}
			if canceled := ctx.Err(); canceled != nil && !errors.Is(err, canceled) {
				err = errors.Join(err, canceled)
			}
		}
	}()

	// Rust can release a round and keep a subset. This writer gives
	// everything back if a single member of either group is unavailable.
	deletes := hashValues(targets.deletes)
	for _, group := range []struct {
		hashes     []protocol.ID
		values     [][]byte
		statements []string
		deleting   bool
	}{
		{targets.saves, hashValues(targets.saves), []string{lockSaveContents, lockSaveParents}, false},
		{targets.deletes, deletes, []string{lockSaveContents, lockDeleteHints, lockDeleteParents}, true},
	} {
		if len(group.hashes) == 0 {
			continue
		}
		for _, statement := range group.statements {
			if err := lockSaveRows(ctx, tx, statement, group.values, held); err != nil {
				return false, err
			}
		}
		// A separate READ COMMITTED statement sees arrivals between locks.
		current, err := search.ReadInputVersions(ctx, tx, group.hashes)
		if err != nil {
			return false, err
		}
		for _, id := range group.hashes {
			lock := held[id]
			now, present := current[id]
			if !present || now != read[id] || lock.parent != now.Torrent || lock.contents.String() != now.Contents {
				return false, nil
			}
			if group.deleting && lock.hint != now.Hint {
				return false, nil
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return false, err
	}
	writer := dao.Use(tx)
	if save != nil {
		if err := save(ctx, writer); err != nil {
			return false, err
		}
	}
	if len(deletes) > 0 {
		ok, err := holdDeleteSources(ctx, tx, deletes)
		if err != nil || !ok {
			return false, err
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := deleteHeld(ctx, writer, targets.deletes); err != nil {
			return false, err
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	err = tx.Commit().Error
	finished = true
	return err == nil, err
}

func lockSaveRows(
	ctx context.Context, tx *gorm.DB, statement string, values [][]byte, held map[protocol.ID]*saveLock,
) error {
	rows, err := tx.Statement.ConnPool.QueryContext(ctx, statement, values)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var raw []byte
		var version string
		if err := rows.Scan(&raw, &version); err != nil {
			return err
		}
		if len(raw) != len(protocol.ID{}) || version == "" {
			return errSaveInputs
		}
		lock := held[protocol.ID(raw)]
		if lock == nil {
			return errSaveInputs
		}
		switch statement {
		case lockSaveContents:
			if lock.contents.Len() > 0 {
				lock.contents.WriteByte(' ')
			}
			lock.contents.WriteString(version)
		case lockDeleteHints:
			if lock.hint != "" {
				return errSaveInputs
			}
			lock.hint = version
		case lockSaveParents, lockDeleteParents:
			if lock.parent != "" {
				return errSaveInputs
			}
			lock.parent = version
		default:
			return errSaveInputs
		}
	}
	return rows.Err()
}

func hashValues(hashes []protocol.ID) [][]byte {
	values := make([][]byte, len(hashes))
	for i := range hashes {
		values[i] = hashes[i][:]
	}
	return values
}

// A scrape can already hold a source when we lock its parent. With the
// parent held FOR UPDATE no new source can be added. Check that every
// remaining pair was locked, even if a skipped row has since been released.
func holdDeleteSources(ctx context.Context, tx *gorm.DB, hashes [][]byte) (bool, error) {
	pool := tx.Statement.ConnPool
	rows, err := pool.QueryContext(ctx, lockDeleteSources, hashes)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	var parents [][]byte
	var names []string
	for rows.Next() {
		var raw []byte
		var source string
		if err := rows.Scan(&raw, &source); err != nil {
			return false, err
		}
		if len(raw) != len(protocol.ID{}) {
			return false, errSaveInputs
		}
		parents = append(parents, raw)
		names = append(names, source)
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	var all bool
	if err := pool.QueryRowContext(ctx, allSourcesHeld, hashes, parents, names).Scan(&all); err != nil {
		return false, err
	}
	return all, nil
}
