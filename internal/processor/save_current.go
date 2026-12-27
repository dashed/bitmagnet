package processor

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"gorm.io/gorm"
)

// Follow bitmagnet-blocking's Hold::Save. Take associations before parents.
// A writer adding an association must first hold its parent FOR NO KEY UPDATE
// or stronger. A foreign key check alone cannot exclude a concurrent insert.
const lockSaveContents = `SELECT info_hash, concat(id, '=', xmin) AS version FROM public.torrent_contents
    WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash, id FOR UPDATE SKIP LOCKED`

const lockSaveParents = `SELECT info_hash, xmin::text AS version FROM public.torrents
    WHERE info_hash = ANY($1::bytea[]) ORDER BY info_hash FOR NO KEY UPDATE SKIP LOCKED`

var errSaveInputs = errors.New("invalid inputs for a classified save")

type saveLock struct {
	parent   string
	contents strings.Builder
}

// saveIfCurrent runs write once for the whole set or declines it. Only a
// confirmed commit returns true. A false result without an error means the
// inputs were gone, busy or changed and the transaction was rolled back.
// The callback must use this transaction for all writes, save only the named
// torrents and leave commit to this function. Deletions require stronger locks.
func saveIfCurrent(
	ctx context.Context,
	q *dao.Query,
	hashes []protocol.ID,
	read map[protocol.ID]search.InputVersion,
	write func(*dao.Query) error,
) (committed bool, err error) {
	if q == nil || !q.Available() {
		return false, gorm.ErrInvalidTransaction
	}
	if len(hashes) == 0 || write == nil {
		return false, errSaveInputs
	}

	held := make(map[protocol.ID]*saveLock, len(hashes))
	values := make([][]byte, len(hashes))
	for i, id := range hashes {
		if held[id] != nil || read[id].Torrent == "" {
			return false, errSaveInputs
		}
		held[id] = &saveLock{}
		values[i] = id.Bytes()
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

	for _, statement := range []string{lockSaveContents, lockSaveParents} {
		if err := lockSaveRows(ctx, tx, statement, values, held); err != nil {
			return false, err
		}
	}
	// This must be a new statement. A row can have arrived between locks.
	current, err := search.ReadInputVersions(ctx, tx, hashes)
	if err != nil {
		return false, err
	}
	for id, lock := range held {
		now, present := current[id]
		if !present || now != read[id] || lock.parent != now.Torrent || lock.contents.String() != now.Contents {
			return false, nil
		}
	}

	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := write(dao.Use(tx)); err != nil {
		return false, err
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
		if statement == lockSaveContents {
			if lock.contents.Len() > 0 {
				lock.contents.WriteByte(' ')
			}
			lock.contents.WriteString(version)
		} else {
			if lock.parent != "" {
				return errSaveInputs
			}
			lock.parent = version
		}
	}
	return rows.Err()
}
