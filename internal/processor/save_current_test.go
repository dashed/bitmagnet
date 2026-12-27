package processor

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// The actual pgx driver accepts [][]byte for PostgreSQL bytea[]. Let the
// driver double check the same arguments on all three queries.
type saveArrays struct{}

func (saveArrays) ConvertValue(v any) (driver.Value, error) {
	if hashes, ok := v.([][]byte); ok {
		return bytes.Join(hashes, nil), nil
	}
	return driver.DefaultParameterConverter.ConvertValue(v)
}

func TestClassifiedSavePreservesTransactionFailures(t *testing.T) {
	t.Parallel()

	busy := errors.New("lock lookup failed")
	failure := errors.New("save failed")
	abort := errors.New("rollback failed")
	commit := errors.New("commit uncertain")
	cases := []struct {
		name        string
		missing     bool
		otherParent bool
		otherMatch  bool
		attempt     bool
		lockErr     error
		writeErr    error
		endErr      error
	}{
		{name: "accepted", attempt: true},
		{name: "commit", endErr: commit, attempt: true},
		{name: "contested", missing: true},
		{name: "contested_rollback", missing: true, endErr: abort},
		{name: "write", writeErr: failure, attempt: true},
		{name: "write_rollback", writeErr: failure, endErr: abort, attempt: true},
		{name: "query", lockErr: busy},
		{name: "different_parent", otherParent: true},
		{name: "different_match", otherMatch: true},
	}
	for _, probe := range cases {
		t.Run(probe.name, func(t *testing.T) {
			t.Parallel()

			conn, mock, err := sqlmock.New(sqlmock.ValueConverterOption(saveArrays{}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			db, err := gorm.Open(postgres.New(postgres.Config{Conn: conn}), &gorm.Config{})
			require.NoError(t, err)

			id := protocol.ID{1}
			const version = "42"
			var expected string
			if probe.otherMatch {
				expected = "story=23"
			}
			read := map[protocol.ID]search.InputVersion{id: {Torrent: version, Contents: expected}}
			mock.ExpectBegin()
			rows := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"info_hash", "version"}) }
			first := mock.ExpectQuery(regexp.QuoteMeta(lockSaveContents)).WithArgs(id.Bytes())
			if probe.lockErr != nil {
				first.WillReturnError(probe.lockErr)
			} else {
				matches := rows()
				if probe.otherMatch {
					matches.AddRow(id.Bytes(), "story=24")
				}
				first.WillReturnRows(matches).RowsWillBeClosed()
				parents := rows()
				if probe.otherParent {
					parents.AddRow(id.Bytes(), "43")
				} else if !probe.missing {
					parents.AddRow(id.Bytes(), version)
				}
				mock.ExpectQuery(regexp.QuoteMeta(lockSaveParents)).WithArgs(id.Bytes()).
					WillReturnRows(parents).RowsWillBeClosed()
				current := sqlmock.NewRows([]string{"info_hash", "torrent", "hint", "contents"}).
					AddRow(id.Bytes(), version, "", expected)
				mock.ExpectQuery(`^SELECT t\.info_hash, t\.xmin::text`).WithArgs(id.Bytes()).
					WillReturnRows(current).RowsWillBeClosed()
			}
			if probe.attempt && probe.writeErr == nil {
				mock.ExpectCommit().WillReturnError(probe.endErr)
			} else {
				mock.ExpectRollback().WillReturnError(probe.endErr)
			}

			calls := 0
			ok, err := writeIfCurrent(context.Background(), dao.Use(db), classifiedTargets{saves: []protocol.ID{id}}, read, func(context.Context, *dao.Query) error {
				calls++
				return probe.writeErr
			}, nil)
			require.NoError(t, mock.ExpectationsWereMet())
			if probe.attempt {
				require.Equal(t, 1, calls)
			} else {
				require.Zero(t, calls)
			}
			require.Equal(t, probe.attempt && probe.writeErr == nil && probe.endErr == nil, ok)
			if probe.lockErr == nil && probe.writeErr == nil && probe.endErr == nil {
				require.NoError(t, err)
			}
			for _, cause := range []error{probe.lockErr, probe.writeErr, probe.endErr} {
				if cause != nil {
					require.ErrorIs(t, err, cause, "a failure was lost")
				}
			}
		})
	}
}

func TestClassifiedSaveRejectsIncompleteEvidence(t *testing.T) {
	t.Parallel()
	conn, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: conn}), &gorm.Config{})
	require.NoError(t, err)

	q := dao.Use(db)
	write := func(context.Context, *dao.Query) error { return errors.New("unexpected save") }
	id := protocol.ID{1}
	read := map[protocol.ID]search.InputVersion{id: {Torrent: "1"}}
	for _, hashes := range [][]protocol.ID{nil, {id, id}, {id, {2}}} {
		ok, err := writeIfCurrent(context.Background(), q, classifiedTargets{saves: hashes}, read, write, nil)
		require.ErrorIs(t, err, errSaveInputs)
		require.False(t, ok)
	}

	drop := func(context.Context, *dao.Query, []protocol.ID) error { return errors.New("unexpected deletion") }
	for _, targets := range []classifiedTargets{
		{saves: []protocol.ID{id}, deletes: []protocol.ID{id}},
		{deletes: []protocol.ID{id, id}},
		{deletes: []protocol.ID{{2}}},
		{saves: []protocol.ID{id}},
	} {
		ok, err := writeIfCurrent(context.Background(), q, targets, read, write, drop)
		require.ErrorIs(t, err, errSaveInputs)
		require.False(t, ok)
	}
	for _, targets := range []classifiedTargets{{saves: []protocol.ID{id}}, {deletes: []protocol.ID{id}}} {
		ok, err := writeIfCurrent(context.Background(), q, targets, read, nil, nil)
		require.ErrorIs(t, err, errSaveInputs)
		require.False(t, ok)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ok, err := writeIfCurrent(ctx, q, classifiedTargets{saves: []protocol.ID{id}}, read, write, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ok)
	require.NoError(t, mock.ExpectationsWereMet())
}
