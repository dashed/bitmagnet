package blocking

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"slices"
	"sync"

	"github.com/bitmagnet-io/bitmagnet/internal/bloom"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
)

// DeleteHeld finishes an already locked classification in the caller's transaction.
// It runs after every other row change. There must be no more row locks to take
// after the advisory lock on the filter.
type DeleteHeld func(context.Context, *sql.Tx, []protocol.ID) error

// WithClassifiedDeletion keeps this manager's cache coherent with the outcome
// of a classified batch. The caller starts its transaction inside write, and
// calls the supplied deletion once with the hashes it still holds. An earlier
// refusal rolls back the batch and returns false. Never queue a deletion here.
// Another transaction, even a later flush, cannot use this one's row locks.
func WithClassifiedDeletion(m Manager, write func(DeleteHeld) (bool, error)) (bool, error) {
	local, ok := m.(*manager)
	if !ok || local == nil || write == nil {
		return false, errors.New("classified deletion needs a blocking manager and a writer")
	}
	// A flush takes this mutex before opening a transaction. Keep that order.
	local.mutex.Lock()
	defer local.mutex.Unlock()

	var (
		staged *bloom.StableBloomFilter
		hashes []protocol.ID
	)
	confirmed := false
	defer func() {
		// A missing commit reply tells us nothing about the database.
		if staged != nil && !confirmed {
			local.filter = nil
		}
	}()
	committed, err := write(func(ctx context.Context, tx *sql.Tx, held []protocol.ID) error {
		if tx == nil || len(held) == 0 || hashes != nil {
			return errors.New("expected one nonempty classified deletion")
		}
		hashes = slices.Clone(held)
		filter, err := deleteHeld(ctx, tx, hashes)
		if err != nil {
			return err
		}
		staged = filter

		return nil
	})
	if err != nil || !committed {
		return false, err
	}
	if staged == nil {
		return false, errors.New("classified batch committed without its deletion")
	}

	local.filter = staged
	for _, hash := range hashes {
		delete(local.buffer, hash)
	}
	// Do not restart the timer for unrelated work in the buffer.
	confirmed = true

	return true, nil
}

// Match bitmagnet-blocking. An existing session limit takes precedence.
const classifiedLimits = `SELECT pg_catalog.set_config(l.name, l.value, true) FROM (VALUES
    ('lock_timeout', '5s'), ('statement_timeout', '10s'),
    ('idle_in_transaction_session_timeout', '10s')) AS l(name, value)
    WHERE pg_catalog.current_setting(l.name) = '0'`

func deleteHeld(ctx context.Context, tx *sql.Tx, hashes []protocol.ID) (*bloom.StableBloomFilter, error) {
	values := make([][]byte, len(hashes))
	for i, id := range hashes {
		values[i] = id.Bytes()
	}
	if _, err := tx.ExecContext(ctx, classifiedLimits); err != nil {
		return nil, err
	}
	result, err := tx.ExecContext(ctx, "DELETE FROM public.torrents WHERE info_hash = ANY($1::bytea[])", values)
	if err != nil {
		return nil, err
	}
	if err := requireChanges(result, len(hashes)); err != nil {
		return nil, err
	}

	if _, err = tx.ExecContext(ctx, blockedTorrentsBloomFilterLockSQL); err != nil {
		return nil, err
	}
	// This statement needs a snapshot taken after any earlier holder commits.
	filter, oid, previous, err := classifiedFilter(ctx, tx)
	if err != nil {
		return nil, err
	}
	for _, hash := range hashes {
		filter.Add(hash[:])
	}
	data, err := filter.GobEncode()
	if err != nil {
		return nil, err
	}
	if err := writeChangedPages(ctx, tx, oid, previous, data); err != nil {
		return nil, err
	}

	return filter, nil
}

func requireChanges(result sql.Result, expected int) error {
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(expected) {
		return errors.New("incomplete classified deletion")
	}

	return nil
}

// Keep the existing object and its grants. No row and a row with no object
// both start with an empty filter. A damaged object is never replaced.
func classifiedFilter(ctx context.Context, tx *sql.Tx) (*bloom.StableBloomFilter, int64, []byte, error) {
	shape, err := defaultFilterShape()
	if err != nil {
		return nil, 0, nil, err
	}
	var (
		oid      sql.NullInt64
		previous []byte
	)
	err = tx.QueryRowContext(ctx, `SELECT nullif(oid,0::oid)::bigint,
        pg_catalog.lo_get(nullif(oid,0::oid),0,$2::integer)
        FROM public.bloom_filters WHERE key=$1`, blockedTorrentsBloomFilterKey, shape.length+1).Scan(&oid, &previous)
	exists := !errors.Is(err, sql.ErrNoRows)
	if exists && err != nil {
		return nil, 0, nil, err
	}
	if oid.Valid {
		if !shape.accepts(previous) {
			return nil, 0, nil, errors.New("unexpected stored block filter format")
		}
		var filter bloom.StableBloomFilter
		if err := filter.Scan(previous); err != nil {
			return nil, 0, nil, err
		}

		return &filter, oid.Int64, previous, nil
	}
	var created int64
	if err := tx.QueryRowContext(ctx, "SELECT pg_catalog.lo_create(0::oid)::bigint").Scan(&created); err != nil {
		return nil, 0, nil, err
	}
	statement := `INSERT INTO public.bloom_filters (key,oid,created_at,updated_at)
        VALUES ($1,$2::oid,now(),now())`
	if exists {
		statement = `UPDATE public.bloom_filters SET oid=$2::oid,updated_at=now()
            WHERE key=$1 AND nullif(oid,0::oid) IS NULL`
	}
	result, err := tx.ExecContext(ctx, statement, blockedTorrentsBloomFilterKey, created)
	if err != nil {
		return nil, 0, nil, err
	}
	if err := requireChanges(result, 1); err != nil {
		return nil, 0, nil, err
	}

	return bloom.NewDefaultStableBloomFilter(), created, nil, nil
}

// Ask the same codec that writes the filter for the fixed header fields.
// Never let lengths from storage size allocations in the decoder. Only the
// cached indexes may differ, and each must still refer to a cell.
type filterShape struct {
	length        int
	cells         uint64
	indexesEnd    int
	before, after []byte
}

var defaultFilterShape = sync.OnceValues(func() (filterShape, error) {
	filter := bloom.NewDefaultStableBloomFilter()
	data, err := filter.GobEncode()
	if err != nil {
		return filterShape{}, err
	}

	// BoomFilters stores three uint64 settings, a byte and a uint64 count,
	// the cached indexes, then two bytes and two uint64 bucket settings.
	const (
		before         = 3*8 + 1 + 8
		bucketSettings = 2 + 2*8
	)
	end := before + 8*int(filter.K())

	return filterShape{
		length:     len(data),
		indexesEnd: end,
		cells:      uint64(filter.Cells()),
		before:     slices.Clone(data[:before]),
		after:      slices.Clone(data[end : end+bucketSettings]),
	}, nil
})

func (s filterShape) accepts(data []byte) bool {
	if len(data) != s.length || !bytes.HasPrefix(data, s.before) {
		return false
	}
	end := s.indexesEnd
	if !bytes.HasPrefix(data[end:], s.after) {
		return false
	}
	for i := len(s.before); i < end; i += 8 {
		if binary.BigEndian.Uint64(data[i:]) >= s.cells {
			return false
		}
	}

	return true
}

func writeChangedPages(ctx context.Context, tx *sql.Tx, oid int64, old, data []byte) error {
	const page = 2048
	var (
		zero    [page]byte
		offsets []int64
		parts   [][]byte
	)
	for pos := 0; pos < len(data); pos += page {
		end := min(pos+page, len(data))
		part := data[pos:end]
		// A new object's unwritten pages are zero. Write its last page to
		// establish the full length even when that page is empty.
		if old == nil {
			if end != len(data) && bytes.Equal(part, zero[:]) {
				continue
			}
		} else if bytes.Equal(part, old[pos:end]) {
			continue
		}
		offsets = append(offsets, int64(pos))
		parts = append(parts, part)
	}
	if len(parts) == 0 {
		return nil
	}
	result, err := tx.ExecContext(ctx, `SELECT pg_catalog.lo_put($1::oid,p.pos,p.bytes)
        FROM unnest($2::bigint[],$3::bytea[]) AS p(pos,bytes)`, oid, offsets, parts)
	if err != nil {
		return err
	}

	return requireChanges(result, len(parts))
}
