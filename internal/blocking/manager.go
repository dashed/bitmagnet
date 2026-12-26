package blocking

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/bloom"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Manager interface {
	Filter(ctx context.Context, hashes []protocol.ID) ([]protocol.ID, error)
	Block(ctx context.Context, hashes []protocol.ID, flush bool) error
	Flush(ctx context.Context) error
}

type manager struct {
	mutex         sync.Mutex
	pool          *pgxpool.Pool
	buffer        map[protocol.ID]struct{}
	filter        *bloom.StableBloomFilter
	maxBufferSize int
	lastFlushedAt time.Time
	maxFlushWait  time.Duration
	maxFlushTime  time.Duration
}

func (m *manager) Filter(ctx context.Context, hashes []protocol.ID) ([]protocol.ID, error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if m.filter == nil || m.shouldFlush() {
		if flushErr := m.flush(ctx); flushErr != nil {
			return nil, flushErr
		}
	}

	filtered := make([]protocol.ID, 0, len(hashes))

	for _, hash := range hashes {
		if _, ok := m.buffer[hash]; ok {
			continue
		}

		if m.filter.Test(hash[:]) {
			continue
		}

		filtered = append(filtered, hash)
	}

	return filtered, nil
}

func (m *manager) Block(ctx context.Context, hashes []protocol.ID, flush bool) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	added := make([]protocol.ID, 0, len(hashes))

	for _, hash := range hashes {
		if _, ok := m.buffer[hash]; !ok {
			m.buffer[hash] = struct{}{}
			added = append(added, hash)
		}
	}

	if flush || m.shouldFlush() {
		if flushErr := m.flush(ctx); flushErr != nil {
			// Whoever wants it done now is told that it failed, so a later flush must not do it. Hashes
			// that can wait stay, and so do those that were here before.
			if flush {
				for _, hash := range added {
					delete(m.buffer, hash)
				}
			}

			return flushErr
		}
	}

	return nil
}

func (m *manager) Flush(ctx context.Context) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if len(m.buffer) == 0 {
		return nil
	}

	return m.flush(ctx)
}

const blockedTorrentsBloomFilterKey = "blocked_torrents"

// blockedTorrentsBloomFilterLockSQL serializes the read-modify-write of the
// shared filter across processes, including the Rust blocking manager, which
// takes the same lock. Without it, concurrent flushes each start from the same
// filter and the last commit drops the other flushes' hashes. An advisory lock
// needs no privilege beyond the writers' existing column grants.
const blockedTorrentsBloomFilterLockSQL = "SELECT pg_catalog.pg_advisory_xact_lock(" +
	"pg_catalog.hashtextextended('bloom_filters:blocked_torrents', 0))"

// If the network goes silent in a flush, PostgreSQL isn't told that the client has gone. Its session would keep the
// lock above, and each later flush would wait for it in vain. Between two statements of a flush there is only
// computing, so a session that waits this long for the next one has lost its client. It is for this transaction alone:
// others of the pool stay open for minutes without a statement, such as those of the queue.
const flushSessionLimitSQL = "SET LOCAL idle_in_transaction_session_timeout = '30s'"

// flush runs while the manager is locked, so everybody who filters waits for it. It ends at maxFlushTime, also if there
// is no connection for it or the database doesn't answer. If the answer to the commit is missing, nobody knows whether
// it was saved. The hashes that can wait stay in the buffer then, and to add one twice does no harm.
//
// The buffer has exactly the hashes that are not known to be saved. If it is empty, nothing is written. The filter is
// read all the same, because others add to it.
func (m *manager) flush(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, m.maxFlushTime)
	defer cancel()

	hashes := slices.Collect(maps.Keys(m.buffer))

	accessMode := pgx.ReadWrite
	if len(hashes) == 0 {
		accessMode = pgx.ReadOnly
	}

	tx, err := m.pool.BeginTx(ctx, pgx.TxOptions{
		AccessMode: accessMode,
	})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	defer func() {
		_ = tx.Rollback(ctx)
	}()

	_, err = tx.Exec(ctx, flushSessionLimitSQL)
	if err != nil {
		return fmt.Errorf("failed to limit the session: %w", err)
	}

	var bf *bloom.StableBloomFilter

	if len(hashes) == 0 {
		bf, _, err = readFilter(ctx, tx)
	} else {
		bf, err = deleteAndBlock(ctx, tx, hashes)
	}

	if err != nil {
		return err
	}

	now := time.Now()

	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	m.buffer = make(map[protocol.ID]struct{})
	m.filter = bf
	m.lastFlushedAt = now

	return nil
}

// savedFilter says where the filter is saved.
type savedFilter struct {
	hasRow bool
	oid    uint32 // 0 if there is no large object yet
}

// readFilter returns an empty filter if none is saved. All of it is from one moment: PostgreSQL reads an object that is
// open for reading as it was when it was opened.
func readFilter(ctx context.Context, tx pgx.Tx) (*bloom.StableBloomFilter, savedFilter, error) {
	bf := bloom.NewDefaultStableBloomFilter()

	var oid sql.NullInt32

	err := tx.QueryRow(ctx, "SELECT oid FROM bloom_filters WHERE key = $1", blockedTorrentsBloomFilterKey).Scan(&oid)
	if errors.Is(err, pgx.ErrNoRows) {
		return bf, savedFilter{}, nil
	}

	if err != nil {
		return nil, savedFilter{}, fmt.Errorf("failed to get bloom filter object ID: %w", err)
	}

	saved := savedFilter{hasRow: true, oid: uint32(oid.Int32)}
	if saved.oid == 0 {
		return bf, saved, nil
	}

	lobs := tx.LargeObjects()

	obj, err := lobs.Open(ctx, saved.oid, pgx.LargeObjectModeRead)
	if err != nil {
		return nil, savedFilter{}, fmt.Errorf("failed to open large object for reading: %w", err)
	}

	_, err = bf.ReadFrom(obj)
	obj.Close()

	if err != nil {
		return nil, savedFilter{}, fmt.Errorf("failed to read current bloom filter: %w", err)
	}

	return bf, saved, nil
}

func deleteAndBlock(ctx context.Context, tx pgx.Tx, hashes []protocol.ID) (*bloom.StableBloomFilter, error) {
	_, err := tx.Exec(ctx, "DELETE FROM torrents WHERE info_hash = any($1)", hashes)
	if err != nil {
		return nil, fmt.Errorf("failed to delete from torrents table: %w", err)
	}

	_, err = tx.Exec(ctx, blockedTorrentsBloomFilterLockSQL)
	if err != nil {
		return nil, fmt.Errorf("failed to lock bloom filter: %w", err)
	}

	bf, saved, err := readFilter(ctx, tx)
	if err != nil {
		return nil, err
	}

	for _, hash := range hashes {
		bf.Add(hash[:])
	}

	lobs := tx.LargeObjects()

	oid := saved.oid
	if oid == 0 {
		// Create a new Large Object.
		// We pass 0, so the DB can pick an available oid for us.
		oid, err = lobs.Create(ctx, 0)
		if err != nil {
			return nil, fmt.Errorf("failed to create large object: %w", err)
		}
	}

	obj, err := lobs.Open(ctx, oid, pgx.LargeObjectModeWrite)
	if err != nil {
		return nil, fmt.Errorf("failed to open large object for writing: %w", err)
	}

	_, err = bf.WriteTo(obj)
	if err != nil {
		return nil, fmt.Errorf("failed to write to large object: %w", err)
	}

	now := time.Now()
	if !saved.hasRow {
		_, err = tx.Exec(ctx,
			"INSERT INTO bloom_filters (key, oid, created_at, updated_at) VALUES ($1, $2, $3, $4)",
			blockedTorrentsBloomFilterKey, oid, now, now)
		if err != nil {
			return nil, fmt.Errorf("failed to save new bloom filter record: %w", err)
		}
	} else if saved.oid == 0 {
		_, err = tx.Exec(ctx,
			"UPDATE bloom_filters SET oid = $1, updated_at = $2 WHERE key = $3",
			oid, now, blockedTorrentsBloomFilterKey)
		if err != nil {
			return nil, fmt.Errorf("failed to update bloom filter record: %w", err)
		}
	}

	return bf, nil
}

func (m *manager) shouldFlush() bool {
	return len(m.buffer) >= m.maxBufferSize || time.Since(m.lastFlushedAt) >= m.maxFlushWait
}
