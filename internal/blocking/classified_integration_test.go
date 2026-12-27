//go:build integration

package blocking

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/bloom"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

// Observe the deletion, audit and object independently of the in-memory cache.
type classifiedState struct {
	live, deleted int
	oid           int64
	digest        string
	objects       int
}

func observeClassified(ctx context.Context, t *testing.T, pool *pgxpool.Pool) classifiedState {
	t.Helper()
	var v classifiedState
	err := pool.QueryRow(ctx, `
        SELECT (SELECT count(*) FROM torrents),(SELECT count(*) FROM deleted_torrents),
          coalesce((SELECT oid::bigint FROM bloom_filters WHERE key='blocked_torrents'),0),
          coalesce((SELECT encode(sha256(lo_get(oid)),'hex') FROM bloom_filters
                    WHERE key='blocked_torrents'),''),
          (SELECT count(*) FROM pg_largeobject_metadata)`).Scan(&v.live, &v.deleted, &v.oid, &v.digest, &v.objects)
	require.NoError(t, err)

	return v
}

type classificationDB struct {
	m    *manager
	pool *pgxpool.Pool
	db   *sql.DB
}

func newClassificationDB(t *testing.T) classificationDB {
	t.Helper()
	pool := newTestPool(t)
	db := stdlib.OpenDBFromPool(pool)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	return classificationDB{m: newTestManager(pool), pool: pool, db: db}
}

func (d classificationDB) apply(t *testing.T, after func(*sql.Tx) error, hashes ...protocol.ID) (bool, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	before := observeClassified(ctx, t, d.pool)

	return WithClassifiedDeletion(d.m, func(remove DeleteHeld) (bool, error) {
		tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return false, err
		}
		defer func() { _ = tx.Rollback() }()
		if err := remove(ctx, tx, hashes); err != nil {
			return false, err
		}
		require.Equal(t, before, observeClassified(ctx, t, d.pool), "the classified write escaped its transaction")
		if after != nil {
			return false, after(tx)
		}
		err = tx.Commit()

		return err == nil, err
	})
}

func TestClassifiedDeletionCommitsWithTheFilter(t *testing.T) {
	d := newClassificationDB(t)
	ctx := context.Background()
	first, later, buffered, kept := testHash(11), testHash(12), testHash(13), testHash(14)
	all := []protocol.ID{first, later, buffered, kept}
	seedTorrents(t, d.pool, all...)
	requireAllowed(t, d.m, all, all)
	require.NoError(t, d.m.Block(ctx, []protocol.ID{buffered}, false))
	timer := d.m.lastFlushedAt
	before := observeClassified(ctx, t, d.pool)
	ok, err := d.apply(t, nil, first)
	require.NoError(t, err)
	require.True(t, ok)
	state := observeClassified(ctx, t, d.pool)
	require.Equal(t, 3, state.live)
	require.Equal(t, 1, state.deleted)
	require.Positive(t, state.oid)
	require.NotEmpty(t, state.digest)
	require.Equal(t, before.objects+1, state.objects)
	// Header, at most five additions and the last page. Decrements
	// of an empty filter do not need to allocate any other pages.
	var pages int
	require.NoError(t, d.pool.QueryRow(ctx, "SELECT count(*) FROM pg_largeobject WHERE loid=$1::oid", state.oid).Scan(&pages))
	require.Positive(t, pages)
	require.LessOrEqual(t, pages, 7, "an empty page was written")
	require.Equal(t, timer, d.m.lastFlushedAt)
	require.Len(t, d.m.buffer, 1)
	requireAllowed(t, d.m, all, []protocol.ID{later, kept})
	requireAllowed(t, newTestManager(d.pool), all, []protocol.ID{later, buffered, kept})
	require.Equal(t, state, observeClassified(ctx, t, d.pool))

	// A different manager updates the same object. The next classified
	// save must not use a stale cached filter to overwrite its addition.
	external := testHash(15)
	require.NoError(t, newTestManager(d.pool).Block(ctx, []protocol.ID{external}, true))
	ok, err = d.apply(t, nil, later)
	require.NoError(t, err)
	require.True(t, ok)
	second := observeClassified(ctx, t, d.pool)
	require.Equal(t, 2, second.live)
	require.Equal(t, 2, second.deleted)
	require.Equal(t, state.oid, second.oid)
	require.Equal(t, state.objects, second.objects)
	require.NotEqual(t, state.digest, second.digest)
	all = append(all, external)
	requireAllowed(t, d.m, all, []protocol.ID{kept})
	requireAllowed(t, newTestManager(d.pool), all, []protocol.ID{buffered, kept})
	require.NoError(t, d.m.Flush(ctx))
	require.Equal(t, []protocol.ID{kept}, torrentsIn(t, d.pool))
	requireAllowed(t, newTestManager(d.pool), all, []protocol.ID{kept})
}

func TestClassifiedDeletionDoesNotOutliveItsBatch(t *testing.T) {
	d := newClassificationDB(t)
	ctx := context.Background()
	target, other := testHash(21), testHash(22)
	ids := []protocol.ID{target, other}
	seedTorrents(t, d.pool, ids...)
	_, err := d.pool.Exec(ctx, `INSERT INTO bloom_filters (key,created_at,updated_at)
        VALUES ('blocked_torrents',now(),now());
        CREATE FUNCTION refuse_classified() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'rejected at commit'; END; $$;
        CREATE CONSTRAINT TRIGGER refuse_classified AFTER DELETE ON torrents
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_classified()`)
	require.NoError(t, err)
	requireAllowed(t, d.m, ids, ids)
	before := observeClassified(ctx, t, d.pool)
	ok, err := d.apply(t, nil, target)
	require.ErrorContains(t, err, "rejected at commit")
	require.False(t, ok)
	require.Empty(t, d.m.buffer)
	require.Equal(t, before, observeClassified(ctx, t, d.pool))
	_, err = d.pool.Exec(ctx, `DROP TRIGGER refuse_classified ON torrents;
        UPDATE torrents SET name='replacement'`)
	require.NoError(t, err)
	require.NoError(t, d.m.Flush(ctx))
	require.Equal(t, ids, torrentsIn(t, d.pool))
	requireAllowed(t, d.m, ids, ids)
	requireAllowed(t, newTestManager(d.pool), ids, ids)
	require.Equal(t, before, observeClassified(ctx, t, d.pool))

	ok, err = d.apply(t, nil, target, target)
	require.ErrorContains(t, err, "incomplete classified deletion")
	require.False(t, ok)
	require.Equal(t, before, observeClassified(ctx, t, d.pool))
	// The test knows the transaction committed. Hide the receipt from the
	// cache owner to exercise its uncertain outcome.
	lost := errors.New("test hid commit reply")
	ok, err = d.apply(t, func(tx *sql.Tx) error {
		require.NoError(t, tx.Commit())
		return lost
	}, target)
	require.ErrorIs(t, err, lost)
	require.False(t, ok)
	require.Empty(t, d.m.buffer)
	requireAllowed(t, d.m, ids, []protocol.ID{other})
	after := observeClassified(ctx, t, d.pool)
	require.Equal(t, 1, after.live)
	require.Equal(t, 1, after.deleted)
	require.Equal(t, before.objects+1, after.objects)
	require.Positive(t, after.oid)

	// The lost reply may not trigger a later delete of a replacement.
	seedTorrents(t, d.pool, target)
	require.NoError(t, d.m.Flush(ctx))
	require.Equal(t, ids, torrentsIn(t, d.pool))
	require.Equal(t, after.digest, observeClassified(ctx, t, d.pool).digest)
}

func TestClassifiedDeletionRejectsADamagedObject(t *testing.T) {
	d := newClassificationDB(t)
	ctx := context.Background()
	target := testHash(31)
	seedTorrents(t, d.pool, target)
	_, err := d.pool.Exec(ctx, `INSERT INTO bloom_filters (key,oid,created_at,updated_at)
        VALUES ('blocked_torrents',lo_from_bytea(0,'removed'),now(),now())`)
	require.NoError(t, err)
	before := observeClassified(ctx, t, d.pool)
	ok, err := d.apply(t, nil, target)
	require.ErrorContains(t, err, "unexpected stored block filter format")
	require.False(t, ok)
	require.Empty(t, d.m.buffer)
	require.Equal(t, before, observeClassified(ctx, t, d.pool))
	require.Equal(t, []protocol.ID{target}, torrentsIn(t, d.pool))
}

// The stored lengths and settings cannot determine how much memory the
// decoder allocates. The five cached indexes, however, vary with every add.
func TestClassifiedDeletionChecksTheStoredShape(t *testing.T) {
	shape, err := defaultFilterShape()
	require.NoError(t, err)
	filter := bloom.NewDefaultStableBloomFilter()
	hash := testHash(38)
	filter.Add(hash[:])
	data, err := filter.GobEncode()
	require.NoError(t, err)
	require.Len(t, data, 25_000_091)
	require.True(t, shape.accepts(data))
	require.False(t, shape.accepts(data[:len(data)-1]))
	require.False(t, shape.accepts(append(data, 0)))
	for i := range 91 {
		if i >= 33 && i < 73 {
			continue
		}
		data[i] ^= 1
		require.False(t, shape.accepts(data), "accepted a change in fixed byte %d", i)
		data[i] ^= 1
	}
	for pos := 33; pos < 73; pos += 8 {
		binary.BigEndian.PutUint64(data[pos:], 100_000_000)
		require.False(t, shape.accepts(data), "accepted index outside the filter at byte %d", pos)
		binary.BigEndian.PutUint64(data[pos:], 99_999_999)
		require.True(t, shape.accepts(data))
	}
}
