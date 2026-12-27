//go:build integration

package main

import (
	"context"
	"database/sql"
	"net/url"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/schemamigrator"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

// Each of these migrations either commits with its history row or leaves
// both alone. The real command must resume from each of the resulting heads.
// A queue producer keeps its old prepared statement through all three stops.
func TestTransitionResumes(t *testing.T) {
	m := transitionAt(t, 43)
	// Each observation starts a fresh session after the command exits.
	m.db.SetMaxIdleConns(0)
	_, err := m.db.Exec(`INSERT INTO deleted_torrents(info_hash, deleted_at) VALUES
		(decode(repeat('11',20),'hex'), '2020-01-01 00:00Z'),
		(decode(repeat('22',20),'hex'), '2020-01-02 00:00Z')`)
	require.NoError(t, err)
	check := m.observer()
	check(43)

	// The lock of an audit writer conflicts with the creation of the trigger in 44.
	before, data := m.schema(), m.rows()
	writer, err := m.db.Begin()
	require.NoError(t, err)
	defer func() { _ = writer.Rollback() }()
	_, err = writer.Exec("UPDATE deleted_torrents SET deleted_at = deleted_at WHERE false")
	require.NoError(t, err)
	m.refusedAt("00044_deletions_pruned_up_to.sql", "55P03")
	require.NoError(t, writer.Rollback())
	check(43)
	require.Equal(t, before, m.schema())
	require.Equal(t, data, m.rows())

	// Migration 45 replaces the function. Its DROP needs this view gone.
	_, err = m.db.Exec("CREATE VIEW old_enqueue AS " + enqueueSQL + ") AS added")
	require.NoError(t, err)
	m.refusedAt("00045_ensure_process_torrent_jobs_beside_a_claim.sql", "2BP01")
	check(44)
	m.checkMarker()
	_, err = m.db.Exec("DROP VIEW old_enqueue")
	require.NoError(t, err)

	// Migration 46 creates the table before the function. A name collision
	// must roll the table back too, leaving the completed 45 usable.
	_, err = m.db.Exec(`CREATE FUNCTION public.queue_job_note_queue(text,text)
		RETURNS text LANGUAGE sql AS 'SELECT $1'`)
	require.NoError(t, err)
	m.refusedAt("00046_queue_job_starts.sql", "42723")
	check(45)
	require.Zero(t, m.number("SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relname = 'queue_job_starts'"))
	_, err = m.db.Exec("DROP FUNCTION public.queue_job_note_queue(text,text)")
	require.NoError(t, err)

	m.succeeds("up")
	check(schemamigrator.UpVersion)
	m.checkMarker()
	require.EqualValues(t, 1, m.number(`SELECT count(*) FROM pg_class
		WHERE oid='public.queue_job_starts'::regclass AND relpersistence='u'`), "start notes are unlogged")

	// On the newest migration even the history rows and function identity stay put.
	after, final := m.schema(), m.rows()
	history := m.strings("SELECT g::text FROM goose_db_version g ORDER BY id")
	proc := "SELECT oid FROM pg_proc WHERE pronamespace = 'public'::regnamespace AND proname = 'ensure_process_torrent_jobs'"
	original := m.number(proc)
	m.succeeds("up")
	check(schemamigrator.UpVersion)
	require.Equal(t, history, m.strings("SELECT g::text FROM goose_db_version g ORDER BY id"))
	require.Equal(t, original, m.number(proc))
	require.Equal(t, after, m.schema())
	require.Equal(t, final, m.rows())
}

func (m *transition) refusedAt(file, state string) {
	m.t.Helper()
	cmd, out := m.command("up")
	config, err := url.Parse(m.dsn)
	require.NoError(m.t, err)
	query := config.Query()
	query.Set("lock_timeout", "1500ms")
	config.RawQuery = query.Encode()
	cmd.Env = []string{"POSTGRES_DSN=" + config.String()}
	var failure *exec.ExitError
	require.ErrorAs(m.t, cmd.Run(), &failure)
	require.Equal(m.t, 1, failure.ExitCode())
	require.Contains(m.t, out.String(), file+": failed to run SQL migration")
	require.Contains(m.t, out.String(), "SQLSTATE "+state)
}

func (m *transition) checkMarker() {
	m.t.Helper()
	initial := "SELECT count(*) FROM deleted_torrents_pruned WHERE one_row AND up_to = '2020-01-01 00:00Z'"
	require.EqualValues(m.t, 1, m.number(initial), "oldest remaining audit sets the bound")
	tx, err := m.db.Begin()
	require.NoError(m.t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.Exec("DELETE FROM deleted_torrents WHERE info_hash = decode(repeat('22',20),'hex')")
	require.NoError(m.t, err)
	var advanced bool
	require.NoError(m.t, tx.QueryRow("SELECT up_to = '2020-01-02 00:00Z' FROM deleted_torrents_pruned").Scan(&advanced))
	require.True(m.t, advanced, "the bound follows pruning")
	require.NoError(m.t, tx.Rollback())
	require.EqualValues(m.t, 1, m.number(initial), "pruning rolled back")
}

const enqueueSQL = `SELECT public.ensure_process_torrent_jobs(
	ARRAY['{"InfoHashes":["3333333333333333333333333333333333333333"]}'],
	ARRAY['2020-01-01 00:00Z'::timestamptz], ARRAY[7], ARRAY[2], '2020-01-01 00:00Z'::timestamptz`

// The observer compares data on a fresh connection after every command, and
// replays the producer's five-argument statement on the same connection.
// Only the producer login has the importer's limited rights.
func (m *transition) observer() func(int64) {
	t := m.t
	t.Helper()
	audits := m.strings("SELECT d::text FROM deleted_torrents d ORDER BY info_hash")
	db, err := sql.Open("pgx", databasetest.Roles(t, m.dsn, "api_import.sql"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.ExecContext(ctx, "PREPARE old_call AS "+enqueueSQL+")")
	require.NoError(t, err)
	var added int
	require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE old_call").Scan(&added))
	require.Equal(t, 1, added)
	original := m.strings("SELECT j::text FROM queue_jobs j ORDER BY id")
	require.Len(t, original, 1)

	return func(head int64) {
		t.Helper()
		require.Equal(t, head, m.head())
		require.Equal(t, audits, m.strings("SELECT d::text FROM deleted_torrents d ORDER BY info_hash"))
		history := m.strings("SELECT version_id::text FROM goose_db_version WHERE is_applied ORDER BY id")
		require.Len(t, history, int(head)+1)
		for i, v := range history {
			require.Equal(t, strconv.Itoa(i), v)
		}
		require.Equal(t, head+1, m.number("SELECT count(*) FROM goose_db_version"))
		require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE old_call").Scan(&added))
		require.Zero(t, added, "the old call still sees the pending job")
		m.besideClaim(head)
		require.Equal(t, original, m.strings("SELECT j::text FROM queue_jobs j ORDER BY id"), "the original job remains and the copy rolled back")
	}
}

// Probe the new argument on another connection. Hold the job like a consumer.
func (m *transition) besideClaim(head int64) {
	t := m.t
	t.Helper()
	tx, err := m.db.Begin()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	var fingerprint string
	require.NoError(t, tx.QueryRow(`SELECT fingerprint FROM queue_jobs WHERE status='pending'
		AND priority=7 AND retries=0 AND max_retries=2 AND payload =
		'{"InfoHashes":["3333333333333333333333333333333333333333"]}'::jsonb FOR UPDATE`).Scan(&fingerprint))
	var added int
	err = tx.QueryRow(enqueueSQL+", claimed_fingerprint => $1::text)", fingerprint).Scan(&added)
	if head < 45 {
		var refused *pgconn.PgError
		require.ErrorAs(t, err, &refused)
		require.Equal(t, "42883", refused.Code)
		return
	}
	require.NoError(t, err)
	require.Equal(t, 1, added, "a new request beside the claimed job")
	var active int
	require.NoError(t, tx.QueryRow("SELECT count(DISTINCT fingerprint) FROM queue_jobs WHERE status='pending'").Scan(&active))
	require.Equal(t, 2, active)
}
