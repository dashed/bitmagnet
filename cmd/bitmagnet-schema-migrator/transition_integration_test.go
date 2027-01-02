//go:build integration

package main

import (
	"bytes"
	"database/sql"
	"net/url"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/schemamigrator"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

// These tests run the built program on a real PostgreSQL: there, back, and again, with rows in the
// tables. A schema or a row that is not what it was before fails them.

func TestTransitionThereAndBack(t *testing.T) {
	m := newTransition(t)
	schemaBefore, rowsBefore := m.schema(), m.rows()

	m.succeeds("up")
	require.Equal(t, schemamigrator.UpVersion, m.head())
	require.Equal(t, rowsBefore, m.rows())
	schemaAfter := m.schema()
	require.NotEqual(t, schemaBefore, schemaAfter)

	// A second run has nothing to do.
	m.succeeds("up")
	require.Equal(t, schemaAfter, m.schema())

	m.succeeds("down")
	require.Equal(t, schemamigrator.DownVersion, m.head())
	require.Equal(t, rowsBefore, m.rows())
	require.Equal(t, schemaBefore, m.schema())

	m.succeeds("up")
	require.Equal(t, schemaAfter, m.schema())
	require.Equal(t, rowsBefore, m.rows())
}

// A migration that changes an index CONCURRENTLY has no transaction around it, so a program that
// ends in the middle leaves it half done. The next run has to finish it.
func TestTransitionInterrupted(t *testing.T) {
	direct := newTransition(t)
	schemaDown := direct.schema()
	direct.succeeds("up")
	schemaUp := direct.schema()

	for _, index := range []struct {
		migration   int64
		table, name string
	}{
		{41, "queue_jobs", "queue_jobs_queue_payload_idx"},
		{42, "torrent_contents", "torrent_contents_episodes_idx"},
	} {
		for _, signal := range []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL} {
			t.Run(strconv.FormatInt(index.migration, 10)+"_"+signal.String(), func(t *testing.T) {
				m := newTransition(t)
				rows := m.rows()

				m.interrupts("up", index.table, index.name, signal)
				require.Equal(t, index.migration-1, m.head())
				m.succeeds("up")
				require.Equal(t, schemaUp, m.schema())
				require.Equal(t, rows, m.rows())

				m.interrupts("down", index.table, index.name, signal)
				require.Equal(t, index.migration, m.head())
				m.succeeds("down")
				require.Equal(t, schemaDown, m.schema())
				require.Equal(t, rows, m.rows())
			})
		}
	}
}

type transition struct {
	t       *testing.T
	program string
	dsn     string
	db      *sql.DB
}

// newTransition builds the program and a database at DownVersion with some rows.
func newTransition(t *testing.T) *transition {
	t.Helper()

	m := transitionAt(t, schemamigrator.DownVersion)
	_, err := m.db.Exec(`
		INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at)
		SELECT decode(lpad(to_hex(n), 40, '0'), 'hex'), 'torrent ' || n, n, false, 'no_info', now(), now()
		FROM generate_series(1, 200) AS n;

		INSERT INTO torrent_contents (info_hash, content_type, episodes, created_at, updated_at)
		SELECT info_hash, 'tv_show',
			jsonb_build_object((size % 9)::text, jsonb_build_object(size::text, '{}'::jsonb)), now(), now()
		FROM torrents;

		INSERT INTO queue_jobs (fingerprint, queue, status, payload, run_after, archival_duration, created_at)
		SELECT 'job ' || size, 'process_torrent', status,
			jsonb_build_object('InfoHashes', jsonb_build_array(encode(info_hash, 'hex'))),
			now(), interval '7 days', now()
		FROM torrents, unnest(enum_range(NULL::queue_job_status)) AS status
		WHERE status <> 'retry';`)
	require.NoError(t, err)

	return m
}

// transitionAt builds the command and an empty database at the given migration.
func transitionAt(t *testing.T, version int64) *transition {
	t.Helper()

	program := filepath.Join(t.TempDir(), "bitmagnet-schema-migrator")
	output, err := exec.Command("go", "build", "-o", program, ".").CombinedOutput()
	require.NoError(t, err, "%s", output)

	dsn := databasetest.NewAt(t, "transition", version)
	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// A killed program can't tell PostgreSQL to stop. This makes PostgreSQL look.
	config, err := url.Parse(dsn)
	require.NoError(t, err)

	query := config.Query()
	query.Set("client_connection_check_interval", "200")
	query.Set("application_name", "transition_test")
	config.RawQuery = query.Encode()

	return &transition{t: t, program: program, dsn: config.String(), db: db}
}

func (m *transition) command(direction string) (*exec.Cmd, *bytes.Buffer) {
	version := schemamigrator.UpVersion
	if direction == "down" {
		version = schemamigrator.DownVersion
	}

	var output bytes.Buffer

	command := exec.Command(m.program, "migrate", direction, "--version", strconv.FormatInt(version, 10))
	command.Env = []string{"POSTGRES_DSN=" + m.dsn}
	command.Stdout, command.Stderr = &output, &output

	return command, &output
}

func (m *transition) succeeds(direction string) {
	m.t.Helper()

	command, output := m.command(direction)
	require.NoError(m.t, command.Run(), "%s", output)
}

// interrupts starts the program, and stops it while it waits for an open transaction that has written
// the table. Meanwhile others can still write it.
func (m *transition) interrupts(direction, table, index string, signal syscall.Signal) {
	m.t.Helper()

	writer, err := m.db.Begin()
	require.NoError(m.t, err)

	defer func() { _ = writer.Rollback() }()

	// This takes the lock of a writer, and no row.
	_, err = writer.Exec("UPDATE " + table + " SET created_at = created_at WHERE false")
	require.NoError(m.t, err)

	command, output := m.command(direction)
	require.NoError(m.t, command.Start())

	waits := func() bool {
		return m.number(`SELECT count(*) FROM pg_stat_activity
			WHERE application_name = 'transition_test' AND datname = current_database()
				AND wait_event_type = 'Lock' AND query LIKE '%INDEX CONCURRENTLY%' || $1 || '%'`, index) == 1
	}
	if !waitFor(waits) {
		_ = command.Process.Kill()
		_ = command.Wait()

		m.t.Fatalf("%s never waited for %s: %s", direction, table, output)
	}

	_, err = m.db.Exec("SET lock_timeout = '2s'; UPDATE " + table + " SET created_at = created_at")
	require.NoError(m.t, err)

	require.NoError(m.t, command.Process.Signal(signal))
	require.Error(m.t, command.Wait())

	ended := func() bool {
		return m.number(`SELECT count(*) FROM pg_stat_activity
			WHERE application_name = 'transition_test' AND datname = current_database()`) == 0
	}
	require.True(m.t, waitFor(ended), "its session goes on without it")

	require.EqualValues(m.t, 1, m.number(
		"SELECT count(*) FROM pg_index WHERE indexrelid = to_regclass($1) AND NOT indisvalid", index,
	), "it was interrupted, so the index is there and invalid")
}

func waitFor(condition func() bool) bool {
	for range 200 {
		if condition() {
			return true
		}

		time.Sleep(50 * time.Millisecond)
	}

	return false
}

func (m *transition) number(query string, args ...any) int64 {
	m.t.Helper()

	var number int64
	require.NoError(m.t, m.db.QueryRow(query, args...).Scan(&number))

	return number
}

// head is the version that the readers of a deployment compare with theirs.
func (m *transition) head() int64 {
	m.t.Helper()

	return m.number(`SELECT max(version_id) FROM (
			SELECT DISTINCT ON (version_id) version_id, is_applied FROM goose_db_version ORDER BY version_id, id DESC
		) AS latest WHERE is_applied`)
}

func (m *transition) strings(query string) []string {
	m.t.Helper()

	rows, err := m.db.Query(query)
	require.NoError(m.t, err)

	defer func() { _ = rows.Close() }()

	var found []string

	for rows.Next() {
		var text string
		require.NoError(m.t, rows.Scan(&text))
		found = append(found, text)
	}

	require.NoError(m.t, rows.Err())
	require.NotEmpty(m.t, found)

	return found
}

// schema describes everything in the schema public that a program can notice, in a fixed order.
func (m *transition) schema() []string {
	m.t.Helper()

	return m.strings(`SELECT object FROM (
		SELECT pg_get_functiondef(oid) || ' rights ' || coalesce(proacl::text, 'default') AS object
		FROM pg_proc WHERE pronamespace = 'public'::regnamespace AND prokind IN ('f', 'p')
		UNION ALL
		SELECT pg_get_indexdef(indexrelid) || ' valid ' || indisvalid || ' ready ' || indisready
		FROM pg_index JOIN pg_class ON pg_class.oid = indrelid WHERE relnamespace = 'public'::regnamespace
		UNION ALL
		SELECT concat_ws(' ', relkind, relname, attnum, attname, format_type(atttypid, atttypmod), attnotnull,
			pg_get_expr(adbin, adrelid), relacl, attacl,
			(SELECT array_agg(opt ORDER BY opt) FROM unnest(attoptions) AS opt WHERE opt NOT LIKE 'pg_attver=%'),
			CASE WHEN relkind IN ('v', 'm') THEN pg_get_viewdef(pg_class.oid) END)
		FROM pg_class
		JOIN pg_attribute ON attrelid = pg_class.oid AND attnum > 0 AND NOT attisdropped
		LEFT JOIN pg_attrdef ON adrelid = attrelid AND adnum = attnum
		WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'v', 'm', 'p')
		UNION ALL
		SELECT conrelid::regclass || ' ' || conname || ' ' || pg_get_constraintdef(oid)
		FROM pg_constraint WHERE connamespace = 'public'::regnamespace
		UNION ALL
		SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE NOT tgisinternal
		UNION ALL
		SELECT enumtypid::regtype || ' ' || enumsortorder || ' ' || enumlabel FROM pg_enum
		) AS objects ORDER BY object COLLATE "C"`)
}

// rows sums up the rows of each table that has any, but not goose's own. A migration may add an empty
// table, and schema notices one that comes or goes.
func (m *transition) rows() []string {
	m.t.Helper()

	tables := m.strings(`SELECT tablename::text FROM pg_tables
		WHERE schemaname = 'public' AND tablename <> 'goose_db_version' ORDER BY 1`)
	sums := make([]string, 0, len(tables))

	for _, table := range tables {
		sum := m.strings(
			`SELECT ' ' || count(*) || ' ' || coalesce(md5(string_agg(r::text, E'\n' ORDER BY r::text)), '')
			FROM public."` + table + `" AS r`)[0]
		if sum != " 0 " {
			sums = append(sums, table+sum)
		}
	}

	return sums
}
