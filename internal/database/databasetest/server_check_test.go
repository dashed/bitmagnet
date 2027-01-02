package databasetest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCheckServerSnapshotAcceptsStockPostgres(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		snapshot ServerSnapshot
		want     string
	}{
		{
			name: "ci_postgres_16_alpine",
			snapshot: ServerSnapshot{
				ServerVersion:       "16.6",
				VersionBanner:       "PostgreSQL 16.6 on x86_64-pc-linux-musl, compiled by gcc (Alpine 14.2.0) 14.2.0, 64-bit",
				AvailableExtensions: []string{"btree_gin", "pg_trgm"},
			},
			want: "PostgreSQL 16.6 (PostgreSQL 16.6 on x86_64-pc-linux-musl, compiled by gcc (Alpine 14.2.0) 14.2.0, 64-bit)",
		},
		{
			name: "nix_postgresql_16_with_stock_attoptions",
			snapshot: ServerSnapshot{
				ServerVersion:       "16.4",
				VersionBanner:       "PostgreSQL 16.4 on x86_64-pc-linux-gnu, compiled by gcc (GCC) 13.3.0, 64-bit",
				AvailableExtensions: []string{"btree_gin", "pg_trgm"},
				ColumnOptions: []ColumnOption{
					{Table: "torrents", Column: "name", Option: "n_distinct=-0.5"},
					{Table: "torrent_contents", Column: "title", Option: "n_distinct_inherited=100"},
				},
			},
			want: "PostgreSQL 16.4 (PostgreSQL 16.4 on x86_64-pc-linux-gnu, compiled by gcc (GCC) 13.3.0, 64-bit)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			provenance, err := CheckServerSnapshot(tc.snapshot)
			require.NoError(t, err)
			require.Equal(t, tc.want, provenance.String())
		})
	}
}

func TestCheckServerSnapshotRejectsNonStockEmbeddedPostgres(t *testing.T) {
	t.Parallel()

	provenance, err := CheckServerSnapshot(ServerSnapshot{
		ServerVersion:       "16.16",
		VersionBanner:       "PostgreSQL 16.16 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
		AvailableExtensions: []string{"btree_gin", "pg_trgm"},
		ColumnOptions: []ColumnOption{
			{Table: "torrents", Column: "name", Option: "pg_attver=304646400"},
			{Table: "torrents", Column: "info_hash", Option: "pg_attver=304646400"},
			{Table: "torrents", Column: "info_hash", Option: "pg_attver=304646400"},
			{Table: "queue_jobs", Column: "payload", Option: "pg_attver=304646400"},
		},
	})
	require.Equal(t, "16.16", provenance.ServerVersion)

	var nonStock *NonStockServerError
	require.ErrorAs(t, err, &nonStock)
	require.Empty(t, nonStock.MissingExtensions)
	require.Equal(t, []ColumnOption{
		{Table: "queue_jobs", Column: "payload", Option: "pg_attver=304646400"},
		{Table: "torrents", Column: "info_hash", Option: "pg_attver=304646400"},
		{Table: "torrents", Column: "name", Option: "pg_attver=304646400"},
	}, nonStock.NonStockColumnOptions)
	require.ErrorContains(t, err, NonStockAttVerOption)
	require.ErrorContains(t, err, "@embedded-postgres/linux-x64")
	require.ErrorContains(t, err, "postgresql_16")
}

func TestCheckServerSnapshotRejectsUnknownColumnOption(t *testing.T) {
	t.Parallel()

	_, err := CheckServerSnapshot(ServerSnapshot{
		ServerVersion:       "16.6",
		VersionBanner:       "PostgreSQL 16.6 (custom fork)",
		AvailableExtensions: []string{"btree_gin", "pg_trgm"},
		ColumnOptions: []ColumnOption{
			{Table: "torrents", Column: "size", Option: "custom_fork_option=42"},
		},
	})

	var nonStock *NonStockServerError
	require.ErrorAs(t, err, &nonStock)
	require.Len(t, nonStock.NonStockColumnOptions, 1)
	require.Equal(t, "custom_fork_option", nonStock.NonStockColumnOptions[0].Key())
	require.NotContains(t, err.Error(), "@embedded-postgres")
}

func TestCheckServerSnapshotRejectsMissingExtensions(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		available []string
		options   []ColumnOption
		missing   []string
	}{
		{
			name:      "missing_btree_gin",
			available: []string{"pg_trgm"},
			missing:   []string{"btree_gin"},
		},
		{
			name:      "missing_pg_trgm",
			available: []string{"btree_gin"},
			missing:   []string{"pg_trgm"},
		},
		{
			name:      "missing_both",
			available: nil,
			missing:   []string{"btree_gin", "pg_trgm"},
		},
		{
			name:      "missing_extension_and_non_stock_option",
			available: []string{"pg_trgm"},
			options:   []ColumnOption{{Table: "torrents", Column: "info_hash", Option: "pg_attver=12345"}},
			missing:   []string{"btree_gin"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := CheckServerSnapshot(ServerSnapshot{
				ServerVersion:       "16.6",
				VersionBanner:       "PostgreSQL 16.6",
				AvailableExtensions: tc.available,
				ColumnOptions:       tc.options,
			})

			var nonStock *NonStockServerError
			require.ErrorAs(t, err, &nonStock)
			require.Equal(t, tc.missing, nonStock.MissingExtensions)
			require.Len(t, nonStock.NonStockColumnOptions, len(tc.options))
		})
	}
}

func TestCheckSchemaDumpAcceptsStockDump(t *testing.T) {
	t.Parallel()

	stockDump := `
-- PostgreSQL database dump
-- Dumped from database version 16.6
-- Note: pg_attver is never emitted by stock PostgreSQL: ALTER COLUMN x SET (pg_attver=1);
CREATE TABLE public.torrents (
    info_hash bytea NOT NULL,
    name text NOT NULL
);
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET DEFAULT '';
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET NOT NULL;
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET STORAGE EXTENDED;
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET (n_distinct=-0.5, n_distinct_inherited=100);
`
	findings, err := CheckSchemaDump(stockDump)
	require.NoError(t, err)
	require.Empty(t, findings)
}

func TestCheckSchemaDumpRejectsNonStockOptions(t *testing.T) {
	t.Parallel()

	embeddedDump := strings.Join([]string{
		"-- PostgreSQL database dump",
		"CREATE TABLE public.torrents (info_hash bytea NOT NULL, name text NOT NULL);",
		"ALTER TABLE ONLY public.torrents ALTER COLUMN info_hash SET (pg_attver=304646400);",
		"ALTER TABLE ONLY public.torrents",
		`    ALTER COLUMN "name" SET (n_distinct=-0.1, pg_attver=304646400);`,
		"alter table public.queue_jobs alter column payload set (PG_ATTVER=999, custom_opt=1);",
	}, "\n")

	findings, err := CheckSchemaDump(embeddedDump)

	var dumpErr *NonStockSchemaDumpError
	require.ErrorAs(t, err, &dumpErr)
	require.Len(t, findings, 4)
	require.Equal(t, []SchemaDumpFinding{
		{
			Line:   3,
			Option: "pg_attver",
			Text:   "ALTER TABLE ONLY public.torrents ALTER COLUMN info_hash SET (pg_attver=304646400);",
		},
		{
			Line:   5,
			Option: "pg_attver",
			Text:   `ALTER COLUMN "name" SET (n_distinct=-0.1, pg_attver=304646400);`,
		},
		{
			Line:   6,
			Option: "pg_attver",
			Text:   "alter table public.queue_jobs alter column payload set (PG_ATTVER=999, custom_opt=1);",
		},
		{
			Line:   6,
			Option: "custom_opt",
			Text:   "alter table public.queue_jobs alter column payload set (PG_ATTVER=999, custom_opt=1);",
		},
	}, findings)
	require.ErrorContains(t, err, NonStockAttVerOption)
	require.ErrorContains(t, err, "@embedded-postgres/linux-x64")
}

func TestCheckServerQueriesDatabase(t *testing.T) {
	t.Parallel()

	t.Run("accepts_stock_server_over_sql_db", func(t *testing.T) {
		t.Parallel()

		db := sql.OpenDB(stubServerConnector{
			snapshot: ServerSnapshot{
				ServerVersion:       "16.6",
				VersionBanner:       "PostgreSQL 16.6 on x86_64-pc-linux-musl",
				AvailableExtensions: []string{"btree_gin", "pg_trgm"},
			},
		})
		t.Cleanup(func() { _ = db.Close() })

		provenance, err := CheckServer(context.Background(), db)
		require.NoError(t, err)
		require.Equal(t, "16.6", provenance.ServerVersion)
		require.Equal(t, "PostgreSQL 16.6 (PostgreSQL 16.6 on x86_64-pc-linux-musl)", provenance.String())
	})

	t.Run("rejects_embedded_postgres_over_sql_db", func(t *testing.T) {
		t.Parallel()

		db := sql.OpenDB(stubServerConnector{
			snapshot: ServerSnapshot{
				ServerVersion:       "16.16",
				VersionBanner:       "PostgreSQL 16.16 on x86_64-pc-linux-gnu",
				AvailableExtensions: []string{"btree_gin", "pg_trgm"},
				ColumnOptions: []ColumnOption{
					{Table: "torrents", Column: "info_hash", Option: "pg_attver=304646400"},
				},
			},
		})
		t.Cleanup(func() { _ = db.Close() })

		_, err := CheckServer(context.Background(), db)

		var nonStock *NonStockServerError
		require.ErrorAs(t, err, &nonStock)
		require.Len(t, nonStock.NonStockColumnOptions, 1)
		require.Equal(t, "pg_attver=304646400", nonStock.NonStockColumnOptions[0].Option)
	})

	t.Run("rejects_missing_extensions_over_sql_db", func(t *testing.T) {
		t.Parallel()

		db := sql.OpenDB(stubServerConnector{
			snapshot: ServerSnapshot{
				ServerVersion:       "16.6",
				VersionBanner:       "PostgreSQL 16.6",
				AvailableExtensions: []string{"pg_trgm"},
			},
		})
		t.Cleanup(func() { _ = db.Close() })

		_, err := CheckServer(context.Background(), db)

		var nonStock *NonStockServerError
		require.ErrorAs(t, err, &nonStock)
		require.Equal(t, []string{"btree_gin"}, nonStock.MissingExtensions)
	})
}

// stubServerConnector is an in-memory database/sql/driver connector that serves
// CheckServer's four read-only catalog queries deterministically without a live PG process.
type stubServerConnector struct {
	snapshot ServerSnapshot
}

func (c stubServerConnector) Connect(context.Context) (driver.Conn, error) {
	return stubServerConn{snapshot: c.snapshot}, nil
}

func (c stubServerConnector) Driver() driver.Driver {
	return stubServerDriver{}
}

type stubServerDriver struct{}

func (stubServerDriver) Open(string) (driver.Conn, error) {
	return nil, fmt.Errorf("use sql.OpenDB")
}

type stubServerConn struct {
	snapshot ServerSnapshot
}

func (stubServerConn) Prepare(string) (driver.Stmt, error) { return nil, fmt.Errorf("unsupported") }
func (stubServerConn) Close() error                        { return nil }
func (stubServerConn) Begin() (driver.Tx, error)           { return nil, fmt.Errorf("unsupported") }

func (c stubServerConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	switch {
	case strings.Contains(query, "SHOW server_version"):
		return &stubRows{
			cols: []string{"server_version"},
			rows: [][]driver.Value{{c.snapshot.ServerVersion}},
		}, nil
	case strings.Contains(query, "SELECT version()"):
		return &stubRows{
			cols: []string{"version"},
			rows: [][]driver.Value{{c.snapshot.VersionBanner}},
		}, nil
	case strings.Contains(query, "pg_available_extensions"):
		rows := make([][]driver.Value, 0, len(c.snapshot.AvailableExtensions))
		for _, ext := range c.snapshot.AvailableExtensions {
			rows = append(rows, []driver.Value{ext})
		}
		return &stubRows{cols: []string{"name"}, rows: rows}, nil
	case strings.Contains(query, "pg_attribute"):
		rows := make([][]driver.Value, 0, len(c.snapshot.ColumnOptions))
		for _, opt := range c.snapshot.ColumnOptions {
			rows = append(rows, []driver.Value{opt.Table, opt.Column, opt.Option})
		}
		return &stubRows{cols: []string{"relname", "attname", "opt"}, rows: rows}, nil
	default:
		return nil, fmt.Errorf("unexpected query: %s", query)
	}
}

type stubRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *stubRows) Columns() []string { return r.cols }
func (r *stubRows) Close() error      { return nil }

func (r *stubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}
