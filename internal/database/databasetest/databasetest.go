//go:build integration

// Package databasetest gives a test a migrated PostgreSQL database of its own.
package databasetest

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	migrationssql "github.com/bitmagnet-io/bitmagnet/migrations"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver
	goose "github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

// New creates a database on the server that POSTGRES_DSN names, migrates it, drops it when the
// test ends, and returns its URL. It never touches the database that POSTGRES_DSN names, and
// skips the test without one.
func New(t *testing.T, prefix string) string {
	t.Helper()

	return NewAt(t, prefix, math.MaxInt64)
}

// NewAt is New with the migrations up to and including version.
func NewAt(t *testing.T, prefix string, version int64) string {
	t.Helper()

	server := os.Getenv("POSTGRES_DSN")
	if server == "" {
		t.Skip("POSTGRES_DSN not set, skipping integration test")
	}

	dsn, err := url.Parse(server)
	require.NoError(t, err, "POSTGRES_DSN must be a URL")

	admin, err := sql.Open("pgx", server)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })

	name := fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	_, err = admin.Exec("CREATE DATABASE " + name)
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, dropErr := admin.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)"); dropErr != nil {
			t.Errorf("drop test database %s: %v", name, dropErr)
		}
	})

	dsn.Path = "/" + name

	db, err := sql.Open("pgx", dsn.String())
	require.NoError(t, err)

	defer func() { _ = db.Close() }()

	goose.SetBaseFS(migrationssql.FS)
	goose.SetLogger(goose.NopLogger())
	require.NoError(t, goose.SetDialect("postgres"))
	require.NoError(t, goose.UpToContext(context.Background(), db, ".", version))

	provenance, err := CheckServer(context.Background(), db)
	require.NoError(t, err)
	t.Logf("databasetest: %s", provenance)

	return dsn.String()
}

// Roles makes the roles of testdata/roles/FILE in the database that dsn names, for a superuser, and
// drops them when the test ends. It returns the URL that the deployed program connects with. A
// superuser may do everything, so a right that the program lacks does not show when it runs as one.
func Roles(t *testing.T, dsn string, file string) string {
	t.Helper()

	_, here, _, ok := runtime.Caller(0)
	require.True(t, ok)

	text, err := os.ReadFile(filepath.Join(filepath.Dir(here), "../../../testdata/roles", file))
	require.NoError(t, err)

	program, err := url.Parse(dsn)
	require.NoError(t, err)

	// It keeps no connection, which a test could take for one of the program.
	execute := func(statements string) error {
		admin, openErr := sql.Open("pgx", dsn)
		if openErr != nil {
			return openErr
		}

		defer func() { _ = admin.Close() }()

		_, execErr := admin.Exec(statements)

		return execErr
	}
	statements := string(text)

	// Roles belong to the whole server, so they are named after the database.
	for _, role := range []string{"owner", "runtime"} {
		if !strings.Contains(statements, "{"+role+"}") {
			continue
		}

		name := fmt.Sprintf(`"%s_%s"`, strings.TrimPrefix(program.Path, "/"), role)
		statements = strings.ReplaceAll(statements, "{"+role+"}", name)

		t.Cleanup(func() {
			if dropErr := execute("DROP OWNED BY " + name + "; DROP ROLE " + name); dropErr != nil {
				t.Errorf("drop role %s: %v", name, dropErr)
			}
		})
	}

	require.NoError(t, execute(statements))

	program.User = url.UserPassword(strings.TrimPrefix(program.Path, "/")+"_runtime", "test")

	return program.String()
}

// Open opens a database the way the app does. A plain gorm.Open leaves out the plugin that writes a
// WITH clause, and then some searches fail in a test that work in the app.
func Open(t *testing.T, url string) *gorm.DB {
	t.Helper()

	sqlDB, err := sql.Open("pgx", url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	db, err := database.New(database.Params{
		SQLDB:  lazy.New(func() (*sql.DB, error) { return sqlDB, nil }),
		Logger: zap.NewNop().Sugar(),
	}).GormDB.Get()
	require.NoError(t, err)

	return db
}
