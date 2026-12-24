//go:build integration

// Package databasetest gives a test a migrated PostgreSQL database of its own.
package databasetest

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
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
	require.NoError(t, goose.UpContext(context.Background(), db, "."))

	return dsn.String()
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
