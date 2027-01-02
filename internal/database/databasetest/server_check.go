// Package databasetest gives a test a migrated PostgreSQL database of its own
// and verifies that local test servers match stock PostgreSQL behavior.
package databasetest

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
)

const (
	// NonStockAttVerOption is the non-stock column attribute option added by
	// patched PostgreSQL builds such as @embedded-postgres/linux-x64 16.16.0-beta.19.
	NonStockAttVerOption = "pg_attver"

	serverVersionSQL       = "SHOW server_version"
	versionBannerSQL       = "SELECT version()"
	availableExtensionsSQL = `SELECT name
		FROM pg_available_extensions
		WHERE name IN ('btree_gin', 'pg_trgm')
		ORDER BY name`
	columnOptionsSQL = `SELECT c.relname, a.attname, opt
		FROM pg_attribute AS a
		JOIN pg_class AS c ON c.oid = a.attrelid
		CROSS JOIN LATERAL unnest(a.attoptions) AS opt
		WHERE c.relnamespace = 'public'::regnamespace
		  AND a.attnum > 0
		  AND NOT a.attisdropped
		  AND a.attoptions IS NOT NULL
		ORDER BY c.relname, a.attname, opt`
)

// RequiredExtensions returns the PostgreSQL contrib extensions required by
// BitMagnet's migrations and integration tests.
func RequiredExtensions() []string {
	return []string{"btree_gin", "pg_trgm"}
}

// ColumnOption records a single key=value entry from pg_attribute.attoptions
// on a column in schema public.
type ColumnOption struct {
	Table  string
	Column string
	Option string
}

// Key returns the normalized lowercase option name before '='.
func (o ColumnOption) Key() string {
	key, _, _ := strings.Cut(o.Option, "=")
	return strings.ToLower(strings.TrimSpace(key))
}

// ServerSnapshot holds the catalog facts needed to verify that a PostgreSQL
// test server provides required extensions and stock column attribute options.
type ServerSnapshot struct {
	ServerVersion       string
	VersionBanner       string
	AvailableExtensions []string
	ColumnOptions       []ColumnOption
}

// ServerProvenance identifies the PostgreSQL server that ran a test or schema check.
type ServerProvenance struct {
	ServerVersion string
	VersionBanner string
}

// String formats server provenance for test logs and local schema reports.
func (p ServerProvenance) String() string {
	version := strings.TrimSpace(p.ServerVersion)
	banner := strings.TrimSpace(p.VersionBanner)
	switch {
	case version != "" && banner != "":
		return fmt.Sprintf("PostgreSQL %s (%s)", version, banner)
	case banner != "":
		return banner
	case version != "":
		return "PostgreSQL " + version
	default:
		return "PostgreSQL (unknown version)"
	}
}

// NonStockServerError reports that a test database server is missing required
// extensions or exposes non-stock pg_attribute.attoptions such as pg_attver.
type NonStockServerError struct {
	ServerVersion         string
	VersionBanner         string
	MissingExtensions     []string
	NonStockColumnOptions []ColumnOption
}

// Error describes why the PostgreSQL test server was rejected and names stock alternatives.
func (e *NonStockServerError) Error() string {
	provenance := ServerProvenance{
		ServerVersion: e.ServerVersion,
		VersionBanner: e.VersionBanner,
	}

	var parts []string
	if len(e.MissingExtensions) > 0 {
		parts = append(parts, fmt.Sprintf("missing required extensions: %s", strings.Join(e.MissingExtensions, ", ")))
	}
	if len(e.NonStockColumnOptions) > 0 {
		samples := make([]string, 0, min(len(e.NonStockColumnOptions), 4))
		hasAttVer := false
		for _, opt := range e.NonStockColumnOptions {
			if opt.Key() == NonStockAttVerOption {
				hasAttVer = true
			}
			if len(samples) < 4 {
				samples = append(samples, fmt.Sprintf("%s.%s (%s)", opt.Table, opt.Column, opt.Option))
			}
		}
		detail := fmt.Sprintf("found %d non-stock pg_attribute.attoptions entries (e.g. %s)", len(e.NonStockColumnOptions), strings.Join(samples, ", "))
		if hasAttVer {
			detail += "; pg_attver indicates a patched non-stock PostgreSQL build (such as @embedded-postgres/linux-x64)"
		}
		parts = append(parts, detail)
	}

	return fmt.Sprintf(
		"non-stock or incomplete PostgreSQL test server %s: %s; "+
			"use stock PostgreSQL 16 with btree_gin and pg_trgm (nix develop postgresql_16, system postgresql-16/postgresql@16, or docker compose -f docker-compose.test.yml)",
		provenance,
		strings.Join(parts, "; "),
	)
}

// SchemaDumpFinding identifies a non-stock ALTER COLUMN ... SET (...) option
// found in pg_dump --schema-only output.
type SchemaDumpFinding struct {
	Line   int
	Option string
	Text   string
}

// NonStockSchemaDumpError reports non-stock column options in pg_dump output.
type NonStockSchemaDumpError struct {
	Findings []SchemaDumpFinding
}

// Error summarizes the non-stock column options detected in a schema dump.
func (e *NonStockSchemaDumpError) Error() string {
	samples := make([]string, 0, min(len(e.Findings), 4))
	hasAttVer := false
	for _, f := range e.Findings {
		if f.Option == NonStockAttVerOption {
			hasAttVer = true
		}
		if len(samples) < 4 {
			samples = append(samples, fmt.Sprintf("line %d (%s)", f.Line, f.Option))
		}
	}
	detail := fmt.Sprintf("pg_dump --schema-only contains %d non-stock ALTER COLUMN SET option(s): %s", len(e.Findings), strings.Join(samples, ", "))
	if hasAttVer {
		detail += "; pg_attver indicates a patched non-stock PostgreSQL build (such as @embedded-postgres/linux-x64)"
	}
	return detail
}

// CheckServer queries a live PostgreSQL database and fails if it lacks required
// extensions or exposes non-stock pg_attribute.attoptions (such as pg_attver).
func CheckServer(ctx context.Context, db *sql.DB) (ServerProvenance, error) {
	var snapshot ServerSnapshot

	if err := db.QueryRowContext(ctx, serverVersionSQL).Scan(&snapshot.ServerVersion); err != nil {
		return ServerProvenance{}, fmt.Errorf("query server_version: %w", err)
	}
	if err := db.QueryRowContext(ctx, versionBannerSQL).Scan(&snapshot.VersionBanner); err != nil {
		return ServerProvenance{}, fmt.Errorf("query version(): %w", err)
	}

	extRows, err := db.QueryContext(ctx, availableExtensionsSQL)
	if err != nil {
		return ServerProvenance{}, fmt.Errorf("query pg_available_extensions: %w", err)
	}
	defer func() { _ = extRows.Close() }()

	for extRows.Next() {
		var name string
		if scanErr := extRows.Scan(&name); scanErr != nil {
			return ServerProvenance{}, fmt.Errorf("scan pg_available_extensions: %w", scanErr)
		}
		snapshot.AvailableExtensions = append(snapshot.AvailableExtensions, name)
	}
	if err := extRows.Err(); err != nil {
		return ServerProvenance{}, fmt.Errorf("iterate pg_available_extensions: %w", err)
	}

	optRows, err := db.QueryContext(ctx, columnOptionsSQL)
	if err != nil {
		return ServerProvenance{}, fmt.Errorf("query pg_attribute.attoptions: %w", err)
	}
	defer func() { _ = optRows.Close() }()

	for optRows.Next() {
		var opt ColumnOption
		if scanErr := optRows.Scan(&opt.Table, &opt.Column, &opt.Option); scanErr != nil {
			return ServerProvenance{}, fmt.Errorf("scan pg_attribute.attoptions: %w", scanErr)
		}
		snapshot.ColumnOptions = append(snapshot.ColumnOptions, opt)
	}
	if err := optRows.Err(); err != nil {
		return ServerProvenance{}, fmt.Errorf("iterate pg_attribute.attoptions: %w", err)
	}

	return CheckServerSnapshot(snapshot)
}

// CheckServerSnapshot validates an observed PostgreSQL server snapshot.
// Stock PostgreSQL only defines n_distinct and n_distinct_inherited in
// pg_attribute.attoptions; any other option (such as pg_attver) is refused.
func CheckServerSnapshot(snapshot ServerSnapshot) (ServerProvenance, error) {
	provenance := ServerProvenance{
		ServerVersion: strings.TrimSpace(snapshot.ServerVersion),
		VersionBanner: strings.TrimSpace(snapshot.VersionBanner),
	}

	available := make(map[string]struct{}, len(snapshot.AvailableExtensions))
	for _, ext := range snapshot.AvailableExtensions {
		available[strings.ToLower(strings.TrimSpace(ext))] = struct{}{}
	}

	var missing []string
	for _, req := range RequiredExtensions() {
		if _, ok := available[req]; !ok {
			missing = append(missing, req)
		}
	}

	var nonStock []ColumnOption
	for _, opt := range snapshot.ColumnOptions {
		if !isStockColumnOption(opt.Key()) {
			nonStock = append(nonStock, opt)
		}
	}

	sort.Slice(nonStock, func(i, j int) bool {
		if nonStock[i].Table != nonStock[j].Table {
			return nonStock[i].Table < nonStock[j].Table
		}
		if nonStock[i].Column != nonStock[j].Column {
			return nonStock[i].Column < nonStock[j].Column
		}
		return nonStock[i].Option < nonStock[j].Option
	})
	nonStock = slices.Compact(nonStock)

	if len(missing) > 0 || len(nonStock) > 0 {
		return provenance, &NonStockServerError{
			ServerVersion:         provenance.ServerVersion,
			VersionBanner:         provenance.VersionBanner,
			MissingExtensions:     missing,
			NonStockColumnOptions: nonStock,
		}
	}

	return provenance, nil
}

// alterColumnSetPattern matches ALTER COLUMN <col> SET (<options>) in pg_dump --schema-only output.
var alterColumnSetPattern = regexp.MustCompile(`(?i)\bALTER\s+COLUMN\s+(?:"[^"]+"|\S+)\s+SET\s*\(([^)]*)\)`)

// CheckSchemaDump scans pg_dump --schema-only text for non-stock column options
// in ALTER COLUMN ... SET (...) statements (such as pg_attver=... from @embedded-postgres).
func CheckSchemaDump(dump string) ([]SchemaDumpFinding, error) {
	var findings []SchemaDumpFinding

	lines := strings.Split(dump, "\n")
	for idx, rawLine := range lines {
		line := stripSQLComment(rawLine)
		matches := alterColumnSetPattern.FindAllStringSubmatch(line, -1)
		for _, match := range matches {
			if len(match) < 2 {
				continue
			}
			for _, item := range strings.Split(match[1], ",") {
				key, _, _ := strings.Cut(item, "=")
				key = strings.ToLower(strings.TrimSpace(key))
				if key == "" || isStockColumnOption(key) {
					continue
				}
				findings = append(findings, SchemaDumpFinding{
					Line:   idx + 1,
					Option: key,
					Text:   strings.TrimSpace(rawLine),
				})
			}
		}
	}

	if len(findings) > 0 {
		return findings, &NonStockSchemaDumpError{Findings: findings}
	}
	return nil, nil
}

// isStockColumnOption reports whether key is one of stock PostgreSQL's
// documented per-attribute storage options (pg_attribute.attoptions).
func isStockColumnOption(key string) bool {
	switch key {
	case "n_distinct", "n_distinct_inherited":
		return true
	default:
		return false
	}
}

func stripSQLComment(line string) string {
	inSingle := false
	inDouble := false
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case '\'':
			if !inDouble {
				inSingle = !inSingle
			}
		case '"':
			if !inSingle {
				inDouble = !inDouble
			}
		case '-':
			if !inSingle && !inDouble && i+1 < len(line) && line[i+1] == '-' {
				return line[:i]
			}
		}
	}
	return line
}
