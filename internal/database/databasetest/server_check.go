// Package databasetest gives a test a migrated PostgreSQL database of its own
// and verifies that local test servers match stock PostgreSQL expectations.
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
	// AttVerOption is the per-database column attribute version option emitted
	// by PostgreSQL 16.16+ (including CI's official postgres:16-alpine 16.16)
	// in pg_attribute.attoptions and pg_dump --schema-only.
	AttVerOption = "pg_attver"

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

// Value returns the trimmed option value after '='.
func (o ColumnOption) Value() string {
	_, value, _ := strings.Cut(o.Option, "=")
	return strings.TrimSpace(value)
}

// ServerSnapshot holds the catalog facts needed to verify that a PostgreSQL
// test server provides required extensions and known column attribute options.
type ServerSnapshot struct {
	ServerVersion       string
	VersionBanner       string
	AvailableExtensions []string
	ColumnOptions       []ColumnOption
}

// ServerProvenance identifies the PostgreSQL server that ran a test or schema check.
type ServerProvenance struct {
	ServerVersion     string
	VersionBanner     string
	AttVerColumnCount int
}

// String formats server provenance for test logs and local schema reports.
func (p ServerProvenance) String() string {
	version := strings.TrimSpace(p.ServerVersion)
	banner := strings.TrimSpace(p.VersionBanner)
	var base string
	switch {
	case version != "" && banner != "":
		base = fmt.Sprintf("PostgreSQL %s (%s)", version, banner)
	case banner != "":
		base = banner
	case version != "":
		base = "PostgreSQL " + version
	default:
		base = "PostgreSQL (unknown version)"
	}
	if p.AttVerColumnCount > 0 {
		return fmt.Sprintf("%s [pg_attver on %d columns]", base, p.AttVerColumnCount)
	}
	return base
}

// NonStockServerError reports that a test database server is missing required
// extensions or exposes unknown non-stock pg_attribute.attoptions entries.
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
		for _, opt := range e.NonStockColumnOptions {
			if len(samples) < 4 {
				samples = append(samples, fmt.Sprintf("%s.%s (%s)", opt.Table, opt.Column, opt.Option))
			}
		}
		parts = append(parts, fmt.Sprintf(
			"found %d unknown non-stock pg_attribute.attoptions entries (e.g. %s)",
			len(e.NonStockColumnOptions),
			strings.Join(samples, ", "),
		))
	}

	return fmt.Sprintf(
		"non-stock or incomplete PostgreSQL test server %s: %s; "+
			"use stock PostgreSQL 16 with btree_gin and pg_trgm (nix develop postgresql_16, system postgresql-16/postgresql@16, or docker compose -f docker-compose.test.yml)",
		provenance,
		strings.Join(parts, "; "),
	)
}

// SchemaDumpFinding identifies an unknown non-stock ALTER COLUMN ... SET (...)
// option found in pg_dump --schema-only output.
type SchemaDumpFinding struct {
	Line   int
	Option string
	Text   string
}

// NonStockSchemaDumpError reports unknown non-stock column options in pg_dump output.
type NonStockSchemaDumpError struct {
	Findings []SchemaDumpFinding
}

// Error summarizes the non-stock column options detected in a schema dump.
func (e *NonStockSchemaDumpError) Error() string {
	samples := make([]string, 0, min(len(e.Findings), 4))
	for _, f := range e.Findings {
		if len(samples) < 4 {
			samples = append(samples, fmt.Sprintf("line %d (%s)", f.Line, f.Option))
		}
	}
	return fmt.Sprintf(
		"pg_dump --schema-only contains %d unknown non-stock ALTER COLUMN SET option(s): %s",
		len(e.Findings),
		strings.Join(samples, ", "),
	)
}

// CheckServer queries a live PostgreSQL database, records server provenance
// (including whether PostgreSQL 16.16+'s pg_attver is present), and fails if
// required extensions are missing or unknown non-stock attoptions appear.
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
// Stock PostgreSQL supports n_distinct and n_distinct_inherited in
// pg_attribute.attoptions, and PostgreSQL 16.16+ (including official
// postgres:16-alpine) also attaches numeric pg_attver=<digits> entries.
// Any other option or malformed pg_attver value is refused.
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
	attVerCols := make(map[string]struct{})
	for _, opt := range snapshot.ColumnOptions {
		if isValidAttVerOption(opt.Option) {
			attVerCols[opt.Table+"\x00"+opt.Column] = struct{}{}
			continue
		}
		if !isKnownColumnOptionEntry(opt.Option) {
			nonStock = append(nonStock, opt)
		}
	}
	provenance.AttVerColumnCount = len(attVerCols)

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

// alterTableHeaderPattern matches a standalone "ALTER TABLE [ONLY] <table>" header line
// emitted by pg_dump before a multiline "    ALTER COLUMN ... SET (pg_attver=...);" line.
var alterTableHeaderPattern = regexp.MustCompile(`(?i)^\s*ALTER\s+TABLE\s+(?:ONLY\s+)?(?:"[^"]+"|\S+)(?:\.(?:"[^"]+"|\S+))?\s*$`)

// CheckSchemaDump scans pg_dump --schema-only text for unknown non-stock column
// options in ALTER COLUMN ... SET (...) statements. Stock n_distinct,
// n_distinct_inherited, and PostgreSQL 16.16+'s numeric pg_attver=<digits> are
// accepted; malformed pg_attver values or unknown options are refused.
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
				trimmed := strings.TrimSpace(item)
				if trimmed == "" || isKnownColumnOptionEntry(trimmed) {
					continue
				}
				key, _, _ := strings.Cut(trimmed, "=")
				key = strings.ToLower(strings.TrimSpace(key))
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

// NormalizeSchemaDump strips volatile per-database pg_attver=<digits> attribute
// version options emitted by PostgreSQL 16.16+ (including official
// postgres:16-alpine) so pg_dump --schema-only outputs can be compared across
// databases and PostgreSQL 16 minor releases. Real column options such as
// n_distinct are preserved.
func NormalizeSchemaDump(dump string) string {
	lines := strings.Split(dump, "\n")
	out := make([]string, 0, len(lines))

	for i := 0; i < len(lines); i++ {
		rawLine := lines[i]
		code := stripSQLComment(rawLine)

		// Handle pg_dump's two-line form:
		//   ALTER TABLE ONLY public.torrents
		//       ALTER COLUMN info_hash SET (pg_attver=304646400);
		if i+1 < len(lines) && alterTableHeaderPattern.MatchString(code) {
			nextCode := stripSQLComment(lines[i+1])
			rw := rewriteAlterColumnSetLine(lines[i+1], nextCode)
			if rw.matched {
				if !rw.drop {
					out = append(out, rawLine, rw.line)
				}
				i++
				continue
			}
		}

		rw := rewriteAlterColumnSetLine(rawLine, code)
		if rw.matched {
			if !rw.drop {
				out = append(out, rw.line)
			}
			continue
		}

		out = append(out, rawLine)
	}

	return strings.Join(out, "\n")
}

type alterColumnRewrite struct {
	line    string
	drop    bool
	matched bool
}

// rewriteAlterColumnSetLine strips valid pg_attver=<digits> options from an
// ALTER COLUMN ... SET (...) line.
func rewriteAlterColumnSetLine(rawLine, code string) alterColumnRewrite {
	loc := alterColumnSetPattern.FindStringSubmatchIndex(code)
	if len(loc) < 4 {
		return alterColumnRewrite{line: rawLine}
	}

	optStart, optEnd := loc[2], loc[3]
	items := strings.Split(code[optStart:optEnd], ",")
	kept := make([]string, 0, len(items))
	removedAny := false
	for _, item := range items {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		if isValidAttVerOption(trimmed) {
			removedAny = true
			continue
		}
		kept = append(kept, trimmed)
	}
	if !removedAny {
		return alterColumnRewrite{line: rawLine, matched: true}
	}
	if len(kept) == 0 {
		return alterColumnRewrite{drop: true, matched: true}
	}
	return alterColumnRewrite{
		line:    rawLine[:optStart] + strings.Join(kept, ", ") + rawLine[optEnd:],
		matched: true,
	}
}

// isKnownColumnOptionEntry reports whether a key=value entry is a stock
// PostgreSQL pg_attribute.attoptions entry (n_distinct, n_distinct_inherited,
// or PostgreSQL 16.16+'s numeric pg_attver=<digits>).
func isKnownColumnOptionEntry(entry string) bool {
	if isValidAttVerOption(entry) {
		return true
	}
	key, _, _ := strings.Cut(entry, "=")
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "n_distinct", "n_distinct_inherited":
		return true
	default:
		return false
	}
}

func isValidAttVerOption(entry string) bool {
	key, value, hasEq := strings.Cut(entry, "=")
	if !hasEq || strings.ToLower(strings.TrimSpace(key)) != AttVerOption {
		return false
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return false
	}
	for i := range len(value) {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
	}
	return true
}

func stripSQLComment(line string) string {
	inSingle := false
	inDouble := false
	for i := range len(line) {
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
