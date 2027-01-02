//! Stock PostgreSQL server and schema-dump verification for local tests.
//!
//! Official PostgreSQL 16.16 (including CI's `postgres:16-alpine`) emits a
//! per-database numeric `pg_attver=<digits>` entry in `pg_attribute.attoptions`
//! (and `ALTER COLUMN ... SET (pg_attver=...)` in `pg_dump --schema-only`).
//! This module verifies required contrib extensions (`btree_gin`, `pg_trgm`),
//! records full server provenance (including whether `pg_attver` is present),
//! rejects unknown or malformed `attoptions`, and normalizes volatile
//! `pg_attver=<digits>` entries when comparing `pg_dump --schema-only` outputs.

#![allow(dead_code)]

use std::collections::BTreeSet;
use std::fmt;

use sqlx::PgPool;

/// Per-database column attribute version option emitted by PostgreSQL 16.16+.
pub(crate) const ATTVER_OPTION: &str = "pg_attver";

/// Contrib extensions required by BitMagnet migrations and integration tests.
pub(crate) const REQUIRED_EXTENSIONS: &[&str] = &["btree_gin", "pg_trgm"];

const SERVER_VERSION_SQL: &str = "SHOW server_version";
const VERSION_BANNER_SQL: &str = "SELECT version()";
const AVAILABLE_EXTENSIONS_SQL: &str = "SELECT name \
    FROM pg_available_extensions \
    WHERE name IN ('btree_gin', 'pg_trgm') \
    ORDER BY name";
const COLUMN_OPTIONS_SQL: &str = "SELECT c.relname, a.attname, opt \
    FROM pg_attribute AS a \
    JOIN pg_class AS c ON c.oid = a.attrelid \
    CROSS JOIN LATERAL unnest(a.attoptions) AS opt \
    WHERE c.relnamespace = 'public'::regnamespace \
      AND a.attnum > 0 \
      AND NOT a.attisdropped \
      AND a.attoptions IS NOT NULL \
    ORDER BY c.relname, a.attname, opt";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ColumnOption {
    pub(crate) table: String,
    pub(crate) column: String,
    pub(crate) option: String,
}

impl ColumnOption {
    pub(crate) fn key(&self) -> String {
        self.option
            .split_once('=')
            .map_or(self.option.as_str(), |(k, _)| k)
            .trim()
            .to_ascii_lowercase()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServerSnapshot {
    pub(crate) server_version: String,
    pub(crate) version_banner: String,
    pub(crate) available_extensions: Vec<String>,
    pub(crate) column_options: Vec<ColumnOption>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServerProvenance {
    pub(crate) server_version: String,
    pub(crate) version_banner: String,
    pub(crate) attver_column_count: usize,
}

impl fmt::Display for ServerProvenance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (
            self.server_version.is_empty(),
            self.version_banner.is_empty(),
        ) {
            (false, false) => write!(
                f,
                "PostgreSQL {} ({})",
                self.server_version, self.version_banner
            )?,
            (true, false) => f.write_str(&self.version_banner)?,
            (false, true) => write!(f, "PostgreSQL {}", self.server_version)?,
            (true, true) => f.write_str("PostgreSQL (unknown version)")?,
        }
        if self.attver_column_count > 0 {
            write!(f, " [pg_attver on {} columns]", self.attver_column_count)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NonStockServerError {
    pub(crate) provenance: ServerProvenance,
    pub(crate) missing_extensions: Vec<String>,
    pub(crate) non_stock_column_options: Vec<ColumnOption>,
}

impl fmt::Display for NonStockServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut parts = Vec::new();
        if !self.missing_extensions.is_empty() {
            parts.push(format!(
                "missing required extensions: {}",
                self.missing_extensions.join(", ")
            ));
        }
        if !self.non_stock_column_options.is_empty() {
            let samples: Vec<String> = self
                .non_stock_column_options
                .iter()
                .take(4)
                .map(|o| format!("{}.{} ({})", o.table, o.column, o.option))
                .collect();
            parts.push(format!(
                "found {} unknown non-stock pg_attribute.attoptions entries (e.g. {})",
                self.non_stock_column_options.len(),
                samples.join(", ")
            ));
        }
        write!(
            f,
            "non-stock or incomplete PostgreSQL test server {}: {}; \
             use stock PostgreSQL 16 with btree_gin and pg_trgm (nix develop postgresql_16, \
             system postgresql-16/postgresql@16, or docker compose -f docker-compose.test.yml)",
            self.provenance,
            parts.join("; ")
        )
    }
}

impl std::error::Error for NonStockServerError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SchemaDumpFinding {
    pub(crate) line: usize,
    pub(crate) option: String,
    pub(crate) text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NonStockSchemaDumpError {
    pub(crate) findings: Vec<SchemaDumpFinding>,
}

impl fmt::Display for NonStockSchemaDumpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let samples: Vec<String> = self
            .findings
            .iter()
            .take(4)
            .map(|finding| format!("line {} ({})", finding.line, finding.option))
            .collect();
        write!(
            f,
            "pg_dump --schema-only contains {} unknown non-stock ALTER COLUMN SET option(s): {}",
            self.findings.len(),
            samples.join(", ")
        )
    }
}

impl std::error::Error for NonStockSchemaDumpError {}

pub(crate) fn is_valid_attver_option(entry: &str) -> bool {
    let Some((key, value)) = entry.split_once('=') else {
        return false;
    };
    if !key.trim().eq_ignore_ascii_case(ATTVER_OPTION) {
        return false;
    }
    let value = value.trim();
    !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit())
}

pub(crate) fn is_known_column_option_entry(entry: &str) -> bool {
    if is_valid_attver_option(entry) {
        return true;
    }
    let key = entry
        .split_once('=')
        .map_or(entry, |(k, _)| k)
        .trim()
        .to_ascii_lowercase();
    matches!(key.as_str(), "n_distinct" | "n_distinct_inherited")
}

pub(crate) fn check_server_snapshot(
    snapshot: &ServerSnapshot,
) -> Result<ServerProvenance, NonStockServerError> {
    let available: BTreeSet<String> = snapshot
        .available_extensions
        .iter()
        .map(|ext| ext.trim().to_ascii_lowercase())
        .collect();

    let missing_extensions: Vec<String> = REQUIRED_EXTENSIONS
        .iter()
        .filter(|&&req| !available.contains(req))
        .map(|&req| req.to_owned())
        .collect();

    let mut attver_cols = BTreeSet::new();
    let mut non_stock_column_options = Vec::new();
    for opt in &snapshot.column_options {
        if is_valid_attver_option(&opt.option) {
            attver_cols.insert((opt.table.as_str(), opt.column.as_str()));
        } else if !is_known_column_option_entry(&opt.option) {
            non_stock_column_options.push(opt.clone());
        }
    }
    non_stock_column_options.sort();
    non_stock_column_options.dedup();

    let provenance = ServerProvenance {
        server_version: snapshot.server_version.trim().to_owned(),
        version_banner: snapshot.version_banner.trim().to_owned(),
        attver_column_count: attver_cols.len(),
    };

    if !missing_extensions.is_empty() || !non_stock_column_options.is_empty() {
        return Err(NonStockServerError {
            provenance,
            missing_extensions,
            non_stock_column_options,
        });
    }

    Ok(provenance)
}

/// Scans `pg_dump --schema-only` output for unknown or malformed `ALTER COLUMN ... SET (...)`
/// options. Stock `n_distinct`, `n_distinct_inherited`, and PostgreSQL 16.16+'s numeric
/// `pg_attver=<digits>` are accepted.
pub(crate) fn check_schema_dump(dump: &str) -> Result<(), NonStockSchemaDumpError> {
    let mut findings = Vec::new();
    for (idx, raw_line) in dump.lines().enumerate() {
        let line = strip_sql_comment(raw_line);
        for (start, end) in alter_column_set_spans(line) {
            for item in line[start..end].split(',') {
                let trimmed = item.trim();
                if trimmed.is_empty() || is_known_column_option_entry(trimmed) {
                    continue;
                }
                let key = trimmed
                    .split_once('=')
                    .map_or(trimmed, |(k, _)| k)
                    .trim()
                    .to_ascii_lowercase();
                findings.push(SchemaDumpFinding {
                    line: idx + 1,
                    option: key,
                    text: raw_line.trim().to_owned(),
                });
            }
        }
    }

    if findings.is_empty() {
        Ok(())
    } else {
        Err(NonStockSchemaDumpError { findings })
    }
}

/// Strips volatile per-database `pg_attver=<digits>` entries emitted by
/// PostgreSQL 16.16+ (including official `postgres:16-alpine`) so
/// `pg_dump --schema-only` outputs can be compared across databases and
/// PostgreSQL 16 minor releases.
pub(crate) fn normalize_schema_dump(dump: &str) -> String {
    let lines: Vec<&str> = dump.split('\n').collect();
    let mut out = Vec::with_capacity(lines.len());
    let mut i = 0;
    while i < lines.len() {
        let raw_line = lines[i];
        let code = strip_sql_comment(raw_line);
        if i + 1 < lines.len() && is_standalone_alter_table_header(code) {
            let next_raw = lines[i + 1];
            let next_code = strip_sql_comment(next_raw);
            if let Some(rewritten) = rewrite_alter_column_set_line(next_raw, next_code) {
                if let Some(kept_line) = rewritten {
                    out.push(raw_line.to_owned());
                    out.push(kept_line);
                }
                i += 2;
                continue;
            }
        }
        if let Some(rewritten) = rewrite_alter_column_set_line(raw_line, code) {
            if let Some(kept_line) = rewritten {
                out.push(kept_line);
            }
        } else {
            out.push(raw_line.to_owned());
        }
        i += 1;
    }
    out.join("\n")
}

/// Queries a live PostgreSQL pool, ensures required extensions (`btree_gin`,
/// `pg_trgm`) and known column options, and returns server provenance.
pub(crate) async fn verify_stock_server(pool: &PgPool) -> Result<ServerProvenance, String> {
    let server_version: String = sqlx::query_scalar(SERVER_VERSION_SQL)
        .fetch_one(pool)
        .await
        .map_err(|err| format!("query server_version: {err}"))?;
    let version_banner: String = sqlx::query_scalar(VERSION_BANNER_SQL)
        .fetch_one(pool)
        .await
        .map_err(|err| format!("query version(): {err}"))?;
    let available_extensions: Vec<String> = sqlx::query_scalar(AVAILABLE_EXTENSIONS_SQL)
        .fetch_all(pool)
        .await
        .map_err(|err| format!("query pg_available_extensions: {err}"))?;
    let column_rows: Vec<(String, String, String)> = sqlx::query_as(COLUMN_OPTIONS_SQL)
        .fetch_all(pool)
        .await
        .map_err(|err| format!("query pg_attribute.attoptions: {err}"))?;

    let snapshot = ServerSnapshot {
        server_version,
        version_banner,
        available_extensions,
        column_options: column_rows
            .into_iter()
            .map(|(table, column, option)| ColumnOption {
                table,
                column,
                option,
            })
            .collect(),
    };
    check_server_snapshot(&snapshot).map_err(|err| err.to_string())
}

/// Returns `None` if the line is not an `ALTER COLUMN ... SET (...)` line,
/// `Some(None)` if stripping `pg_attver=<digits>` emptied the option list so
/// the statement should be omitted, or `Some(Some(line))` with remaining options.
fn rewrite_alter_column_set_line(raw_line: &str, code: &str) -> Option<Option<String>> {
    let spans = alter_column_set_spans(code);
    let &(start, end) = spans.first()?;
    let mut kept = Vec::new();
    let mut removed_any = false;
    for item in code[start..end].split(',') {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        if is_valid_attver_option(trimmed) {
            removed_any = true;
        } else {
            kept.push(trimmed);
        }
    }
    if !removed_any {
        return Some(Some(raw_line.to_owned()));
    }
    if kept.is_empty() {
        return Some(None);
    }
    Some(Some(format!(
        "{}{}{}",
        &raw_line[..start],
        kept.join(", "),
        &raw_line[end..]
    )))
}

fn is_standalone_alter_table_header(code: &str) -> bool {
    let trimmed = code.trim();
    if !starts_with_ascii_keyword(trimmed, "alter") {
        return false;
    }
    let rest = trimmed["alter".len()..].trim_start();
    if !starts_with_ascii_keyword(rest, "table") {
        return false;
    }
    let mut rest = rest["table".len()..].trim_start();
    if starts_with_ascii_keyword(rest, "only") {
        rest = rest["only".len()..].trim_start();
    }
    if rest.is_empty() {
        return false;
    }
    let rest = skip_sql_ident(rest);
    let rest = if let Some(after_dot) = rest.strip_prefix('.') {
        skip_sql_ident(after_dot)
    } else {
        rest
    };
    rest.trim().is_empty()
}

fn strip_sql_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'-' if !in_single && !in_double && i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                return &line[..i];
            }
            _ => {}
        }
        i += 1;
    }
    line
}

/// Extracts byte `(start, end)` spans of each parenthesized option list inside
/// `ALTER COLUMN <col> SET (<opts>)` within `line`.
fn alter_column_set_spans(line: &str) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut offset = 0;
    while offset < line.len() {
        let rest = &line[offset..];
        let lower = rest.to_ascii_lowercase();
        let Some(pos) = lower.find("alter") else {
            break;
        };
        let after_alter_off = offset + pos + "alter".len();
        let after_alter = &line[after_alter_off..];
        let after_ws = after_alter.trim_start();
        if after_ws.len() == after_alter.len() || !starts_with_ascii_keyword(after_ws, "column") {
            offset = after_alter_off;
            continue;
        }
        let after_column = after_ws["column".len()..].trim_start();
        let after_ident = skip_sql_ident(after_column).trim_start();
        if !starts_with_ascii_keyword(after_ident, "set") {
            offset = line.len() - after_column.len();
            continue;
        }
        let after_set = after_ident["set".len()..].trim_start();
        let Some(inside) = after_set.strip_prefix('(') else {
            offset = line.len() - after_set.len();
            continue;
        };
        let Some(end_rel) = inside.find(')') else {
            break;
        };
        let start = line.len() - inside.len();
        let end = start + end_rel;
        spans.push((start, end));
        offset = end + 1;
    }
    spans
}

fn starts_with_ascii_keyword(input: &str, keyword: &str) -> bool {
    let Some(prefix) = input.get(..keyword.len()) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case(keyword) {
        return false;
    }
    match input.as_bytes().get(keyword.len()) {
        None => true,
        Some(byte) => !byte.is_ascii_alphanumeric() && *byte != b'_',
    }
}

fn skip_sql_ident(input: &str) -> &str {
    if let Some(after_quote) = input.strip_prefix('"') {
        if let Some(end) = after_quote.find('"') {
            return &after_quote[end + 1..];
        }
        return "";
    }
    let end = input
        .find(|c: char| c.is_ascii_whitespace() || matches!(c, '(' | ')' | '.'))
        .unwrap_or(input.len());
    &input[end..]
}
