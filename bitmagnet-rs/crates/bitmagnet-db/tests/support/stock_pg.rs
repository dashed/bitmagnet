//! Stock PostgreSQL server and schema-dump verification for local tests.
//!
//! Patched non-stock PostgreSQL binaries such as `@embedded-postgres/linux-x64`
//! `16.16.0-beta.19` report `SHOW server_version` as `16.16` while injecting a
//! per-database `pg_attver=<num>` entry into `pg_attribute.attoptions` (and
//! `ALTER COLUMN ... SET (pg_attver=...)` into `pg_dump --schema-only`).
//! Stock PostgreSQL only defines `n_distinct` and `n_distinct_inherited` in
//! `pg_attribute.attoptions`, and CI's `postgres:16-alpine` always ships both
//! `btree_gin` and `pg_trgm`.

#![allow(dead_code)]

use std::collections::BTreeSet;
use std::fmt;

use sqlx::PgPool;

/// The non-stock column attribute option injected by `@embedded-postgres/linux-x64`.
pub(crate) const NON_STOCK_ATTVER_OPTION: &str = "pg_attver";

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
            ),
            (true, false) => f.write_str(&self.version_banner),
            (false, true) => write!(f, "PostgreSQL {}", self.server_version),
            (true, true) => f.write_str("PostgreSQL (unknown version)"),
        }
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
            let has_attver = self
                .non_stock_column_options
                .iter()
                .any(|o| o.key() == NON_STOCK_ATTVER_OPTION);
            let samples: Vec<String> = self
                .non_stock_column_options
                .iter()
                .take(4)
                .map(|o| format!("{}.{} ({})", o.table, o.column, o.option))
                .collect();
            let mut detail = format!(
                "found {} non-stock pg_attribute.attoptions entries (e.g. {})",
                self.non_stock_column_options.len(),
                samples.join(", ")
            );
            if has_attver {
                detail.push_str(
                    "; pg_attver indicates a patched non-stock PostgreSQL build (such as @embedded-postgres/linux-x64)",
                );
            }
            parts.push(detail);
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
        let has_attver = self
            .findings
            .iter()
            .any(|finding| finding.option == NON_STOCK_ATTVER_OPTION);
        let samples: Vec<String> = self
            .findings
            .iter()
            .take(4)
            .map(|finding| format!("line {} ({})", finding.line, finding.option))
            .collect();
        write!(
            f,
            "pg_dump --schema-only contains {} non-stock ALTER COLUMN SET option(s): {}",
            self.findings.len(),
            samples.join(", ")
        )?;
        if has_attver {
            f.write_str(
                "; pg_attver indicates a patched non-stock PostgreSQL build (such as @embedded-postgres/linux-x64)",
            )?;
        }
        Ok(())
    }
}

impl std::error::Error for NonStockSchemaDumpError {}

pub(crate) fn is_stock_column_option(key: &str) -> bool {
    matches!(key, "n_distinct" | "n_distinct_inherited")
}

pub(crate) fn check_server_snapshot(
    snapshot: &ServerSnapshot,
) -> Result<ServerProvenance, NonStockServerError> {
    let provenance = ServerProvenance {
        server_version: snapshot.server_version.trim().to_owned(),
        version_banner: snapshot.version_banner.trim().to_owned(),
    };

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

    let mut non_stock_column_options: Vec<ColumnOption> = snapshot
        .column_options
        .iter()
        .filter(|opt| !is_stock_column_option(&opt.key()))
        .cloned()
        .collect();
    non_stock_column_options.sort();
    non_stock_column_options.dedup();

    if !missing_extensions.is_empty() || !non_stock_column_options.is_empty() {
        return Err(NonStockServerError {
            provenance,
            missing_extensions,
            non_stock_column_options,
        });
    }

    Ok(provenance)
}

/// Scans `pg_dump --schema-only` output for non-stock `ALTER COLUMN ... SET (...)`
/// options such as `pg_attver=...`.
pub(crate) fn check_schema_dump(dump: &str) -> Result<(), NonStockSchemaDumpError> {
    let mut findings = Vec::new();
    for (idx, raw_line) in dump.lines().enumerate() {
        let line = strip_sql_comment(raw_line);
        for options in alter_column_set_groups(line) {
            for item in options.split(',') {
                let key = item
                    .split_once('=')
                    .map_or(item, |(k, _)| k)
                    .trim()
                    .to_ascii_lowercase();
                if !key.is_empty() && !is_stock_column_option(&key) {
                    findings.push(SchemaDumpFinding {
                        line: idx + 1,
                        option: key,
                        text: raw_line.trim().to_owned(),
                    });
                }
            }
        }
    }

    if findings.is_empty() {
        Ok(())
    } else {
        Err(NonStockSchemaDumpError { findings })
    }
}

/// Queries a live PostgreSQL pool and ensures it provides stock column options
/// and the required `btree_gin` + `pg_trgm` extensions.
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

/// Extracts each parenthesized option list in `ALTER COLUMN <col> SET (<opts>)`.
fn alter_column_set_groups(line: &str) -> Vec<&str> {
    let mut groups = Vec::new();
    let mut rest = line;
    loop {
        let lower = rest.to_ascii_lowercase();
        let Some(pos) = lower.find("alter") else {
            break;
        };
        let after_alter = &rest[pos + "alter".len()..];
        let after_ws = after_alter.trim_start();
        if after_ws.len() == after_alter.len() || !starts_with_ascii_keyword(after_ws, "column") {
            rest = after_alter;
            continue;
        }
        let after_column = after_ws["column".len()..].trim_start();
        let after_ident = skip_sql_ident(after_column).trim_start();
        if !starts_with_ascii_keyword(after_ident, "set") {
            rest = after_column;
            continue;
        }
        let after_set = after_ident["set".len()..].trim_start();
        let Some(inside) = after_set.strip_prefix('(') else {
            rest = after_set;
            continue;
        };
        let Some(end) = inside.find(')') else {
            break;
        };
        groups.push(&inside[..end]);
        rest = &inside[end + 1..];
    }
    groups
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
        .find(|c: char| c.is_ascii_whitespace() || c == '(' || c == ')')
        .unwrap_or(input.len());
    &input[end..]
}
