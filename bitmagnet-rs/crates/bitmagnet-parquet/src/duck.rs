//! Runs DuckDB, which sorts and merges what is larger than the memory.

#[cfg(feature = "duckdb-sort")]
use std::fs;
use std::path::Path;

#[cfg(feature = "duckdb-sort")]
use anyhow::{Context as _, Result};

/// Runs `work` with a DuckDB that writes what does not fit in memory to a directory in `dir`, a
/// draft. Nothing of that is left when this returns.
///
/// `BITMAGNET_SORT_MEMORY` and `BITMAGNET_SORT_THREADS` say how much it may use.
#[cfg(feature = "duckdb-sort")]
pub(crate) fn with_duckdb(
    dir: &Path,
    work: impl FnOnce(&duckdb::Connection) -> Result<()>,
) -> Result<()> {
    let memory = std::env::var("BITMAGNET_SORT_MEMORY").unwrap_or_else(|_| "8GB".to_owned());
    let threads = std::env::var("BITMAGNET_SORT_THREADS").ok();
    let threads: u32 = threads.and_then(|text| text.parse().ok()).unwrap_or(8);
    let spill = dir.join(".spill");
    fs::create_dir(&spill).with_context(|| format!("creating {}", spill.display()))?;
    let duckdb = duckdb::Connection::open_in_memory().context("starting DuckDB")?;
    duckdb
        .execute_batch(&format!(
            "SET threads = {threads}; SET memory_limit = '{memory}'; SET temp_directory = '{}'; \
             SET preserve_insertion_order = false;",
            text_of(&spill),
        ))
        .context("setting DuckDB's limits")?;
    work(&duckdb)?;
    drop(duckdb);
    #[allow(clippy::disallowed_methods)] // Nothing leads to a draft.
    fs::remove_dir_all(&spill).with_context(|| format!("deleting {}", spill.display()))
}

/// A path within the quotes of an SQL text.
pub(crate) fn text_of(path: &Path) -> String {
    path.to_string_lossy().replace('\'', "''")
}
