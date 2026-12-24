//! How much memory and how many threads DuckDB may use.
//!
//! By itself it takes most of the machine's memory. A container often may use less, and the
//! kernel kills a process that goes beyond its limit.

use std::fs;
use std::path::Path;

use anyhow::{Context as _, Result};

/// It uses at least this much for each thread.
const PER_THREAD: u64 = 512 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limits {
    /// For DuckDB, in bytes.
    pub(crate) memory: u64,
    pub(crate) threads: u64,
}

impl Limits {
    /// `BITMAGNET_SORT_MEMORY`, such as `4GB`, and `BITMAGNET_SORT_THREADS` can lower them.
    pub(crate) fn find() -> Result<Self> {
        let variable = |name: &str| std::env::var(name).ok().filter(|text| !text.is_empty());
        let memory = variable("BITMAGNET_SORT_MEMORY");
        let threads = variable("BITMAGNET_SORT_THREADS");
        Self::of(
            memory_of(Path::new("/"))?,
            std::thread::available_parallelism()?.get() as u64,
            memory.as_deref(),
            threads.as_deref(),
        )
    }

    fn of(
        memory: u64,
        processors: u64,
        most_memory: Option<&str>,
        most_threads: Option<&str>,
    ) -> Result<Self> {
        // The other half is for what its limit does not cover: the buffers of the Parquet writer
        // and the allocator's own.
        let mut memory = memory / 2;
        if let Some(text) = most_memory {
            let most = bytes_in(text)
                .with_context(|| format!("BITMAGNET_SORT_MEMORY has no size: {text:?}"))?;
            memory = memory.min(most);
        }
        let mut threads = processors.min(memory / PER_THREAD);
        if let Some(text) = most_threads {
            let most = text.trim().parse();
            threads = threads.min(
                most.with_context(|| format!("BITMAGNET_SORT_THREADS has no number: {text:?}"))?,
            );
        }
        Ok(Self {
            memory,
            threads: threads.max(1),
        })
    }

    /// How large the inputs of one fold may be together, compressed as they are.
    pub(crate) fn fold_inputs(self) -> u64 {
        self.memory / 4
    }
}

/// What this process can have: the machine's memory, or less if it is in a control group with a
/// limit, or in a group within such a group. `root` is `/`, except in tests.
fn memory_of(root: &Path) -> Result<u64> {
    let read = |path: &Path| fs::read_to_string(root.join(path));
    let machine = read(Path::new("proc/meminfo")).context("reading the machine's memory")?;
    let machine = machine
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:")?.strip_suffix("kB"))
        .and_then(|kilobytes| kilobytes.trim().parse::<u64>().ok())
        .context("/proc/meminfo has no total")?;
    let mut memory = machine << 10;
    let groups = read(Path::new("proc/self/cgroup")).unwrap_or_default();
    for line in groups.lines() {
        // Version 2 has one line, `0::/group`. Version 1 has one for each kind of limit, such as
        // `5:memory:/group`.
        let mut fields = line.splitn(3, ':').skip(1);
        let (Some(kinds), Some(group)) = (fields.next(), fields.next()) else {
            continue;
        };
        let (mount, file) = if kinds.is_empty() {
            (Path::new("sys/fs/cgroup"), "memory.max")
        } else if kinds.split(',').any(|kind| kind == "memory") {
            (Path::new("sys/fs/cgroup/memory"), "memory.limit_in_bytes")
        } else {
            continue;
        };
        // A container may not see its own path, only its group at the top.
        for group in Path::new(group.trim_start_matches('/')).ancestors() {
            let limit = read(&mount.join(group).join(file));
            // Without a limit, version 2 says `max`, and version 1 a number beyond any machine.
            if let Some(limit) = limit.ok().and_then(|text| text.trim().parse().ok()) {
                memory = memory.min(limit);
            }
        }
    }
    Ok(memory)
}

/// A size as DuckDB takes it: `8GB`, `1.5 GiB`.
fn bytes_in(text: &str) -> Option<u64> {
    let text = text.trim();
    let end = text.find(|c: char| !c.is_ascii_digit() && c != '.')?;
    let (number, unit) = text.split_at(end);
    let unit: u64 = match unit.trim().to_ascii_lowercase().as_str() {
        "b" => 1,
        "kb" => 1_000,
        "mb" => 1_000_000,
        "gb" => 1_000_000_000,
        "tb" => 1_000_000_000_000,
        "kib" => 1 << 10,
        "mib" => 1 << 20,
        "gib" => 1 << 30,
        "tib" => 1 << 40,
        _ => return None,
    };
    let number: f64 = number.parse().ok()?;
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    Some((number * unit as f64) as u64)
}

/// Runs `work` with a DuckDB that writes what does not fit in memory to a directory in `dir`, a
/// draft. Nothing of that is left when this returns.
#[cfg(feature = "duckdb-sort")]
pub(crate) fn with_duckdb(
    dir: &Path,
    work: impl FnOnce(&duckdb::Connection) -> Result<()>,
) -> Result<()> {
    let limits = Limits::find()?;
    tracing::info!(
        memory = limits.memory,
        threads = limits.threads,
        "starting DuckDB"
    );
    let spill = dir.join(".spill");
    fs::create_dir(&spill).with_context(|| format!("creating {}", spill.display()))?;
    let duckdb = duckdb::Connection::open_in_memory().context("starting DuckDB")?;
    duckdb
        .execute_batch(&format!(
            "SET threads = {}; SET memory_limit = '{}KiB'; SET temp_directory = '{}'; \
             SET preserve_insertion_order = false;",
            limits.threads,
            limits.memory >> 10,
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

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    /// A root directory with these files.
    fn memory_with(name: &str, files: &[(&str, &str)]) -> u64 {
        let root = std::env::temp_dir().join(format!("duck-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let machine = (
            "proc/meminfo",
            "MemTotal:       33554432 kB\nMemFree: 1 kB\n",
        );
        for (path, text) in files.iter().chain([&machine]) {
            let path = root.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, text).unwrap();
        }
        let memory = memory_of(&root).unwrap();
        fs::remove_dir_all(&root).unwrap();
        memory
    }

    #[test]
    fn a_process_without_a_group_has_the_machine() {
        assert_eq!(memory_with("none", &[]), 32 * GIB);
    }

    #[test]
    fn a_container_sees_its_group_at_the_top() {
        let files = [
            ("proc/self/cgroup", "0::/\n"),
            ("sys/fs/cgroup/memory.max", "4294967296\n"),
        ];
        assert_eq!(memory_with("container", &files), 4 * GIB);
    }

    #[test]
    fn the_lowest_limit_on_the_way_up_counts() {
        let files = [
            ("proc/self/cgroup", "0::/pods/pod1/app\n"),
            ("sys/fs/cgroup/pods/memory.max", "8589934592\n"),
            ("sys/fs/cgroup/pods/pod1/memory.max", "2147483648\n"),
            ("sys/fs/cgroup/pods/pod1/app/memory.max", "max\n"),
        ];
        assert_eq!(memory_with("nested", &files), 2 * GIB);
    }

    #[test]
    fn version_1_has_a_file_for_each_kind_of_limit() {
        let groups = "11:cpu,cpuacct:/pod\n5:memory:/pod\n1:name=systemd:/pod\n0::/pod\n";
        let files = [
            ("proc/self/cgroup", groups),
            (
                "sys/fs/cgroup/memory/memory.limit_in_bytes",
                "9223372036854771712\n",
            ),
            (
                "sys/fs/cgroup/memory/pod/memory.limit_in_bytes",
                "3221225472\n",
            ),
        ];
        assert_eq!(memory_with("version-1", &files), 3 * GIB);
        // A container that is told the host's path, which it does not have.
        let files = [
            ("proc/self/cgroup", groups),
            ("sys/fs/cgroup/memory/memory.limit_in_bytes", "3221225472\n"),
        ];
        assert_eq!(memory_with("version-1-container", &files), 3 * GIB);
    }

    #[test]
    fn a_variable_can_only_lower_a_limit() {
        let limits = |memory, threads| Limits::of(4 * GIB, 8, memory, threads);
        let usual = Limits {
            memory: 2 * GIB,
            threads: 4,
        };
        assert_eq!(limits(None, None).unwrap(), usual);
        assert_eq!(limits(Some("8GB"), Some("16")).unwrap(), usual);
        let lower = Limits {
            memory: GIB,
            threads: 2,
        };
        assert_eq!(limits(Some("1GiB"), None).unwrap(), lower);
        assert_eq!(limits(Some("1 GiB"), Some("1")).unwrap().threads, 1);
        assert!(limits(Some("a lot"), None).is_err());
        assert!(limits(None, Some("all")).is_err());
        // One thread at least, however little there is.
        assert_eq!(Limits::of(GIB / 4, 8, None, None).unwrap().threads, 1);
    }

    #[test]
    fn sizes_are_read_as_duckdb_reads_them() {
        assert_eq!(bytes_in("8GB"), Some(8_000_000_000));
        assert_eq!(bytes_in(" 1.5 gib "), Some(3 << 29));
        assert_eq!(bytes_in("512MiB"), Some(512 << 20));
        for other in ["", "8", "GB", "80%", "1.2.3GB"] {
            assert_eq!(bytes_in(other), None, "{other}");
        }
    }
}
