//! How much memory and how many threads DuckDB may use.
//!
//! By itself it takes most of the machine's memory. A container often may use less, and the
//! kernel kills a process that goes beyond its limit.

use std::fs;
use std::path::Path;

use anyhow::{Context as _, Result};

/// It needs this much for each thread: with half of it, a merge ended with an error.
const PER_THREAD: u64 = 1_000_000_000;

/// The most that sorting and merging with DuckDB may take. What isn't set, the process's own
/// limits decide.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::Args)]
pub struct SortLimits {
    /// The most memory for sorting and merging with DuckDB, such as `4GB`. It never takes more
    /// than half of what this process may use.
    #[arg(
        long = "sort-memory",
        env = "BITMAGNET_SORT_MEMORY",
        value_parser = memory_in,
        default_value = "",
        hide_default_value = true,
        global = true
    )]
    memory: Most,
    /// The most threads for that. It never takes more than its memory is enough for.
    #[arg(
        long = "sort-threads",
        env = "BITMAGNET_SORT_THREADS",
        value_parser = threads_in,
        default_value = "",
        hide_default_value = true,
        global = true
    )]
    threads: Most,
}

/// `None` for an empty text, which means the same as no setting. The name hides the `Option` from
/// clap, which would want a parser of what is in it.
type Most = Option<u64>;

fn memory_in(text: &str) -> Result<Most, &'static str> {
    setting(
        text,
        bytes_in,
        "it has to be a size with its unit, such as 4GB or 512MiB",
    )
}

fn threads_in(text: &str) -> Result<Most, &'static str> {
    setting(
        text,
        |text| text.trim().parse().ok(),
        "it has to be a whole number, such as 2",
    )
}

fn setting(
    text: &str,
    read: impl Fn(&str) -> Option<u64>,
    allowed: &'static str,
) -> Result<Most, &'static str> {
    if text.is_empty() {
        return Ok(None);
    }
    read(text).map(Some).ok_or(allowed)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Limits {
    /// For DuckDB, in bytes.
    pub(crate) memory: u64,
    pub(crate) threads: u64,
    /// The settings that are more than that.
    lowered: Vec<String>,
}

impl Limits {
    /// What is set, unless it is more than this process can bear.
    pub(crate) fn within(most: SortLimits) -> Result<Self> {
        Ok(Self::of(
            memory_of(Path::new("/"))?,
            std::thread::available_parallelism()?.get() as u64,
            most,
        ))
    }

    fn of(memory: u64, processors: u64, most: SortLimits) -> Self {
        let mut lowered = Vec::new();
        // The other half is for what its limit does not cover: the buffers of the Parquet writer
        // and the allocator's own.
        let half = memory / 2;
        let mut memory = half;
        if let Some(set) = most.memory {
            memory = half.min(set);
            if set > half {
                lowered.push(format!(
                    "BITMAGNET_SORT_MEMORY is {}, but this process may only use {}",
                    megabytes(set),
                    megabytes(half.saturating_mul(2))
                ));
            }
        }
        let enough = (memory / PER_THREAD).max(1);
        let mut threads = processors.clamp(1, enough);
        if let Some(set) = most.threads {
            threads = set.clamp(1, enough);
            if set > enough {
                lowered.push(format!(
                    "BITMAGNET_SORT_THREADS is {set}, but each thread needs {}",
                    megabytes(PER_THREAD)
                ));
            }
        }
        Self {
            memory,
            threads,
            lowered,
        }
    }

    /// How large the inputs of one fold may be together, compressed as they are.
    pub(crate) fn fold_inputs(&self) -> u64 {
        self.memory / 4
    }

    /// For whoever finds that this was too little.
    fn advice(&self) -> String {
        format!(
            "DuckDB had {} of memory (threads: {}). If that was too little: it gets half of what \
             this process may use, or BITMAGNET_SORT_MEMORY if that is less. With fewer \
             BITMAGNET_SORT_THREADS, each has more of it",
            megabytes(self.memory),
            self.threads
        )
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

fn megabytes(bytes: u64) -> String {
    format!("{} MB", bytes / 1_000_000)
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
    most: SortLimits,
    work: impl FnOnce(&duckdb::Connection) -> Result<()>,
) -> Result<()> {
    let limits = Limits::within(most)?;
    for setting in &limits.lowered {
        tracing::warn!("{setting}");
    }
    tracing::info!(
        memory = megabytes(limits.memory),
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
    work(&duckdb).with_context(|| limits.advice())?;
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

    fn most(memory: Option<&str>, threads: Option<&str>) -> SortLimits {
        SortLimits {
            memory: memory_in(memory.unwrap_or_default()).unwrap(),
            threads: threads_in(threads.unwrap_or_default()).unwrap(),
        }
    }

    /// Memory, threads, and how many settings are lowered.
    fn limits(
        memory: u64,
        set_memory: Option<&str>,
        set_threads: Option<&str>,
    ) -> (u64, u64, usize) {
        let limits = Limits::of(memory, 4, most(set_memory, set_threads));
        (limits.memory, limits.threads, limits.lowered.len())
    }

    #[test]
    fn without_a_setting_the_limit_of_the_process_counts() {
        assert_eq!(limits(32 * GIB, None, None), (16 * GIB, 4, 0));
        assert_eq!(limits(4 * GIB, None, None), (2 * GIB, 2, 0));
        // One thread at least, however little there is.
        assert_eq!(limits(GIB / 4, None, None), (GIB / 8, 1, 0));
    }

    #[test]
    fn a_setting_that_the_process_can_bear_is_taken_as_it_is() {
        let machine = 64 * GIB;
        assert_eq!(
            limits(machine, Some("8GB"), Some("8")),
            (8_000_000_000, 8, 0)
        );
        assert_eq!(limits(machine, Some("8GB"), None), (8_000_000_000, 4, 0));
        assert_eq!(limits(machine, None, Some("1")), (32 * GIB, 1, 0));
        assert_eq!(limits(machine, Some("100MB"), None), (100_000_000, 1, 0));
    }

    #[test]
    fn a_setting_that_is_too_much_is_lowered_and_that_is_said() {
        assert_eq!(limits(4 * GIB, Some("8GB"), None), (2 * GIB, 2, 1));
        assert_eq!(limits(4 * GIB, Some("8GB"), Some("8")), (2 * GIB, 2, 2));
        // One of the two can be too much for the other.
        assert_eq!(
            limits(8 * GIB, Some("2GB"), Some("4")),
            (2_000_000_000, 2, 1)
        );
        let lowered = Limits::of(4 * GIB, 4, most(Some("8GB"), Some("8")));
        assert_eq!(
            lowered.lowered,
            [
                "BITMAGNET_SORT_MEMORY is 8000 MB, but this process may only use 4294 MB",
                "BITMAGNET_SORT_THREADS is 8, but each thread needs 1000 MB"
            ]
        );
    }

    #[test]
    fn a_setting_that_says_nothing_is_an_error_and_an_empty_one_is_none() {
        assert!(memory_in("a lot").is_err());
        assert!(threads_in("all").is_err());
        assert_eq!((memory_in(""), threads_in("")), (Ok(None), Ok(None)));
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
