//! Deterministic statistics, repeated-run uncertainty, process resource capture,
//! and PostgreSQL `EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)` extraction.

use serde_json::Value;

use crate::schema::{ExplainSummary, ResourceUsageSummary};

/// Computed latency summary across samples and repeated runs.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LatencySummary {
    pub(crate) p50_ms: f64,
    pub(crate) p95_ms: f64,
    pub(crate) p99_ms: f64,
    pub(crate) min_ms: f64,
    pub(crate) max_ms: f64,
    pub(crate) mean_ms: f64,
    pub(crate) run_medians_ms: Vec<f64>,
    pub(crate) repeated_run_stddev_ms: f64,
    pub(crate) repeated_run_iqr_ms: f64,
    pub(crate) repeated_run_min_p50_ms: f64,
    pub(crate) repeated_run_max_p50_ms: f64,
}

/// Computes linear-interpolated percentile in `[0.0, 100.0]` over a sorted slice.
pub(crate) fn percentile_sorted(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0];
    }
    let clamped = pct.clamp(0.0, 100.0);
    let rank = (clamped / 100.0) * (sorted.len() - 1) as f64;
    let lo = rank.floor() as usize;
    let hi = rank.ceil() as usize;
    if lo == hi {
        sorted[lo]
    } else {
        let weight = rank - lo as f64;
        sorted[lo] + (sorted[hi] - sorted[lo]) * weight
    }
}

/// Summarizes samples grouped by repeated run (`runs[run_idx] = vec_of_ms`).
pub(crate) fn summarize_runs(runs: &[Vec<f64>]) -> LatencySummary {
    let mut all: Vec<f64> = runs
        .iter()
        .flat_map(|r| r.iter().copied())
        .filter(|v| v.is_finite())
        .collect();
    all.sort_by(f64::total_cmp);

    let mut run_medians_ms = Vec::with_capacity(runs.len());
    for run in runs {
        let mut s: Vec<f64> = run.iter().copied().filter(|v| v.is_finite()).collect();
        if !s.is_empty() {
            s.sort_by(f64::total_cmp);
            run_medians_ms.push(percentile_sorted(&s, 50.0));
        }
    }

    let mean_ms = if all.is_empty() {
        0.0
    } else {
        all.iter().sum::<f64>() / all.len() as f64
    };

    let mut sorted_medians = run_medians_ms.clone();
    sorted_medians.sort_by(f64::total_cmp);

    let repeated_run_stddev_ms = sample_stddev(&sorted_medians);
    let repeated_run_iqr_ms = if sorted_medians.is_empty() {
        0.0
    } else {
        percentile_sorted(&sorted_medians, 75.0) - percentile_sorted(&sorted_medians, 25.0)
    };
    let repeated_run_min_p50_ms = sorted_medians.first().copied().unwrap_or(0.0);
    let repeated_run_max_p50_ms = sorted_medians.last().copied().unwrap_or(0.0);

    LatencySummary {
        p50_ms: percentile_sorted(&all, 50.0),
        p95_ms: percentile_sorted(&all, 95.0),
        p99_ms: percentile_sorted(&all, 99.0),
        min_ms: all.first().copied().unwrap_or(0.0),
        max_ms: all.last().copied().unwrap_or(0.0),
        mean_ms,
        run_medians_ms,
        repeated_run_stddev_ms,
        repeated_run_iqr_ms,
        repeated_run_min_p50_ms,
        repeated_run_max_p50_ms,
    }
}

fn sample_stddev(values: &[f64]) -> f64 {
    if values.len() < 2 {
        return 0.0;
    }
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let var = values
        .iter()
        .map(|v| {
            let d = v - mean;
            d * d
        })
        .sum::<f64>()
        / (values.len() - 1) as f64;
    var.sqrt()
}

/// Parses PostgreSQL `EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)` output.
///
/// PostgreSQL's root `"Plan"` object already aggregates buffer and WAL counters
/// across all child nodes (`include_children` semantics in `explain.c`), so we
/// read the root `"Plan"` node directly (plus `"Planning"` buffers if present)
/// rather than summing descendants and double-counting.
pub(crate) fn parse_explain_json(
    raw: &Value,
    explain_file: Option<String>,
) -> Result<ExplainSummary, String> {
    let entry = raw
        .as_array()
        .and_then(|arr| arr.first())
        .ok_or_else(|| "EXPLAIN JSON root must be a non-empty array".to_owned())?;
    let plan = entry
        .get("Plan")
        .ok_or_else(|| "EXPLAIN JSON entry missing 'Plan' object".to_owned())?;
    let planning = entry.get("Planning");

    let planning_time_ms = entry
        .get("Planning Time")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    let execution_time_ms = entry
        .get("Execution Time")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);

    let root_u64 = |key: &str| plan.get(key).and_then(Value::as_u64).unwrap_or(0);
    let plan_u64 = |key: &str| {
        planning
            .and_then(|p| p.get(key))
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };

    Ok(ExplainSummary {
        planning_time_ms,
        execution_time_ms,
        shared_hit_blocks: root_u64("Shared Hit Blocks") + plan_u64("Shared Hit Blocks"),
        shared_read_blocks: root_u64("Shared Read Blocks") + plan_u64("Shared Read Blocks"),
        shared_dirtied_blocks: root_u64("Shared Dirtied Blocks")
            + plan_u64("Shared Dirtied Blocks"),
        shared_written_blocks: root_u64("Shared Written Blocks")
            + plan_u64("Shared Written Blocks"),
        local_hit_blocks: root_u64("Local Hit Blocks") + plan_u64("Local Hit Blocks"),
        local_read_blocks: root_u64("Local Read Blocks") + plan_u64("Local Read Blocks"),
        temp_read_blocks: root_u64("Temp Read Blocks") + plan_u64("Temp Read Blocks"),
        temp_written_blocks: root_u64("Temp Written Blocks") + plan_u64("Temp Written Blocks"),
        wal_records: root_u64("WAL Records"),
        wal_fpi: root_u64("WAL FPI"),
        wal_bytes: root_u64("WAL Bytes"),
        plan_rows: root_u64("Plan Rows"),
        actual_rows: root_u64("Actual Rows"),
        root_node_type: plan
            .get("Node Type")
            .and_then(Value::as_str)
            .unwrap_or("Unknown")
            .to_owned(),
        explain_file,
    })
}

/// Snapshot of process CPU/memory counters taken before and after a phase.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ResourceSnapshot {
    user_ms: f64,
    system_ms: f64,
    max_rss_bytes: Option<u64>,
}

impl ResourceSnapshot {
    pub(crate) fn capture() -> Self {
        #[cfg(unix)]
        {
            let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
            // SAFETY: `getrusage` writes into the valid `rusage` struct pointer for `RUSAGE_SELF`.
            let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
            if rc == 0 {
                // SAFETY: `rc == 0` guarantees `usage` was initialized by the kernel.
                let u = unsafe { usage.assume_init() };
                let user_ms =
                    (u.ru_utime.tv_sec as f64) * 1_000.0 + (u.ru_utime.tv_usec as f64) / 1_000.0;
                let system_ms =
                    (u.ru_stime.tv_sec as f64) * 1_000.0 + (u.ru_stime.tv_usec as f64) / 1_000.0;
                #[cfg(target_os = "macos")]
                let max_rss_bytes = u64::try_from(u.ru_maxrss).ok();
                #[cfg(not(target_os = "macos"))]
                let max_rss_bytes = u64::try_from(u.ru_maxrss).ok().map(|kb| kb * 1024);
                return Self {
                    user_ms,
                    system_ms,
                    max_rss_bytes,
                };
            }
        }
        Self {
            user_ms: 0.0,
            system_ms: 0.0,
            max_rss_bytes: None,
        }
    }

    pub(crate) fn delta_since(self, earlier: Self) -> ResourceUsageSummary {
        ResourceUsageSummary {
            cpu_user_ms: (self.user_ms - earlier.user_ms).max(0.0),
            cpu_system_ms: (self.system_ms - earlier.system_ms).max(0.0),
            max_rss_bytes: self.max_rss_bytes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn summarizes_percentiles_and_repeated_run_uncertainty() {
        let runs = vec![
            vec![10.0, 20.0, 30.0],
            vec![12.0, 22.0, 32.0],
            vec![14.0, 24.0, 34.0],
        ];
        let summary = summarize_runs(&runs);
        assert!((summary.p50_ms - 22.0).abs() < 1e-9);
        assert!((summary.min_ms - 10.0).abs() < 1e-9);
        assert!((summary.max_ms - 34.0).abs() < 1e-9);
        assert_eq!(summary.run_medians_ms, vec![20.0, 22.0, 24.0]);
        assert!((summary.repeated_run_stddev_ms - 2.0).abs() < 1e-9);
        assert!((summary.repeated_run_iqr_ms - 2.0).abs() < 1e-9);
    }

    #[test]
    fn parses_explain_json_without_double_counting_children() {
        let sample = json!([{
            "Plan": {
                "Node Type": "Limit",
                "Plan Rows": 21,
                "Actual Rows": 21,
                "Shared Hit Blocks": 120,
                "Shared Read Blocks": 4,
                "WAL Records": 2,
                "WAL FPI": 1,
                "WAL Bytes": 512,
                "Plans": [{
                    "Node Type": "Bitmap Heap Scan",
                    "Shared Hit Blocks": 120,
                    "Shared Read Blocks": 4
                }]
            },
            "Planning": {
                "Shared Hit Blocks": 5
            },
            "Planning Time": 0.42,
            "Execution Time": 3.75
        }]);
        let parsed = parse_explain_json(&sample, Some("broad_term.explain.json".to_owned()))
            .expect("valid explain json");
        assert_eq!(parsed.root_node_type, "Limit");
        assert_eq!(parsed.shared_hit_blocks, 125); // 120 root + 5 planning, NOT 245!
        assert_eq!(parsed.shared_read_blocks, 4);
        assert_eq!(parsed.wal_bytes, 512);
        assert_eq!(parsed.actual_rows, 21);
        assert!((parsed.execution_time_ms - 3.75).abs() < 1e-9);
    }
}
