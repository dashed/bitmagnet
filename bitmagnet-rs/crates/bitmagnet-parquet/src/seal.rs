//! Sealed segments: writing one, folding several into one, and merging them into the base.

#[cfg(any(feature = "duckdb-sort", test))]
use std::path::Path;

use anyhow::{Context, Result};
use bitmagnet_db::{stream_changed_torrents, PgPool};

#[cfg(any(feature = "duckdb-sort", test))]
use crate::duck::text_of;
use crate::duck::SortLimits;
use crate::export::{changes, BuildStats, CARVE_LAG_SECS};
#[cfg(feature = "duckdb-sort")]
use crate::generation::artifact;
use crate::generation::{Kind, Layer, Layout, Names};
use crate::manifest::{BaseEntry, SegmentEntry};
use crate::publish::Change;

/// What a seal did.
#[derive(Debug, Clone)]
pub enum SealOutcome {
    /// Nothing, because too little has changed since the last one.
    Skipped {
        changed_torrents: u64,
        lag_secs: i64,
    },
    Sealed {
        segment: SegmentEntry,
        stats: BuildStats,
        manifest_mver: u64,
    },
}

/// What replaced `input_count` layers.
#[derive(Debug, Clone)]
pub struct Merged<T> {
    pub input_count: usize,
    pub output: T,
    pub manifest_mver: u64,
}

/// Which layered SELECT to build.
#[cfg(any(feature = "duckdb-sort", test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LayeredArtifact {
    Fact,
    AggTorrentExt,
}

/// Publishes a segment with the changes from where `names` ends up to `until`. `deleted` are the
/// torrents that were deleted in that time.
#[allow(clippy::too_many_arguments)]
pub async fn run_seal(
    pool: &PgPool,
    layout: &Layout,
    names: &Names,
    until: i64,
    deleted: &[String],
    page_size: i64,
    min_torrents: u64,
    max_lag_secs: i64,
) -> Result<SealOutcome> {
    names
        .base
        .as_ref()
        .context("there is no base yet, `bitmagnet-parquet compact` makes one")?;
    let since = names.cut;
    let lag_secs = until - since;
    if lag_secs <= 0 {
        return Ok(SealOutcome::Skipped {
            changed_torrents: 0,
            lag_secs: 0,
        });
    }
    if lag_secs < max_lag_secs {
        let changed_torrents =
            count_changed_torrents_up_to(pool, since, until, page_size, min_torrents).await?;
        if should_skip_seal(changed_torrents, lag_secs, min_torrents, max_lag_secs) {
            return Ok(SealOutcome::Skipped {
                changed_torrents,
                lag_secs,
            });
        }
    }
    let draft = layout.draft(Kind::Segment)?;
    let sinks = changes(pool, draft.dir(), since, until, deleted, page_size).await?;
    let stats = sinks.finish_segment(draft.dir())?;
    let names = layout.publish(Change::Seal {
        segment: draft.finish()?,
        from: since,
        to: until,
    })?;
    let manifest = names.manifest.context("no manifest after a seal")?;
    let segment = manifest
        .segments
        .last()
        .context("no segment after a seal")?;
    Ok(SealOutcome::Sealed {
        segment: segment.clone(),
        stats,
        manifest_mver: manifest.mver,
    })
}

/// Compute the lagged seal end used by the CLI.
pub fn default_seal_window_end(now_epoch: i64) -> i64 {
    now_epoch - CARVE_LAG_SECS
}

/// Low-volume guard from spec §5.1.
fn should_skip_seal(
    changed_torrents: u64,
    lag_secs: i64,
    min_torrents: u64,
    max_lag_secs: i64,
) -> bool {
    changed_torrents < min_torrents && lag_secs < max_lag_secs
}

async fn count_changed_torrents_up_to(
    pool: &PgPool,
    since: i64,
    window_end: i64,
    page_size: i64,
    limit: u64,
) -> Result<u64> {
    if limit == 0 {
        return Ok(0);
    }
    let mut count = 0u64;
    let mut cursor = None;
    let page_size = page_size.max(1);
    loop {
        let remaining = limit.saturating_sub(count).max(1);
        let page_limit = page_size.min(remaining as i64);
        let page = stream_changed_torrents(pool, since, window_end, cursor.as_ref(), page_limit)
            .await
            .context("counting changed torrents for seal skip guard")?;
        if page.is_empty() {
            break;
        }
        count += page.len() as u64;
        if count >= limit {
            break;
        }
        cursor = page.last().map(|r| r.info_hash);
    }
    Ok(count)
}

/// Merges the segments of `tier`, the oldest first, as many at once as fit in memory, until at
/// most one is left. One that is too large to be merged only gets the next tier. Each step is
/// published by itself, so a run that is killed leaves less to do for the next.
pub fn run_fold(
    layout: &Layout,
    tier: u8,
    limits: SortLimits,
) -> Result<Vec<Merged<SegmentEntry>>> {
    let most = most_bytes_to_fold(limits)?;
    let mut names = layout.begin()?;
    let mut done = Vec::new();
    loop {
        let sizes: Result<Vec<u64>> = names
            .segments()
            .iter()
            .map(|entry| layout.segment(entry).size())
            .collect();
        let Some(run) = next_to_fold(names.segments(), &sizes?, tier, most) else {
            return Ok(done);
        };
        let inputs = names.segments()[run].to_vec();
        let (first, input_count) = (inputs[0].from, inputs.len());
        let change = if let [alone] = &inputs[..] {
            Change::Raise(alone.clone())
        } else {
            let layers: Vec<Layer> = inputs.iter().map(|entry| layout.segment(entry)).collect();
            let draft = layout.draft(Kind::Segment)?;
            write_merged(&layers, draft.dir(), limits)?;
            let output = draft.finish()?;
            Change::Fold { inputs, output }
        };
        names = layout.publish(change)?;
        let manifest = names.manifest.as_ref();
        let manifest = manifest.context("no manifest after a fold")?;
        let output = manifest.segments.iter().find(|entry| entry.from == first);
        done.push(Merged {
            input_count,
            output: output.context("no segment after a fold")?.clone(),
            manifest_mver: manifest.mver,
        });
    }
}

/// Of the first two segments of `tier` that are next to each other, the older one, and those after
/// it that have at most `most` bytes together with it. Alone, it does not have to be merged.
///
/// So the tiers never grow from old to new. The version of this tool before this one refuses to
/// fold otherwise.
fn next_to_fold(
    segments: &[SegmentEntry],
    sizes: &[u64],
    tier: u8,
    most: u64,
) -> Option<std::ops::Range<usize>> {
    let is_ours = |at: usize| segments.get(at).is_some_and(|entry| entry.tier == tier);
    let first = (0..segments.len()).find(|at| is_ours(*at) && is_ours(at + 1))?;
    let mut bytes = 0_u64;
    let fits = (first..segments.len()).take_while(|at| {
        bytes = bytes.saturating_add(sizes[*at]);
        is_ours(*at) && bytes <= most
    });
    Some(first..first + fits.count().max(1))
}

/// Makes a new base out of the base and all segments. `None` if there are no segments.
pub fn run_merge_base(layout: &Layout, limits: SortLimits) -> Result<Option<Merged<BaseEntry>>> {
    let names = layout.begin()?;
    if names.segments().is_empty() {
        return Ok(None);
    }
    // The delta is not a part of the base yet.
    let layers = layout.layers(&Names {
        delta: None,
        ..names.clone()
    });
    let draft = layout.draft(Kind::Base)?;
    write_merged(&layers, draft.dir(), limits)?;
    let names = layout.publish(Change::Merge {
        base: draft.finish()?,
        found: names,
    })?;
    let manifest = names.manifest.context("no manifest after a merge")?;
    Ok(Some(Merged {
        input_count: layers.len(),
        output: manifest.base,
        manifest_mver: manifest.mver,
    }))
}

/// Build the rank-aware SELECT for one folded artifact: a row from layer `i`
/// survives unless a NEWER layer's tombstones list its torrent.
///
/// One multi-file scan per artifact kind and a single anti-join on the layer
/// rank, so the plan does not grow with the input count. The earlier per-layer
/// `NOT EXISTS` over a UNION of newer tombstones planned one hash anti-join per
/// layer and re-scanned every newer tombstone file for each one: 19 joins and
/// 210 Parquet scans for 20 inputs. The rank comes from a `CASE` on the scanned
/// `filename`; an unmapped file fails instead of silently keeping superseded
/// rows.
#[cfg(any(feature = "duckdb-sort", test))]
fn layered_select_sql(layers: &[Layer], artifact: LayeredArtifact) -> Result<String> {
    if layers.is_empty() {
        anyhow::bail!("layered SELECT requires at least one layer");
    }
    let columns = match artifact {
        LayeredArtifact::Fact => "info_hash, file_index, path, extension, size, is_padding",
        LayeredArtifact::AggTorrentExt => "info_hash, extension, file_count, total_size, max_size",
    };
    let data: Vec<(usize, &Path)> = layers
        .iter()
        .map(|layer| match artifact {
            LayeredArtifact::Fact => layer.fact.as_path(),
            LayeredArtifact::AggTorrentExt => layer.agg_torrent_ext.as_path(),
        })
        .enumerate()
        .collect();
    // The oldest layer's tombstones hide nothing: no input is older than it.
    let tombstones: Vec<(usize, &Path)> = layers
        .iter()
        .enumerate()
        .skip(1)
        .filter_map(|(rank, layer)| layer.tombstones.as_deref().map(|t| (rank, t)))
        .collect();
    if tombstones.is_empty() {
        return Ok(format!(
            "SELECT {columns} FROM read_parquet({})",
            path_list(&data)
        ));
    }
    Ok(format!(
        "SELECT {columns} FROM (\nSELECT {columns}, {} AS layer FROM read_parquet({}, filename = true)\n) AS r\n\
         ANTI JOIN (\nSELECT info_hash, {} AS layer FROM read_parquet({}, filename = true)\n) AS t\n\
         ON t.info_hash = r.info_hash AND t.layer > r.layer",
        layer_rank(&data),
        path_list(&data),
        layer_rank(&tombstones),
        path_list(&tombstones),
    ))
}

#[cfg(any(feature = "duckdb-sort", test))]
fn path_list(files: &[(usize, &Path)]) -> String {
    let quoted: Vec<String> = files
        .iter()
        .map(|(_, path)| format!("'{}'", text_of(path)))
        .collect();
    format!("[{}]", quoted.join(", "))
}

#[cfg(any(feature = "duckdb-sort", test))]
fn layer_rank(files: &[(usize, &Path)]) -> String {
    let arms: Vec<String> = files
        .iter()
        .map(|(rank, path)| format!("WHEN '{}' THEN {rank}", text_of(path)))
        .collect();
    format!(
        "CASE filename {} ELSE error('fold: unmapped layer file ' || filename) END",
        arms.join(" ")
    )
}

/// Build the `UNION DISTINCT` tombstone SELECT for a folded segment.
#[cfg(any(feature = "duckdb-sort", test))]
fn tombstone_union_select_sql(layers: &[Layer]) -> Result<String> {
    let tombs: Vec<&Path> = layers
        .iter()
        .filter_map(|l| l.tombstones.as_deref())
        .collect();
    if tombs.is_empty() {
        anyhow::bail!("tombstone union requires at least one tombstone layer");
    }
    let selects: Vec<String> = tombs
        .iter()
        .map(|p| format!("SELECT info_hash FROM read_parquet('{}')", text_of(p)))
        .collect();
    Ok(format!(
        "SELECT DISTINCT info_hash FROM (\n{}\n) AS all_tombstones",
        selects.join("\nUNION ALL\n")
    ))
}

#[cfg(feature = "duckdb-sort")]
fn copy_fact_sql(layers: &[Layer], out: &Path) -> Result<String> {
    Ok(format!(
        "COPY (
SELECT * FROM (
{}
) AS folded_fact
ORDER BY extension ASC NULLS LAST, size ASC
) TO '{}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 1000000);",
        layered_select_sql(layers, LayeredArtifact::Fact)?,
        text_of(out)
    ))
}

#[cfg(feature = "duckdb-sort")]
fn copy_agg_torrent_ext_sql(layers: &[Layer], out: &Path) -> Result<String> {
    Ok(format!(
        "COPY (
SELECT * FROM (
{}
) AS folded_agg_torrent_ext
) TO '{}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 1000000);",
        layered_select_sql(layers, LayeredArtifact::AggTorrentExt)?,
        text_of(out)
    ))
}

#[cfg(feature = "duckdb-sort")]
fn copy_tombstones_sql(layers: &[Layer], out: &Path) -> Result<String> {
    Ok(format!(
        "COPY (
{}
) TO '{}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 1000000);",
        tombstone_union_select_sql(layers)?,
        text_of(out)
    ))
}

/// Without a base among the layers, the result has all tombstones.
#[cfg(feature = "duckdb-sort")]
fn write_merged(layers: &[Layer], dir: &Path, limits: SortLimits) -> Result<()> {
    crate::duck::with_duckdb(dir, limits, |duckdb| {
        let run = |sql: String, what| duckdb.execute_batch(&sql).context(what);
        run(
            copy_fact_sql(layers, &dir.join(artifact::FACT))?,
            "merging files",
        )?;
        run(
            copy_agg_torrent_ext_sql(layers, &dir.join(artifact::AGG_TORRENT_EXT))?,
            "merging the totals of extensions",
        )?;
        if layers.iter().all(|layer| layer.tombstones.is_some()) {
            run(
                copy_tombstones_sql(layers, &dir.join(artifact::TOMBSTONES))?,
                "merging what has changed",
            )?;
        }
        Ok(())
    })
}

#[cfg(feature = "duckdb-sort")]
fn most_bytes_to_fold(most: SortLimits) -> Result<u64> {
    Ok(crate::duck::Limits::within(most)?.fold_inputs())
}

#[cfg(not(feature = "duckdb-sort"))]
use crate::small_fold::{merge as write_merged, most_bytes as most_bytes_to_fold};

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::export::Sinks;
    use crate::fact::SortMode;
    use crate::generation::artifact;
    use std::fs;

    fn segments(tiers: &[u8]) -> Vec<SegmentEntry> {
        let entry = |(at, tier): (usize, &u8)| SegmentEntry {
            version: at as u64 + 101,
            from: at as i64 + 100,
            to: at as i64 + 101,
            tier: *tier,
        };
        tiers.iter().enumerate().map(entry).collect()
    }

    #[test]
    fn a_fold_takes_the_oldest_that_fit_together() {
        let next = |tiers: &[u8], sizes: &[u64]| next_to_fold(&segments(tiers), sizes, 0, 10);
        assert_eq!(next(&[0, 0, 0], &[3, 3, 3]), Some(0..3));
        assert_eq!(next(&[0, 0, 0, 0], &[4, 4, 4, 4]), Some(0..2));
        // Those that were folded before are older.
        assert_eq!(next(&[1, 1, 0, 0, 0], &[9, 9, 4, 4, 4]), Some(2..4));
        // One that is too large does not stop the others.
        assert_eq!(next(&[0, 0, 0], &[11, 3, 3]), Some(0..1));
        assert_eq!(next(&[1, 0, 0], &[11, 3, 3]), Some(1..3));
        assert_eq!(next(&[0, 0, 0], &[3, 11, 3]), Some(0..1));
        // The last one waits for the next.
        assert_eq!(next(&[1, 1, 0], &[3, 3, 3]), None);
        assert_eq!(next(&[0], &[11]), None);
        assert_eq!(next(&[], &[]), None);
    }

    /// As in parquet_fold.spock, with every list of up to five segments.
    #[test]
    fn folding_leaves_at_most_one_segment() {
        const MOST: u64 = 4;
        for (count, sizes) in (0..=5).flat_map(|count| {
            (0..3_usize.pow(count)).map(move |list| {
                let size = move |at| [1, 2, 5][list / 3_usize.pow(at) % 3];
                (count as usize, (0..count).map(size).collect::<Vec<u64>>())
            })
        }) {
            // Some of them were folded before.
            for folded in 0..=count {
                let mut sizes = sizes.clone();
                let mut tiers = [vec![1; folded], vec![0; count - folded]].concat();
                while let Some(run) = next_to_fold(&segments(&tiers), &sizes, 0, MOST) {
                    let bytes = sizes[run.clone()].iter().sum();
                    assert!(run.len() == 1 || bytes <= MOST);
                    sizes.splice(run.clone(), [bytes]);
                    tiers.splice(run, [1]);
                    // The version before this one can go on.
                    assert!(tiers.is_sorted_by_key(|tier| std::cmp::Reverse(*tier)));
                }
                assert!(tiers.iter().filter(|tier| **tier == 0).count() <= 1);
            }
        }
    }

    #[test]
    fn min_torrents_skip_rule_matches_spec() {
        assert!(should_skip_seal(49, 3_600, 50, 86_400));
        assert!(!should_skip_seal(50, 3_600, 50, 86_400));
        assert!(!should_skip_seal(0, 86_400, 50, 86_400));
    }

    fn three_segments() -> Vec<Layer> {
        (1..=3)
            .map(|v| Layer {
                fact: format!("/g/seg/v{v}/fact.parquet").into(),
                agg_torrent_ext: format!("/g/seg/v{v}/agg_torrent_ext.parquet").into(),
                tombstones: Some(format!("/g/seg/v{v}/tombstones.parquet").into()),
            })
            .collect()
    }

    #[test]
    fn layered_rank_rule_is_one_anti_join_on_newer_tombstones() {
        let sql = layered_select_sql(&three_segments(), LayeredArtifact::Fact).unwrap();
        assert_eq!(
            sql,
            "SELECT info_hash, file_index, path, extension, size, is_padding FROM (\n\
             SELECT info_hash, file_index, path, extension, size, is_padding, \
             CASE filename WHEN '/g/seg/v1/fact.parquet' THEN 0 WHEN '/g/seg/v2/fact.parquet' THEN 1 \
             WHEN '/g/seg/v3/fact.parquet' THEN 2 ELSE error('fold: unmapped layer file ' || filename) END AS layer \
             FROM read_parquet(['/g/seg/v1/fact.parquet', '/g/seg/v2/fact.parquet', '/g/seg/v3/fact.parquet'], filename = true)\n\
             ) AS r\n\
             ANTI JOIN (\nSELECT info_hash, \
             CASE filename WHEN '/g/seg/v2/tombstones.parquet' THEN 1 WHEN '/g/seg/v3/tombstones.parquet' THEN 2 \
             ELSE error('fold: unmapped layer file ' || filename) END AS layer \
             FROM read_parquet(['/g/seg/v2/tombstones.parquet', '/g/seg/v3/tombstones.parquet'], filename = true)\n\
             ) AS t\n\
             ON t.info_hash = r.info_hash AND t.layer > r.layer"
        );
        // The oldest input's tombstones hide nothing inside the fold.
        assert!(!sql.contains("/g/seg/v1/tombstones.parquet"));
    }

    #[test]
    fn layered_select_without_newer_tombstones_is_a_plain_read() {
        let mut layers = three_segments();
        layers.truncate(1);
        layers[0].tombstones = None;
        layers.push(Layer {
            tombstones: None,
            ..three_segments().pop().unwrap()
        });
        let sql = layered_select_sql(&layers, LayeredArtifact::AggTorrentExt).unwrap();
        assert_eq!(
            sql,
            "SELECT info_hash, extension, file_count, total_size, max_size FROM \
             read_parquet(['/g/seg/v1/agg_torrent_ext.parquet', '/g/seg/v3/agg_torrent_ext.parquet'])"
        );
    }

    #[test]
    fn layered_plan_does_not_grow_with_the_input_count() {
        let layers: Vec<Layer> = (0..40)
            .map(|v| Layer {
                fact: format!("/g/seg/v{v}/fact.parquet").into(),
                agg_torrent_ext: format!("/g/seg/v{v}/agg_torrent_ext.parquet").into(),
                tombstones: (v > 0).then(|| format!("/g/seg/v{v}/tombstones.parquet").into()),
            })
            .collect();
        let sql = layered_select_sql(&layers, LayeredArtifact::Fact).unwrap();
        assert_eq!(sql.matches("read_parquet(").count(), 2);
        assert_eq!(sql.matches("ANTI JOIN").count(), 1);
        assert_eq!(sql.matches("NOT EXISTS").count(), 0);
    }

    #[test]
    fn rank_rule_fixture_keeps_only_newest_changed_hash() {
        // A changed torrent is present in each layer's fact and tombstone set.
        // The fold rule keeps a layer only when no newer tombstone mentions the
        // hash, so only the newest rank survives.
        let fact_has_hash = [true, true, true];
        let tombstone_has_hash = [true, true, true];
        let visible: Vec<usize> = fact_has_hash
            .iter()
            .enumerate()
            .filter_map(|(i, has_row)| {
                let hidden_by_newer = tombstone_has_hash[i + 1..].iter().any(|v| *v);
                (*has_row && !hidden_by_newer).then_some(i)
            })
            .collect();
        assert_eq!(visible, vec![2]);
    }

    #[test]
    fn tombstone_union_uses_distinct_all_inputs() {
        let layers = vec![
            Layer {
                fact: "a/fact.parquet".into(),
                agg_torrent_ext: "a/att.parquet".into(),
                tombstones: Some("a/tombstones.parquet".into()),
            },
            Layer {
                fact: "b/fact.parquet".into(),
                agg_torrent_ext: "b/att.parquet".into(),
                tombstones: Some("b/tombstones.parquet".into()),
            },
        ];
        let sql = tombstone_union_select_sql(&layers).unwrap();
        assert!(sql.contains("SELECT DISTINCT info_hash"));
        assert!(sql.contains("a/tombstones.parquet"));
        assert!(sql.contains("b/tombstones.parquet"));
    }

    /// Files of torrents: (info_hash, path, size).
    fn write_fold_layer(
        dir: &Path,
        files: &[(&str, &str, u64)],
        tombstones: Option<&[&str]>,
    ) -> Layer {
        fs::create_dir_all(dir).unwrap();
        let mut sinks = Sinks::create(dir, SortMode::InMemory, tombstones.is_some()).unwrap();
        for (hash, path, size) in files {
            let file = bitmagnet_model::BlobFile {
                index: 0,
                path: (*path).to_owned(),
                extension: "mkv".to_owned(),
                size: *size,
            };
            sinks.push_torrent(hash, Ok(vec![file])).unwrap();
        }
        for hash in tombstones.unwrap_or_default() {
            sinks.push_deleted(hash).unwrap();
        }
        sinks.finish_segment(dir).unwrap();
        Layer {
            fact: dir.join(artifact::FACT),
            agg_torrent_ext: dir.join(artifact::AGG_TORRENT_EXT),
            tombstones: tombstones.map(|_| dir.join(artifact::TOMBSTONES)),
        }
    }

    /// The columns of a file as text, sorted.
    fn read_sorted(file: &Path, columns: &[&str]) -> Vec<Vec<String>> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let file = fs::File::open(file).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let mut rows = Vec::new();
        for batch in reader.build().unwrap() {
            let batch = batch.unwrap();
            for row in 0..batch.num_rows() {
                let text = |name: &&str| {
                    let column = batch.column_by_name(name).unwrap();
                    arrow::util::display::array_value_to_string(column, row).unwrap()
                };
                rows.push(columns.iter().map(text).collect());
            }
        }
        rows.sort();
        rows
    }

    /// With both ways to merge: DuckDB's, and the small one in memory.
    #[test]
    fn a_merge_keeps_only_each_torrents_newest_layer() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path();
        let base = write_fold_layer(
            &root.join("base"),
            &[
                ("aa", "a/base.mkv", 10),
                ("bb", "b/base.mkv", 20),
                ("cc", "c/base.mkv", 30),
            ],
            None,
        );
        let segments = [
            // aa re-crawled, dd new
            write_fold_layer(
                &root.join("s1"),
                &[("aa", "a/s1.mkv", 11), ("dd", "d/s1.mkv", 40)],
                Some(&["aa", "dd"]),
            ),
            // an empty seal
            write_fold_layer(&root.join("s2"), &[], Some(&[])),
            // aa deleted, cc re-crawled
            write_fold_layer(
                &root.join("s3"),
                &[("cc", "c/s3.mkv", 31)],
                Some(&["aa", "cc"]),
            ),
        ];

        let folded = root.join("folded");
        fs::create_dir_all(&folded).unwrap();
        write_merged(&segments, &folded, SortLimits::default()).unwrap();
        assert_eq!(
            read_sorted(&folded.join(artifact::FACT), &["info_hash", "path"]),
            [["cc", "c/s3.mkv"], ["dd", "d/s1.mkv"]]
        );
        // The tombstones of all of them, the oldest too: they are for the base.
        assert_eq!(
            read_sorted(&folded.join(artifact::TOMBSTONES), &["info_hash"]),
            [["aa"], ["cc"], ["dd"]]
        );

        let merged = root.join("merged");
        fs::create_dir_all(&merged).unwrap();
        write_merged(
            &[&[base], &segments[..]].concat(),
            &merged,
            SortLimits::default(),
        )
        .unwrap();
        assert_eq!(
            read_sorted(&merged.join(artifact::FACT), &["info_hash", "path"]),
            [["bb", "b/base.mkv"], ["cc", "c/s3.mkv"], ["dd", "d/s1.mkv"]]
        );
        assert_eq!(
            read_sorted(
                &merged.join(artifact::AGG_TORRENT_EXT),
                &["info_hash", "max_size"]
            ),
            [["bb", "20"], ["cc", "31"], ["dd", "40"]]
        );
        assert!(!merged.join(artifact::TOMBSTONES).exists());
        assert!(!merged.join(".spill").exists());
    }
}
