//! Canonical evaluation of Parquet generation layers (base + delta/segment tombstones and facts).
//!
//! Layers are ordered oldest first. A newer layer's tombstones hide what older layers said of
//! each tombstoned `info_hash`, and its fact rows supply the replacement files (or none for a
//! deleted torrent). Both [`crate::small_fold`] and tests share this definition.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::Path;

use anyhow::{Context, Result};
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{UInt32Type, UInt64Type};
use bitmagnet_model::BlobFile;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::generation::Layer;
use crate::schema::col;

pub(crate) type TorrentFiles = BTreeMap<String, Vec<BlobFile>>;

/// Evaluates `layers` (oldest first) into the effective `(info_hash -> files)` map and the
/// union of all tombstoned hashes across non-base layers.
pub(crate) fn eval_layers(layers: &[Layer]) -> Result<(TorrentFiles, BTreeSet<String>)> {
    let mut torrents: BTreeMap<String, Vec<BlobFile>> = BTreeMap::new();
    let mut changed = BTreeSet::new();
    for layer in layers {
        if let Some(tombstones) = &layer.tombstones {
            for batch in batches(tombstones)? {
                for hash in texts(&batch, col::INFO_HASH)?.into_iter().flatten() {
                    torrents.remove(&hash);
                    changed.insert(hash);
                }
            }
        }
        for batch in batches(&layer.fact)? {
            read_files(&batch, &mut torrents)?;
        }
    }
    Ok((torrents, changed))
}

fn read_files(batch: &RecordBatch, torrents: &mut BTreeMap<String, Vec<BlobFile>>) -> Result<()> {
    let hashes = texts(batch, col::INFO_HASH)?;
    let paths = texts(batch, col::PATH)?;
    let extensions = texts(batch, col::EXTENSION)?;
    let indexes = column(batch, col::FILE_INDEX)?.as_primitive::<UInt32Type>();
    let sizes = column(batch, col::SIZE)?.as_primitive::<UInt64Type>();
    let rows = hashes.into_iter().zip(paths).zip(extensions).enumerate();
    for (row, ((hash, path), extension)) in rows {
        let file = BlobFile {
            index: indexes.value(row),
            path: path.context("a file without a path")?,
            extension: extension.unwrap_or_default(),
            size: sizes.value(row),
        };
        let hash = hash.context("a file without a torrent")?;
        torrents.entry(hash).or_default().push(file);
    }
    Ok(())
}

fn batches(file: &Path) -> Result<Vec<RecordBatch>> {
    let read = || -> Result<Vec<RecordBatch>> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(file)?)?.build()?;
        Ok(reader.collect::<Result<_, _>>()?)
    };
    read().with_context(|| format!("reading {}", file.display()))
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a arrow::array::ArrayRef> {
    batch
        .column_by_name(name)
        .with_context(|| format!("no column {name}"))
}

/// DuckDB writes the same columns, and Arrow reads them as the same types.
fn texts(batch: &RecordBatch, name: &str) -> Result<Vec<Option<String>>> {
    let texts = arrow::compute::cast(column(batch, name)?, &arrow::datatypes::DataType::Utf8)?;
    let texts = texts.as_string::<i32>();
    Ok(texts.iter().map(|text| text.map(str::to_owned)).collect())
}

#[cfg(test)]
mod histories {
    use std::collections::BTreeMap;

    use anyhow::{ensure, Result};
    use bitmagnet_campaign::prelude::gens;
    use bitmagnet_campaign::prelude::*;
    use bitmagnet_campaign::{assert_seen, Refusal, Seen};
    use bitmagnet_model::BlobFile;
    use tempfile::tempdir;

    use super::eval_layers;
    use crate::duck::SortLimits;
    use crate::export::Sinks;
    use crate::fact::SortMode;
    use crate::generation::{Kind, Layout};
    use crate::publish::Change;
    use crate::seal::{run_fold, run_merge_base};

    const TORRENTS: u8 = 4;
    const VERSIONS: u8 = 3;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Op {
        Upsert { torrent: u8, version: u8 },
        Delete { torrent: u8 },
        Fold,
        MergeBase,
    }

    fn hash_of(torrent: u8) -> String {
        format!("{torrent:040x}")
    }

    fn files_of(torrent: u8, version: u8) -> Vec<BlobFile> {
        let count = u32::from(version) + 1;
        (0..count)
            .map(|index| BlobFile {
                index,
                path: format!("t{torrent}/v{version}/file_{index}.mkv"),
                extension: "mkv".to_owned(),
                size: u64::from(torrent) * 1_000 + u64::from(version) * 100 + u64::from(index) + 1,
            })
            .collect()
    }

    fn canonical(mut map: BTreeMap<String, Vec<BlobFile>>) -> BTreeMap<String, Vec<BlobFile>> {
        for files in map.values_mut() {
            files.sort_by_key(|file| file.index);
        }
        map
    }

    fn history(g: &mut Source) -> Vec<Op> {
        let len = g.draw(&gens::int(4usize..=10usize));
        let mut ops = Vec::with_capacity(len);
        for _ in 0..len {
            let op = match g.draw(&gens::int(0u8..=9u8)) {
                0..=4 => Op::Upsert {
                    torrent: g.draw(&gens::int(1u8..=TORRENTS)),
                    version: g.draw(&gens::int(0u8..VERSIONS)),
                },
                5..=6 => Op::Delete {
                    torrent: g.draw(&gens::int(1u8..=TORRENTS)),
                },
                7..=8 => Op::Fold,
                _ => Op::MergeBase,
            };
            ops.push(op);
        }
        ops
    }

    fn check_history(ops: &[Op], seen: &mut Seen) -> Result<()> {
        let dir = tempdir()?;
        let layout = Layout::new(dir.path());
        let mut expected: BTreeMap<String, Vec<BlobFile>> = BTreeMap::new();
        let mut ever_deleted = std::collections::BTreeSet::new();

        // Start with a base containing torrent 1 version 0 so deletes/recrawls against base happen immediately.
        let base_hash = hash_of(1);
        let base_files = files_of(1, 0);
        expected.insert(base_hash.clone(), base_files.clone());
        let draft = layout.draft(Kind::Base)?;
        let mut sinks = Sinks::create(draft.dir(), SortMode::InMemory, false)?;
        sinks.push_torrent(&base_hash, Ok(base_files))?;
        sinks.finish(draft.dir())?;
        layout.publish(Change::Rebuild {
            base: draft.finish()?,
            until: 1,
        })?;

        let mut cut = 1i64;
        for &op in ops {
            match op {
                Op::Upsert { torrent, version } => {
                    let hash = hash_of(torrent);
                    let files = files_of(torrent, version);
                    if expected.contains_key(&hash) {
                        seen.mark(true, "recrawl");
                    } else if ever_deleted.contains(&hash) {
                        seen.mark(true, "reinsert_after_delete");
                    } else {
                        seen.mark(true, "insert");
                    }
                    expected.insert(hash.clone(), files.clone());

                    let draft = layout.draft(Kind::Segment)?;
                    let mut sinks = Sinks::create(draft.dir(), SortMode::InMemory, true)?;
                    sinks.push_torrent(&hash, Ok(files))?;
                    sinks.finish_segment(draft.dir())?;
                    layout.publish(Change::Seal {
                        segment: draft.finish()?,
                        from: cut,
                        to: cut + 1,
                    })?;
                    cut += 1;
                }
                Op::Delete { torrent } => {
                    let hash = hash_of(torrent);
                    if expected.remove(&hash).is_some() {
                        ever_deleted.insert(hash.clone());
                        seen.mark(true, "delete_existing");
                    } else {
                        seen.mark(true, "delete_absent");
                    }

                    let draft = layout.draft(Kind::Segment)?;
                    let mut sinks = Sinks::create(draft.dir(), SortMode::InMemory, true)?;
                    sinks.push_deleted(&hash)?;
                    sinks.finish_segment(draft.dir())?;
                    layout.publish(Change::Seal {
                        segment: draft.finish()?,
                        from: cut,
                        to: cut + 1,
                    })?;
                    cut += 1;
                }
                Op::Fold => {
                    let folded = run_fold(&layout, 0, SortLimits::default())?;
                    if !folded.is_empty() {
                        seen.mark(true, "folded");
                    }
                }
                Op::MergeBase => {
                    if run_merge_base(&layout, SortLimits::default())?.is_some() {
                        seen.mark(true, "merged_base");
                    }
                }
            }

            let names = layout.begin()?;
            let layers = layout.layers(&names);
            let (actual, _) = eval_layers(&layers)?;
            ensure!(
                canonical(actual) == canonical(expected.clone()),
                "layer evaluation diverged from algebra after {op:?}"
            );
        }

        // Always finish with a fold + merge-base check to guarantee folded and merged files agree.
        let _ = run_fold(&layout, 0, SortLimits::default())?;
        let names = layout.begin()?;
        let (after_fold, _) = eval_layers(&layout.layers(&names))?;
        ensure!(
            canonical(after_fold) == canonical(expected.clone()),
            "folded layers diverged from algebra"
        );

        let _ = run_merge_base(&layout, SortLimits::default())?;
        let names = layout.begin()?;
        let (after_merge, _) = eval_layers(&layout.layers(&names))?;
        ensure!(
            canonical(after_merge) == canonical(expected),
            "merged base diverged from algebra"
        );
        Ok(())
    }

    #[test]
    fn generated_layers_match_unfolded_folded_and_merged_files() {
        let config = Config::default()
            .name("parquet_layers")
            .seed(2026_1231)
            .tests(48)
            .no_regressions();
        let report = bitmagnet_campaign::run(&config, history, |ops: Vec<Op>| {
            let mut seen = Seen::nothing();
            check_history(&ops, &mut seen)
                .map(|()| seen)
                .map_err(Refusal::from_message)
        });
        assert_seen(
            &report,
            [
                ("insert", 1),
                ("recrawl", 1),
                ("delete_existing", 1),
                ("reinsert_after_delete", 1),
                ("folded", 1),
                ("merged_base", 1),
            ],
        );
    }
}
