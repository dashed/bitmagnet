//! Merges layers without DuckDB, in memory. So `fold` and `merge-base` work in a build without
//! the `duckdb-sort` feature too, for a tree that is small enough.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::Path;

use anyhow::{ensure, Context, Result};
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{UInt32Type, UInt64Type};
use bitmagnet_model::BlobFile;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::duck::{Limits, SortLimits};
use crate::export::Sinks;
use crate::fact::SortMode;
use crate::generation::Layer;
use crate::schema::col;

/// Of all layers together, compressed.
const MAX_BYTES: u64 = 64 << 20;

/// How many a fold takes at once.
pub(crate) fn most_bytes(most: SortLimits) -> Result<u64> {
    Ok(Limits::within(most)?.fold_inputs().min(MAX_BYTES))
}

/// The oldest layer comes first. A layer hides what older ones say of each torrent in its
/// tombstones. Without a base among them, the result has all tombstones.
pub(crate) fn merge(layers: &[Layer], out_dir: &Path, _: SortLimits) -> Result<()> {
    let mut bytes = 0;
    for layer in layers {
        bytes += layer.size()?;
    }
    ensure!(
        bytes <= MAX_BYTES,
        "these layers have {bytes} bytes, and without the `duckdb-sort` feature this can only \
         merge {MAX_BYTES}"
    );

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

    let is_segment = layers.iter().all(|layer| layer.tombstones.is_some());
    let mut sinks = Sinks::create(out_dir, SortMode::InMemory, is_segment)?;
    for (hash, files) in torrents {
        sinks.push_torrent(&hash, Ok(files))?;
    }
    if is_segment {
        for hash in &changed {
            sinks.push_deleted(hash)?;
        }
    }
    sinks.finish_segment(out_dir)?;
    Ok(())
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
