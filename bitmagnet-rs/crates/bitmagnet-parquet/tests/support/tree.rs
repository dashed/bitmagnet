//! Reads a published tree as the file-search server does, without any code of the crate.
//!
//! `base/current`, the manifest and `delta/current` name the layers. A torrent is what the
//! newest layer says that lists it: a segment and a delta list every torrent that changed, and
//! have the files of those that still exist. Every column of every file is read, and the
//! aggregates must fit the files.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Context as _, Result};
use arrow::array::{Array as _, AsArray as _, RecordBatch};
use arrow::datatypes::{UInt32Type, UInt64Type};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// The names that a reader or the next run goes by, below the root of a tree.
pub(crate) const BASE: &str = "base/current";
pub(crate) const DELTA: &str = "delta/current";
pub(crate) const MANIFEST: &str = "manifest";
pub(crate) const WATERMARK: &str = "watermark";
pub(crate) const NAMES: [&str; 4] = [BASE, DELTA, MANIFEST, WATERMARK];

/// The files of a torrent: path and size.
pub(crate) type Files = Vec<(String, u64)>;

/// What a generation or a segment says of each torrent that it lists. `None` is a torrent that
/// does not exist any more.
pub(crate) type Layer = BTreeMap<String, Option<Files>>;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Segment {
    pub(crate) version: u64,
    pub(crate) from: i64,
    pub(crate) to: i64,
    pub(crate) tier: u8,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Manifest {
    pub(crate) base_cut: i64,
    pub(crate) segments: Vec<Segment>,
}

impl Manifest {
    /// The changes up to here are in the base and the segments.
    pub(crate) fn cut(&self) -> i64 {
        self.segments.last().map_or(self.base_cut, |last| last.to)
    }
}

/// The directory that `base/current` or `delta/current` names, if there is one.
pub(crate) fn current(root: &Path, name: &str) -> Result<Option<PathBuf>> {
    let link = root.join(name);
    match std::fs::read_link(&link) {
        Ok(target) => Ok(Some(link.with_file_name(target))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| link.display().to_string()),
    }
}

pub(crate) fn manifest(root: &Path) -> Result<Option<Manifest>> {
    let text = match std::fs::read_to_string(root.join(MANIFEST)) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context(MANIFEST),
    };
    let number = |word: &str| -> Result<i64> {
        word.trim_start_matches('v')
            .parse::<i64>()
            .with_context(|| format!("the manifest has {word:?}"))
    };
    let mut lines = text.lines();
    ensure!(
        lines.next() == Some("bmfs-manifest v1"),
        "the manifest begins with something else: {text:?}"
    );
    let mut found = Manifest {
        base_cut: 0,
        segments: Vec::new(),
    };
    let mut has_base = false;
    for line in lines {
        match line.split_whitespace().collect::<Vec<_>>()[..] {
            ["mver", _] => {}
            ["base", _, "cut", cut] => {
                found.base_cut = number(cut)?;
                has_base = true;
            }
            ["seg", version, "from", from, "to", to, "tier", tier] => {
                found.segments.push(Segment {
                    version: u64::try_from(number(version)?)?,
                    from: number(from)?,
                    to: number(to)?,
                    tier: u8::try_from(number(tier)?)?,
                });
            }
            _ => bail!("the manifest has {line:?}"),
        }
    }
    ensure!(has_base, "the manifest names no base");
    // The version of the program before this one refuses to fold otherwise.
    ensure!(
        found
            .segments
            .is_sorted_by_key(|segment| Reverse(segment.tier)),
        "a newer segment has a higher tier: {text}"
    );
    Ok(Some(found))
}

/// `None` if there is none.
pub(crate) fn watermark(root: &Path) -> Result<Option<i64>> {
    match std::fs::read_to_string(root.join(WATERMARK)) {
        Ok(text) => Ok(Some(
            text.trim()
                .parse()
                .with_context(|| format!("the watermark has {text:?}"))?,
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).context(WATERMARK),
    }
}

pub(crate) fn segment(root: &Path, segment: &Segment) -> Result<Layer> {
    layer(
        &root.join("seg").join(format!("v{}", segment.version)),
        true,
    )
}

/// A generation or a segment. A base lists no torrents, and only has files.
pub(crate) fn layer(dir: &Path, lists: bool) -> Result<Layer> {
    let mut found = Layer::new();
    if lists {
        for batch in batches(&dir.join("tombstones.parquet"))? {
            for hash in texts(&batch, "info_hash")? {
                found.insert(hash.context("a hash")?, None);
            }
        }
    }
    let mut totals: BTreeMap<(String, Option<String>), (u64, u64, u64)> = BTreeMap::new();
    for batch in batches(&dir.join("fact.parquet"))? {
        let hashes = texts(&batch, "info_hash")?;
        let paths = texts(&batch, "path")?;
        let extensions = texts(&batch, "extension")?;
        let sizes = numbers(&batch, "size")?;
        let indexes = column(&batch, "file_index")?.as_primitive::<UInt32Type>();
        let padding = column(&batch, "is_padding")?.as_boolean();
        for row in 0..batch.num_rows() {
            let hash = hashes[row].clone().context("a hash")?;
            if !padding.value(row) {
                let total = totals
                    .entry((hash.clone(), extensions[row].clone()))
                    .or_default();
                total.0 += 1;
                total.1 += sizes[row];
                total.2 = total.2.max(sizes[row]);
            }
            let files = found.entry(hash).or_default().get_or_insert_default();
            let at = indexes.value(row) as usize;
            if files.len() <= at {
                files.resize(at + 1, (String::new(), 0));
            }
            files[at] = (paths[row].clone().context("a path")?, sizes[row]);
        }
    }
    let mut aggregates = BTreeMap::new();
    for batch in batches(&dir.join("agg_torrent_ext.parquet"))? {
        let hashes = texts(&batch, "info_hash")?;
        let extensions = texts(&batch, "extension")?;
        let counts = numbers(&batch, "file_count")?;
        let sums = numbers(&batch, "total_size")?;
        let largest = numbers(&batch, "max_size")?;
        for row in 0..batch.num_rows() {
            aggregates.insert(
                (
                    hashes[row].clone().context("a hash")?,
                    extensions[row].clone(),
                ),
                (counts[row], sums[row], largest[row]),
            );
        }
    }
    ensure!(
        aggregates == totals,
        "the aggregates are not those of the files"
    );
    Ok(found)
}

/// What a reader finds with these layers, the oldest first.
pub(crate) fn layered(layers: impl IntoIterator<Item = Layer>) -> BTreeMap<String, Files> {
    let mut found = Layer::new();
    for layer in layers {
        found.extend(layer);
    }
    found
        .into_iter()
        .filter_map(|(hash, files)| Some((hash, files?)))
        .collect()
}

/// The directories of generations and segments that no name leads to.
pub(crate) fn spares(root: &Path) -> Result<BTreeSet<PathBuf>> {
    let mut named = BTreeSet::new();
    named.extend(current(root, BASE)?);
    named.extend(current(root, DELTA)?);
    for segment in manifest(root)?
        .map(|found| found.segments)
        .unwrap_or_default()
    {
        named.insert(root.join("seg").join(format!("v{}", segment.version)));
    }
    let mut spares = BTreeSet::new();
    for kind in ["base", "delta", "seg"] {
        for entry in std::fs::read_dir(root.join(kind))? {
            let path = entry?.path();
            if path.is_dir() && !path.is_symlink() && !named.contains(&path) {
                spares.insert(path);
            }
        }
    }
    Ok(spares)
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

fn texts(batch: &RecordBatch, name: &str) -> Result<Vec<Option<String>>> {
    let texts = column(batch, name)?.as_string::<i32>();
    Ok(texts.iter().map(|text| text.map(str::to_owned)).collect())
}

fn numbers(batch: &RecordBatch, name: &str) -> Result<Vec<u64>> {
    let numbers = column(batch, name)?.as_primitive::<UInt64Type>();
    ensure!(numbers.null_count() == 0, "{name} has a null");
    Ok(numbers.values().to_vec())
}
