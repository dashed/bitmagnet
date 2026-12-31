//! Merges layers without DuckDB, in memory. So `fold` and `merge-base` work in a build without
//! the `duckdb-sort` feature too, for a tree that is small enough.

use std::path::Path;

use anyhow::{ensure, Result};

use crate::duck::{Limits, SortLimits};
use crate::fact::SortMode;
use crate::generation::Layer;
use crate::layers::eval_layers;
use crate::sinks::Sinks;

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

    let (torrents, changed) = eval_layers(layers)?;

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
