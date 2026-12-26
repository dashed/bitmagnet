//! Generation manager — resolves the current immutable generation layers and
//! swaps them atomically on reload (FB-B1c).
//!
//! The sidecar never mutates a generation; it only ever *reads* the published
//! base, manifest-listed segments, and current delta from `bitmagnet-parquet`.
//! A [`Reload`] re-resolves those layers and swaps the in-memory
//! [`LoadedGeneration`] behind an `RwLock<Arc<…>>`; in-flight queries keep their
//! `Arc` until they finish, so the old Parquet stays readable until the last
//! reader drops it.

use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bitmagnet_parquet::generation::{Layer, Layout, Names};

/// One layer's server-controlled Parquet paths. The base layer has no
/// tombstones; every newer layer is torrent-granular and carries them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayerPaths {
    pub fact: String,
    pub agg_torrent_ext: String,
    pub tombstones: Option<String>,
}

/// A resolved, immutable generation layer set plus identifying metadata.
#[derive(Debug, Clone)]
pub struct LoadedGeneration {
    /// The first is the base, then come the segments, and the last is the current delta.
    pub layers: Vec<LayerPaths>,
    pub base_version: String,
    pub manifest_version: u64,
    pub segment_count: usize,
    pub delta_version: String,
    /// Epoch seconds of the loaded delta's watermark (freshness monitor).
    pub delta_watermark: i64,
}

/// Errors resolving a generation.
#[derive(Debug, thiserror::Error)]
pub enum GenError {
    #[error("no base generation published at {0}")]
    NoBase(String),
    #[error("no delta generation published at {0}")]
    NoDelta(String),
    #[error(transparent)]
    Tree(#[from] anyhow::Error),
}

fn version_of(dir: &std::path::Path) -> String {
    dir.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// The layers that the names in `layout` lead to now.
pub fn resolve(layout: &Layout) -> Result<LoadedGeneration, GenError> {
    let names = layout.names()?;
    let root = || layout.root().display().to_string();
    let base = names
        .base
        .as_deref()
        .ok_or_else(|| GenError::NoBase(root()))?;
    let delta = names
        .delta
        .as_deref()
        .ok_or_else(|| GenError::NoDelta(root()))?;
    let layers = layout.layers(&names).into_iter().map(paths_of).collect();
    Ok(LoadedGeneration {
        layers,
        base_version: version_of(base),
        manifest_version: manifest_version_of(&names),
        segment_count: names.segments().len(),
        delta_version: version_of(delta),
        delta_watermark: names.shown,
    })
}

fn manifest_version_of(names: &Names) -> u64 {
    names.manifest.as_ref().map_or(0, |manifest| manifest.mver)
}

fn paths_of(layer: Layer) -> LayerPaths {
    let text = |path: &Path| path.to_string_lossy().into_owned();
    LayerPaths {
        fact: text(&layer.fact),
        agg_torrent_ext: text(&layer.agg_torrent_ext),
        tombstones: layer.tombstones.as_deref().map(text),
    }
}

/// Holds the active generation, swappable on reload.
pub struct GenerationManager {
    layout: Layout,
    current: RwLock<Arc<LoadedGeneration>>,
}

impl GenerationManager {
    /// Open the manager over the generation `layout`, resolving the initial
    /// generation eagerly (fails if nothing has been published yet).
    pub fn open(layout: Layout) -> Result<Self, GenError> {
        let gen = Arc::new(resolve(&layout)?);
        Ok(Self {
            layout,
            current: RwLock::new(gen),
        })
    }

    /// The active generation (cheap `Arc` clone; held by a query for its life).
    pub fn current(&self) -> Arc<LoadedGeneration> {
        self.current
            .read()
            .expect("generation lock poisoned")
            .clone()
    }

    /// Loads what is published now. Returns it, and whether that is something new. If it cannot
    /// be read, the active generation stays.
    pub fn reload(&self) -> Result<(Arc<LoadedGeneration>, bool), GenError> {
        let next = Arc::new(resolve(&self.layout)?);
        let current = self.current();
        let changed = current.base_version != next.base_version
            || current.manifest_version != next.manifest_version
            || current.delta_version != next.delta_version;
        if changed {
            *self.current.write().expect("generation lock poisoned") = next.clone();
        }
        Ok((next, changed))
    }

    /// Reloads at this interval, so that a new generation is seen without any RPC. Never ends.
    pub async fn reload_every(self: Arc<Self>, interval: Duration) {
        #[expect(
            clippy::disallowed_methods,
            reason = "a steady beat, also after a failure"
        )]
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            match self.reload() {
                Ok((gen, true)) => tracing::info!(
                    base = %gen.base_version,
                    manifest_version = gen.manifest_version,
                    segment_count = gen.segment_count,
                    delta = %gen.delta_version,
                    "generation reloaded"
                ),
                Ok((_, false)) => {}
                Err(e) => tracing::warn!(error = %e, "generation reload failed; keeping current"),
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use bitmagnet_parquet::export::Sinks;
    use bitmagnet_parquet::generation::{Damaged, Kind};
    use bitmagnet_parquet::publish::{Change, Finished};
    use bitmagnet_parquet::SortMode;

    /// A tree that is deleted at the end of its test.
    pub(crate) struct Tree {
        layout: Layout,
        _dir: tempfile::TempDir,
    }

    impl std::ops::Deref for Tree {
        type Target = Layout;

        fn deref(&self) -> &Layout {
            &self.layout
        }
    }

    /// It has a base and an empty delta, both without torrents.
    pub(crate) fn tree() -> Tree {
        let dir = tempfile::tempdir().unwrap();
        let layout = Tree {
            layout: Layout::new(dir.path()),
            _dir: dir,
        };
        let base = files(&layout, Kind::Base);
        layout.publish(Change::Rebuild { base, until: 1 }).unwrap();
        layout
    }

    fn files(layout: &Layout, kind: Kind) -> Finished {
        let draft = layout.draft(kind).unwrap();
        let sinks = Sinks::create(draft.dir(), SortMode::None, kind != Kind::Base).unwrap();
        sinks.finish(draft.dir()).unwrap();
        draft.finish().unwrap()
    }

    fn seal(layout: &Layout, from: i64, to: i64) {
        let segment = files(layout, Kind::Segment);
        layout.publish(Change::Seal { segment, from, to }).unwrap();
    }

    #[test]
    fn the_layers_are_in_order() {
        let layout = tree();
        seal(&layout, 1, 150);
        let found = resolve(&layout).unwrap();
        let facts: Vec<&str> = found.layers.iter().map(|layer| &*layer.fact).collect();
        let root = layout.root().display();
        let expected = ["base/v1", "seg/v150", "delta/v150"];
        assert_eq!(
            facts,
            expected.map(|dir| format!("{root}/{dir}/fact.parquet"))
        );
        let hidden = found.layers.iter().map(|layer| layer.tombstones.is_some());
        assert_eq!(hidden.collect::<Vec<_>>(), [false, true, true]);
        assert_eq!(
            (found.base_version.as_str(), found.segment_count),
            ("v1", 1)
        );
        assert_eq!(
            (found.delta_version.as_str(), found.delta_watermark),
            ("v150", 150)
        );
    }

    #[test]
    fn reload_finds_whatever_has_changed() {
        let layout = tree();
        let manager = GenerationManager::open(layout.clone()).unwrap();
        assert!(!manager.reload().unwrap().1);
        let delta = files(&layout, Kind::Delta);
        layout.publish(Change::Delta { delta, until: 200 }).unwrap();
        let (next, changed) = manager.reload().unwrap();
        assert!(changed);
        assert_eq!(
            (next.delta_version.as_str(), next.segment_count),
            ("v200", 0)
        );
        // The delta is newer than this segment, so only the manifest changes.
        seal(&layout, 1, 150);
        let (next, changed) = manager.reload().unwrap();
        assert!(changed);
        assert_eq!(
            (next.delta_version.as_str(), next.segment_count),
            ("v200", 1)
        );
        assert_eq!(manager.current().segment_count, 1);
        assert!(!manager.reload().unwrap().1);
    }

    #[test]
    fn a_missing_or_damaged_segment_is_not_loaded() {
        let layout = tree();
        let manager = GenerationManager::open(layout.clone()).unwrap();
        seal(&layout, 1, 150);
        let segment = layout.root().join("seg/v150");
        let spoils: [fn(&Path) -> std::io::Result<()>; 2] = [
            |segment| std::fs::write(segment.join("fact.parquet"), ""),
            |segment| std::fs::remove_dir_all(segment),
        ];
        for spoil in spoils {
            spoil(&segment).unwrap();
            let error = manager.reload().unwrap_err();
            assert!(matches!(&error, GenError::Tree(error) if error.is::<Damaged>()));
            let message = error.to_string();
            assert!(message.contains("bitmagnet-parquet compact"), "{message}");
            // Queries go on with what was loaded before.
            assert_eq!(manager.current().segment_count, 0);
            assert!(GenerationManager::open(layout.clone()).is_err());
        }
    }

    #[test]
    fn nothing_is_loaded_before_the_first_base() {
        let layout = Layout::new(std::env::temp_dir().join("filesearch-no-such-tree"));
        assert!(matches!(
            GenerationManager::open(layout),
            Err(GenError::NoBase(_))
        ));
    }
}
