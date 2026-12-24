//! Where the files of a tree lie, and what its names lead to.
//!
//! ```text
//! <root>/
//!   base/  v<n>/{fact,agg_ext,agg_torrent_ext}.parquet              current -> v<n>
//!   seg/   v<n>/{fact,agg_torrent_ext,tombstones}.parquet
//!   delta/ v<n>/{fact,agg_ext,agg_torrent_ext,tombstones}.parquet   current -> v<n>
//!   manifest     # the base, and the sealed segments on top of it
//!   watermark    # the base and the segments have every change up to here
//!   delta_mark   # and with the delta, a reader sees every change up to here
//! ```
//!
//! A directory `v<n>` never changes after it got a name, so a reader that has found it can go on
//! with it. This module only reads. [`crate::publish`] writes the names.

use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use anyhow::{bail, Result};
use parquet::file::metadata::ParquetMetaDataReader;

use crate::manifest::{Manifest, SegmentEntry};

/// Which kind of files a directory holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Every torrent.
    Base,
    /// The torrents that changed in one window of time, and which these are.
    Segment,
    /// The same, for what is not in a segment yet.
    Delta,
}

impl Kind {
    pub(crate) const ALL: [Self; 3] = [Self::Base, Self::Delta, Self::Segment];

    #[must_use]
    pub fn dirname(self) -> &'static str {
        match self {
            Self::Base => "base",
            Self::Segment => "seg",
            Self::Delta => "delta",
        }
    }
}

/// The file names in the directory of a generation or a segment.
pub mod artifact {
    pub const FACT: &str = "fact.parquet";
    pub const AGG_EXT: &str = "agg_ext.parquet";
    pub const AGG_TORRENT_EXT: &str = "agg_torrent_ext.parquet";
    /// Every torrent that changed, or was deleted. It hides what older layers say of them.
    pub const TOMBSTONES: &str = "tombstones.parquet";
}

/// The files of a generation or a segment that a reader needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layer {
    pub fact: PathBuf,
    pub agg_torrent_ext: PathBuf,
    /// A base has none.
    pub tombstones: Option<PathBuf>,
}

impl Layer {
    #[must_use]
    pub fn new(kind: Kind, dir: &Path) -> Self {
        Self {
            fact: dir.join(artifact::FACT),
            agg_torrent_ext: dir.join(artifact::AGG_TORRENT_EXT),
            tombstones: (kind != Kind::Base).then(|| dir.join(artifact::TOMBSTONES)),
        }
    }

    fn files(&self) -> impl Iterator<Item = &PathBuf> {
        [&self.fact, &self.agg_torrent_ext]
            .into_iter()
            .chain(&self.tombstones)
    }

    /// Whether all files are there, and have their beginning and their end. Parquet keeps its
    /// table of contents at the end, so a file that was cut short has none. A file with a hole in
    /// the middle passes.
    pub(crate) fn check(&self) -> Result<()> {
        for path in self.files() {
            let file = File::open(path).map_err(|error| cannot_read(path, error))?;
            ParquetMetaDataReader::new()
                .parse_and_finish(&file)
                .map_err(|error| Damaged::new(path, error))?;
        }
        Ok(())
    }

    pub(crate) fn size(&self) -> Result<u64> {
        let sizes = self.files().map(|path| {
            let file = fs::metadata(path).map_err(|error| cannot_read(path, error))?;
            Ok(file.len())
        });
        sizes.sum()
    }
}

/// Something that has a name is missing, or is not what a command has written there.
#[derive(Debug, thiserror::Error)]
#[error(
    "{} is damaged: {why}. `bitmagnet-parquet compact` builds everything again from PostgreSQL",
    path.display()
)]
pub struct Damaged {
    path: PathBuf,
    why: String,
}

impl Damaged {
    pub(crate) fn new(path: &Path, why: impl ToString) -> Self {
        Self {
            path: path.to_owned(),
            why: why.to_string(),
        }
    }
}

/// What the names of a tree lead to at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Names {
    /// The directory of the base, if there is one.
    pub base: Option<PathBuf>,
    pub delta: Option<PathBuf>,
    /// An old tree may have none, and then it has no segments.
    pub manifest: Option<Manifest>,
    /// The base and the segments have every change up to here, in epoch seconds.
    pub cut: i64,
    /// A reader sees every change up to here.
    pub shown: i64,
}

impl Names {
    /// Oldest first.
    #[must_use]
    pub fn segments(&self) -> &[SegmentEntry] {
        self.manifest.as_ref().map_or(&[], |found| &found.segments)
    }
}

/// A tree of generations and segments in a directory.
#[derive(Debug, Clone)]
pub struct Layout {
    root: PathBuf,
}

/// How often [`Layout::names`] reads again while other commands publish.
const ATTEMPTS: usize = 5;

impl Layout {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn kind_dir(&self, kind: Kind) -> PathBuf {
        self.root.join(kind.dirname())
    }

    pub(crate) fn version_dir(&self, kind: Kind, number: u64) -> PathBuf {
        self.kind_dir(kind).join(format!("v{number}"))
    }

    pub(crate) fn current_link(&self, kind: Kind) -> PathBuf {
        self.kind_dir(kind).join("current")
    }

    pub(crate) fn manifest_path(&self) -> PathBuf {
        self.root.join("manifest")
    }

    pub(crate) fn watermark_path(&self) -> PathBuf {
        self.root.join("watermark")
    }

    pub(crate) fn delta_mark_path(&self) -> PathBuf {
        self.root.join("delta_mark")
    }

    /// The layers in the order in which each hides older ones: the base, the segments and the
    /// delta.
    #[must_use]
    pub fn layers(&self, names: &Names) -> Vec<Layer> {
        let base = names.base.iter().map(|dir| Layer::new(Kind::Base, dir));
        let delta = names.delta.iter().map(|dir| Layer::new(Kind::Delta, dir));
        let segments = names.segments().iter().map(|entry| self.segment(entry));
        base.chain(segments).chain(delta).collect()
    }

    pub(crate) fn segment(&self, entry: &SegmentEntry) -> Layer {
        Layer::new(
            Kind::Segment,
            &self.version_dir(Kind::Segment, entry.version),
        )
    }

    /// What the names lead to. Every file was looked at.
    ///
    /// # Errors
    /// Returns [`Damaged`] for a name or a file that is not what a command has written.
    pub fn names(&self) -> Result<Names> {
        self.names_from(|| self.read_names())
    }

    /// `read` can come upon names of which another command has moved only some.
    pub(crate) fn names_from(&self, mut read: impl FnMut() -> Result<Names>) -> Result<Names> {
        let mut found = read()?;
        for _ in 0..ATTEMPTS {
            let checked = self.layers(&found).iter().try_for_each(Layer::check);
            // If nothing has moved, everything was there at the same time.
            let again = read()?;
            if again == found {
                return checked.map(|()| found);
            }
            found = again;
        }
        bail!(
            "the names in {} changed all the time while they were read",
            self.root.display()
        )
    }

    fn read_names(&self) -> Result<Names> {
        let manifest = self.manifest()?;
        let cut = match &manifest {
            Some(manifest) => manifest.cut(),
            None => self.watermark()?.unwrap_or(0),
        };
        Ok(Names {
            base: self.current(Kind::Base)?,
            delta: self.current(Kind::Delta)?,
            manifest,
            cut,
            shown: self.delta_mark()?.unwrap_or(cut),
        })
    }

    /// The directory that `current` leads to, or `None` if nothing was ever published.
    pub(crate) fn current(&self, kind: Kind) -> Result<Option<PathBuf>> {
        let link = self.current_link(kind);
        match fs::read_link(&link) {
            Ok(target) => Ok(Some(self.kind_dir(kind).join(target))),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(cannot_read(&link, error)),
        }
    }

    pub(crate) fn manifest(&self) -> Result<Option<Manifest>> {
        let path = self.manifest_path();
        let Some(text) = read(&path)? else {
            return Ok(None);
        };
        let manifest = Manifest::parse(&text);
        let manifest = manifest.map_err(|error| Damaged::new(&path, format!("{error:#}")))?;
        Ok(Some(manifest))
    }

    pub(crate) fn watermark(&self) -> Result<Option<i64>> {
        read_time(&self.watermark_path())
    }

    pub(crate) fn delta_mark(&self) -> Result<Option<i64>> {
        read_time(&self.delta_mark_path())
    }
}

/// `None` if there is no such file.
fn read(path: &Path) -> Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(cannot_read(path, error)),
    }
}

/// A file that a name leads to is damaged if it is not there, or is something else. After any
/// other error, such as one of permissions, it may be whole.
fn cannot_read(path: &Path, error: io::Error) -> anyhow::Error {
    match error.kind() {
        ErrorKind::NotFound | ErrorKind::InvalidData | ErrorKind::InvalidInput => {
            Damaged::new(path, error).into()
        }
        _ => anyhow::Error::new(error).context(format!("reading {}", path.display())),
    }
}

fn read_time(path: &Path) -> Result<Option<i64>> {
    let Some(text) = read(path)? else {
        return Ok(None);
    };
    match text.trim().parse() {
        Ok(time) => Ok(Some(time)),
        Err(_) => Err(Damaged::new(path, format!("it holds {text:?}")).into()),
    }
}

/// The number of a directory `v<n>`. Older versions of this tool called an empty delta
/// `v<n>-empty`.
pub(crate) fn number_of(dir: &Path) -> Option<u64> {
    let name = dir.file_name()?.to_str()?.strip_prefix('v')?;
    name.strip_suffix("-empty").unwrap_or(name).parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_come_from_directory_names() {
        let number = |name: &str| number_of(&Path::new("base").join(name));
        assert_eq!(number("v100"), Some(100));
        assert_eq!(number("v100-empty"), Some(100));
        for other in ["vmanual", "current", "v", "draft-1", "100"] {
            assert_eq!(number(other), None, "{other}");
        }
    }
}
