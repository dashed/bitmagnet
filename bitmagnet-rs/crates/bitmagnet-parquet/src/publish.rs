//! The only code that gives a name to a file, or deletes one.
//!
//! Four names lead a reader and the next command to the files of a tree: `base/current`,
//! `delta/current`, the `manifest` with its segments, and the `watermark`, which promises that
//! the base and the segments have every change up to a time.
//!
//! A command has three steps. [`Layout::begin`] says what the names lead to.
//! [`Layout::draft`] gives it a directory to write to, and [`Draft::finish`] syncs what it wrote.
//! Then [`Layout::publish`] takes a [`Change`], which only a [`Finished`] draft can be part of,
//! and moves the names. In what order, and when each is on disk, is decided here and nowhere
//! else:
//!
//! 1. files,
//! 2. the name that leads to them: `base/current` before the manifest,
//! 3. what follows from the manifest: the delta is emptied if the segments have newer changes,
//!    and the watermark moves to the end of the last segment. No command says where it goes.
//!
//! Commands take turns with the names, by a lock that ends with the process. They write their
//! files outside of it, so a long compaction does not stop the others.
//!
//! `docs/dev/rust-rewrite/spec/parquet_publish.spock` is a model of this, and drives the real
//! commands. `clippy.toml` forbids the calls that are made here everywhere else in this crate.
#![allow(clippy::disallowed_methods)]

use std::fs::{self, File, TryLockError};
use std::io::{self, ErrorKind};
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_common::on_disk::{self, OnDisk, Synced};
use tracing::{info, warn};

use crate::export::Sinks;
use crate::fact::SortMode;
use crate::generation::{number_of, Kind, Layer, Layout, Names};
use crate::manifest::{BaseEntry, Manifest, SegmentEntry};

/// How long a command waits for another one that publishes or prunes.
const PATIENCE: Duration = Duration::from_secs(60);

/// A new directory that a command writes files to. No name leads to it.
///
/// The command holds a lock on it, so `prune` can tell it from one that a killed command has
/// left. That needs a file system on which `flock` works on a directory, and between all
/// machines that write to the tree. Only local disks were tested.
#[derive(Debug)]
pub struct Draft {
    kind: Kind,
    dir: PathBuf,
    /// Of the directory. As long as the command lives, `prune` leaves it alone.
    lock: File,
}

impl Draft {
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Says that all files are written, and syncs them.
    ///
    /// # Errors
    /// Returns an error if a file is missing or not whole, or if a sync fails.
    pub fn finish(self) -> Result<Finished> {
        Layer::new(self.kind, &self.dir).check()?;
        let files = Synced::sync(self.dir).context("syncing the new files")?;
        Ok(Finished {
            kind: self.kind,
            files,
            _lock: self.lock,
        })
    }
}

/// Files that are whole, and whose contents are on disk. Only these can get a name.
#[derive(Debug)]
pub struct Finished {
    kind: Kind,
    files: Synced,
    _lock: File,
}

/// What a command puts in the place of what is there.
#[derive(Debug)]
pub enum Change {
    /// A base that has every change up to `until`. Segments with later changes stay.
    Rebuild { base: Finished, until: i64 },
    /// The changes since the end of the last segment, up to `until`.
    Delta { delta: Finished, until: i64 },
    /// The changes of `(from, to]`.
    Seal {
        segment: Finished,
        from: i64,
        to: i64,
    },
    /// These segments, which are next to each other, in one.
    Fold {
        inputs: Vec<SegmentEntry>,
        output: Finished,
    },
    /// This segment as if it had been folded, for one that is too large to be merged with others.
    Raise(SegmentEntry),
    /// The base and the segments that `found` leads to, in one base.
    Merge { base: Finished, found: Names },
}

/// What [`Layout::prune`] leaves although no name leads to it.
#[derive(Debug, Clone, Copy)]
pub struct Keep {
    /// The newest of these kinds. The current one counts.
    pub bases: usize,
    pub deltas: usize,
    /// Segments that had a name until a shorter time ago. A reader may still have them open.
    pub segments_for: Duration,
}

/// What [`Layout::prune`] did with one kind.
#[derive(Debug, Clone)]
pub struct Pruned {
    pub kind: Kind,
    pub kept: usize,
    pub deleted: Vec<PathBuf>,
    pub bytes: u64,
}

impl Layout {
    /// What the names lead to. All of it is on disk, also if the last command was killed.
    ///
    /// # Errors
    /// Returns [`crate::generation::Damaged`] if a file with a name is not whole.
    pub fn begin(&self) -> Result<Names> {
        let _turn = self.take_turn()?;
        self.settle()
    }

    /// A new directory for files of this kind.
    ///
    /// # Errors
    /// Returns an error if the filesystem cannot make or lock it.
    pub fn draft(&self, kind: Kind) -> Result<Draft> {
        let parent = self.kind_dir(kind);
        let make = || -> io::Result<Draft> {
            fs::create_dir_all(&parent)?;
            let mut number = 0;
            loop {
                let dir = parent.join(format!("{DRAFT}{number}"));
                match fs::create_dir(&dir) {
                    Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(error),
                    // `prune` can come first, and take it for one that was left.
                    Ok(()) => {
                        if let Some(lock) = lock_draft(&dir)? {
                            return Ok(Draft { kind, dir, lock });
                        }
                    }
                }
                number += 1;
            }
        };
        make().with_context(|| format!("making a directory in {}", parent.display()))
    }

    /// Puts a change in place, and returns what the names lead to now. When this returns, all of
    /// it is on disk.
    ///
    /// # Errors
    /// Returns an error, and changes nothing, if another command has replaced what the change was
    /// made from. After any other error the old names or the new ones hold, and the next command
    /// goes on from there.
    pub fn publish(&self, change: Change) -> Result<Names> {
        let _turn = self.take_turn()?;
        match change {
            Change::Rebuild { base, until } => self.rebuild(base, until)?,
            Change::Delta { delta, until } => {
                if self.delta_until().ok().flatten() >= Some(until) {
                    info!(until, "a delta with these changes is there already");
                } else {
                    self.name_delta(delta, until)?;
                }
            }
            Change::Seal { segment, from, to } => self.seal(segment, from, to)?,
            Change::Fold { inputs, output } => self.fold(&inputs, output)?,
            Change::Raise(segment) => self.raise(&segment)?,
            Change::Merge { base, found } => self.merge(base, &found)?,
        }
        // Another command can have been killed since this one began.
        self.settle()
    }

    /// Deletes what no name leads to, and drafts of commands that were killed.
    ///
    /// # Errors
    /// Returns an error if a deletion fails.
    pub fn prune(&self, keep: Keep, dry_run: bool) -> Result<Vec<Pruned>> {
        let _turn = self.take_turn()?;
        // A name that is not on disk could lead to old files again after a power cut.
        let names = self.settle()?;
        let kinds = Kind::ALL.into_iter();
        kinds
            .map(|kind| self.prune_kind(kind, &names, keep, dry_run))
            .collect()
    }

    // --- The lock

    fn take_turn(&self) -> Result<File> {
        self.take_turn_within(PATIENCE)
    }

    /// Older versions of this tool lock the same file while they write the manifest.
    fn take_turn_within(&self, patience: Duration) -> Result<File> {
        fs::create_dir_all(self.root())
            .with_context(|| format!("creating {}", self.root().display()))?;
        let path = self.root().join(".manifest.lock");
        let mut options = File::options();
        let options = options.read(true).write(true).create(true).truncate(false);
        let lock = options
            .open(&path)
            .with_context(|| format!("opening {}", path.display()))?;
        let begin = Instant::now();
        loop {
            match lock.try_lock() {
                Ok(()) => return Ok(lock),
                Err(TryLockError::WouldBlock) if begin.elapsed() < patience => {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "until another command lets go of the lock, up to a time limit"
                    )]
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(TryLockError::WouldBlock) => {
                    bail!(
                        "another command has locked {} for {patience:?}",
                        path.display()
                    )
                }
                Err(TryLockError::Error(error)) => {
                    return Err(error).with_context(|| format!("locking {}", path.display()));
                }
            }
        }
    }

    // --- What each change does. The caller has the lock.

    /// Finishes what a killed command has left: a rename that is not synced, and what follows
    /// from the manifest.
    fn settle(&self) -> Result<Names> {
        for kind in Kind::ALL {
            fs::create_dir_all(self.kind_dir(kind))?;
        }
        for name in [
            self.current_link(Kind::Base),
            self.current_link(Kind::Delta),
            self.manifest_path(),
        ] {
            on_disk::sync_name(&name).with_context(|| format!("syncing {}", name.display()))?;
        }
        self.follow_the_manifest()
    }

    /// The delta and the watermark are made from PostgreSQL and the manifest, so a damaged one is
    /// replaced.
    fn follow_the_manifest(&self) -> Result<Names> {
        let Some(manifest) = self.manifest()? else {
            return self.names();
        };
        let cut = manifest.cut();
        let delta = self.current(Kind::Delta).and_then(|dir| {
            if let Some(dir) = &dir {
                Layer::new(Kind::Delta, dir).check()?;
            }
            self.delta_until()
        });
        let until = delta.unwrap_or_else(|error| {
            warn!("making a new delta: {error:#}");
            None
        });
        // An older delta would hide what is newer in the segments.
        if until < Some(cut) {
            let empty = self.draft(Kind::Delta)?;
            Sinks::create(empty.dir(), SortMode::None, true)?.finish(empty.dir())?;
            self.name_delta(empty.finish()?, cut)?;
        }
        let watermark = self.watermark().unwrap_or_else(|error| {
            warn!("writing the watermark again: {error:#}");
            None
        });
        if watermark != Some(cut) {
            write(&self.watermark_path(), &cut.to_string())?;
        }
        self.names()
    }

    /// The current delta has the changes up to here. Older versions of this tool gave it a number
    /// that is some seconds later, and synced neither the link nor the mark.
    fn delta_until(&self) -> Result<Option<i64>> {
        let dir = self.current(Kind::Delta)?;
        let number = dir.and_then(|dir| number_of(&dir));
        let number = number.map(|number| i64::try_from(number).unwrap_or(i64::MAX));
        Ok(number.min(self.delta_mark()?))
    }

    fn rebuild(&self, base: Finished, until: i64) -> Result<()> {
        // Nothing of the old tree is needed, so it may be damaged.
        let found = self.manifest().unwrap_or_else(|error| {
            warn!("making a new manifest: {error:#}");
            None
        });
        let cut = match &found {
            Some(manifest) => manifest.base.cut,
            None => self.watermark().ok().flatten().unwrap_or(0),
        };
        ensure!(
            cut <= until,
            "another base has the changes up to {cut} already, and this one up to {until}"
        );
        // They were sealed while this command read PostgreSQL.
        let mut later = segments_of(found.as_ref()).to_vec();
        later.retain(|segment| segment.to > until);
        self.replace_base(base, until, found.as_ref(), later)
    }

    fn merge(&self, base: Finished, inputs: &Names) -> Result<()> {
        let found = self.manifest()?;
        // Only a fold can have given one of them another tier since, and its files are the same.
        let numbers = |segments: &[SegmentEntry]| -> Vec<u64> {
            segments.iter().map(|segment| segment.version).collect()
        };
        let merged = inputs.segments();
        let later = segments_of(found.as_ref()).split_at_checked(merged.len());
        let later = later.filter(|(same, _)| numbers(same) == numbers(merged));
        let later = later.map(|(_, later)| later);
        let later = later.filter(|_| self.current(Kind::Base).ok() == Some(inputs.base.clone()));
        let later = later.context("another command has replaced what this one merged")?;
        self.replace_base(base, inputs.cut, found.as_ref(), later.to_vec())
    }

    /// `later` are the segments on top of the new base.
    fn replace_base(
        &self,
        base: Finished,
        until: i64,
        found: Option<&Manifest>,
        later: Vec<SegmentEntry>,
    ) -> Result<()> {
        // The versions in a manifest grow from the base to the last segment.
        let (version, cut) = match later.first() {
            Some(first) => (self.free(Kind::Base, (0..first.version).rev())?, first.from),
            None => (self.free(Kind::Base, number_at(until)..)?, until),
        };
        let base = self.place(base, Kind::Base, version)?;
        on_disk::replace_link(&self.current_link(Kind::Base), &base)
            .context("naming the new base")?;
        self.write_manifest(found, BaseEntry { version, cut }, later)
    }

    fn seal(&self, segment: Finished, from: i64, to: i64) -> Result<()> {
        let found = self.manifest()?;
        let base = match &found {
            Some(manifest) => manifest.base.clone(),
            None => self.first_base()?,
        };
        let mut segments = segments_of(found.as_ref()).to_vec();
        let (last, cut) = segments
            .last()
            .map_or((base.version, base.cut), |last| (last.version, last.to));
        ensure!(
            cut == from,
            "another command has sealed up to {cut}, and this segment begins at {from}"
        );
        let version = self.free(Kind::Segment, number_at(to).max(last + 1)..)?;
        self.place(segment, Kind::Segment, version)?;
        segments.push(SegmentEntry {
            version,
            from,
            to,
            tier: 0,
        });
        self.write_manifest(found.as_ref(), base, segments)
    }

    /// Of a tree that has no manifest yet.
    fn first_base(&self) -> Result<BaseEntry> {
        let dir = self
            .current(Kind::Base)?
            .context("there is no base yet, `bitmagnet-parquet compact` makes one")?;
        Ok(BaseEntry {
            version: number_of(&dir).with_context(|| format!("{} has no number", dir.display()))?,
            cut: self.watermark()?.unwrap_or(0),
        })
    }

    fn fold(&self, inputs: &[SegmentEntry], output: Finished) -> Result<()> {
        let found = self.manifest()?;
        let segments = segments_of(found.as_ref());
        let at = segments
            .windows(inputs.len().max(1))
            .position(|run| run == inputs);
        let (Some(found), Some(at), [first, .., last]) = (&found, at, inputs) else {
            bail!("another command has replaced what this one folded");
        };
        let after = at + inputs.len();
        // Between its neighbours, and below what a seal can have taken by now if that is free.
        let lower = match at {
            0 => found.base.version,
            _ => segments[at - 1].version,
        };
        let upper = segments.get(after).map_or(u64::MAX, |next| next.version);
        let below = (lower + 1..last.version).rev();
        let version = self.free(Kind::Segment, below.chain(last.version + 1..upper))?;
        self.place(output, Kind::Segment, version)?;
        let output = SegmentEntry {
            version,
            from: first.from,
            to: last.to,
            tier: next_tier(first)?,
        };
        let mut next = segments.to_vec();
        next.splice(at..after, [output]);
        self.write_manifest(Some(found), found.base.clone(), next)
    }

    fn raise(&self, segment: &SegmentEntry) -> Result<()> {
        let found = self.manifest()?;
        let mut segments = segments_of(found.as_ref()).to_vec();
        let same = segments.iter_mut().find(|other| *other == segment);
        let same = same.context("another command has replaced this segment")?;
        same.tier = next_tier(segment)?;
        let found = found.context("no manifest")?;
        self.write_manifest(Some(&found), found.base.clone(), segments)
    }

    fn write_manifest(
        &self,
        found: Option<&Manifest>,
        base: BaseEntry,
        segments: Vec<SegmentEntry>,
    ) -> Result<()> {
        let next = Manifest::new(found.map_or(0, |found| found.mver) + 1, base, segments)?;
        for old in segments_of(found) {
            if !next.segments.contains(old) {
                // From here on, `prune` counts how long a reader can still have it open.
                if let Ok(dir) = File::open(self.version_dir(Kind::Segment, old.version)) {
                    dir.set_modified(SystemTime::now())?;
                }
            }
        }
        write(&self.manifest_path(), &next.serialize())
    }

    fn name_delta(&self, delta: Finished, until: i64) -> Result<()> {
        let number = self.free(Kind::Delta, number_at(until)..)?;
        let delta = self.place(delta, Kind::Delta, number)?;
        on_disk::replace_link(&self.current_link(Kind::Delta), &delta)
            .context("naming the new delta")?;
        write(&self.delta_mark_path(), &until.to_string())
    }

    fn free(&self, kind: Kind, numbers: impl IntoIterator<Item = u64>) -> Result<u64> {
        let is_free =
            |number: &u64| matches!(self.version_dir(kind, *number).try_exists(), Ok(false));
        let mut numbers = numbers.into_iter();
        let free = numbers.find(is_free);
        free.with_context(|| {
            format!(
                "no number is free in {}. `bitmagnet-parquet prune` deletes what nothing leads to",
                self.kind_dir(kind).display()
            )
        })
    }

    fn place(&self, new: Finished, kind: Kind, number: u64) -> Result<OnDisk> {
        ensure!(
            new.kind == kind,
            "these files are for {}, not for {}",
            new.kind.dirname(),
            kind.dirname()
        );
        let path = self.version_dir(kind, number);
        let placed = new.files.rename(path.clone());
        placed.with_context(|| format!("moving the new files to {}", path.display()))
    }

    // --- Deleting

    fn prune_kind(&self, kind: Kind, names: &Names, keep: Keep, dry_run: bool) -> Result<Pruned> {
        let mut dirs = self.dirs(kind)?;
        // Newest first, and those without a number last.
        dirs.sort_by_key(|dir| std::cmp::Reverse((number_of(dir), dir.clone())));
        let segments = names.segments().iter();
        let mut named: Vec<PathBuf> = segments
            .map(|entry| self.version_dir(Kind::Segment, entry.version))
            .collect();
        named.extend(names.base.clone());
        named.extend(names.delta.clone());

        let mut pruned = Pruned {
            kind,
            kept: 0,
            deleted: Vec::new(),
            bytes: 0,
        };
        for (at, dir) in dirs.into_iter().enumerate() {
            // Nobody else gets this lock while the directory is deleted.
            let mut _lock = None;
            let is_kept = if is_draft(&dir) {
                _lock = lock_draft(&dir)?;
                _lock.is_none()
            } else {
                named.contains(&dir)
                    || number_of(&dir).is_none()
                    || match kind {
                        Kind::Base => at < keep.bases,
                        Kind::Delta => at < keep.deltas,
                        Kind::Segment => age(&dir)? < keep.segments_for,
                    }
            };
            if is_kept {
                pruned.kept += 1;
                continue;
            }
            pruned.bytes += size(&dir)?;
            if !dry_run {
                fs::remove_dir_all(&dir).with_context(|| format!("deleting {}", dir.display()))?;
            }
            pruned.deleted.push(dir);
        }
        Ok(pruned)
    }

    /// Everything that a command has made in the directory of this kind, except for the link.
    fn dirs(&self, kind: Kind) -> Result<Vec<PathBuf>> {
        let mut dirs = Vec::new();
        for entry in fs::read_dir(self.kind_dir(kind))? {
            let entry = entry?;
            let name = entry.file_name();
            let is_ours = name.as_encoded_bytes().starts_with(b"v") || is_draft(&entry.path());
            if is_ours && entry.file_type()?.is_dir() {
                dirs.push(entry.path());
            }
        }
        Ok(dirs)
    }
}

/// Older versions of this tool leave directories with such a name alone.
const DRAFT: &str = "draft-";

fn is_draft(dir: &Path) -> bool {
    let name = dir.file_name().unwrap_or_default();
    name.as_encoded_bytes().starts_with(DRAFT.as_bytes())
}

/// `None` if another process has the lock, or has just deleted the directory.
fn lock_draft(dir: &Path) -> io::Result<Option<File>> {
    let gone = |error: io::Error| match error.kind() {
        ErrorKind::NotFound => Ok(None),
        _ => Err(error),
    };
    let lock = match File::open(dir) {
        Ok(lock) => lock,
        Err(error) => return gone(error),
    };
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(None),
        Err(TryLockError::Error(error)) => return Err(error),
    }
    match fs::metadata(dir) {
        Ok(now) if now.ino() == lock.metadata()?.ino() => Ok(Some(lock)),
        Ok(_) => Ok(None),
        Err(error) => gone(error),
    }
}

fn age(dir: &Path) -> io::Result<Duration> {
    let modified = fs::metadata(dir)?.modified()?;
    Ok(SystemTime::now()
        .duration_since(modified)
        .unwrap_or_default())
}

fn size(path: &Path) -> io::Result<u64> {
    let found = fs::symlink_metadata(path)?;
    if !found.is_dir() {
        return Ok(found.len());
    }
    let mut size = 0;
    for entry in fs::read_dir(path)? {
        size += self::size(&entry?.path())?;
    }
    Ok(size)
}

fn next_tier(segment: &SegmentEntry) -> Result<u8> {
    segment.tier.checked_add(1).context("too many tiers")
}

fn segments_of(manifest: Option<&Manifest>) -> &[SegmentEntry] {
    manifest.map_or(&[], |manifest| &manifest.segments)
}

/// A directory has the number of the time up to which it has the changes, or a little more if
/// that is taken.
fn number_at(time: i64) -> u64 {
    u64::try_from(time).unwrap_or(0)
}

fn write(path: &Path, contents: &str) -> Result<()> {
    on_disk::replace(path, contents).with_context(|| format!("writing {}", path.display()))
}

// Power cuts, kills and failed syncs are tested with the real commands: tests/publish_pg.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::{artifact, Damaged};

    /// A tree that is deleted at the end of its test.
    struct Tree {
        layout: Layout,
        _dir: tempfile::TempDir,
    }

    impl std::ops::Deref for Tree {
        type Target = Layout;

        fn deref(&self) -> &Layout {
            &self.layout
        }
    }

    fn tree() -> Tree {
        let dir = tempfile::tempdir().unwrap();
        Tree {
            layout: Layout::new(dir.path()),
            _dir: dir,
        }
    }

    fn write_files(kind: Kind, dir: &Path) {
        let sinks = Sinks::create(dir, SortMode::None, kind != Kind::Base).unwrap();
        sinks.finish(dir).unwrap();
    }

    fn files(layout: &Layout, kind: Kind) -> Finished {
        let draft = layout.draft(kind).unwrap();
        write_files(kind, draft.dir());
        draft.finish().unwrap()
    }

    fn rebuild(layout: &Layout, until: i64) -> Result<Names> {
        let base = files(layout, Kind::Base);
        layout.publish(Change::Rebuild { base, until })
    }

    fn seal(layout: &Layout, from: i64, to: i64) -> Result<Names> {
        let segment = files(layout, Kind::Segment);
        layout.publish(Change::Seal { segment, from, to })
    }

    fn fold(layout: &Layout, inputs: &[SegmentEntry]) -> Result<Names> {
        layout.publish(Change::Fold {
            inputs: inputs.to_vec(),
            output: files(layout, Kind::Segment),
        })
    }

    fn refresh(layout: &Layout, until: i64) -> Names {
        let delta = files(layout, Kind::Delta);
        layout.publish(Change::Delta { delta, until }).unwrap()
    }

    fn merge(layout: &Layout, found: &Names) -> Result<Names> {
        let base = files(layout, Kind::Base);
        let found = found.clone();
        layout.publish(Change::Merge { base, found })
    }

    /// Files that no name leads to, as a killed command can leave them.
    fn unnamed(layout: &Layout, kind: Kind, name: &str) -> PathBuf {
        let dir = layout.kind_dir(kind).join(name);
        fs::create_dir_all(&dir).unwrap();
        write_files(kind, &dir);
        dir
    }

    /// As the version before this module left it: a base, and a delta with changes up to `mark`.
    fn older_tree(base: &str, delta: &str, mark: &str) -> Tree {
        let layout = tree();
        for (kind, name) in [(Kind::Base, base), (Kind::Delta, delta)] {
            unnamed(&layout, kind, name);
            std::os::unix::fs::symlink(name, layout.current_link(kind)).unwrap();
        }
        fs::write(layout.watermark_path(), "100").unwrap();
        fs::write(layout.delta_mark_path(), mark).unwrap();
        layout
    }

    /// `from`, `to` and tier of each segment.
    fn windows(names: &Names) -> Vec<(i64, i64, u8)> {
        let segments = names.segments().iter();
        segments
            .map(|entry| (entry.from, entry.to, entry.tier))
            .collect()
    }

    fn watermark(layout: &Layout) -> Option<i64> {
        layout.watermark().unwrap()
    }

    fn message(result: Result<Names>) -> String {
        format!("{:#}", result.unwrap_err())
    }

    #[test]
    fn the_tree_of_an_older_version_is_read_and_goes_on() {
        let layout = older_tree("v130", "v130-empty", "100");
        let names = layout.begin().unwrap();
        assert_eq!((names.cut, names.shown), (100, 100));
        assert!(names.base.unwrap().ends_with("v130"));
        assert!(names.delta.unwrap().ends_with("v130-empty"));
        assert!(names.manifest.is_none());

        let names = seal(&layout, 100, 200).unwrap();
        assert_eq!(windows(&names), [(100, 200, 0)]);
        assert_eq!(
            names.manifest.unwrap().base,
            BaseEntry {
                version: 130,
                cut: 100
            }
        );
        assert_eq!(watermark(&layout), Some(200));
    }

    /// Its delta had the number of the time at which it was written, 30 seconds after the last
    /// change in it.
    #[test]
    fn a_seal_replaces_an_older_delta_with_a_later_number() {
        let layout = older_tree("v130", "v190", "160");
        assert_eq!(layout.begin().unwrap().shown, 160);
        // It has not all that this segment has.
        let names = seal(&layout, 100, 180).unwrap();
        assert_eq!((names.cut, names.shown), (180, 180));
        assert!(!names.delta.unwrap().ends_with("v190"));

        // A tree from before the mark: nothing says what the delta has.
        let layout = older_tree("v130", "v190", "160");
        fs::remove_file(layout.delta_mark_path()).unwrap();
        assert_eq!(layout.begin().unwrap().shown, 100);
        assert_eq!(seal(&layout, 100, 180).unwrap().shown, 180);
    }

    /// A power cut took back the link, so the mark is that of a later delta.
    #[test]
    fn a_seal_replaces_an_older_delta_with_a_later_mark() {
        let layout = older_tree("v130", "v140", "160");
        let names = seal(&layout, 100, 150).unwrap();
        assert_eq!((names.cut, names.shown), (150, 150));
        assert!(!names.delta.unwrap().ends_with("v140"));
    }

    #[test]
    fn the_first_seal_needs_a_base() {
        let layout = tree();
        assert!(message(seal(&layout, 0, 100)).contains("there is no base yet"));
        assert!(layout.begin().unwrap().segments().is_empty());
    }

    #[test]
    fn a_seal_moves_the_watermark_and_empties_an_older_delta() {
        let layout = tree();
        rebuild(&layout, 100).unwrap();
        let old = refresh(&layout, 150);
        assert_eq!((old.cut, old.shown), (100, 150));
        let names = seal(&layout, 100, 200).unwrap();
        assert_eq!((names.cut, names.shown), (200, 200));
        assert_ne!(names.delta, old.delta);
        assert_eq!(watermark(&layout), Some(200));
        // A newer delta stays, and an older one does not replace it.
        let new = refresh(&layout, 260);
        let names = seal(&layout, 200, 250).unwrap();
        assert_eq!(
            (names.cut, names.shown, &names.delta),
            (250, 260, &new.delta)
        );
        assert_eq!(refresh(&layout, 255).delta, new.delta);
    }

    #[test]
    fn what_is_out_of_date_is_refused() {
        let layout = tree();
        rebuild(&layout, 100).unwrap();
        let names = seal(&layout, 100, 200).unwrap();
        assert!(message(seal(&layout, 100, 210)).contains("has sealed up to 200"));
        assert!(message(rebuild(&layout, 90)).contains("up to 100 already"));
        let mut other = names.segments().to_vec();
        other[0].to = 190;
        other.push(names.segments()[0].clone());
        assert!(message(fold(&layout, &other)).contains("another command"));
        // A compaction reads PostgreSQL. What comes from older files does not replace that.
        let rebuilt = rebuild(&layout, 150).unwrap();
        assert_eq!(rebuilt.segments(), names.segments());
        assert!(message(merge(&layout, &names)).contains("another command"));
        let merged = merge(&layout, &rebuilt).unwrap();
        assert_eq!((merged.cut, windows(&merged)), (200, vec![]));
        assert!(message(merge(&layout, &rebuilt)).contains("another command"));
        assert_eq!(layout.names().unwrap(), merged);
    }

    /// Threads in the place of processes: each opens the lock for itself.
    #[test]
    fn commands_that_publish_at_the_same_time_lose_nothing() {
        let layout = tree();
        rebuild(&layout, 100).unwrap();
        for round in 0..8_i64 {
            let cut = 100 + 10 * round;
            let start = std::sync::Barrier::new(4);
            let seal = || {
                let segment = files(&layout, Kind::Segment);
                start.wait();
                let (from, to) = (cut, cut + 10);
                layout.publish(Change::Seal { segment, from, to }).is_ok()
            };
            let compact = || {
                let base = files(&layout, Kind::Base);
                start.wait();
                layout.publish(Change::Rebuild { base, until: cut }).is_ok()
            };
            let (sealed, compacted) = std::thread::scope(|scope| {
                let seals = [(); 3].map(|()| scope.spawn(seal));
                let compact = scope.spawn(compact);
                (
                    seals.map(|seal| seal.join().unwrap()),
                    compact.join().unwrap(),
                )
            });
            assert_eq!(sealed.iter().filter(|is_ok| **is_ok).count(), 1);
            assert!(compacted);
            let names = layout.names().unwrap();
            assert_eq!(windows(&names), [(cut, cut + 10, 0)]);
            assert_eq!(names.manifest.unwrap().mver, 3 + 2 * round.unsigned_abs());
        }
    }

    /// A reader has no lock, so a command can move the names while it reads them.
    #[test]
    fn names_that_were_not_there_together_are_read_again() {
        let layout = tree();
        rebuild(&layout, 100).unwrap();
        let old = seal(&layout, 100, 110).unwrap();
        let new = seal(&layout, 110, 120).unwrap();
        // The delta is empty again, but the segment for it is missing.
        let torn = Names {
            delta: new.delta.clone(),
            shown: new.shown,
            ..old
        };
        let mut torn = Some(torn);
        let read = || torn.take().map_or_else(|| layout.names(), Ok);
        assert_eq!(layout.names_from(read).unwrap(), new);

        // These files are gone because others have replaced them. That is not damage.
        let merged = merge(&layout, &new).unwrap();
        fs::remove_dir_all(layout.version_dir(Kind::Segment, 110)).unwrap();
        let mut slow = Some(new);
        let read = || slow.take().map_or_else(|| layout.names(), Ok);
        assert_eq!(layout.names_from(read).unwrap(), merged);
    }

    /// A command that was killed can leave files under a number.
    #[test]
    fn a_number_that_is_taken_is_skipped() {
        let layout = tree();
        let taken = [
            (Kind::Base, "v100"),
            (Kind::Segment, "v110"),
            (Kind::Segment, "v129"),
            (Kind::Delta, "v150"),
        ];
        let taken = taken.map(|(kind, name)| {
            let dir = unnamed(&layout, kind, name);
            fs::write(dir.join("left"), "").unwrap();
            dir
        });
        let names = rebuild(&layout, 100).unwrap();
        assert!(names.base.unwrap().ends_with("v101"));
        for to in [110, 120, 130] {
            seal(&layout, to - 10, to).unwrap();
        }
        let versions = |names: &Names| -> Vec<u64> {
            let segments = names.segments().iter();
            segments.map(|segment| segment.version).collect()
        };
        let names = layout.names().unwrap();
        assert_eq!(versions(&names), [111, 120, 130]);
        let folded = fold(&layout, &names.segments()[1..]).unwrap();
        assert_eq!(versions(&folded), [111, 128]);
        let refreshed = refresh(&layout, 150);
        assert!(refreshed.delta.unwrap().ends_with("v151"));
        // Its number is not what counts.
        assert_eq!(refresh(&layout, 151).shown, 151);
        assert!(taken.iter().all(|dir| dir.join("left").exists()));
    }

    /// The versions in a manifest have to grow, and a seal takes one while others still write.
    #[test]
    fn a_seal_during_a_fold_a_merge_or_a_compaction_stays() {
        let layout = tree();
        rebuild(&layout, 100).unwrap();
        for to in [110, 120, 130, 140] {
            seal(&layout, to - 10, to).unwrap();
        }
        let inputs = layout.begin().unwrap().segments()[1..3].to_vec();
        seal(&layout, 140, 150).unwrap();
        let folded = fold(&layout, &inputs).unwrap();
        assert_eq!(
            windows(&folded),
            [(100, 110, 0), (110, 130, 1), (130, 140, 0), (140, 150, 0)]
        );
        seal(&layout, 150, 160).unwrap();
        // This does not touch its files, so it does not get in the way of a merge.
        let last = &folded.segments()[3];
        let raised = layout.publish(Change::Raise(last.clone())).unwrap();
        assert_eq!(windows(&raised)[3], (140, 150, 1));
        assert!(message(layout.publish(Change::Raise(last.clone()))).contains("another command"));
        let merged = merge(&layout, &folded).unwrap();
        assert_eq!((merged.cut, windows(&merged)), (160, vec![(150, 160, 0)]));
        seal(&layout, 160, 170).unwrap();
        // It has a part of what is in the last segment, and all before.
        let rebuilt = rebuild(&layout, 165).unwrap();
        assert_eq!((rebuilt.cut, windows(&rebuilt)), (170, vec![(160, 170, 0)]));
    }

    /// Then there are as many segments as the merge has read, but not the same ones.
    #[test]
    fn a_merge_does_not_drop_what_was_sealed_during_a_fold() {
        let layout = tree();
        rebuild(&layout, 100).unwrap();
        for to in [110, 120, 130] {
            seal(&layout, to - 10, to).unwrap();
        }
        let found = layout.begin().unwrap();
        fold(&layout, &found.segments()[..2]).unwrap();
        let sealed = seal(&layout, 130, 140).unwrap();
        assert_eq!(sealed.segments().len(), found.segments().len());
        assert!(message(merge(&layout, &found)).contains("another command"));
        assert_eq!(layout.names().unwrap(), sealed);
    }

    #[test]
    fn a_draft_must_be_whole_and_of_the_right_kind() {
        let layout = tree();
        let draft = layout.draft(Kind::Segment).unwrap();
        write_files(Kind::Segment, draft.dir());
        fs::remove_file(draft.dir().join(artifact::TOMBSTONES)).unwrap();
        assert!(draft.finish().unwrap_err().is::<Damaged>());
        let base = files(&layout, Kind::Segment);
        let refused = layout.publish(Change::Rebuild { base, until: 100 });
        assert!(message(refused).contains("for seg, not for base"));
        assert!(layout.names().unwrap().base.is_none());
    }

    #[test]
    fn a_damaged_file_has_a_name_and_a_compaction_replaces_it() {
        let cut_short = |path: PathBuf| {
            let file = File::options().write(true).open(path).unwrap();
            file.set_len(file.metadata().unwrap().len() / 2).unwrap();
        };
        let layout = tree();
        type Spoil<'a> = &'a dyn Fn(&Names);
        let damage: [(&str, Spoil<'_>); 5] = [
            ("fact.parquet", &|names: &Names| {
                cut_short(names.base.as_ref().unwrap().join(artifact::FACT));
            }),
            ("tombstones.parquet", &|names: &Names| {
                cut_short(layout.segment(&names.segments()[0]).tombstones.unwrap());
            }),
            ("agg_torrent_ext.parquet", &|names: &Names| {
                fs::remove_file(layout.segment(&names.segments()[0]).agg_torrent_ext).unwrap();
            }),
            ("manifest", &|_: &Names| {
                fs::write(layout.manifest_path(), "").unwrap();
            }),
            ("fact.parquet", &|names: &Names| {
                fs::remove_dir_all(names.base.as_ref().unwrap()).unwrap();
            }),
        ];
        let mut until = 100;
        for (file, damage) in damage {
            rebuild(&layout, until).unwrap();
            damage(&seal(&layout, until, until + 10).unwrap());
            for error in [layout.names(), layout.begin()].map(Result::unwrap_err) {
                assert!(error.is::<Damaged>(), "{file}: {error:#}");
                let message = error.to_string();
                assert!(message.contains(&format!("{file} is damaged")), "{message}");
                assert!(message.contains("bitmagnet-parquet compact"), "{message}");
            }
            until += 100;
        }
        let names = rebuild(&layout, until).unwrap();
        assert_eq!((names.cut, names.segments()), (until, &[][..]));
    }

    /// These two are made from the manifest and PostgreSQL.
    #[test]
    fn a_damaged_delta_or_watermark_is_made_again() {
        let layout = tree();
        rebuild(&layout, 100).unwrap();
        for spoiled in ["", "1", "\0\0\0", "99999999999"] {
            fs::write(layout.watermark_path(), spoiled).unwrap();
            assert_eq!(layout.begin().unwrap().cut, 100);
            assert_eq!(watermark(&layout), Some(100));
        }
        let delta = refresh(&layout, 150).delta.unwrap();
        fs::write(delta.join(artifact::FACT), "").unwrap();
        assert!(layout.names().unwrap_err().is::<Damaged>());
        let names = layout.begin().unwrap();
        assert_eq!((names.cut, names.shown), (100, 100));
        refresh(&layout, 160);
        fs::write(layout.delta_mark_path(), "").unwrap();
        assert!(layout.names().unwrap_err().is::<Damaged>());
        assert_eq!(layout.begin().unwrap().shown, 100);
        // Without a manifest, nothing says what it was.
        fs::remove_file(layout.manifest_path()).unwrap();
        fs::write(layout.watermark_path(), "").unwrap();
        assert!(layout.begin().unwrap_err().is::<Damaged>());
    }

    #[test]
    fn a_command_does_not_wait_for_ever() {
        let layout = tree();
        let turn = layout.take_turn().unwrap();
        let begin = Instant::now();
        let refused = layout.take_turn_within(Duration::from_millis(120));
        assert!(refused.unwrap_err().to_string().contains("another command"));
        assert!(begin.elapsed() >= Duration::from_millis(120));
        drop(turn);
        layout.take_turn_within(Duration::ZERO).unwrap();
    }

    fn prune(layout: &Layout, dry_run: bool) -> Vec<(Kind, usize, usize)> {
        let keep = Keep {
            bases: 2,
            deltas: 1,
            segments_for: Duration::from_secs(900),
        };
        let pruned = layout.prune(keep, dry_run).unwrap();
        pruned
            .iter()
            .map(|pruned| (pruned.kind, pruned.kept, pruned.deleted.len()))
            .collect()
    }

    fn written_long_ago(layout: &Layout, number: u64) {
        let segment = File::open(layout.version_dir(Kind::Segment, number)).unwrap();
        segment.set_modified(SystemTime::UNIX_EPOCH).unwrap();
    }

    /// The newer ones were never named, and an older version called an empty delta that.
    #[test]
    fn prune_leaves_the_current_one_however_old_it_is() {
        let layout = older_tree("v100", "v200-empty", "100");
        for name in ["v300", "v400", "v500"] {
            unnamed(&layout, Kind::Base, name);
        }
        for name in ["v100", "v300", "v400"] {
            unnamed(&layout, Kind::Delta, name);
        }
        let pruned = prune(&layout, false);
        assert_eq!(pruned[..2], [(Kind::Base, 3, 1), (Kind::Delta, 2, 2)]);
        let names = layout.names().unwrap();
        assert!(names.base.unwrap().ends_with("v100"));
        assert!(names.delta.unwrap().ends_with("v200-empty"));
        assert!(layout.kind_dir(Kind::Delta).join("v400").exists());
    }

    #[test]
    fn prune_leaves_what_has_a_name_or_a_reader_or_a_writer() {
        let layout = tree();
        for until in [100, 200, 300] {
            rebuild(&layout, until).unwrap();
        }
        fs::create_dir(layout.kind_dir(Kind::Base).join("vmanual")).unwrap();
        for to in [310, 320, 330] {
            seal(&layout, to - 10, to).unwrap();
            written_long_ago(&layout, number_at(to));
        }
        for kind in [Kind::Base, Kind::Segment] {
            let left = layout.draft(kind).unwrap();
            write_files(kind, left.dir());
        }
        let live = layout.draft(Kind::Segment).unwrap();

        // Two bases, and the one without a number.
        let dry = [
            (Kind::Base, 3, 2),
            (Kind::Delta, 1, 5),
            (Kind::Segment, 4, 1),
        ];
        assert_eq!(prune(&layout, true), dry);
        assert_eq!(prune(&layout, false), dry);
        let after = [
            (Kind::Base, 3, 0),
            (Kind::Delta, 1, 0),
            (Kind::Segment, 4, 0),
        ];
        assert_eq!(prune(&layout, false), after);

        // They had a name until now.
        let inputs = layout.names().unwrap().segments()[..2].to_vec();
        fold(&layout, &inputs).unwrap();
        assert_eq!(prune(&layout, false)[2], (Kind::Segment, 5, 0));
        written_long_ago(&layout, 310);
        assert_eq!(prune(&layout, false)[2], (Kind::Segment, 4, 1));
        layout.names().unwrap();
        write_files(Kind::Segment, live.dir());
        live.finish().unwrap();
    }
}
