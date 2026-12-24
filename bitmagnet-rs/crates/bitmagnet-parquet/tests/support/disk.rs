//! What a power cut leaves of a directory tree.
//!
//! A new or renamed file has its name on disk for certain only after a sync of the directory,
//! and its contents only after a sync of the file itself. [`Disk`] is told of each sync, and
//! keeps what was there at that moment. [`Disk::after_a_power_cut`] writes out what is left.
//!
//! Of what was not synced, a real disk may keep any part. Here that is a choice: renames can be
//! kept, one by one, while everything else is lost: new names, and the contents of files, which
//! are then empty, cut short or zeros. A deletion that was not synced counts as done. So a
//! program that is right here relies on no order between two things that it did not sync.
//!
//! Not shown: a disk that loses what it has confirmed, a sector that is damaged in place, and a
//! file that was changed after its sync and keeps some old and some new blocks.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::{symlink, DirEntryExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// What is left of a file whose contents were not synced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Contents {
    Empty,
    CutShort,
    Zeros,
}

type Inode = u64;

#[derive(Debug, Clone)]
struct Entry {
    inode: Inode,
    kind: Kind,
    /// While it is open, the number is not given to another file.
    _open: Arc<File>,
}

#[derive(Debug, Clone)]
enum Kind {
    File,
    Dir,
    /// It has no contents of its own to lose.
    Link(PathBuf),
}

type Names = BTreeMap<OsString, Entry>;

#[derive(Debug)]
pub(crate) struct Disk {
    root: PathBuf,
    /// As they were when they were last synced.
    files: HashMap<Inode, Vec<u8>>,
    dirs: HashMap<Inode, Names>,
    /// Files whose sync failed. Linux then forgets that they have unwritten contents, so the
    /// next sync succeeds and means nothing.
    lost: HashSet<Inode>,
}

impl Disk {
    /// What is in the directory now counts as synced.
    pub(crate) fn of(root: &Path) -> io::Result<Self> {
        let mut disk = Self {
            root: root.to_owned(),
            files: HashMap::new(),
            dirs: HashMap::new(),
            lost: HashSet::new(),
        };
        disk.sync_all(root)?;
        Ok(disk)
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    fn sync_all(&mut self, path: &Path) -> io::Result<()> {
        self.sync(path)?;
        for (name, entry) in names_in(path)? {
            match entry.kind {
                Kind::File => self.sync(&path.join(name))?,
                Kind::Dir => self.sync_all(&path.join(name))?,
                Kind::Link(_) => {}
            }
        }
        Ok(())
    }

    /// This file or directory was synced.
    pub(crate) fn sync(&mut self, path: &Path) -> io::Result<()> {
        let inode = std::fs::metadata(path)?;
        if inode.is_dir() {
            self.dirs.insert(inode.ino(), names_in(path)?);
        } else if !self.lost.contains(&inode.ino()) {
            self.files.insert(inode.ino(), std::fs::read(path)?);
        }
        Ok(())
    }

    /// The sync of this file or directory failed.
    pub(crate) fn lose(&mut self, path: &Path) -> io::Result<()> {
        let inode = std::fs::metadata(path)?;
        if !inode.is_dir() {
            self.lost.insert(inode.ino());
        }
        Ok(())
    }

    /// The file is empty now, so everything that is written to it from here on is new.
    pub(crate) fn truncate(&mut self, path: &Path) -> io::Result<()> {
        self.lost.remove(&std::fs::metadata(path)?.ino());
        Ok(())
    }

    /// Writes to `to` what a power cut leaves: what was synced, and of the renames that were
    /// not, those in `kept`.
    pub(crate) fn after_a_power_cut(
        &self,
        kept: &BTreeSet<PathBuf>,
        contents: Contents,
        to: &Path,
    ) -> io::Result<()> {
        std::fs::create_dir_all(to)?;
        let root = std::fs::metadata(&self.root)?.ino();
        self.write_dir(root, Some(&self.root), kept, contents, to)
    }

    /// `now` is where the directory is, unless it was deleted.
    fn write_dir(
        &self,
        inode: Inode,
        now: Option<&Path>,
        kept: &BTreeSet<PathBuf>,
        contents: Contents,
        to: &Path,
    ) -> io::Result<()> {
        let none = Names::new();
        let synced = self.dirs.get(&inode).unwrap_or(&none);
        let current = now.map_or(Ok(Names::new()), names_in)?;
        let all: BTreeSet<&OsString> = synced.keys().chain(current.keys()).collect();
        for name in all {
            let path = now.map(|dir| dir.join(name));
            let is_kept = path.as_ref().is_some_and(|path| kept.contains(path));
            let entry = match (synced.get(name), current.get(name)) {
                (Some(old), Some(new)) if old.inode == new.inode || !is_kept => old,
                (None | Some(_), Some(new)) if is_kept => new,
                // A new name is lost, and a deleted one is gone.
                _ => continue,
            };
            let is_there = current
                .get(name)
                .is_some_and(|new| new.inode == entry.inode);
            let path = path.filter(|_| is_there);
            let to = to.join(name);
            match &entry.kind {
                Kind::Link(target) => symlink(target, &to)?,
                Kind::Dir => {
                    std::fs::create_dir(&to)?;
                    self.write_dir(entry.inode, path.as_deref(), kept, contents, &to)?;
                }
                Kind::File => {
                    let now = path.map(std::fs::read).transpose()?;
                    std::fs::write(&to, self.left_of(entry.inode, now, contents))?;
                }
            }
        }
        Ok(())
    }

    /// What is left of a file, which has the contents `now` unless its name was replaced.
    fn left_of(&self, inode: Inode, now: Option<Vec<u8>>, contents: Contents) -> Vec<u8> {
        match (self.files.get(&inode), now) {
            (Some(synced), None) => synced.clone(),
            (Some(synced), Some(now)) if *synced == now => now,
            (_, now) => {
                let mut left = now.unwrap_or_default();
                match contents {
                    Contents::Empty => left.clear(),
                    Contents::CutShort => left.truncate(left.len() / 2),
                    Contents::Zeros => left.fill(0),
                }
                left
            }
        }
    }
}

fn names_in(dir: &Path) -> io::Result<Names> {
    let mut names = Names::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let file_type = entry.file_type()?;
        let kind = if file_type.is_symlink() {
            Kind::Link(std::fs::read_link(&path)?)
        } else if file_type.is_dir() {
            Kind::Dir
        } else {
            Kind::File
        };
        let open = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_PATH | libc::O_NOFOLLOW)
            .open(&path)?;
        let named = Entry {
            inode: entry.ino(),
            kind,
            _open: Arc::new(open),
        };
        names.insert(entry.file_name(), named);
    }
    Ok(names)
}
