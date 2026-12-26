//! An index directory that can lose what was not synced, as a power cut may.
//!
//! A new or renamed file has its name on disk for certain only after a sync of the
//! directory. [`Disk`] keeps the names that the last sync found, as hard links in a
//! directory beside the index, and [`after_a_power_cut`] starts from those. That is one
//! outcome of a power cut, the one that loses the most names. The contents of a file are
//! never lost here: Tantivy syncs each one before it gets its name.
//!
//! After a commit Tantivy deletes the files that nothing needs, and syncs if there were
//! any. It ignores an error of that sync, so here it always fails.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use bitmagnet_search::pathsearch::{self, PathSearchServer};
use bitmagnet_search::{index, schema, Fields, SearchServer};
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    DirectoryLock, FileHandle, Lock, MmapDirectory, WatchCallback, WatchHandle, WritePtr,
};
use tantivy::{Directory, Index};

/// The file whose rename makes a commit.
const COMMIT: &str = "meta.json";
/// Tantivy commits and cleans up on this thread of its own.
const TANTIVYS_THREAD: &str = "segment_updater";

/// Tantivy deletes only the files that this one lists.
const MANAGED: &str = ".managed.json";

/// What happens to the commits.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Commits {
    Work,
    /// They fail in their last step, when their files are written.
    FailAtTheRename,
    /// They are made, and the syncs after that fail.
    FailAtTheSync,
    /// They are made, and the sync after that does nothing, as if the code had none.
    SkipTheSync,
}

#[derive(Debug)]
struct State {
    commits: Commits,
    /// Whether there was a commit, and no sync since.
    has_unsynced_commit: bool,
    is_cleaning_up: bool,
}

/// The directory `index` in `dir`.
#[derive(Debug, Clone)]
pub(crate) struct Disk {
    files: MmapDirectory,
    dir: PathBuf,
    state: Arc<Mutex<State>>,
}

impl Disk {
    /// An index that is there already counts as synced, unless a [`Disk`] knows better.
    pub(crate) fn open(dir: &Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(dir.join("index"))?;
        let disk = Self {
            files: MmapDirectory::open(dir.join("index"))?,
            dir: dir.to_owned(),
            state: Arc::new(Mutex::new(State {
                commits: Commits::Work,
                has_unsynced_commit: false,
                is_cleaning_up: false,
            })),
        };
        if synced(dir).is_none() {
            disk.keep_names()?;
        }
        Ok(disk)
    }

    pub(crate) fn set_commits(&self, commits: Commits) {
        let mut state = self.state();
        state.commits = commits;
        state.has_unsynced_commit = false;
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("the state of the disk")
    }

    fn keep_names(&self) -> io::Result<()> {
        let number = number_of(synced(&self.dir).as_deref()) + 1;
        let new = self.dir.join("synced.tmp");
        if new.exists() {
            std::fs::remove_dir_all(&new)?;
        }
        std::fs::create_dir(&new)?;
        for entry in std::fs::read_dir(self.dir.join("index"))? {
            let entry = entry?;
            match std::fs::hard_link(entry.path(), new.join(entry.file_name())) {
                // A temporary file, which has another name by now.
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                linked => linked?,
            }
        }
        std::fs::rename(&new, self.dir.join(format!("synced.{number}")))
    }
}

fn number_of(synced: Option<&Path>) -> u64 {
    let extension = synced.and_then(Path::extension);
    extension
        .and_then(|number| number.to_str()?.parse().ok())
        .unwrap_or(0)
}

/// The index in `dir` with the names that its last sync found.
pub(crate) fn synced(dir: &Path) -> Option<PathBuf> {
    let entries = std::fs::read_dir(dir).ok()?;
    entries
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|path| number_of(Some(path)) > 0)
        .max_by_key(|path| number_of(Some(path)))
}

/// Whether a power cut now takes back a commit of the index in `dir`.
#[allow(dead_code)] // The driver has no use for it.
pub(crate) fn has_an_unsynced_commit(dir: &Path) -> bool {
    let commit = |index: PathBuf| std::fs::read(index.join(COMMIT)).ok();
    commit(dir.join("index")) != synced(dir).and_then(commit)
}

/// Tantivy lists a new file with a rename, and syncs that together with the file's own
/// name. A power cut before the sync can keep the file, and not that it is listed. This
/// makes it so for the files that came with the last sync.
#[allow(dead_code)] // The driver has no such power cut.
pub(crate) fn forget_the_last_list(dir: &Path) -> io::Result<()> {
    let last = synced(dir).ok_or(io::ErrorKind::NotFound)?;
    let before = dir.join(format!("synced.{}", number_of(Some(&last)) - 1));
    if !before.join(MANAGED).exists() {
        return Ok(());
    }
    std::fs::remove_file(last.join(MANAGED))?;
    std::fs::hard_link(before.join(MANAGED), last.join(MANAGED))
}

/// The files of deletions in the index `dir` that the last commit does not use: those that
/// Tantivy lists, and those that it does not.
#[allow(dead_code)] // The driver only sees what they do.
pub(crate) fn left_deletions(dir: &Path) -> anyhow::Result<(usize, usize)> {
    let used = Index::open_in_dir(dir)?.load_metas()?;
    let used = |name: &str| {
        let mut files = used
            .segments
            .iter()
            .flat_map(|segment| segment.list_files());
        files.any(|file| file == Path::new(name))
    };
    let listed: Vec<String> = serde_json::from_slice(&std::fs::read(dir.join(MANAGED))?)?;
    let mut left = (0, 0);
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.ends_with(".del") && !used(&name) {
            if listed.contains(&name) {
                left.0 += 1;
            } else {
                left.1 += 1;
            }
        }
    }
    Ok(left)
}

/// Makes `to` what a power cut leaves of `from`, whose process has ended: the index with
/// the names that were synced, and the watermark file as it is. That one may be on
/// another filesystem, so it can survive a commit that was made before it.
pub(crate) fn after_a_power_cut(from: &Path, to: &Path) -> io::Result<()> {
    std::fs::create_dir_all(to)?;
    let left = synced(from).ok_or(io::ErrorKind::NotFound)?;
    std::fs::rename(left, to.join("index"))?;
    std::fs::copy(from.join("watermark"), to.join("watermark")).map(|_| ())
}

impl Directory for Disk {
    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        if path == Path::new(COMMIT) {
            let mut state = self.state();
            if state.commits == Commits::FailAtTheRename {
                return Err(io::Error::other("planned: the rename fails"));
            }
            state.has_unsynced_commit = true;
        }
        self.files.atomic_write(path, data)
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.state().is_cleaning_up = true;
        self.files.delete(path)
    }

    fn sync_directory(&self) -> io::Result<()> {
        let mut state = self.state();
        if std::thread::current().name() == Some(TANTIVYS_THREAD) && state.is_cleaning_up {
            state.is_cleaning_up = false;
            return Err(io::Error::other("planned: the sync of the clean-up fails"));
        }
        match state.commits {
            Commits::FailAtTheSync if state.has_unsynced_commit => {
                return Err(io::Error::other("planned: the sync fails"));
            }
            Commits::SkipTheSync if state.has_unsynced_commit => {}
            _ => {
                self.files.sync_directory()?;
                self.keep_names()?;
            }
        }
        state.has_unsynced_commit = false;
        Ok(())
    }

    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        self.files.get_file_handle(path)
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.files.exists(path)
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.files.open_write(path)
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.files.atomic_read(path)
    }

    fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
        self.files.acquire_lock(lock)
    }

    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.files.watch(callback)
    }
}

/// The main index of a server, on this disk.
pub(crate) fn main_index(disk: Disk) -> anyhow::Result<SearchServer> {
    let index = Index::open_or_create(disk, schema::build_schema())?;
    index::register_tokenizer(&index);
    let fields = Fields::from_schema(&index.schema())?;
    Ok(SearchServer::new(index, fields)?)
}

/// The path index of a server, on this disk.
pub(crate) fn path_index(disk: Disk) -> anyhow::Result<PathSearchServer> {
    let index = Index::open_or_create(disk, pathsearch::schema::build_schema())?;
    pathsearch::schema::register_tokenizer(&index)?;
    let fields = pathsearch::schema::Fields::from_schema(&index.schema())?;
    Ok(PathSearchServer::new(index, fields, 64 << 20, 1, None)?)
}
