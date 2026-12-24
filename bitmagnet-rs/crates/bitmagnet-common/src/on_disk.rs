//! Files that a power cut cannot take back.
//!
//! A new or replaced file is on disk after three steps: a sync of its contents, a rename, and a
//! sync of the directory that has its name. Without the first, a name can lead to an empty
//! file. Without the last, the name can lead to the old file again, or to nothing. So whoever
//! writes down where a file is, or what a file stands for, must first know that it is on disk.
//! [`OnDisk`] is that knowledge. The only way to it is [`Synced::rename`].

use std::fs::{self, File};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

/// A finished file or directory whose contents are on disk. A power cut can take back its name.
#[derive(Debug)]
pub struct Synced {
    path: PathBuf,
}

impl Synced {
    /// Syncs a file, or a directory and all that is in it.
    ///
    /// # Errors
    /// Returns the first error. Linux forgets what it could not write, so a second try can
    /// succeed without it: write the files again.
    pub fn sync(path: PathBuf) -> io::Result<Self> {
        sync_all(&path)?;
        Ok(Self { path })
    }

    /// Gives it its name, in the same directory.
    ///
    /// # Errors
    /// Returns the error of the rename or of the sync.
    pub fn rename(self, path: PathBuf) -> io::Result<OnDisk> {
        fs::rename(&self.path, &path)?;
        sync_name(&path)?;
        Ok(OnDisk { path })
    }
}

/// A file or a directory that a power cut cannot take back.
#[derive(Debug)]
pub struct OnDisk {
    path: PathBuf,
}

/// Puts `contents` in the place of the file `path`. When this returns, they are on disk. After a
/// power cut before that, the file has its old contents or the new ones.
///
/// Two writers of one file must take turns: both write `path` with the extension `tmp` first.
///
/// # Errors
/// Returns the first error. If only the last sync failed, readers see the new contents already.
pub fn replace(path: &Path, contents: &str) -> io::Result<()> {
    let new = path.with_extension("tmp");
    let mut file = File::create(&new)?;
    file.write_all(contents.as_bytes())?;
    file.sync_all()?;
    fs::rename(&new, path)?;
    sync_name(path)
}

/// Puts a symbolic link to `target` in the place of the link `path`, in the same way. Both are in
/// one directory.
///
/// # Errors
/// As [`replace`].
#[cfg(unix)]
pub fn replace_link(path: &Path, target: &OnDisk) -> io::Result<()> {
    let new = path.with_extension("tmp");
    match fs::remove_file(&new) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    let name = target.path.file_name().unwrap_or_default();
    std::os::unix::fs::symlink(name, &new)?;
    fs::rename(&new, path)?;
    sync_name(path)
}

/// Syncs the directory that has the name `path`, so that what the name leads to now stays so.
///
/// # Errors
/// Returns the error of the sync.
pub fn sync_name(path: &Path) -> io::Result<()> {
    if cfg!(not(unix)) {
        // There, a directory cannot be opened as a file.
        return Ok(());
    }
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    File::open(dir)?.sync_all()
}

fn sync_all(path: &Path) -> io::Result<()> {
    let kind = fs::symlink_metadata(path)?;
    if kind.is_symlink() {
        // Its target is stored with its name.
        return Ok(());
    }
    if kind.is_dir() {
        for entry in fs::read_dir(path)? {
            sync_all(&entry?.path())?;
        }
        if cfg!(not(unix)) {
            return Ok(());
        }
    }
    File::open(path)?.sync_all()
}

// That these calls are made, and in this order, is tested where they are used, with a disk that
// loses what was not synced: bitmagnet-parquet tests/publish_pg.
#[cfg(test)]
mod tests {
    use super::*;

    fn dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("on-disk-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir(&dir).unwrap();
        dir
    }

    #[test]
    fn replaces_a_file_and_what_an_earlier_try_left() {
        let dir = dir("file");
        let file = dir.join("watermark");
        fs::write(dir.join("watermark.tmp"), "a longer text").unwrap();
        for contents in ["1", "2"] {
            replace(&file, contents).unwrap();
            assert_eq!(fs::read_to_string(&file).unwrap(), contents);
        }
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn replaces_a_link_and_what_an_earlier_try_left() {
        let dir = dir("link");
        let link = dir.join("current");
        std::os::unix::fs::symlink("nowhere", dir.join("current.tmp")).unwrap();
        for name in ["v1", "v2"] {
            fs::create_dir(dir.join("draft")).unwrap();
            fs::write(dir.join("draft/file"), name).unwrap();
            let made = Synced::sync(dir.join("draft")).unwrap();
            let made = made.rename(dir.join(name)).unwrap();
            replace_link(&link, &made).unwrap();
            assert_eq!(fs::read_to_string(link.join("file")).unwrap(), name);
        }
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 3);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_file_that_is_not_there_is_not_on_disk() {
        let dir = dir("none");
        assert!(Synced::sync(dir.join("none")).is_err());
        fs::remove_dir_all(dir).unwrap();
    }
}
