//! The one writer of an index, which a server's requests and its follower share, and the
//! one [`commit`], which the backfills use too.
//!
//! Every change is a [`Transaction`]: it is committed as a whole, or rolled back. The
//! writer must not go on without the rollback. Tantivy's `commit` stops the indexing
//! threads, and starts none again if one of them failed. The next commit then has
//! nobody to write its documents, applies its deletions, and reports success.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tantivy::{Directory, IndexWriter, TantivyError};
use tokio::sync::{Mutex, MutexGuard};
use tracing::error;

/// Says that a commit is on disk. Only [`commit`] makes one.
#[derive(Debug)]
pub struct OnDisk(());

/// Commits, and returns when the commit is on disk.
///
/// Tantivy commits with a rename, and does not sync the directory after it. A watermark
/// that is written next, perhaps on another filesystem, could then reach the disk first.
/// After a power cut, nobody would index the lost changes again.
///
/// # Errors
/// Returns the error of the commit or of the sync. If the sync failed, searches find the
/// changes all the same, and no rollback takes them back. Make them again.
pub fn commit(writer: &mut IndexWriter) -> tantivy::Result<OnDisk> {
    writer.commit()?;
    writer.index().directory().sync_directory()?;
    Ok(OnDisk(()))
}

enum State {
    Writable(Box<IndexWriter>),
    /// A rollback builds a new Tantivy writer. When that fails, the old one may have no
    /// lock or no threads, and must never be used again.
    Unwritable(TantivyError),
}

#[derive(Clone)]
pub(crate) struct SharedWriter {
    state: Arc<Mutex<State>>,
    is_writable: Arc<AtomicBool>,
}

impl SharedWriter {
    pub(crate) fn new(writer: IndexWriter) -> Self {
        Self {
            state: Arc::new(Mutex::new(State::Writable(Box::new(writer)))),
            is_writable: Arc::new(AtomicBool::new(true)),
        }
    }

    /// Whether changes are still possible. If not, only a restart helps.
    pub(crate) fn is_writable(&self) -> bool {
        self.is_writable.load(Ordering::Acquire)
    }

    /// Waits for the transaction before this one.
    ///
    /// # Errors
    /// Returns the error that ended an earlier rollback.
    pub(crate) async fn begin(&self) -> tantivy::Result<Transaction<'_>> {
        let state = self.state.lock().await;
        if let State::Unwritable(error) = &*state {
            return Err(error.clone());
        }
        Ok(Transaction {
            state,
            is_writable: &self.is_writable,
            is_open: true,
        })
    }

    /// Makes `changes` in one commit, or none of them.
    ///
    /// # Errors
    /// Returns the error of `changes` or of the commit, and that of the rollback if it
    /// failed too.
    pub(crate) async fn commit(
        &self,
        changes: impl FnOnce(&IndexWriter) -> tantivy::Result<()>,
    ) -> tantivy::Result<()> {
        let transaction = self.begin().await?;
        match transaction.writer().and_then(changes) {
            Ok(()) => transaction.commit(),
            Err(error) => Err(transaction.roll_back(error)),
        }
    }
}

/// Changes that no search sees yet. Dropping it rolls them back.
pub(crate) struct Transaction<'a> {
    state: MutexGuard<'a, State>,
    is_writable: &'a AtomicBool,
    is_open: bool,
}

impl Transaction<'_> {
    pub(crate) fn writer(&self) -> tantivy::Result<&IndexWriter> {
        match &*self.state {
            State::Writable(writer) => Ok(writer),
            State::Unwritable(error) => Err(error.clone()),
        }
    }

    pub(crate) fn commit(mut self) -> tantivy::Result<()> {
        let committed = match &mut *self.state {
            State::Writable(writer) => commit(writer),
            State::Unwritable(error) => Err(error.clone()),
        };
        match committed {
            Ok(_) => {
                self.is_open = false;
                Ok(())
            }
            Err(error) => Err(self.roll_back(error)),
        }
    }

    /// Returns `cause`, and the error of the rollback if that failed too.
    fn roll_back(mut self, cause: TantivyError) -> TantivyError {
        self.end(cause)
    }

    fn end(&mut self, cause: TantivyError) -> TantivyError {
        self.is_open = false;
        let State::Writable(writer) = &mut *self.state else {
            return cause;
        };
        let Err(rollback_error) = writer.rollback() else {
            return cause;
        };
        let fatal = TantivyError::InternalError(format!(
            "index writer transaction failed ({cause}); rollback also failed \
             ({rollback_error}); writer is disabled until restart"
        ));
        error!(error = %fatal, "the index takes no more changes");
        *self.state = State::Unwritable(fatal.clone());
        self.is_writable.store(false, Ordering::Release);
        fatal
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if self.is_open {
            self.end(TantivyError::InternalError("not committed".to_owned()));
        }
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use std::io;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    use tantivy::directory::error::{DeleteError, OpenReadError, OpenWriteError};
    use tantivy::directory::{
        Directory, FileHandle, RamDirectory, WatchCallback, WatchHandle, WritePtr,
    };

    /// A directory that fails on demand, as a full or broken disk does.
    #[derive(Debug, Clone, Default)]
    pub(crate) struct FlakyDirectory {
        files: RamDirectory,
        pub(crate) fails_writes: Arc<AtomicBool>,
        pub(crate) fails_reads: Arc<AtomicBool>,
        /// The first sync is 1, and 0 is none.
        pub(crate) fails_the_sync: Arc<AtomicU64>,
    }

    impl FlakyDirectory {
        fn write(&self) -> io::Result<()> {
            if self.fails_writes.load(Ordering::SeqCst) {
                return Err(io::Error::other("the disk is full"));
            }
            Ok(())
        }
    }

    impl Directory for FlakyDirectory {
        fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
            self.files.get_file_handle(path)
        }

        fn delete(&self, path: &Path) -> Result<(), DeleteError> {
            self.files.delete(path)
        }

        fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
            self.files.exists(path)
        }

        fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
            self.write()
                .map_err(|error| OpenWriteError::wrap_io_error(error, path.to_owned()))?;
            self.files.open_write(path)
        }

        fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
            if self.fails_reads.load(Ordering::SeqCst) {
                let error = io::Error::other("the disk is broken");
                return Err(OpenReadError::wrap_io_error(error, path.to_owned()));
            }
            self.files.atomic_read(path)
        }

        fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
            self.write()?;
            self.files.atomic_write(path, data)
        }

        fn sync_directory(&self) -> io::Result<()> {
            let number = self.fails_the_sync.load(Ordering::SeqCst);
            if number > 0 {
                self.fails_the_sync.store(number - 1, Ordering::SeqCst);
            }
            if number == 1 {
                return Err(io::Error::other("the disk does not sync"));
            }
            self.files.sync_directory()
        }

        fn watch(&self, watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
            self.files.watch(watch_callback)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use tantivy::schema::{Schema, TEXT};
    use tantivy::{doc, Index, IndexWriter, TantivyError};

    use super::testing::FlakyDirectory;
    use super::SharedWriter;

    fn open() -> (FlakyDirectory, Index, SharedWriter) {
        let directory = FlakyDirectory::default();
        let mut schema = Schema::builder();
        schema.add_text_field("text", TEXT);
        let index = Index::builder()
            .schema(schema.build())
            .open_or_create(directory.clone())
            .expect("create the index");
        let writer = index
            .writer_with_num_threads(1, 15_000_000)
            .expect("writer");
        (directory, index, SharedWriter::new(writer))
    }

    fn add(writer: &IndexWriter) -> tantivy::Result<()> {
        let text = writer.index().schema().get_field("text")?;
        writer.add_document(doc!(text => "word")).map(|_| ())
    }

    fn documents(index: &Index) -> u64 {
        index.reader().expect("reader").searcher().num_docs()
    }

    #[tokio::test]
    async fn a_failed_commit_leaves_nothing_and_the_next_one_counts() {
        let (directory, index, writer) = open();
        directory.fails_writes.store(true, Ordering::SeqCst);
        writer.commit(add).await.expect_err("the disk is full");
        directory.fails_writes.store(false, Ordering::SeqCst);
        writer.commit(|_| Ok(())).await.expect("an empty commit");
        assert_eq!(documents(&index), 0);
        writer.commit(add).await.expect("the disk has room again");
        assert_eq!(documents(&index), 1);
        assert!(writer.is_writable());
    }

    #[tokio::test]
    async fn a_failed_sync_is_a_failed_commit_and_the_writer_goes_on() {
        let (directory, index, writer) = open();
        // Tantivy syncs once itself, before it commits.
        directory.fails_the_sync.store(2, Ordering::SeqCst);
        let failed = writer.commit(add).await;
        failed.expect_err("the commit may not be on disk");
        assert_eq!(documents(&index), 1, "no rollback takes it back");
        assert!(writer.is_writable());
        writer.commit(add).await.expect("the disk syncs again");
        assert_eq!(documents(&index), 2);
    }

    #[tokio::test]
    async fn changes_that_fail_or_are_dropped_are_not_in_the_next_commit() {
        let (_, index, writer) = open();
        let cause = TantivyError::SystemError("made up".to_owned());
        let returned = writer
            .commit(|writer| {
                add(writer)?;
                Err(cause.clone())
            })
            .await
            .expect_err("the changes fail");
        assert_eq!(returned.to_string(), cause.to_string());

        let dropped = writer.begin().await.expect("begin");
        add(dropped.writer().expect("writer")).expect("add");
        drop(dropped);

        writer.commit(add).await.expect("commit");
        assert_eq!(documents(&index), 1);
    }

    #[tokio::test]
    async fn a_failed_rollback_gives_both_errors_and_ends_all_writing() {
        let (directory, index, writer) = open();
        directory.fails_writes.store(true, Ordering::SeqCst);
        directory.fails_reads.store(true, Ordering::SeqCst);
        let fatal = writer.commit(add).await.expect_err("the disk is broken");
        for part in ["the disk is full", "the disk is broken", "until restart"] {
            assert!(fatal.to_string().contains(part), "{part} in {fatal}");
        }
        assert!(!writer.is_writable());

        directory.fails_writes.store(false, Ordering::SeqCst);
        directory.fails_reads.store(false, Ordering::SeqCst);
        let refused = writer.commit(add).await.expect_err("no more changes");
        assert_eq!(refused.to_string(), fatal.to_string());
        assert_eq!(documents(&index), 0);
    }
}
