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
use tracing::{error, warn};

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

/// Deletes what an interrupted commit has left. A writer that begins from the last commit
/// needs this first.
///
/// Tantivy names a file of deletions by its segment and by the number of operations up to
/// the commit. The same work, done again, gets the same name, and Tantivy refuses to write
/// a file that exists. So without this, every retry could fail.
///
/// A file can still be there afterwards: the disk does not delete it, a merge that began
/// before the rollback still runs, or a power cut has lost the entry in Tantivy's own list
/// of its files. A retry then fails, which lists the file, and its rollback comes here again.
pub(crate) fn clean_up(writer: &IndexWriter) {
    // The next commit may work all the same. If it does not, its rollback comes here again.
    if let Err(error) = writer.garbage_collect_files().wait() {
        warn!(%error, "cannot delete what an interrupted commit has left");
    }
}

enum State {
    Writable(Box<IndexWriter>),
    /// A rollback builds a new Tantivy writer. When that fails, the old one may have no
    /// lock or no threads, and must never be used again.
    Unwritable(TantivyError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RollbackOutcome {
    Recovered,
    Failed,
}

/// Whether the writer stays writable after ending a failed or uncommitted transaction.
/// Once disabled, the writer never becomes writable again until restart.
const fn mode_after_end(was_writable: bool, rollback: RollbackOutcome) -> bool {
    match (was_writable, rollback) {
        (true, RollbackOutcome::Recovered) => true,
        (true, RollbackOutcome::Failed) | (false, _) => false,
    }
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
            debug_assert!(mode_after_end(true, RollbackOutcome::Recovered));
            clean_up(writer);
            return cause;
        };
        let fatal = TantivyError::InternalError(format!(
            "index writer transaction failed ({cause}); rollback also failed \
             ({rollback_error}); writer is disabled until restart"
        ));
        error!(error = %fatal, "the index takes no more changes");
        *self.state = State::Unwritable(fatal.clone());
        self.is_writable.store(
            mode_after_end(true, RollbackOutcome::Failed),
            Ordering::Release,
        );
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
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Condvar, Mutex};

    use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
    use tantivy::directory::{
        Directory, DirectoryLock, FileHandle, Lock, MmapDirectory, RamDirectory, WatchCallback,
        WatchHandle, WritePtr,
    };

    /// Stops each merge when it has some of its files.
    #[derive(Debug, Default)]
    pub(crate) struct Merges {
        state: Mutex<(bool, Vec<PathBuf>)>,
        changed: Condvar,
    }

    impl Merges {
        const FILES: usize = 3;

        pub(crate) fn hold(&self) {
            self.state.lock().unwrap().0 = true;
        }

        pub(crate) fn release(&self) {
            self.state.lock().unwrap().0 = false;
            self.changed.notify_all();
        }

        /// Waits for a merge, and returns its files.
        pub(crate) fn files(&self) -> Vec<PathBuf> {
            let state = self.state.lock().unwrap();
            let is_early = |state: &mut (bool, Vec<PathBuf>)| state.1.len() < Self::FILES;
            self.changed.wait_while(state, is_early).unwrap().1.clone()
        }

        fn opened(&self, path: &Path) {
            let is_merge = |name: &str| name.starts_with("merge_thread");
            if !std::thread::current().name().is_some_and(is_merge) {
                return;
            }
            let mut state = self.state.lock().unwrap();
            state.1.push(path.to_owned());
            self.changed.notify_all();
            let waits = |state: &mut (bool, Vec<PathBuf>)| state.0 && state.1.len() >= Self::FILES;
            drop(self.changed.wait_while(state, waits).unwrap());
        }
    }

    /// A directory that fails on demand, as a full or broken disk does.
    #[derive(Debug, Clone)]
    pub(crate) struct FlakyDirectory {
        files: Box<dyn Directory>,
        pub(crate) merges: Arc<Merges>,
        pub(crate) fails_writes: Arc<AtomicBool>,
        pub(crate) fails_reads: Arc<AtomicBool>,
        /// The first sync is 1, and 0 is none.
        pub(crate) fails_the_sync: Arc<AtomicU64>,
        /// Fails a commit in its last step.
        pub(crate) fails_the_rename: Arc<AtomicBool>,
        pub(crate) fails_deletes: Arc<AtomicBool>,
    }

    impl Default for FlakyDirectory {
        fn default() -> Self {
            Self::over(Box::new(RamDirectory::default()))
        }
    }

    impl FlakyDirectory {
        pub(crate) fn on_disk(path: &Path) -> Self {
            Self::over(Box::new(MmapDirectory::open(path).expect("a directory")))
        }

        fn over(files: Box<dyn Directory>) -> Self {
            Self {
                files,
                merges: Arc::default(),
                fails_writes: Arc::default(),
                fails_reads: Arc::default(),
                fails_the_sync: Arc::default(),
                fails_the_rename: Arc::default(),
                fails_deletes: Arc::default(),
            }
        }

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
            if self.fails_deletes.load(Ordering::SeqCst) {
                let io_error = Arc::new(io::Error::other("the disk deletes nothing"));
                let filepath = path.to_owned();
                return Err(DeleteError::IoError { io_error, filepath });
            }
            self.files.delete(path)
        }

        fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
            self.files.exists(path)
        }

        fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
            self.write()
                .map_err(|error| OpenWriteError::wrap_io_error(error, path.to_owned()))?;
            let file = self.files.open_write(path)?;
            self.merges.opened(path);
            Ok(file)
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
            if path == Path::new("meta.json") && self.fails_the_rename.load(Ordering::SeqCst) {
                return Err(io::Error::other("the disk does not rename"));
            }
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

        fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
            self.files.acquire_lock(lock)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use tantivy::collector::DocSetCollector;
    use tantivy::query::AllQuery;
    use tantivy::schema::{Schema, STORED, TEXT};
    use tantivy::{doc, Directory as _, Index, IndexWriter, TantivyDocument, TantivyError, Term};

    use super::testing::FlakyDirectory;
    use super::SharedWriter;

    fn open() -> (FlakyDirectory, Index, SharedWriter) {
        let directory = FlakyDirectory::default();
        let index = index_in(&directory);
        let writer = start(&index);
        (directory, index, writer)
    }

    fn index_in(directory: &FlakyDirectory) -> Index {
        let mut schema = Schema::builder();
        schema.add_text_field("text", TEXT | STORED);
        Index::builder()
            .schema(schema.build())
            .open_or_create(directory.clone())
            .expect("create the index")
    }

    fn start(index: &Index) -> SharedWriter {
        let writer = index.writer_with_num_threads(1, 15_000_000);
        SharedWriter::new(writer.expect("writer"))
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

    /// Like a refreshed torrent. The deletion is written to a file of its own.
    fn replace(writer: &IndexWriter) -> tantivy::Result<()> {
        let text = writer.index().schema().get_field("text")?;
        writer.delete_term(Term::from_field_text(text, "other"));
        writer.add_document(doc!(text => "other")).map(|_| ())
    }

    fn two(writer: &IndexWriter) -> tantivy::Result<()> {
        replace(writer)?;
        add(writer)
    }

    /// The disk does not rename, then it only does not delete, and then it works again.
    #[tokio::test]
    async fn what_an_interrupted_commit_left_does_not_stop_the_next_ones() {
        let (directory, index, writer) = open();
        writer.commit(two).await.expect("the first commit");
        directory.fails_deletes.store(true, Ordering::SeqCst);
        directory.fails_the_rename.store(true, Ordering::SeqCst);
        // The first writer has committed, and its numbers are higher than after a rollback.
        for _ in 0..2 {
            writer.commit(replace).await.expect_err("no rename");
        }
        directory.fails_the_rename.store(false, Ordering::SeqCst);
        for _ in 0..3 {
            let refused = writer.commit(replace).await.expect_err("the file is there");
            assert!(refused.to_string().contains(".del"), "{refused}");
        }
        directory.fails_deletes.store(false, Ordering::SeqCst);
        let refused = writer.commit(replace).await;
        refused.expect_err("only the rollback after this one cleans up");
        writer.commit(replace).await.expect("the same work");
        assert_eq!(documents(&index), 2);
    }

    /// The writer before the rollback may still merge. Its files stay, and so does what the
    /// interrupted commit left, until the merge ends.
    #[tokio::test]
    async fn the_clean_up_takes_no_file_from_a_merge_or_a_search() {
        let dir = tempfile::tempdir().expect("a directory");
        let directory = FlakyDirectory::on_disk(dir.path());
        let index = index_in(&directory);
        let writer = start(&index);
        writer.commit(two).await.expect("two documents");
        for _ in 0..6 {
            writer.commit(add).await.expect("a segment");
        }
        directory.merges.hold();
        writer
            .commit(add)
            .await
            .expect("the eighth, which begins a merge");
        drop(writer);

        let ended = Arc::new(AtomicBool::new(false));
        let searches = std::thread::spawn({
            let (index, ended) = (index.clone(), Arc::clone(&ended));
            move || {
                let mut searches = 0;
                while !ended.load(Ordering::SeqCst) {
                    // A new reader opens every file, and each document is read.
                    let searcher = index.reader().expect("reader").searcher();
                    let found = searcher
                        .search(&AllQuery, &DocSetCollector)
                        .expect("search");
                    for &document in &found {
                        let document = searcher.doc::<TantivyDocument>(document);
                        document.expect("a document");
                    }
                    assert_eq!(found.len(), 9);
                    searches += 1;
                }
                searches
            }
        });

        let writer = start(&index);
        directory.fails_the_rename.store(true, Ordering::SeqCst);
        writer.commit(replace).await.expect_err("no rename");
        directory.fails_the_rename.store(false, Ordering::SeqCst);
        for _ in 0..3 {
            writer.commit(replace).await.expect_err("the file is there");
        }
        for file in directory.merges.files() {
            assert!(
                directory.exists(&file).expect("a file"),
                "{}",
                file.display()
            );
        }
        directory.merges.release();
        let mut attempts = 0;
        while writer.commit(replace).await.is_err() {
            attempts += 1;
            assert!(attempts < 1000, "it is stopped for good");
            std::thread::sleep(Duration::from_millis(10));
        }
        ended.store(true, Ordering::SeqCst);
        assert!(searches.join().expect("the searches") > 0);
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

#[cfg(kani)]
mod proofs {
    use super::*;

    #[kani::proof]
    fn failed_rollback_permanently_disables_writer() {
        let was_writable: bool = kani::any();
        let rollback = if kani::any() {
            RollbackOutcome::Recovered
        } else {
            RollbackOutcome::Failed
        };
        let next = mode_after_end(was_writable, rollback);

        if !was_writable {
            assert!(
                !next,
                "once unwritable, the writer must never become writable again"
            );
        }
        if matches!(rollback, RollbackOutcome::Failed) {
            assert!(
                !next,
                "a failed rollback must permanently disable the writer"
            );
        }
        if was_writable && matches!(rollback, RollbackOutcome::Recovered) {
            assert!(next, "a clean rollback must keep the writer writable");
        }

        // Two-step absorption: any follow-up rollback after a failure stays unwritable.
        let second_rollback = if kani::any() {
            RollbackOutcome::Recovered
        } else {
            RollbackOutcome::Failed
        };
        let after_second = mode_after_end(next, second_rollback);
        if !next {
            assert!(
                !after_second,
                "unwritable state must be absorbing across subsequent events"
            );
        }

        kani::cover!(was_writable && next);
        kani::cover!(was_writable && !next);
        kani::cover!(!was_writable && !next);
    }
}
