//! The books of a stage, and its batches at work.
//!
//! A batch at work is an [`Entry`] of a [`Ledger`], and has to go back into the ledger
//! that made it. Here that can't go wrong: a [`Held`] gets both together, nobody
//! outside this file can reach either of them, and books that have begun keep their
//! ledger.

use std::collections::VecDeque;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use bitmagnet_stage_ledger::{Counts, Ending, Entry, Ledger};

use super::{as_usize, Stage};

/// The books of a stage. Its loop and its tasks write them, and anybody may read them.
///
/// The lock is held for one step of the [`Ledger`], and never while anything waits. So
/// whoever reads the counts sees them between two steps, where the sums are right.
#[derive(Clone, Default)]
pub(crate) struct Books(Arc<OnceLock<Mutex<Ledger>>>);

impl Books {
    /// For a stage that works on so many `at_once`. Without this it is one at a time.
    /// This is for whoever makes the stage, once and before the stage runs.
    pub(crate) fn begin(&self, at_once: NonZeroUsize) {
        let limit = NonZeroU64::try_from(at_once).unwrap_or(NonZeroU64::MAX);
        let is_new = self.0.set(Mutex::new(Ledger::new(limit))).is_ok();
        assert!(
            is_new,
            "these books have begun, and may have batches at work"
        );
    }

    #[cfg(test)]
    pub(crate) fn at_once(&self) -> NonZeroUsize {
        NonZeroUsize::new(as_usize(self.ledger().limit())).unwrap()
    }

    pub(crate) fn counts(&self) -> Counts {
        // Whoever only looks does not begin them.
        if self.0.get().is_none() {
            return Counts::default();
        }
        self.ledger().counts()
    }

    /// Whether one more batch may go to work.
    pub(super) fn has_room(&self) -> bool {
        self.ledger().has_room()
    }

    /// An item comes out of the queue. `false`: the stage has ended, so drop it.
    pub(super) fn take(&self) -> bool {
        self.ledger().take()
    }

    /// The stage ends.
    pub(super) fn close(&self) {
        self.ledger().close();
    }

    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        let ledger = (self.0).get_or_init(|| Mutex::new(Ledger::new(NonZeroU64::MIN)));
        // Nothing can panic in between, so the books are right whatever the lock says.
        ledger.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A batch at work, by what it found. It goes back into the books when it is dropped, if
/// not before.
pub(crate) struct Held<F> {
    books: Books,
    /// From these books, and `None` once it is back in them.
    entry: Option<Entry>,
    waiting: VecDeque<F>,
}

impl<F> Held<F> {
    /// What the stage has taken goes to work, if there is room for one more batch.
    pub(super) fn start(books: &Books) -> Option<Self> {
        let entry = books.ledger().start()?;
        Some(Self {
            books: books.clone(),
            entry: Some(entry),
            waiting: VecDeque::new(),
        })
    }

    /// Takes a step in the books, unless it is back in them.
    fn step<T>(&mut self, step: impl FnOnce(&mut Ledger, &mut Entry) -> T) -> Option<T> {
        let entry = self.entry.as_mut()?;
        Some(step(&mut self.books.ledger(), entry))
    }

    pub(crate) fn found(&mut self, result: F) {
        self.step(Ledger::find);
        self.waiting.push_back(result);
    }

    /// How many items are not [`Self::done`].
    pub(crate) fn items(&self) -> usize {
        self.entry
            .as_ref()
            .map_or(0, |entry| as_usize(entry.items()))
    }

    /// There is nothing more to do for so many of the items.
    pub(crate) fn done(&mut self, items: usize) {
        let was_there = self.step(|ledger, entry| ledger.done(entry, items as u64));
        debug_assert_eq!(was_there, Some(true), "it has fewer than {items} items");
    }

    /// Hands on its results, one after the other.
    pub(super) async fn hand_on(&mut self, stage: &impl Stage<Found = F>) {
        while let Some(result) = self.waiting.pop_front() {
            let how = stage.hand_on(result).await;
            let was_there = self.step(|ledger, entry| ledger.hand_on(entry, how));
            debug_assert_eq!(was_there, Some(true), "no result was waiting");
        }
    }

    /// Runs a side effect that is about all items that are not [`Self::done`]. If it is
    /// dropped before it ends, they are counted as `unsure`: it may have taken place or
    /// not.
    pub(crate) async fn act<T>(&mut self, effect: impl Future<Output = T>) -> T {
        self.step(|_, entry| entry.act());
        let result = effect.await;
        self.step(|_, entry| entry.has_acted());
        result
    }

    /// Whether a side effect that has ended, such as a `COMMIT` without a reply, may have taken place all
    /// the same. Until that is taken back or something else [`Self::act`]s, the items that are not
    /// [`Self::done`] are `unsure`.
    pub(crate) fn may_have_acted(&mut self, may: bool) {
        self.step(|_, entry| if may { entry.act() } else { entry.has_acted() });
    }

    /// Takes it out of the stage. Its place is free then.
    pub(crate) fn end(&mut self, how: Ending) {
        if let Some(entry) = self.entry.take() {
            self.books.ledger().end(entry, how);
        }
    }
}

impl<F> Drop for Held<F> {
    fn drop(&mut self) {
        self.end(if std::thread::panicking() {
            Ending::Panicked
        } else {
            Ending::Dropped
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whoever_looks_at_books_does_not_begin_them() {
        let books = Books::default();
        assert_eq!(books.counts(), Counts::default());
        let two = NonZeroUsize::new(2).unwrap();
        books.begin(two);
        assert_eq!(books.at_once(), two);
    }

    /// Otherwise a batch at work would go back into another ledger.
    #[test]
    #[should_panic = "these books have begun"]
    fn books_that_have_begun_keep_their_ledger() {
        let books = Books::default();
        assert!(books.take());
        let _held = Held::<()>::start(&books).unwrap();
        books.begin(NonZeroUsize::MIN);
    }
}
