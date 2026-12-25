//! The books of a stage, and its batches at work.
//!
//! A batch at work is an [`Entry`] of a [`Ledger`], and has to go back into the ledger
//! that made it. Here that can't go wrong: a [`Held`] gets both together, nobody
//! outside this file can reach either of them, and books that have begun keep their
//! ledger.

use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bitmagnet_dht::queue::QueueLength;
use bitmagnet_stage_ledger::{Counts, Ending, Entry, Ledger};
use tokio::time::Instant;

use super::{as_u64, as_usize, Reason, Stage, REASONS};

/// The places of a stage, each for one batch at work, and what they do.
///
/// `free + working + held_back + handing_on` is how many it has, at every moment.
///
/// If all of them hand on, more places would not help: the brake is a stage somewhere after
/// it, and all places of that one work or are held back. While they wait for the maintenance,
/// for a second at most, the brake can be there.
///
/// If none is free, the stage is not yet the brake: it can be just large enough for what
/// arrives. The brake is here if the queue in front of it stays full too (`in_queue`), and not
/// all places hand on.
///
/// If many are held back, more places don't help much.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtCrawlerStagePlaces {
    pub free: u64,
    /// Those of the batches that are worked on. That takes as long with more places as with
    /// fewer. Waiting for an answer is work, and so is waiting for a free connection to the
    /// database: nobody can tell that from the query.
    pub working: u64,
    /// Those of the batches whose work waits for one of the crawler's own rate limits.
    pub held_back: u64,
    /// Those of the batches that are through with their work, and only wait for somebody
    /// else to have room: the next stage, or the maintenance, which gets back the nodes of
    /// an answer.
    pub handing_on: u64,
    /// How many batches are through with their work, whichever way it ended.
    pub works_ended: u64,
    /// How long the places have worked, all together. Between two moments, this over
    /// `works_ended` is the average time of the work alone. The work that goes on is in it.
    pub work_time: Duration,
    /// How long they were held back, all together.
    pub held_back_time: Duration,
    /// How long they have handed on, all together.
    pub hand_on_time: Duration,
    /// How many items wait in the queue in front of the stage. If they are as many as
    /// `queue_limit`, whoever sends one more waits. It is 0 before the stage runs, and again
    /// once nobody can send any more.
    pub in_queue: u64,
    /// How many items the queue has room for. It is 0 before the stage runs.
    pub queue_limit: u64,
}

/// The books of a stage. Its loop and its tasks write them, and anybody may read them.
///
/// The lock is held for one step of the [`Ledger`], and never while anything waits. So
/// whoever reads the counts sees them between two steps, where the sums are right.
///
/// `R` are the reasons of the stage, so nobody can ask them for one of another stage.
pub(crate) struct Books<R>(Arc<OnceLock<Mutex<Timed>>>, PhantomData<fn(R)>);

impl<R> Clone for Books<R> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0), PhantomData)
    }
}

impl<R> Default for Books<R> {
    fn default() -> Self {
        Self(Arc::default(), PhantomData)
    }
}

/// Why the items that are worked are through. They add up to [`Counts::worked`].
#[derive(Clone, Copy, Default)]
struct Worked {
    went_on: u64,
    /// By the index of the [`Reason`].
    left: [u64; REASONS],
}

#[derive(Clone, Copy)]
enum Why {
    WentOn,
    /// They left, for the reason with this index.
    Left(usize),
}

impl Worked {
    fn count(&mut self, items: u64, why: Why) {
        *match why {
            Why::WentOn => &mut self.went_on,
            Why::Left(reason) => &mut self.left[reason],
        } += items;
    }
}

/// The counts of a stage at one moment.
pub(crate) struct ItemCounts<R> {
    counts: Counts,
    worked: Worked,
    reasons: PhantomData<fn(R)>,
}

impl<R: Reason> ItemCounts<R> {
    /// How many have left the crawler here for this reason.
    pub(crate) fn left(&self, reason: R) -> u64 {
        self.worked.left[reason.index()]
    }
}

#[cfg(test)]
impl<R> ItemCounts<R> {
    /// For how many something has gone to the next stage.
    pub(crate) const fn went_on(&self) -> u64 {
        self.worked.went_on
    }

    /// How many have left the crawler here for any reason.
    pub(crate) fn all_left(&self) -> u64 {
        self.worked.left.iter().sum()
    }
}

impl<R> Deref for ItemCounts<R> {
    type Target = Counts;

    fn deref(&self) -> &Counts {
        &self.counts
    }
}

/// A ledger, and how long its places have done what they do.
///
/// Nobody measures a batch. The time that passes between two steps counts for each place by
/// what the ledger says of it, and that includes the batches that are dropped or panic.
struct Timed {
    ledger: Ledger,
    worked: Worked,
    /// The times are counted until here.
    until: Instant,
    work_time: Duration,
    held_back_time: Duration,
    hand_on_time: Duration,
    queue: Option<QueueLength>,
}

impl Timed {
    fn new(limit: NonZeroU64) -> Self {
        Self {
            ledger: Ledger::new(limit),
            worked: Worked::default(),
            until: Instant::now(),
            work_time: Duration::ZERO,
            held_back_time: Duration::ZERO,
            hand_on_time: Duration::ZERO,
            queue: None,
        }
    }

    fn count_until(&mut self, now: Instant) {
        let passed = now.saturating_duration_since(self.until);
        self.until += passed;
        let Counts {
            working,
            held_back,
            handing_on,
            ..
        } = self.ledger.counts();
        for (time, places) in [
            (&mut self.work_time, working),
            (&mut self.held_back_time, held_back),
            (&mut self.hand_on_time, handing_on),
        ] {
            let places = u32::try_from(places).unwrap_or(u32::MAX);
            *time = time.saturating_add(passed.saturating_mul(places));
        }
    }

    fn places(&self) -> DhtCrawlerStagePlaces {
        let counts = self.ledger.counts();
        let queue = self.queue.as_ref();
        let in_queue = queue.and_then(QueueLength::waiting).unwrap_or(0);
        DhtCrawlerStagePlaces {
            free: counts.free,
            working: counts.working,
            held_back: counts.held_back,
            handing_on: counts.handing_on,
            works_ended: counts.works_ended,
            work_time: self.work_time,
            held_back_time: self.held_back_time,
            hand_on_time: self.hand_on_time,
            in_queue: as_u64(in_queue),
            queue_limit: as_u64(queue.map_or(0, QueueLength::limit)),
        }
    }
}

impl DhtCrawlerStagePlaces {
    /// How many there are.
    #[must_use]
    pub const fn all(&self) -> u64 {
        self.free + self.working + self.held_back + self.handing_on
    }
}

impl<R> Books<R> {
    /// For a stage that works on so many `at_once`. Without this it is one at a time.
    /// This is for whoever makes the stage, once and before the stage runs.
    pub(crate) fn begin(&self, at_once: NonZeroUsize) {
        let limit = NonZeroU64::try_from(at_once).unwrap_or(NonZeroU64::MAX);
        let is_new = self.0.set(Mutex::new(Timed::new(limit))).is_ok();
        assert!(
            is_new,
            "these books have begun, and may have batches at work"
        );
    }

    /// The stage takes its items from this queue.
    pub(super) fn takes_from(&self, queue: QueueLength) {
        self.open().queue = Some(queue);
    }

    #[cfg(test)]
    pub(crate) fn at_once(&self) -> NonZeroUsize {
        NonZeroUsize::new(as_usize(self.open().ledger.limit())).unwrap()
    }

    pub(crate) fn counts(&self) -> ItemCounts<R> {
        self.look(|timed| ItemCounts {
            counts: timed.ledger.counts(),
            worked: timed.worked,
            reasons: PhantomData,
        })
    }

    pub(crate) fn places(&self) -> DhtCrawlerStagePlaces {
        self.look(Timed::places)
    }

    /// Whoever only looks does not begin them.
    fn look<T>(&self, look: impl FnOnce(&Timed) -> T) -> T {
        if self.0.get().is_none() {
            return look(&Timed::new(NonZeroU64::MIN));
        }
        look(&self.open())
    }

    /// Whether one more batch may go to work.
    pub(super) fn has_room(&self) -> bool {
        self.open().ledger.has_room()
    }

    /// An item comes out of the queue. `false`: the stage has ended, so drop it.
    pub(super) fn take(&self) -> bool {
        self.open().ledger.take()
    }

    /// The stage ends.
    pub(super) fn close(&self) {
        self.open().ledger.close();
    }

    /// The only way to the ledger. So no step is taken before the time until then is counted.
    fn open(&self) -> MutexGuard<'_, Timed> {
        let timed = (self.0).get_or_init(|| Mutex::new(Timed::new(NonZeroU64::MIN)));
        // Nothing can panic in between, so the books are right whatever the lock says.
        let mut timed = timed.lock().unwrap_or_else(PoisonError::into_inner);
        timed.count_until(Instant::now());
        timed
    }
}

/// What becomes of the items that are still at work when a stage is through with them. The
/// others have left before ([`Held::leave`]) or gone on ([`Held::goes_on`]).
pub(crate) enum Rest<R> {
    /// They leave the crawler here, for this reason.
    Leave(R),
    /// Something goes to the next stage for it: only one is left.
    GoOn(Found),
    /// The crawler stops, and the stage gives them up.
    GivenUp,
}

/// A result waits for the next stage. Only [`Held::found`] makes one.
pub(crate) struct Found(());

/// A batch at work, and what it found. It goes back into the books when it is dropped, if
/// not before.
pub(crate) struct Held<S: Stage> {
    books: Books<S::Reason>,
    /// From these books, and `None` once it is back in them.
    entry: Option<Entry>,
    waiting: VecDeque<S::Found>,
}

impl<S: Stage> Held<S> {
    /// What the stage has taken goes to work, if there is room for one more batch.
    pub(super) fn start(books: &Books<S::Reason>) -> Option<Self> {
        let entry = books.open().ledger.start()?;
        Some(Self {
            books: books.clone(),
            entry: Some(entry),
            waiting: VecDeque::new(),
        })
    }

    /// Takes a step in the books, unless it is back in them.
    fn step<T>(&mut self, step: impl FnOnce(&mut Ledger, &mut Entry) -> T) -> Option<T> {
        let entry = self.entry.as_mut()?;
        Some(step(&mut self.books.open().ledger, entry))
    }

    /// This goes to the next stage once the work is through.
    pub(crate) fn found(&mut self, result: S::Found) -> Found {
        self.step(Ledger::find);
        self.waiting.push_back(result);
        Found(())
    }

    /// How many items are still at work.
    pub(crate) fn items(&self) -> usize {
        self.entry
            .as_ref()
            .map_or(0, |entry| as_usize(entry.items()))
    }

    /// So many of the items leave the crawler here and now, for this reason.
    pub(crate) fn leave(&mut self, items: usize, reason: S::Reason) {
        self.is_through(items, Why::Left(reason.index()));
    }

    /// The same for all that are still at work. So a stop does not drop them while the
    /// results wait for the next stage.
    pub(crate) fn all_leave(&mut self, reason: S::Reason) -> Rest<S::Reason> {
        self.leave(self.items(), reason);
        Rest::Leave(reason)
    }

    /// The work on one of the items is through, and this goes to the next stage for it.
    pub(crate) fn goes_on(&mut self, result: S::Found) {
        self.is_through(1, Why::WentOn);
        self.found(result);
    }

    fn is_through(&mut self, items: usize, why: Why) {
        let Some(entry) = &mut self.entry else {
            return;
        };
        let mut books = self.books.open();
        let was_there = books.ledger.done(entry, items as u64);
        if was_there {
            books.worked.count(items as u64, why);
        }
        drop(books);
        debug_assert!(was_there, "it has fewer than {items} items");
    }

    /// Waits for a limit of the crawler. The place is held back as long as this lives, so
    /// also if it is dropped before the turn comes.
    pub(crate) async fn wait_its_turn<T>(&mut self, turn: impl Future<Output = T>) -> T {
        struct Waits<'a, S: Stage>(&'a mut Held<S>);

        impl<S: Stage> Drop for Waits<'_, S> {
            fn drop(&mut self) {
                self.0.step(Ledger::go_on);
            }
        }

        self.step(Ledger::hold_back);
        let _waits = Waits(self);
        turn.await
    }

    /// The work is through, and from now on it only waits for somebody else to have room.
    ///
    /// The loop says so before it hands on the results. A stage has to say it by itself if
    /// it waits like that during its work.
    pub(crate) fn only_hands_on(&mut self) {
        self.step(Ledger::only_hands_on);
    }

    /// Hands on its results, one after the other.
    pub(super) async fn hand_on(&mut self, stage: &S) {
        self.only_hands_on();
        while let Some(result) = self.waiting.pop_front() {
            let how = stage.hand_on(result).await.how();
            let was_there = self.step(|ledger, entry| ledger.hand_on(entry, how));
            debug_assert_eq!(was_there, Some(true), "no result was waiting");
        }
    }

    /// Runs a side effect that is about all items that are still at work. If it is
    /// dropped before it ends, they are counted as `unsure`: it may have taken place or
    /// not.
    pub(crate) async fn act<T>(&mut self, effect: impl Future<Output = T>) -> T {
        self.step(|_, entry| entry.act());
        let result = effect.await;
        self.step(|_, entry| entry.has_acted());
        result
    }

    /// Takes it out of the stage. Its place is free then.
    pub(super) fn end(&mut self, rest: Rest<S::Reason>) {
        match rest {
            Rest::Leave(reason) => {
                self.back_into_the_books(Ending::Worked, Some(Why::Left(reason.index())));
            }
            Rest::GoOn(Found(())) => {
                debug_assert!(self.items() <= 1, "something was found for one item");
                self.back_into_the_books(Ending::Worked, Some(Why::WentOn));
            }
            Rest::GivenUp => self.back_into_the_books(Ending::GaveUp, None),
        }
    }

    fn back_into_the_books(&mut self, how: Ending, why: Option<Why>) {
        if let Some(entry) = self.entry.take() {
            let mut books = self.books.open();
            if let Some(why) = why {
                books.worked.count(entry.items(), why);
            }
            books.ledger.end(entry, how);
        }
    }
}

impl<S: Stage> Drop for Held<S> {
    fn drop(&mut self) {
        let how = if std::thread::panicking() {
            Ending::Panicked
        } else {
            Ending::Dropped
        };
        self.back_into_the_books(how, None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stage::tests::{Scripted, Why as Reason};

    #[test]
    fn whoever_looks_at_books_does_not_begin_them() {
        let books = Books::<Reason>::default();
        assert_eq!(books.counts().taken, 0);
        assert_eq!(books.places().free, 1, "without a word it is one at a time");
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
        let _held = Held::<Scripted>::start(&books).unwrap();
        books.begin(NonZeroUsize::MIN);
    }
}
