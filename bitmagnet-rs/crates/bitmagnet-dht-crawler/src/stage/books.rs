//! The books of a stage, and its batches at work.
//!
//! A batch at work is an [`Entry`] of a [`Ledger`], and has to go back into the ledger
//! that made it. Here that can't go wrong: a [`Held`] gets both together, nobody
//! outside this file can reach either of them, and books that have begun keep their
//! ledger.

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bitmagnet_dht::queue::QueueLength;
use bitmagnet_stage_ledger::{Counts, Ending, Entry, Ledger, Next};
use tokio::time::Instant;

use super::{as_u64, as_usize, Reason, Stage};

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

/// What became of the items of a stage, and of the results that it found for them. All numbers
/// are of one moment, and only grow.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DhtCrawlerStageItems {
    /// How many the stage has taken from its queue.
    pub taken: u64,
    /// How many have ended in each way: `went_on`, one of the reasons of the stage, or an end that
    /// nobody has chosen. An item that is still in the stage has no end yet. So once the stage has
    /// ended, the sum is `taken` and those that it has `never_taken` out of the queue.
    pub ended: Vec<(String, u64)>,
    pub found: u64,
    /// The same for the results: `handed_on`, `refused` by the next queue, or `dropped`.
    pub results_ended: Vec<(String, u64)>,
}

impl DhtCrawlerStageItems {
    fn new(counts: &Counts, reasons: &[&str]) -> Self {
        let Counts {
            taken,
            went_on,
            left,
            unexplained,
            gave_up,
            dropped,
            unsure,
            failed,
            queue_dropped,
            found,
            handed_on,
            refused,
            results_dropped,
            // What the stage does now, and sums of the others.
            free: _,
            working: _,
            held_back: _,
            handing_on: _,
            works_ended: _,
            filling: _,
            at_work: _,
            worked: _,
            waiting: _,
            acts_dropped: _,
        } = *counts;
        let reasons = reasons.iter().zip(left);
        let mut ended = named([("went_on", went_on)]);
        ended.extend(reasons.map(|(reason, items)| (in_snake_case(reason), items)));
        ended.extend(named([
            ("unexplained", unexplained),
            ("gave_up", gave_up),
            ("dropped", dropped),
            ("unsure", unsure),
            ("failed", failed),
            ("never_taken", queue_dropped),
        ]));
        Self {
            taken,
            ended,
            found,
            results_ended: named([
                ("handed_on", handed_on),
                ("refused", refused),
                ("dropped", results_dropped),
            ]),
        }
    }
}

fn named<const N: usize>(counts: [(&str, u64); N]) -> Vec<(String, u64)> {
    counts.map(|(name, count)| (name.to_owned(), count)).into()
}

/// The name of an enum's variant as the metrics spell theirs.
fn in_snake_case(name: &str) -> String {
    let mut snake = String::new();
    for letter in name.chars() {
        if letter.is_ascii_uppercase() && !snake.is_empty() {
            snake.push('_');
        }
        snake.push(letter.to_ascii_lowercase());
    }
    snake
}

/// Without the ends that nothing has met.
impl fmt::Display for DhtCrawlerStageItems {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut write = |what: &str, all: u64, ended: &[(String, u64)]| {
            write!(f, "{what} {all}")?;
            let mut before = ": ";
            for (how, count) in ended.iter().filter(|(_, count)| *count > 0) {
                write!(f, "{before}{how} {count}")?;
                before = ", ";
            }
            Ok(())
        };
        write("taken", self.taken, &self.ended)?;
        write("; found", self.found, &self.results_ended)
    }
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

/// The counts of a stage at one moment.
pub(crate) struct ItemCounts<R>(Counts, PhantomData<fn(R)>);

impl<R: Reason> ItemCounts<R> {
    /// How many have left the crawler here for this reason.
    pub(crate) fn left(&self, reason: R) -> u64 {
        self.0.left[reason.index()]
    }
}

impl<R> Deref for ItemCounts<R> {
    type Target = Counts;

    fn deref(&self) -> &Counts {
        &self.0
    }
}

/// A ledger, and how long its places have done what they do.
///
/// Nobody measures a batch. The time that passes between two steps counts for each place by
/// what the ledger says of it, and that includes the batches that are dropped or panic.
struct Timed {
    ledger: Ledger,
    /// The times are counted until here.
    until: Instant,
    work_time: Duration,
    held_back_time: Duration,
    hand_on_time: Duration,
    queue: Option<QueueLength>,
}

impl Timed {
    fn new(ledger: Ledger) -> Self {
        Self {
            ledger,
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
    /// For a stage that works on so many batches `at_once`, of up to `size` items. This is for
    /// whoever makes the stage, once and before the stage runs.
    pub(crate) fn begin(&self, at_once: NonZeroUsize, size: NonZeroUsize) {
        let number = |number| NonZeroU64::try_from(number).unwrap_or(NonZeroU64::MAX);
        let ledger = Ledger::new(number(at_once), number(size));
        let is_new = self.0.set(Mutex::new(Timed::new(ledger))).is_ok();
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
        ItemCounts(self.look(|timed| timed.ledger.counts()), PhantomData)
    }

    pub(crate) fn places(&self) -> DhtCrawlerStagePlaces {
        self.look(Timed::places)
    }

    pub(crate) fn items(&self) -> DhtCrawlerStageItems
    where
        R: Reason,
    {
        DhtCrawlerStageItems::new(&self.counts(), R::NAMES)
    }

    /// Books that have not begun are empty, and have no place either.
    fn look<T: Default>(&self, look: impl FnOnce(&Timed) -> T) -> T {
        if self.0.get().is_none() {
            return T::default();
        }
        look(&self.open())
    }

    /// What the loop of the stage does next.
    pub(super) fn next(&self) -> Next {
        self.open().ledger.next()
    }

    /// An item comes out of the queue. `false`: the stage has ended, so drop it.
    pub(super) fn take(&self) -> bool {
        self.open().ledger.take()
    }

    /// The queue is closed and empty.
    pub(super) fn nobody_sends(&self) {
        self.open().ledger.nobody_sends();
    }

    /// The batch that fills up has waited long enough.
    pub(super) fn is_due(&self) {
        self.open().ledger.is_due();
    }

    pub(super) fn time_is_up(&self) {
        self.open().ledger.time_is_up();
    }

    /// A task has been joined, and its batch is back in these books.
    ///
    /// Otherwise the loop would wait for ever for a task that is gone. So it panics then.
    pub(super) fn task_ended(&self, has_panicked: bool) {
        let had_one = self.open().ledger.task_ended(has_panicked);
        assert!(had_one, "a task has ended, and its batch is still at work");
    }

    /// The stage ends.
    pub(super) fn close(&self) {
        self.open().ledger.close();
    }

    /// The only way to the ledger. So no step is taken before the time until then is counted.
    fn open(&self) -> MutexGuard<'_, Timed> {
        let timed = self
            .0
            .get()
            .expect("whoever makes a stage begins its books");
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
        let reason = reason.index();
        let was_there = self.step(|ledger, entry| ledger.leave(entry, items as u64, reason));
        debug_assert_eq!(was_there, Some(true), "it has fewer than {items} items");
    }

    /// The same for all that are still at work. So a stop does not drop them while the
    /// results wait for the next stage.
    pub(crate) fn all_leave(&mut self, reason: S::Reason) -> Rest<S::Reason> {
        self.leave(self.items(), reason);
        Rest::Leave(reason)
    }

    /// The work on one of the items is through, and this goes to the next stage for it.
    pub(crate) fn goes_on(&mut self, result: S::Found) {
        let was_there = self.step(Ledger::pass);
        debug_assert_eq!(was_there, Some(true), "it has no item left");
        self.found(result);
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
        self.back_into_the_books(match rest {
            Rest::Leave(reason) => Ending::Left(reason.index()),
            Rest::GoOn(Found(())) => {
                debug_assert!(self.items() <= 1, "something was found for one item");
                Ending::WentOn
            }
            Rest::GivenUp => Ending::GaveUp,
        });
    }

    fn back_into_the_books(&mut self, how: Ending) {
        if let Some(entry) = self.entry.take() {
            self.books.open().ledger.end(entry, how);
        }
    }
}

impl<S: Stage> Drop for Held<S> {
    fn drop(&mut self) {
        self.back_into_the_books(if std::thread::panicking() {
            Ending::Panicked
        } else {
            Ending::Dropped
        });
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
        assert_eq!(books.places().all(), 0);
        let two = NonZeroUsize::new(2).unwrap();
        books.begin(two, NonZeroUsize::MIN);
        assert_eq!(books.at_once(), two);
    }

    #[test]
    fn every_end_has_a_name_and_a_reason_has_its_own() {
        let books = Books::<Reason>::default();
        let three = NonZeroUsize::new(3).unwrap();
        books.begin(NonZeroUsize::MIN, three);
        for _ in 0..3 {
            assert!(books.take());
        }
        let mut held = Held::<Scripted>::start(&books).unwrap();
        held.leave(1, Reason::NothingToDo);
        held.goes_on(());
        let rest = held.all_leave(Reason::HadItsTurn);
        held.end(rest);
        assert_eq!(
            books.items().to_string(),
            "taken 3: went_on 1, nothing_to_do 1, had_its_turn 1; found 1: dropped 1"
        );
    }

    /// Otherwise a batch at work would go back into another ledger.
    #[test]
    #[should_panic = "these books have begun"]
    fn books_that_have_begun_keep_their_ledger() {
        let books = Books::default();
        books.begin(NonZeroUsize::MIN, NonZeroUsize::MIN);
        assert!(books.take());
        let _held = Held::<Scripted>::start(&books).unwrap();
        books.begin(NonZeroUsize::MIN, NonZeroUsize::MIN);
    }
}
