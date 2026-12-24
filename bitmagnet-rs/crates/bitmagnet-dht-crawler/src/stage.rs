//! The loop of a crawler stage.
//!
//! [`run`] takes the items from the stage's queue, one by one or in batches
//! ([`Singles`], [`Batches`]), works on each in a task of its own, hands on what was
//! found, and counts. A stage decides what to do with an item or a batch, and where
//! its results go ([`Stage`]). It cannot change what follows here:
//!
//! - **The limit.** An item has its place from the moment it is taken until its
//!   last result is handed on. So a next queue that is full holds up this stage,
//!   and the results that wait for room there are no more than the limit.
//! - **A batch** goes to work when it is full, when its first item has waited long
//!   enough, or when nobody can send any more. While all places are taken, the
//!   stage takes nothing from its queue.
//! - **The queue.** The stage takes items until nobody can send it any more, also
//!   while the crawler stops. So no sender waits for a stage that no longer
//!   receives.
//! - **The end.** The stage ends when its queue is closed and empty and all its
//!   tasks have ended, or when the time is up. Then it closes the queue, drops
//!   what is in it, and drops its tasks, each at the point where it waits.
//! - **A panic** in a task closes the queue and drops the other tasks as if the
//!   time were up. Then it goes on in the caller. The supervisor sees that and
//!   tells the other stages that the time is up.
//! - **The counts.** Every item and every result is counted once, whichever way it
//!   leaves, also if the future of [`run`] is dropped. The sums are the business of
//!   [`Ledger`], which has their rules. This module only tells it what happens: an
//!   item can only leave the queue through [`Intake`], and only work as [`Held`].

use std::collections::VecDeque;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Deref;
use std::panic::resume_unwind;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bitmagnet_dht::{
    DhtGetPeersReceiver, DhtInfoHashTriageReceiver, DhtInfoHashTriageRequest, DhtScrapeReceiver,
};
use bitmagnet_stage_ledger::{Counts, Ending, Entry, HandedOn, Ledger};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{sleep_until, Instant};

use crate::{
    DhtMetaInfoRequest, DhtPersistSourceReceiver, DhtPersistSourceRequest,
    DhtPersistTorrentReceiver, DhtPersistTorrentRequest, DhtRequestMetaInfoReceiver,
};

/// What a stage does with what it takes. [`run`] does the rest.
pub(crate) trait Stage: Send + Sync + 'static {
    /// An item, or a [`Batch`] of them.
    type Input: Send + 'static;
    /// What goes to the next stage.
    type Found: Send + 'static;

    /// Works on its input, and puts what it finds into `held` as soon as it has it.
    ///
    /// `None` if it gave up the input because the crawler stops
    /// ([`crate::search::Search::ask`]). What it had found is handed on all the
    /// same. When the time is up, this is dropped wherever it waits, and what it
    /// did until then stays.
    fn work(
        &self,
        input: Self::Input,
        held: &mut Held<Self::Found>,
    ) -> impl Future<Output = Option<()>> + Send;

    /// Puts a result into the next queue, and waits for room there.
    fn hand_on(&self, found: Self::Found) -> impl Future<Output = HandedOn> + Send;
}

/// How a stage takes its items, and so what it works on.
pub(crate) trait Takes<T> {
    type Input;

    fn batches(self) -> Batches;
    fn input(batch: Batch<T>) -> Self::Input;
}

/// One by one.
pub(crate) struct Singles;

impl<T> Takes<T> for Singles {
    type Input = T;

    fn batches(self) -> Batches {
        Batches {
            size: NonZeroUsize::MIN,
            within: Duration::ZERO,
        }
    }

    fn input(batch: Batch<T>) -> T {
        let mut items = batch.0.into_iter();
        items.next().expect("a batch is not empty")
    }
}

/// In batches of up to `size` items. The first one waits no longer than `within`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Batches {
    pub(crate) size: NonZeroUsize,
    pub(crate) within: Duration,
}

impl<T> Takes<T> for Batches {
    type Input = Batch<T>;

    fn batches(self) -> Self {
        self
    }

    fn input(batch: Batch<T>) -> Batch<T> {
        batch
    }
}

/// Items that go to work together. It is never empty: only [`Intake::fill`] makes one.
pub(crate) struct Batch<T>(Vec<T>);

impl<T> Deref for Batch<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        &self.0
    }
}

impl<T> IntoIterator for Batch<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// A route refuses a request only when its receiver has closed it.
pub(crate) fn handed_on<E>(sent: Result<(), E>) -> HandedOn {
    match sent {
        Ok(()) => HandedOn::Taken,
        Err(_) => HandedOn::Refused,
    }
}

/// The queue of a stage.
///
/// Whoever sends to it takes a place and fills it in one step. The inputs of the routes
/// have only `send`, so nobody can keep a place while waiting for something else. That
/// matters: a stage that ends waits for each place that is taken already, and a sender
/// that keeps one would hold up the stop until the time is up.
pub(crate) trait Queue {
    type Item;

    fn recv(&mut self) -> impl Future<Output = Option<Self::Item>> + Send;
    fn try_recv(&mut self) -> Result<Self::Item, TryRecvError>;
    fn close(&mut self);
}

macro_rules! queues {
    ($($receiver:ty => $item:ty,)*) => {$(
        impl Queue for $receiver {
            type Item = $item;

            async fn recv(&mut self) -> Option<Self::Item> {
                self.recv().await
            }

            fn try_recv(&mut self) -> Result<Self::Item, TryRecvError> {
                self.try_recv()
            }

            fn close(&mut self) {
                self.close();
            }
        }
    )*};
}
queues! {
    DhtInfoHashTriageReceiver => DhtInfoHashTriageRequest,
    DhtGetPeersReceiver => DhtInfoHashTriageRequest,
    DhtScrapeReceiver => DhtInfoHashTriageRequest,
    DhtRequestMetaInfoReceiver => DhtMetaInfoRequest,
    DhtPersistTorrentReceiver => DhtPersistTorrentRequest,
    DhtPersistSourceReceiver => DhtPersistSourceRequest,
}

/// How a stage ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ended {
    /// Nobody can send to it any more, and it has nothing left.
    Done,
    TimeIsUp,
}

/// A counter that stays at its largest value once it gets there.
#[derive(Default)]
pub(crate) struct Counter(AtomicU64);

impl Counter {
    pub(crate) fn add(&self, amount: usize) {
        let amount = u64::try_from(amount).unwrap_or(u64::MAX);
        let _ = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                Some(count.saturating_add(amount))
            });
    }

    pub(crate) fn one(&self) {
        self.add(1);
    }

    pub(crate) fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// The same for a caller that has no use for more than a `usize` holds.
    pub(crate) fn as_usize(&self) -> usize {
        as_usize(self.get())
    }
}

pub(crate) fn as_usize(count: u64) -> usize {
    usize::try_from(count).unwrap_or(usize::MAX)
}

/// The books of a stage. Its loop and its tasks write them, and anybody may read them.
///
/// The lock is held for one step of the [`Ledger`], and never while anything waits. So
/// whoever reads the counts sees them between two steps, where the sums are right.
#[derive(Clone)]
pub(crate) struct Books(Arc<Mutex<Ledger>>);

impl Default for Books {
    /// For a stage that works on one item or batch at a time.
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Ledger::new(NonZeroU64::MIN))))
    }
}

impl Books {
    /// Begins new books, for a stage that works on so many `at_once`. This is for whoever
    /// makes the stage.
    pub(crate) fn begin(&self, at_once: NonZeroUsize) {
        let limit = NonZeroU64::try_from(at_once).unwrap_or(NonZeroU64::MAX);
        *self.ledger() = Ledger::new(limit);
    }

    #[cfg(test)]
    pub(crate) fn at_once(&self) -> NonZeroUsize {
        NonZeroUsize::new(as_usize(self.ledger().limit())).unwrap()
    }

    pub(crate) fn counts(&self) -> Counts {
        self.ledger().counts()
    }

    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        // Nothing can panic in between, so the books are right whatever the lock says.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A batch at work, by what it found. Only [`Intake::fill`] makes one, and it goes back
/// into the books when it is dropped, if not before.
pub(crate) struct Held<F> {
    books: Books,
    /// From these books, and `None` once it is back in them.
    entry: Option<Entry>,
    waiting: VecDeque<F>,
}

impl<F> Held<F> {
    fn start(books: &Books) -> Option<Self> {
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

    fn handed_on(&mut self, how: HandedOn) {
        let was_there = self.step(|ledger, entry| ledger.hand_on(entry, how));
        debug_assert_eq!(was_there, Some(true), "no result was waiting");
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

/// Runs a stage until its queue closes or `time_is_up` resolves, as the module's
/// documentation says. How much it works on at once is up to its `books`.
pub(crate) async fn run<S, Q, T>(
    stage: S,
    queue: &mut Q,
    takes: T,
    books: &Books,
    time_is_up: impl Future<Output = ()>,
) -> Ended
where
    S: Stage,
    Q: Queue,
    T: Takes<Q::Item, Input = S::Input>,
{
    let stage = Arc::new(stage);
    let mut time_is_up = pin!(time_is_up);
    let mut intake = Intake::new(queue, takes.batches(), books);
    let mut tasks = JoinSet::new();
    while intake.is_open() || !tasks.is_empty() {
        tokio::select! {
            biased;
            () = &mut time_is_up => {
                intake.finish(tasks, None).await;
                return Ended::TimeIsUp;
            }
            Some(ended) = tasks.join_next() => {
                if let Err(error) = ended {
                    intake.finish(tasks, Some(error)).await;
                    unreachable!("a panic goes on");
                }
            }
            work = intake.fill(), if intake.is_open() && intake.has_room() => {
                if let Some((batch, held)) = work {
                    tasks.spawn(see_through(Arc::clone(&stage), T::input(batch), held));
                }
            }
        }
    }
    Ended::Done
}

/// One input, until its last result is handed on.
async fn see_through<S: Stage>(stage: Arc<S>, input: S::Input, mut held: Held<S::Found>) {
    let worked = stage.work(input, &mut held).await;
    while let Some(result) = held.waiting.pop_front() {
        let how = stage.hand_on(result).await;
        held.handed_on(how);
    }
    held.end(match worked {
        Some(()) => Ending::Worked,
        None => Ending::GaveUp,
    });
}

/// The receiving end: the queue, and the batch that fills up. When it is dropped,
/// nobody can send any more, and what is left is counted.
///
/// For [`run`], and for a stage that has reasons for a loop of its own.
pub(crate) struct Intake<'a, Q: Queue> {
    queue: &'a mut Q,
    takes: Batches,
    books: &'a Books,
    batch: Vec<Q::Item>,
    /// When the batch goes to work, even if it is not full.
    due: Instant,
    is_open: bool,
}

impl<'a, Q: Queue> Intake<'a, Q> {
    pub(crate) fn new(queue: &'a mut Q, takes: Batches, books: &'a Books) -> Self {
        Self {
            queue,
            takes,
            books,
            batch: Vec::new(),
            due: Instant::now(),
            is_open: true,
        }
    }

    /// Whether anybody can still send, as far as one can tell.
    pub(crate) const fn is_open(&self) -> bool {
        self.is_open
    }

    /// Whether one more batch may go to work.
    fn has_room(&self) -> bool {
        self.books.ledger().has_room()
    }

    /// Takes one more item, or waits until the batch is due. Gives the batch when it
    /// is ready to go to work. So a caller can look at its stop before each item. It
    /// loses nothing if it is dropped before it ends.
    ///
    /// The caller first makes sure that there is room for one more batch.
    pub(crate) async fn fill<F>(&mut self) -> Option<(Batch<Q::Item>, Held<F>)> {
        if !self.is_open {
            return None;
        }
        tokio::select! {
            biased;
            () = sleep_until(self.due), if !self.batch.is_empty() => {}
            item = self.queue.recv() => match item {
                Some(item) => {
                    if self.batch.is_empty() {
                        self.due = Instant::now() + self.takes.within;
                    }
                    self.take(item);
                    if self.batch.len() < self.takes.size.get() {
                        return None;
                    }
                }
                None => self.is_open = false,
            }
        }
        if self.batch.is_empty() {
            return None;
        }
        let held = Held::start(self.books)?;
        Some((Batch(std::mem::take(&mut self.batch)), held))
    }

    /// The one way from the queue into a batch. Once the stage has ended, it only
    /// counts the item and drops it.
    fn take(&mut self, item: Q::Item) {
        if self.books.ledger().take() {
            self.batch.push(item);
        }
    }

    fn close(&mut self) {
        self.queue.close();
        self.books.ledger().close();
    }

    /// Ends the stage at once: empties the queue, drops the tasks, and waits until
    /// they are gone. A panic goes on, the first one if there are several.
    async fn finish(mut self, mut tasks: JoinSet<()>, mut panic: Option<JoinError>) {
        self.close();
        tasks.abort_all();
        // This also waits for a sender that has its place in the queue already.
        while let Some(item) = self.queue.recv().await {
            self.take(item);
        }
        while let Some(ended) = tasks.join_next().await {
            match ended {
                Err(error) if error.is_panic() => {
                    panic.get_or_insert(error);
                }
                _ => {}
            }
        }
        if let Some(error) = panic {
            resume_unwind(error.into_panic());
        }
    }
}

impl<Q: Queue> Drop for Intake<'_, Q> {
    fn drop(&mut self) {
        self.close();
        while let Ok(item) = self.queue.try_recv() {
            self.take(item);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, poll_fn};
    use std::task::Poll;

    use tokio::sync::{mpsc, oneshot};
    use tokio::task::{yield_now, JoinHandle};

    use super::*;

    #[test]
    fn a_counter_stays_at_its_largest_value() {
        let counter = Counter::default();
        counter.add(usize::MAX);
        counter.one();
        assert_eq!(counter.get(), u64::MAX);
        assert_eq!(counter.as_usize(), usize::MAX);
    }

    /// What becomes of an item.
    #[derive(Clone, Copy, Debug)]
    enum Item {
        /// It has so many results.
        Finds(usize),
        FindsAndGivesUp(usize),
        FindsAndNeverEnds(usize),
        /// It is done with so many items. Its side effect, about the others, never ends.
        ActsForEver(usize),
        Panics,
    }
    use Item::{ActsForEver, Finds, FindsAndGivesUp, FindsAndNeverEnds, Panics};

    /// Hands a unit to the next stage for each result.
    struct Scripted(mpsc::Sender<()>);

    impl Stage for Scripted {
        type Input = Item;
        type Found = ();

        async fn work(&self, item: Item, held: &mut Held<()>) -> Option<()> {
            if let ActsForEver(done) = item {
                held.done(done);
                held.act(pending::<()>()).await;
            }
            let (Finds(results) | FindsAndGivesUp(results) | FindsAndNeverEnds(results)) = item
            else {
                panic!("on purpose");
            };
            for _ in 0..results {
                held.found(());
            }
            match item {
                FindsAndNeverEnds(_) => pending().await,
                FindsAndGivesUp(_) => None,
                _ => Some(()),
            }
        }

        async fn hand_on(&self, found: ()) -> HandedOn {
            match self.0.send(found).await {
                Ok(()) => HandedOn::Taken,
                Err(_) => HandedOn::Refused,
            }
        }
    }

    /// The first item of a batch says what happens to all of it.
    struct InBatches(Scripted);

    impl Stage for InBatches {
        type Input = Batch<Item>;
        type Found = ();

        async fn work(&self, batch: Batch<Item>, held: &mut Held<()>) -> Option<()> {
            self.0.work(batch[0], held).await
        }

        async fn hand_on(&self, found: ()) -> HandedOn {
            self.0.hand_on(found).await
        }
    }

    queues! {
        mpsc::Receiver<Item> => Item,
    }

    /// A stage, and what is before and after it.
    struct Running {
        input: Option<mpsc::Sender<Item>>,
        output: mpsc::Receiver<()>,
        books: Books,
        time_is_up: Option<oneshot::Sender<()>>,
        run: JoinHandle<Ended>,
    }

    impl Running {
        /// Gives it as many items as it can take. The queues have room for ten items
        /// and one result.
        async fn start(at_once: usize, items: &[Item]) -> Self {
            Self::start_with(Scripted, Singles, at_once, items).await
        }

        /// One batch after the other, of up to three, or of what comes within a second.
        async fn start_in_batches(items: &[Item]) -> Self {
            let batches = Batches {
                size: NonZeroUsize::new(3).unwrap(),
                within: Duration::from_secs(1),
            };
            Self::start_with(|next| InBatches(Scripted(next)), batches, 1, items).await
        }

        async fn start_with<S, T>(
            stage: impl FnOnce(mpsc::Sender<()>) -> S,
            takes: T,
            at_once: usize,
            items: &[Item],
        ) -> Self
        where
            S: Stage,
            T: Takes<Item, Input = S::Input> + Send + 'static,
        {
            let (input, mut queue) = mpsc::channel(10);
            let (next, output) = mpsc::channel(1);
            let (time_is_up, ends) = oneshot::channel();
            let books = Books::default();
            books.begin(NonZeroUsize::new(at_once).unwrap());
            for item in items {
                input.try_send(*item).unwrap();
            }
            let run = tokio::spawn({
                let books = books.clone();
                let stage = stage(next);
                async move {
                    let ends = async {
                        let _ = ends.await;
                    };
                    run(stage, &mut queue, takes, &books, ends).await
                }
            });
            let running = Self {
                input: Some(input),
                output,
                books,
                time_is_up: Some(time_is_up),
                run,
            };
            running.settle().await;
            running
        }

        async fn settle(&self) {
            for _ in 0..50 {
                yield_now().await;
            }
        }

        /// By the counters: the items that were taken, worked on, given up, dropped,
        /// whose task panicked, and that never left the queue. Every test looks at
        /// `unsure` by itself.
        fn items(&self) -> [u64; 6] {
            let counts = self.books.counts();
            [
                counts.taken,
                counts.worked,
                counts.gave_up,
                counts.dropped,
                counts.failed,
                counts.queue_dropped,
            ]
        }

        /// The results that were found, handed on, refused and dropped.
        fn results(&self) -> [u64; 4] {
            let counts = self.books.counts();
            [
                counts.found,
                counts.handed_on,
                counts.refused,
                counts.results_dropped,
            ]
        }
    }

    #[tokio::test]
    async fn an_item_has_its_place_until_its_last_result_is_handed_on() {
        let mut stage = Running::start(1, &[Finds(2), Finds(0), Finds(0)]).await;
        assert_eq!(stage.items(), [1, 0, 0, 0, 0, 0]);
        assert_eq!(stage.results(), [2, 1, 0, 0], "the second waits for room");
        assert_eq!(stage.output.recv().await, Some(()));
        stage.settle().await;
        assert_eq!(stage.items(), [3, 3, 0, 0, 0, 0]);
        assert!(!stage.run.is_finished(), "somebody can still send");
        stage.input = None;
        assert_eq!(stage.run.await.unwrap(), Ended::Done);
    }

    #[tokio::test]
    async fn it_ends_when_its_queue_is_empty_and_its_tasks_are_done() {
        let mut stage = Running::start(1, &[Finds(1), FindsAndGivesUp(1), Finds(1)]).await;
        stage.input = None;
        stage.settle().await;
        assert!(!stage.run.is_finished());
        for _ in 0..3 {
            assert_eq!(stage.output.recv().await, Some(()), "also of the second");
        }
        assert_eq!(stage.output.recv().await, None);
        assert_eq!(stage.items(), [3, 2, 1, 0, 0, 0]);
        assert_eq!(stage.results(), [3, 3, 0, 0]);
        assert_eq!(stage.run.await.unwrap(), Ended::Done);
    }

    #[tokio::test]
    async fn it_takes_items_until_the_last_sender_is_gone() {
        let mut stage = Running::start(1, &[]).await;
        let other = stage.input.clone().unwrap();
        stage.input = None;
        stage.settle().await;
        other.send(Finds(1)).await.unwrap();
        assert_eq!(stage.output.recv().await, Some(()));
        drop(other);
        assert_eq!((&mut stage.run).await.unwrap(), Ended::Done);
        assert_eq!(stage.items(), [1, 1, 0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn when_the_time_is_up_it_waits_for_a_sender_that_has_its_place() {
        let mut stage = Running::start(1, &[]).await;
        let input = stage.input.take().unwrap();
        let place = input.reserve().await.unwrap();
        stage.time_is_up.take().unwrap().send(()).unwrap();
        stage.settle().await;
        place.send(Finds(0));
        assert_eq!((&mut stage.run).await.unwrap(), Ended::TimeIsUp);
        assert_eq!(stage.items(), [0, 0, 0, 0, 0, 1]);
    }

    #[tokio::test]
    async fn when_the_time_is_up_everything_is_counted() {
        let items = [
            FindsAndGivesUp(0),
            Finds(3),
            FindsAndNeverEnds(2),
            Finds(1),
            Finds(1),
        ];
        let mut stage = Running::start(2, &items).await;
        assert_eq!(stage.items(), [3, 0, 1, 0, 0, 0]);
        assert_eq!(stage.results(), [5, 1, 0, 0]);
        stage.time_is_up.take().unwrap().send(()).unwrap();
        assert_eq!((&mut stage.run).await.unwrap(), Ended::TimeIsUp);
        assert_eq!(stage.items(), [3, 0, 1, 2, 0, 2]);
        assert_eq!(stage.results(), [5, 1, 0, 4]);
        let input = stage.input.take().unwrap();
        assert!(input.send(Finds(0)).await.is_err(), "nobody waits for it");
    }

    #[tokio::test]
    async fn a_panic_goes_on_and_the_rest_is_counted() {
        let items = [FindsAndNeverEnds(1), Panics, Finds(0)];
        let mut stage = Running::start(2, &items).await;
        let panic = (&mut stage.run).await.unwrap_err().into_panic();
        assert_eq!(panic.downcast_ref(), Some(&"on purpose"));
        assert_eq!(stage.items(), [2, 0, 0, 1, 1, 1]);
        assert_eq!(stage.results(), [1, 0, 0, 1]);
        assert!(stage.input.unwrap().is_closed());
    }

    #[tokio::test]
    async fn a_stage_that_is_dropped_counts_too() {
        let mut stage = Running::start(1, &[FindsAndNeverEnds(1), Finds(1)]).await;
        stage.run.abort();
        assert!((&mut stage.run).await.unwrap_err().is_cancelled());
        stage.settle().await;
        assert_eq!(stage.items(), [1, 0, 0, 1, 0, 1]);
        assert_eq!(stage.results(), [1, 0, 0, 1]);
    }

    #[tokio::test]
    async fn a_closed_queue_after_it_does_not_stop_it() {
        let mut stage = Running::start(1, &[]).await;
        stage.output.close();
        let input = stage.input.take().unwrap();
        input.send(Finds(2)).await.unwrap();
        input.send(Finds(1)).await.unwrap();
        drop(input);
        assert_eq!((&mut stage.run).await.unwrap(), Ended::Done);
        assert_eq!(stage.items(), [2, 2, 0, 0, 0, 0]);
        assert_eq!(stage.results(), [3, 0, 3, 0]);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "it has fewer than 2 items")]
    fn a_debug_build_stops_a_stage_that_is_done_with_more_than_it_has() {
        let books = Books::default();
        assert!(books.ledger().take());
        Held::<()>::start(&books).unwrap().done(2);
    }

    #[tokio::test]
    async fn a_dropped_side_effect_may_have_taken_place() {
        let mut stage = Running::start_in_batches(&[ActsForEver(2), Finds(0), Finds(0)]).await;
        stage.time_is_up.take().unwrap().send(()).unwrap();
        assert_eq!((&mut stage.run).await.unwrap(), Ended::TimeIsUp);
        // It was about the one of the three that was left.
        assert_eq!(stage.items(), [3, 2, 0, 0, 0, 0]);
        let counts = stage.books.counts();
        assert_eq!((counts.unsure, counts.acts_dropped), (1, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_goes_to_work_when_it_is_full_or_its_first_item_has_waited() {
        let stage = Running::start_in_batches(&[Finds(0); 4]).await;
        assert_eq!(stage.items(), [4, 3, 0, 0, 0, 0], "the first three");
        tokio::time::advance(Duration::from_millis(600)).await;
        stage.input.as_ref().unwrap().send(Finds(0)).await.unwrap();
        stage.settle().await;
        assert_eq!(stage.items(), [5, 3, 0, 0, 0, 0]);
        tokio::time::advance(Duration::from_millis(600)).await;
        stage.settle().await;
        assert_eq!(stage.items(), [5, 5, 0, 0, 0, 0], "since the fourth came");
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_that_is_not_full_goes_to_work_when_nobody_can_send() {
        let mut stage = Running::start_in_batches(&[Finds(1), Finds(0)]).await;
        assert_eq!(stage.items(), [2, 0, 0, 0, 0, 0]);
        let before = Instant::now();
        stage.input = None;
        assert_eq!((&mut stage.run).await.unwrap(), Ended::Done);
        assert_eq!(before.elapsed(), Duration::ZERO, "not when its timer ends");
        assert_eq!(stage.items(), [2, 2, 0, 0, 0, 0]);
        assert_eq!(stage.results(), [1, 1, 0, 0]);
    }

    #[tokio::test]
    async fn when_the_time_is_up_a_batch_that_fills_up_is_counted() {
        let mut stage = Running::start_in_batches(&[Finds(0); 2]).await;
        stage.time_is_up.take().unwrap().send(()).unwrap();
        assert_eq!((&mut stage.run).await.unwrap(), Ended::TimeIsUp);
        assert_eq!(stage.items(), [2, 0, 0, 2, 0, 0]);
    }

    #[tokio::test]
    async fn it_looks_at_its_stop_before_each_item() {
        let (input, mut queue) = mpsc::channel(10);
        for _ in 0..3 {
            input.try_send(Finds(0)).unwrap();
        }
        let batches = Batches {
            size: NonZeroUsize::new(3).unwrap(),
            within: Duration::from_secs(1),
        };
        let stage = InBatches(Scripted(mpsc::channel(1).0));
        let books = Books::default();
        let mut polls = 0;
        let after_one_item = poll_fn(|_| {
            polls += 1;
            if polls == 2 {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        });
        let ended = run(stage, &mut queue, batches, &books, after_one_item).await;
        assert_eq!(ended, Ended::TimeIsUp);
        let counts = books.counts();
        assert_eq!(counts.taken, 1);
        assert_eq!(counts.dropped, 1);
        assert_eq!(counts.queue_dropped, 2);
    }

    #[tokio::test]
    async fn while_it_works_on_a_batch_the_rest_stays_in_the_queue() {
        let items = [FindsAndNeverEnds(0), Finds(0), Finds(0), Finds(0), Finds(0)];
        let stage = Running::start_in_batches(&items).await;
        assert_eq!(stage.items(), [3, 0, 0, 0, 0, 0]);
    }
}
