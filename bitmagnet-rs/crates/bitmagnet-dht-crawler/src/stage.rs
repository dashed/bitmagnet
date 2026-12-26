//! The loop of a crawler stage.
//!
//! [`run`] takes the items from the stage's queue, one by one or in batches
//! ([`Singles`], [`Batches`]), works on each in a task of its own, hands on what was
//! found, and counts. A stage decides what to do with an item or a batch, and where
//! its results go ([`Stage`]). It cannot change what follows here:
//!
//! - **The limit.** An item has its place from the moment it is taken until its
//!   last result is handed on. So a next queue that is full holds up this stage,
//!   and the results that wait for room there are no more than the limit. Whether a
//!   place works, waits for a limit of the crawler or only hands on is in the books
//!   ([`DhtCrawlerStagePlaces`]), so a stage that is held up does not look like one
//!   that has too much to do.
//! - **A batch** goes to work when it is full, when its first item has waited long
//!   enough, or when nobody can send any more. It also does if its items hold much
//!   memory ([`Batches::early`]). While all places are taken, the stage takes
//!   nothing from its queue.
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
//!   [`Books`], and the rules behind them of `bitmagnet-stage-ledger`. This file only
//!   says what happens: an item can only leave the queue through [`Intake`], and only
//!   work as [`Held`].
//! - **The reason.** A stage has to say of each item why it leaves the crawler here, or
//!   put a result for the next stage in its place ([`Rest`]). The reasons are an enum of
//!   the stage. So a hash that ends without one does not compile.

use std::future::{pending, Future};
use std::num::NonZeroUsize;
use std::ops::Deref;
use std::panic::resume_unwind;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_dht::{
    DhtGetPeersReceiver, DhtInfoHashTriageReceiver, DhtInfoHashTriageRequest, DhtScrapeReceiver,
};
use bitmagnet_stage_ledger::HandedOn;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{sleep_until, Instant};

use crate::budget::Budget;
use crate::{
    DhtMetaInfoRequest, DhtPersistSourceReceiver, DhtPersistSourceRequest,
    DhtPersistTorrentReceiver, DhtPersistTorrentRequest, DhtRequestMetaInfoReceiver,
};

mod books;
pub use books::DhtCrawlerStagePlaces;
pub(crate) use books::{Books, Held, Rest};

/// How many reasons the books have room for.
pub(crate) const REASONS: usize = 8;

/// Why an item can leave the crawler in a stage. [`reasons`] makes the enum for it.
pub(crate) trait Reason: Copy + Send + 'static {
    /// Less than [`REASONS`].
    fn index(self) -> usize;
}

macro_rules! reasons {
    ($(#[$about:meta])* enum $name:ident { $($(#[$why:meta])* $reason:ident,)+ }) => {
        $(#[$about])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub(crate) enum $name {
            $($(#[$why])* $reason,)+
        }

        impl $crate::stage::Reason for $name {
            fn index(self) -> usize {
                const _: () = assert!([$($name::$reason),+].len() <= $crate::stage::REASONS);
                self as usize
            }
        }
    };
}
pub(crate) use reasons;

/// What a stage does with what it takes. [`run`] does the rest.
pub(crate) trait Stage: Sized + Send + Sync + 'static {
    /// An item, or a [`Batch`] of them.
    type Input: Send + 'static;
    /// What goes to the next stage.
    type Found: Send + 'static;
    /// Why an item can leave the crawler here.
    type Reason: Reason;

    /// Works on its input, and puts what it finds into `held` as soon as it has it. In the end
    /// it says what becomes of the items that are left.
    ///
    /// [`Rest::GivenUp`] if it gave up the input because the crawler stops
    /// ([`crate::search::Search::ask`]). What it had found is handed on all the
    /// same. When the time is up, this is dropped wherever it waits, and what it
    /// did until then stays.
    fn work(
        &self,
        input: Self::Input,
        held: &mut Held<Self>,
    ) -> impl Future<Output = Rest<Self::Reason>> + Send;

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
            early: None,
        }
    }

    fn input(batch: Batch<T>) -> T {
        let mut items = batch.0.into_iter();
        items.next().expect("a batch is not empty")
    }
}

/// How often a stage looks whether a batch has to go to work early. More often, the
/// batches would get too small.
const LOOK_INTERVAL: Duration = Duration::from_secs(1);

/// In batches of up to `size` items. The first one waits no longer than `within`.
#[derive(Clone, Debug)]
pub(crate) struct Batches {
    pub(crate) size: NonZeroUsize,
    pub(crate) within: Duration,
    /// The items have shares of this. While it fills up, they don't wait for more.
    pub(crate) early: Option<Budget>,
}

impl Batches {
    /// Ends when a batch has to go to work early. `look` is when to look for that the
    /// next time.
    async fn wait_until_early(&self, look: &mut Instant) {
        let Some(budget) = &self.early else {
            return pending().await;
        };
        loop {
            #[expect(clippy::disallowed_methods, reason = "looks again and again")]
            let next_look = sleep_until(*look);
            next_look.await;
            *look = Instant::now() + LOOK_INTERVAL;
            if budget.is_filling() {
                return;
            }
        }
    }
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

/// Runs a stage until its queue closes or `time_is_up` resolves, as the module's
/// documentation says. How much it works on at once is up to its `books`.
pub(crate) async fn run<S, Q, T>(
    stage: S,
    queue: &mut Q,
    takes: T,
    books: &Books<S::Reason>,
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
async fn see_through<S: Stage>(stage: Arc<S>, input: S::Input, mut held: Held<S>) {
    let rest = stage.work(input, &mut held).await;
    held.hand_on(&*stage).await;
    held.end(rest);
}

/// The receiving end: the queue, and the batch that fills up. When it is dropped,
/// nobody can send any more, and what is left is counted.
struct Intake<'a, Q: Queue, R> {
    queue: &'a mut Q,
    takes: Batches,
    books: &'a Books<R>,
    batch: Vec<Q::Item>,
    /// When the batch goes to work, even if it is not full.
    due: Instant,
    look: Instant,
    is_open: bool,
}

impl<'a, Q: Queue, R> Intake<'a, Q, R> {
    fn new(queue: &'a mut Q, takes: Batches, books: &'a Books<R>) -> Self {
        Self {
            queue,
            takes,
            books,
            batch: Vec::new(),
            due: Instant::now(),
            look: Instant::now(),
            is_open: true,
        }
    }

    /// Whether anybody can still send, as far as one can tell.
    const fn is_open(&self) -> bool {
        self.is_open
    }

    /// Whether one more batch may go to work.
    fn has_room(&self) -> bool {
        self.books.has_room()
    }

    /// Takes one more item, or waits until the batch is due. Gives the batch when it
    /// is ready to go to work. So a caller can look at its stop before each item. It
    /// loses nothing if it is dropped before it ends.
    ///
    /// The caller first makes sure that there is room for one more batch.
    async fn fill<S>(&mut self) -> Option<(Batch<Q::Item>, Held<S>)>
    where
        S: Stage<Reason = R>,
    {
        if !self.is_open {
            return None;
        }
        #[expect(clippy::disallowed_methods, reason = "a time limit for the batch")]
        let due = sleep_until(self.due);
        tokio::select! {
            biased;
            () = due, if !self.batch.is_empty() => {}
            () = self.takes.wait_until_early(&mut self.look), if !self.batch.is_empty() => {}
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
        if self.books.take() {
            self.batch.push(item);
        }
    }

    fn close(&mut self) {
        self.queue.close();
        self.books.close();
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

impl<Q: Queue, R> Drop for Intake<'_, Q, R> {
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
    use tokio::time::sleep;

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
    pub(super) enum Item {
        /// It has so many results.
        Finds(usize),
        FindsAndGivesUp(usize),
        FindsAndNeverEnds(usize),
        /// It is done with so many items. Its side effect, about the others, never ends.
        ActsForEver(usize),
        /// It has one result after so many seconds.
        FindsAfter(u64),
        /// It waits so many seconds for its turn, and then works for so many.
        Waits(u64, u64),
        /// It waits so many seconds for its turn, but no longer, and then works for ever.
        StopsWaiting(u64),
        Panics,
    }
    use Item::{
        ActsForEver, Finds, FindsAfter, FindsAndGivesUp, FindsAndNeverEnds, Panics, StopsWaiting,
        Waits,
    };

    reasons! {
        enum Why {
            NothingToDo,
            /// Its turn came, and it is through.
            HadItsTurn,
        }
    }

    /// Hands a unit to the next stage for each result.
    pub(super) struct Scripted(mpsc::Sender<()>);

    impl Stage for Scripted {
        type Input = Item;
        type Found = ();
        type Reason = Why;

        async fn work(&self, item: Item, held: &mut Held<Self>) -> Rest<Why> {
            work(item, held).await
        }

        async fn hand_on(&self, found: ()) -> HandedOn {
            handed_on(self.0.send(found).await)
        }
    }

    async fn work<S>(item: Item, held: &mut Held<S>) -> Rest<Why>
    where
        S: Stage<Found = (), Reason = Why>,
    {
        if let ActsForEver(done) = item {
            held.leave(done, Why::NothingToDo);
            held.act(pending::<()>()).await;
        }
        if let FindsAfter(seconds) = item {
            sleep(Duration::from_secs(seconds)).await;
            return Rest::GoOn(held.found(()));
        }
        if let Waits(turn, work) = item {
            let its_turn = sleep(Duration::from_secs(turn));
            held.wait_its_turn(its_turn).await;
            sleep(Duration::from_secs(work)).await;
            return Rest::Leave(Why::HadItsTurn);
        }
        if let StopsWaiting(seconds) = item {
            tokio::select! {
                () = held.wait_its_turn(pending()) => {}
                () = sleep(Duration::from_secs(seconds)) => {}
            }
            pending::<()>().await;
        }
        let (Finds(results) | FindsAndGivesUp(results) | FindsAndNeverEnds(results)) = item else {
            panic!("on purpose");
        };
        let mut found = None;
        for _ in 0..results {
            found = Some(held.found(()));
        }
        match item {
            FindsAndNeverEnds(_) => pending().await,
            FindsAndGivesUp(_) => Rest::GivenUp,
            _ => found.map_or(Rest::Leave(Why::NothingToDo), Rest::GoOn),
        }
    }

    /// The first item of a batch says what happens to all of it. If it has results, only that one goes
    /// on, and the others leave.
    struct InBatches(Scripted);

    impl Stage for InBatches {
        type Input = Batch<Item>;
        type Found = ();
        type Reason = Why;

        async fn work(&self, batch: Batch<Item>, held: &mut Held<Self>) -> Rest<Why> {
            let rest = work(batch[0], held).await;
            if matches!(rest, Rest::GoOn(_)) {
                held.leave(batch.len() - 1, Why::NothingToDo);
            }
            rest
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
        books: Books<Why>,
        at_once: usize,
        started: Instant,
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
                early: None,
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
            S: Stage<Reason = Why>,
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
                at_once,
                started: Instant::now(),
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

        /// The places that are free, work, are held back, and hand on. Each does one of these.
        fn places(&self) -> [u64; 4] {
            let places = self.books.places();
            let places = [
                places.free,
                places.working,
                places.held_back,
                places.handing_on,
            ];
            assert_eq!(
                places.iter().sum::<u64>(),
                self.at_once as u64,
                "{places:?}"
            );
            places
        }

        /// By the counters: the items that were taken, worked on, given up, dropped,
        /// whose task panicked, and that never left the queue. Every test looks at
        /// `unsure` by itself.
        fn items(&self) -> [u64; 6] {
            self.places();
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
        assert_eq!(stage.places(), [0, 0, 0, 1], "that is no work");
        assert_eq!(stage.output.recv().await, Some(()));
        stage.settle().await;
        assert_eq!(stage.items(), [3, 3, 0, 0, 0, 0]);
        assert_eq!(stage.places(), [1, 0, 0, 0]);
        assert!(!stage.run.is_finished(), "somebody can still send");
        stage.input = None;
        assert_eq!(stage.run.await.unwrap(), Ended::Done);
    }

    /// The next queue has room for one result, and nobody takes it before the end.
    #[tokio::test(start_paused = true)]
    async fn the_books_say_how_long_its_places_work_and_how_long_they_hand_on() {
        let items = [FindsAfter(3), FindsAfter(5), FindsAfter(7)];
        let mut stage = Running::start(2, &items).await;
        // The first result goes into the queue at 3 s, and the third item to work. The second
        // result waits from 5 s on, and the third from 10 s on.
        for (seconds, places, ended, work, hand_on) in [
            (2, [0, 2, 0, 0], 0, 4, 0),
            (4, [0, 2, 0, 0], 1, 8, 0),
            (6, [0, 1, 0, 1], 2, 11, 1),
            (12, [0, 0, 0, 2], 3, 15, 9),
        ] {
            sleep_until(stage.started + Duration::from_secs(seconds)).await;
            stage.settle().await;
            assert_eq!(stage.places(), places, "at {seconds} s");
            let books = stage.books.places();
            assert_eq!(books.works_ended, ended, "at {seconds} s");
            assert_eq!(books.work_time, Duration::from_secs(work), "at {seconds} s");
            assert_eq!(
                books.hand_on_time,
                Duration::from_secs(hand_on),
                "at {seconds} s"
            );
        }
        stage.input = None;
        for _ in 0..3 {
            assert_eq!(stage.output.recv().await, Some(()));
        }
        assert_eq!((&mut stage.run).await.unwrap(), Ended::Done);
        sleep(Duration::from_secs(100)).await;
        assert_eq!(stage.places(), [2, 0, 0, 0]);
        let books = stage.books.places();
        assert_eq!(books.work_time, Duration::from_secs(3 + 5 + 7));
        assert_eq!(
            books.hand_on_time,
            Duration::from_secs(9),
            "free places count for nothing"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn to_wait_for_a_limit_is_no_work() {
        let mut stage = Running::start(2, &[Waits(4, 3), StopsWaiting(2)]).await;
        for (seconds, places, ended, work, held_back) in [
            (1, [0, 0, 2, 0], 0, 0, 2),
            (3, [0, 1, 1, 0], 0, 1, 5),
            (6, [0, 2, 0, 0], 0, 6, 6),
            (8, [1, 1, 0, 0], 1, 9, 6),
        ] {
            sleep_until(stage.started + Duration::from_secs(seconds)).await;
            stage.settle().await;
            assert_eq!(stage.places(), places, "at {seconds} s");
            let books = stage.books.places();
            assert_eq!(books.works_ended, ended, "at {seconds} s");
            assert_eq!(
                [books.work_time, books.held_back_time],
                [work, held_back].map(Duration::from_secs),
                "at {seconds} s"
            );
        }
        stage.time_is_up.take().unwrap().send(()).unwrap();
        assert_eq!((&mut stage.run).await.unwrap(), Ended::TimeIsUp);
        assert_eq!(stage.places(), [2, 0, 0, 0]);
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
        assert_eq!(stage.places(), [0, 1, 0, 1]);
        stage.time_is_up.take().unwrap().send(()).unwrap();
        assert_eq!((&mut stage.run).await.unwrap(), Ended::TimeIsUp);
        assert_eq!(stage.items(), [3, 0, 1, 2, 0, 2]);
        assert_eq!(stage.places(), [2, 0, 0, 0]);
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
        assert_eq!(stage.places(), [2, 0, 0, 0]);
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
        assert_eq!(stage.places(), [1, 0, 0, 0]);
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
        assert!(books.take());
        let mut held = Held::<Scripted>::start(&books).unwrap();
        held.leave(2, Why::NothingToDo);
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
            early: None,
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

    #[tokio::test(start_paused = true)]
    async fn a_batch_goes_to_work_early_while_memory_fills_up() {
        let budget = Budget::new(1024);
        let mut share = budget.share();
        let (input, mut queue) = mpsc::channel(10);
        let books = Books::default();
        let batches = Batches {
            size: NonZeroUsize::new(100).unwrap(),
            within: Duration::from_secs(60),
            early: Some(budget),
        };
        let mut intake = Intake::new(&mut queue, batches, &books);
        let began = Instant::now();
        // There is an item every 100 ms, and the memory fills up after 5 s.
        let sender = tokio::spawn(async move {
            for number in 0.. {
                if number == 50 {
                    share.resize(256, Instant::now()).await.unwrap();
                }
                if input.send(Finds(0)).await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        let mut sizes = Vec::new();
        while sizes.len() < 3 {
            if let Some((batch, held)) = intake.fill::<InBatches>().await {
                sizes.push((began.elapsed().as_secs(), batch.len()));
                drop(held);
            }
        }
        sender.abort();
        // Not at once for each item, but once a second.
        let [(first, _), (second, few), (third, _)] = sizes[..] else {
            panic!("{sizes:?}");
        };
        assert!((5..=6).contains(&first), "{sizes:?}");
        assert_eq!([second, third], [first + 1, first + 2], "{sizes:?}");
        assert!((9..=11).contains(&few), "{sizes:?}");
    }

    #[tokio::test]
    async fn while_it_works_on_a_batch_the_rest_stays_in_the_queue() {
        let items = [FindsAndNeverEnds(0), Finds(0), Finds(0), Finds(0), Finds(0)];
        let stage = Running::start_in_batches(&items).await;
        assert_eq!(stage.items(), [3, 0, 0, 0, 0, 0]);
    }
}
