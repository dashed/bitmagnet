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
//! - **Forwarding.** Only after the work returns does the loop give the stage
//!   a [`Handoff`] for each result. The [`NextQueue`] it holds needs that to send.
//!   The bounded return of nodes to maintenance has its own deadline.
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
//! - **What comes next** is up to the books too ([`bitmagnet_stage_ledger::Ledger::next`]).
//!   [`run`] tells them what has happened, does what they say, and decides nothing by itself.
//! - **The counts.** Every item and every result is counted once, whichever way it
//!   leaves, also if the future of [`run`] is dropped. The sums are the business of
//!   [`Books`], and the rules behind them of `bitmagnet-stage-ledger`. This file only
//!   says what happens: an item can only leave the queue through [`Intake`], and only
//!   work as [`Held`].
//! - **The reason.** A stage has to say of each item why it leaves the crawler here, or
//!   put a result for the next stage in its place ([`Rest`]). The reasons are an enum of
//!   the stage. So a hash that ends without one does not compile.

use std::future::Future;
use std::marker::PhantomData;
use std::ops::Deref;
use std::panic::resume_unwind;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_dht::queue::{After, At, QueueInput, QueueReceiver};
use bitmagnet_stage_ledger::{Ended as HowItEnded, HandedOn, Next};
use tokio::sync::watch;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{sleep_until, Instant};

use crate::budget::Budget;

mod books;
pub use books::DhtCrawlerStagePlaces;
pub(crate) use books::{Books, Held, Rest};

/// Why an item can leave the crawler in a stage. [`reasons`] makes the enum for it.
pub(crate) trait Reason: Copy + Send + 'static {
    /// Less than [`bitmagnet_stage_ledger::REASONS`].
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
                const _: () = assert!([$($name::$reason),+].len() <= bitmagnet_stage_ledger::REASONS);
                self as usize
            }
        }
    };
}
pub(crate) use reasons;

/// What a stage does with what it takes. [`run`] does the rest.
pub(crate) trait Stage: Sized + Send + Sync + 'static {
    /// Where it stands. So it takes only from its own queue, and hands on only to a stage
    /// after it.
    type At: At;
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

    /// Puts one result into the next queue and waits for room there.
    fn hand_on(
        &self,
        found: Self::Found,
        send: Handoff<'_, Self::At>,
    ) -> impl Future<Output = Handed<Self::At>> + Send;
}

/// The stage keeps this end of a queue, with no way to send from [`Stage::work`].
pub(crate) struct NextQueue<To, T, From>(QueueInput<To, T, From>);

impl<From: At, To: After<From>, T> NextQueue<To, T, From> {
    pub(crate) fn new(input: QueueInput<To, T>) -> Self {
        Self(input.sent_by())
    }
}

/// The books lend one turn to send, for one result of this stage.
pub(crate) struct Handoff<'a, From>(PhantomData<&'a mut From>);

impl<From> Handoff<'_, From> {
    /// A queue refuses a request only when its receiver is closed.
    pub(crate) async fn to<To, T>(self, next: &NextQueue<To, T, From>, request: T) -> Handed<From> {
        #[expect(clippy::disallowed_methods, reason = "one handoff for one result")]
        let how = match next.0.send(request).await {
            Ok(()) => HandedOn::Taken,
            Err(_) => HandedOn::Refused,
        };
        Handed {
            how,
            from: PhantomData,
        }
    }
}

/// Only [`Handoff::to`] makes one, so a stage must say how its send ended.
pub(crate) struct Handed<From> {
    how: HandedOn,
    from: PhantomData<fn() -> From>,
}

impl<From> Handed<From> {
    pub(crate) const fn how(&self) -> HandedOn {
        self.how
    }
}

/// How a stage takes its items, and so what it works on.
pub(crate) trait Takes<T> {
    type Input;

    /// When a batch goes to work that is not full.
    fn batches(self) -> Batches;
    fn input(batch: Batch<T>) -> Self::Input;
}

/// One by one.
pub(crate) struct Singles;

impl<T> Takes<T> for Singles {
    type Input = T;

    fn batches(self) -> Batches {
        Batches {
            within: Duration::ZERO,
            early: None,
        }
    }

    fn input(batch: Batch<T>) -> T {
        let one = <[T; 1]>::try_from(batch.0);
        let [item] = one.unwrap_or_else(|items| panic!("{} items, and not one", items.len()));
        item
    }
}

/// How often a stage looks whether a batch has to go to work early. More often, the
/// batches would get too small.
const LOOK_INTERVAL: Duration = Duration::from_secs(1);

/// In batches. The first item of one waits no longer than `within`. How many a batch has at
/// most is in the books.
#[derive(Clone, Debug)]
pub(crate) struct Batches {
    pub(crate) within: Duration,
    /// The items have shares of this. While it fills up, they don't wait for more.
    pub(crate) early: Option<Budget>,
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

/// Items that go to work together. It is never empty: only [`Intake::start`] makes one.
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
        let amount = as_u64(amount);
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

fn as_u64(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

pub(crate) fn as_usize(count: u64) -> usize {
    usize::try_from(count).unwrap_or(usize::MAX)
}

/// The supervisor's handle for ending every crawler stage once its stop clock runs out.
///
/// Only [`crate::pipeline_supervisor`] creates one in production (enforced by
/// `.semguard/rules/crawler-stop.dl`). Each stage receives a [`StageStop`] from
/// [`Self::stage`], so no production stage can run with an arbitrary future.
pub(crate) struct SupervisorStop(watch::Sender<bool>);

impl SupervisorStop {
    pub(crate) fn new() -> Self {
        let (sender, _) = watch::channel(false);
        Self(sender)
    }

    pub(crate) fn stage(&self) -> StageStop {
        StageStop(StageStopInner::Supervisor(self.0.subscribe()))
    }

    pub(crate) fn time_is_up(&self) {
        self.0.send_replace(true);
    }
}

/// The stop that the crawler's supervisor gives to a stage.
///
/// In production a `StageStop` comes only from [`SupervisorStop::stage`], wired to the
/// supervisor's stop clock. External tests of a single stage construct one with
/// [`test_stage_stop`], which `.semguard/rules/crawler-stop.dl` forbids in production code.
pub struct StageStop(StageStopInner);

enum StageStopInner {
    Supervisor(watch::Receiver<bool>),
    Test(Pin<Box<dyn Future<Output = ()> + Send>>),
}

impl StageStop {
    /// Resolves once the supervisor's stop clock runs out (or the supervisor drops its handle).
    pub(crate) async fn wait(mut self) {
        match &mut self.0 {
            StageStopInner::Supervisor(stop) => loop {
                if *stop.borrow_and_update() {
                    return;
                }
                if stop.changed().await.is_err() {
                    return;
                }
            },
            StageStopInner::Test(stop) => stop.as_mut().await,
        }
    }
}

/// Wraps a test future as a [`StageStop`] for isolated single-stage tests.
///
/// Production code cannot call this: `.semguard/rules/crawler-stop.dl` forbids it outside tests.
pub fn test_stage_stop(stop: impl Future<Output = ()> + Send + 'static) -> StageStop {
    StageStop(StageStopInner::Test(Box::pin(stop)))
}

/// Runs a stage until its queue closes or `time_is_up` resolves, as the module's
/// documentation says. How much it works on at once, and what it does next, is up to its
/// `books`.
pub(crate) async fn run<S, I, T>(
    stage: S,
    queue: &mut QueueReceiver<S::At, I>,
    takes: T,
    books: &Books<S::Reason>,
    time_is_up: StageStop,
) -> Ended
where
    S: Stage,
    I: Send + 'static,
    T: Takes<I, Input = S::Input>,
{
    books.takes_from(queue.length());
    let stage = Arc::new(stage);
    let mut time_is_up = pin!(time_is_up.wait());
    let mut intake = Intake::new(queue, takes.batches(), books);
    let mut tasks = JoinSet::new();
    let mut first_panic = None;
    loop {
        let (next, has_time) = books.turn();
        match next {
            Next::Start => {
                let (batch, held) = intake.start();
                tasks.spawn(see_through(Arc::clone(&stage), T::input(batch), held));
            }
            Next::Close => {
                intake.close();
                tasks.abort_all();
                // Repeating Close without waiting would keep the loop busy forever.
                assert_ne!(books.next(), Next::Close, "a stage is asked to close twice");
            }
            Next::Wait(wait) => {
                tokio::select! {
                    biased;
                    () = &mut time_is_up, if has_time => books.time_is_up(),
                    ended = tasks.join_next(), if wait.is_for_a_task() => {
                        let ended = ended.expect("the stage waits for a task when none is left");
                        let panic = ended.err().filter(JoinError::is_panic);
                        books.task_ended(panic.is_some());
                        first_panic = first_panic.or(panic);
                    }
                    () = intake.due.comes(), if wait.is_until_due() => books.is_due(),
                    item = intake.queue.recv(), if wait.is_for_an_item() => match item {
                        Some(item) => intake.take(item),
                        None => books.nobody_sends(),
                    },
                }
            }
            Next::End(HowItEnded::Done) => return Ended::Done,
            Next::End(HowItEnded::TimeIsUp) => return Ended::TimeIsUp,
            Next::End(HowItEnded::Panicked) => {
                let panic = first_panic.expect("the books were told of a panic");
                resume_unwind(panic.into_panic());
            }
        }
    }
}

/// One input, until its last result is handed on.
async fn see_through<S: Stage>(stage: Arc<S>, input: S::Input, mut held: Held<S>) {
    let rest = stage.work(input, &mut held).await;
    held.hand_on(&*stage).await;
    held.end(rest);
}

/// When the batch that fills up goes to work, even if it is not full.
struct Due {
    batches: Batches,
    at: Instant,
    /// When to look the next time whether it has to go early.
    look: Instant,
}

impl Due {
    fn new(batches: Batches) -> Self {
        let now = Instant::now();
        Self {
            batches,
            at: now,
            look: now,
        }
    }

    fn first_item_came(&mut self) {
        self.at = Instant::now() + self.batches.within;
    }

    /// Ends when it goes. Nothing is lost if this is dropped before.
    async fn comes(&mut self) {
        #[expect(clippy::disallowed_methods, reason = "a time limit for the batch")]
        let mut has_waited = pin!(sleep_until(self.at));
        let Some(budget) = &self.batches.early else {
            return has_waited.await;
        };
        loop {
            #[expect(clippy::disallowed_methods, reason = "looks again and again")]
            let next_look = sleep_until(self.look);
            tokio::select! {
                biased;
                () = &mut has_waited => return,
                () = next_look => {}
            }
            self.look = Instant::now() + LOOK_INTERVAL;
            if budget.is_filling() {
                return;
            }
        }
    }
}

/// The receiving end: the queue, and the batch that fills up. When it is dropped,
/// nobody can send any more, and what is left is counted.
struct Intake<'a, P, I, R> {
    queue: &'a mut QueueReceiver<P, I>,
    books: &'a Books<R>,
    batch: Vec<I>,
    due: Due,
}

impl<'a, P, I, R> Intake<'a, P, I, R> {
    fn new(queue: &'a mut QueueReceiver<P, I>, batches: Batches, books: &'a Books<R>) -> Self {
        Self {
            queue,
            books,
            batch: Vec::new(),
            due: Due::new(batches),
        }
    }

    /// The one way from the queue into a batch. Once the stage has ended, it only
    /// counts the item and drops it.
    fn take(&mut self, item: I) {
        if self.books.take() {
            if self.batch.is_empty() {
                self.due.first_item_came();
            }
            self.batch.push(item);
        }
    }

    /// The batch goes to work. This is for [`Next::Start`] only.
    fn start<S>(&mut self) -> (Batch<I>, Held<S>)
    where
        S: Stage<Reason = R>,
    {
        let held = Held::start(self.books).expect("the books said so");
        (Batch(std::mem::take(&mut self.batch)), held)
    }

    fn close(&mut self) {
        self.queue.close();
        self.books.close();
        self.batch.clear();
    }
}

impl<P, I, R> Drop for Intake<'_, P, I, R> {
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
    use std::num::NonZeroUsize;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;
    use std::task::Poll;

    use bitmagnet_dht::queue::{queue, GetPeers, Triage};
    use tokio::sync::{oneshot, Barrier};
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
    pub(super) struct Scripted(NextQueue<GetPeers, (), Triage>);

    impl Stage for Scripted {
        type At = Triage;
        type Input = Item;
        type Found = ();
        type Reason = Why;

        async fn work(&self, item: Item, held: &mut Held<Self>) -> Rest<Why> {
            work(item, held).await
        }

        async fn hand_on(&self, found: (), send: Handoff<'_, Triage>) -> Handed<Triage> {
            send.to(&self.0, found).await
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
        type At = Triage;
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

        async fn hand_on(&self, found: (), send: Handoff<'_, Triage>) -> Handed<Triage> {
            self.0.hand_on(found, send).await
        }
    }

    /// Notes when each batch came, and how many items it had.
    struct NotesSizes(Instant, Arc<Mutex<Vec<(u64, usize)>>>);

    impl Stage for NotesSizes {
        type At = Triage;
        type Input = Batch<Item>;
        type Found = ();
        type Reason = Why;

        async fn work(&self, batch: Batch<Item>, _: &mut Held<Self>) -> Rest<Why> {
            let size = (self.0.elapsed().as_secs(), batch.len());
            self.1.lock().unwrap().push(size);
            Rest::Leave(Why::NothingToDo)
        }

        async fn hand_on(&self, (): (), _: Handoff<'_, Triage>) -> Handed<Triage> {
            unreachable!("it finds nothing")
        }
    }

    fn room_for<To: At, T>(limit: usize) -> (QueueInput<To, T>, QueueReceiver<To, T>) {
        queue(NonZeroUsize::new(limit).unwrap())
    }

    /// A stage, and what is before and after it.
    struct Running {
        input: Option<QueueInput<Triage, Item>>,
        output: QueueReceiver<GetPeers, ()>,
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
            Self::start_with(Scripted, Singles, (at_once, 1), items).await
        }

        /// One batch after the other, of up to three, or of what comes within a second.
        async fn start_in_batches(items: &[Item]) -> Self {
            let batches = Batches {
                within: Duration::from_secs(1),
                early: None,
            };
            Self::start_with(|next| InBatches(Scripted(next)), batches, (1, 3), items).await
        }

        async fn start_with<S, T>(
            stage: impl FnOnce(NextQueue<GetPeers, (), Triage>) -> S,
            takes: T,
            (at_once, size): (usize, usize),
            items: &[Item],
        ) -> Self
        where
            S: Stage<At = Triage, Reason = Why>,
            T: Takes<Item, Input = S::Input> + Send + 'static,
        {
            let (input, mut queue) = room_for(10);
            let (next, output) = room_for(1);
            let (time_is_up, ends) = oneshot::channel();
            let books = Books::default();
            let number = |number| NonZeroUsize::new(number).unwrap();
            books.begin(number(at_once), number(size));
            for item in items {
                input.send(*item).await.unwrap();
            }
            let run = tokio::spawn({
                let books = books.clone();
                let stage = stage(NextQueue::new(next));
                async move {
                    let ends = test_stage_stop(async move {
                        let _ = ends.await;
                    });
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

    #[tokio::test(start_paused = true)]
    async fn last_task_histories_keep_the_return_and_wait_for_the_join() {
        use bitmagnet_stage_ledger::{Counts, Wait};

        let idle = Counts {
            free: 2,
            ..Counts::default()
        };
        let filling = Counts {
            taken: 1,
            filling: 1,
            ..idle
        };
        let active = Counts {
            free: 1,
            working: 1,
            taken: 1,
            at_work: 1,
            ..Counts::default()
        };
        let back = Counts {
            taken: 1,
            works_ended: 1,
            ..idle
        };
        let mut done = Counts { worked: 1, ..back };
        done.left[Why::NothingToDo.index()] = 1;
        let dropped = Counts { dropped: 1, ..back };

        // One partial batch starts when the last sender goes away. On this
        // thread the first wait for its task comes before the task can run.
        for (cut_after, expected, last) in [
            (Some(1), Ended::TimeIsUp, done),
            (Some(0), Ended::TimeIsUp, dropped),
            (None, Ended::Done, done),
        ] {
            let (input, mut queue) = room_for(1);
            input.send(Finds(0)).await.unwrap();
            drop(input);
            let stage = InBatches(Scripted(NextQueue::new(room_for(1).0)));
            let batches = Batches {
                within: Duration::from_secs(60),
                early: None,
            };
            let two = NonZeroUsize::new(2).unwrap();
            let books = Books::default();
            books.begin(two, two);

            // The loop polls its deadline before joining. The task wakes
            // the loop even if the deadline itself never does.
            let task = Next::Wait(Wait::Task);
            let waits = Arc::new(Mutex::new(Vec::new()));
            let deadline_waits = Arc::clone(&waits);
            let deadline_books = books.clone();
            let deadline = test_stage_stop(poll_fn(move |_| {
                let step = (deadline_books.next(), *deadline_books.counts());
                let mut waits = deadline_waits.lock().unwrap();
                if waits.last() != Some(&step) {
                    waits.push(step);
                }
                if step.0 == task && cut_after == Some(step.1.works_ended) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }));
            let ended = tokio::time::timeout(
                Duration::from_secs(5),
                run(stage, &mut queue, batches, &books, deadline),
            )
            .await
            .expect("the stage never joined its last task");
            assert_eq!(ended, expected, "cutoff before the last join");
            let mut path = vec![
                (Next::Wait(Wait::Item), idle),
                (Next::Wait(Wait::ItemOrDue), filling),
                (task, active),
            ];
            if last == done {
                path.push((task, done));
            }
            assert_eq!(*waits.lock().unwrap(), path);
            assert_eq!(*books.counts(), last);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn last_join_histories_distinguish_a_panic_from_cancellation() {
        use bitmagnet_stage_ledger::{Counts, Wait};

        let active = Counts {
            taken: 1,
            free: 1,
            working: 1,
            at_work: 1,
            ..Counts::default()
        };
        let back = Counts {
            taken: 1,
            free: 2,
            works_ended: 1,
            ..Counts::default()
        };
        let failed = Counts { failed: 1, ..back };

        // One partial batch, and no other work. Cut before the task can
        // run, never, or after it panics but before the loop joins it.
        for (cut, at_cut) in [
            (Some(0), Some(active)),
            (None, None),
            (Some(1), Some(failed)),
        ] {
            let (input, mut queue) = room_for(1);
            input.send(Panics).await.unwrap();
            drop(input);
            let two = NonZeroUsize::new(2).unwrap();
            let books = Books::default();
            books.begin(two, two);
            let (heard, when) = oneshot::channel();
            let mut runner = tokio::spawn({
                let books = books.clone();
                async move {
                    let mut heard = Some(heard);
                    let deadline_books = books.clone();
                    let deadline = test_stage_stop(poll_fn(move |_| {
                        let counts = *deadline_books.counts();
                        if deadline_books.next() == Next::Wait(Wait::Task)
                            && cut == Some(counts.works_ended)
                        {
                            heard.take().unwrap().send(counts).unwrap();
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    }));
                    let stage = InBatches(Scripted(NextQueue::new(room_for(1).0)));
                    let batches = Batches {
                        within: Duration::from_secs(60),
                        early: None,
                    };
                    run(stage, &mut queue, batches, &books, deadline).await
                }
            });
            let Ok(result) = tokio::time::timeout(Duration::from_secs(5), &mut runner).await else {
                runner.abort();
                panic!("the stage never joined its last task");
            };
            assert_eq!(when.await.ok(), at_cut, "the deadline preceded the join");
            if cut == Some(0) {
                assert_eq!(result.unwrap(), Ended::TimeIsUp);
                assert_eq!(*books.counts(), Counts { dropped: 1, ..back });
            } else {
                let panic = result.expect_err("a cutoff hid a failed task").into_panic();
                assert_eq!(panic.downcast_ref(), Some(&"on purpose"));
                assert_eq!(*books.counts(), failed);
                assert_eq!(books.next(), Next::End(HowItEnded::Panicked));
            }
        }
    }

    #[tokio::test]
    async fn it_waits_for_all_tasks_after_the_time_is_up() {
        let mut stage = Running::start(2, &[FindsAndNeverEnds(1), FindsAndNeverEnds(0)]).await;
        assert_eq!(stage.items(), [2, 0, 0, 0, 0, 0]);
        stage.time_is_up.take().unwrap().send(()).unwrap();
        assert_eq!((&mut stage.run).await.unwrap(), Ended::TimeIsUp);
        assert_eq!(stage.items(), [2, 0, 0, 2, 0, 0]);
        assert_eq!(stage.places(), [2, 0, 0, 0]);
    }

    /// Its tasks work for ever, and take a while to go away when they are dropped.
    struct Lingers {
        all_are_at_work: Arc<Barrier>,
        gone: Arc<AtomicUsize>,
    }

    struct Lingering(Arc<AtomicUsize>);

    impl Drop for Lingering {
        fn drop(&mut self) {
            std::thread::sleep(Duration::from_millis(50));
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl Stage for Lingers {
        type At = Triage;
        type Input = Item;
        type Found = std::convert::Infallible;
        type Reason = Why;

        async fn work(&self, _: Item, _: &mut Held<Self>) -> Rest<Why> {
            let _lingering = Lingering(Arc::clone(&self.gone));
            self.all_are_at_work.wait().await;
            pending().await
        }

        async fn hand_on(&self, found: Self::Found, _: Handoff<'_, Triage>) -> Handed<Triage> {
            match found {}
        }
    }

    /// The proofs about the loop rest on this: Tokio drops all of a task before it says that the task has
    /// ended. The books stop the program if that is not so. On one thread nothing could go wrong here.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn it_hears_that_a_task_has_ended_only_when_all_of_it_is_gone() {
        let (input, mut queue) = room_for(3);
        for _ in 0..3 {
            input.send(Finds(0)).await.unwrap();
        }
        let all_are_at_work = Arc::new(Barrier::new(4));
        let gone = Arc::new(AtomicUsize::new(0));
        let stage = Lingers {
            all_are_at_work: Arc::clone(&all_are_at_work),
            gone: Arc::clone(&gone),
        };
        let books = Books::default();
        books.begin(NonZeroUsize::new(3).unwrap(), NonZeroUsize::MIN);
        let time_is_up = test_stage_stop(async move {
            all_are_at_work.wait().await;
        });
        let ended = run(stage, &mut queue, Singles, &books, time_is_up).await;
        assert_eq!(ended, Ended::TimeIsUp);
        assert_eq!(gone.load(Ordering::SeqCst), 3);
        let counts = books.counts();
        assert_eq!((counts.taken, counts.dropped), (3, 3));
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
        let sent = stage.input.unwrap().send(Finds(0)).await;
        assert!(sent.is_err(), "its queue is closed");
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
        books.begin(NonZeroUsize::MIN, NonZeroUsize::MIN);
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
        let (input, mut queue) = room_for(10);
        for _ in 0..3 {
            input.send(Finds(0)).await.unwrap();
        }
        let batches = Batches {
            within: Duration::from_secs(1),
            early: None,
        };
        let stage = InBatches(Scripted(NextQueue::new(room_for(1).0)));
        let books = Books::default();
        books.begin(NonZeroUsize::MIN, NonZeroUsize::new(3).unwrap());
        let mut polls = 0;
        let after_one_item = test_stage_stop(poll_fn(move |_| {
            polls += 1;
            if polls == 2 {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }));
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
        let (input, mut queue) = room_for::<Triage, _>(10);
        let books = Books::default();
        books.begin(NonZeroUsize::MIN, NonZeroUsize::new(100).unwrap());
        let batches = Batches {
            within: Duration::from_secs(60),
            early: Some(budget),
        };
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
        let sizes = Arc::default();
        let stage = NotesSizes(began, Arc::clone(&sizes));
        run(
            stage,
            &mut queue,
            batches,
            &books,
            test_stage_stop(sleep(Duration::from_secs(9))),
        )
        .await;
        sender.abort();
        let sizes = sizes.lock().unwrap();
        // Not at once for each item, but once a second.
        let [(first, _), (second, few), (third, _), ..] = sizes[..] else {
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
        let places = stage.books.places();
        assert_eq!((places.in_queue, places.queue_limit), (2, 10));
    }

    /// Each worker exercises the way back before its position is sent to Lean.
    /// A proof about these lists says nothing about who can retain a sender
    /// or how soon the worker is polled after a deadline.
    #[tokio::test(start_paused = true)]
    #[ignore = "needs Lean as in test-long"]
    async fn forward_queue_histories_have_no_circle() {
        use std::io::Write;
        use std::process::{Command, Stdio};

        use bitmagnet_dht::queue::{Position, QUEUES, WAYS_BACK};

        let stage = |p: Position| (p as usize, p.rank());
        let encode = |list: &[(Position, Position)]| {
            list.iter()
                .map(|&(a, b)| (stage(a), stage(b)))
                .collect::<Vec<_>>()
        };
        let edges = encode(QUEUES);
        let returns = encode(WAYS_BACK);
        assert!(!edges.is_empty());
        let observed = [
            crate::get_peers::checked_return().await,
            crate::scrape::checked_return().await,
        ]
        .map(|from| (stage(from), stage(Position::Maintenance)));

        let pin: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../bitmagnet-lean/slean-toolchain.json"
        ))
        .expect("parse slean-toolchain.json");
        let lean_bin = std::env::var_os("LEAN")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::path::PathBuf::from("lean"));
        let prefix_out = Command::new(&lean_bin)
            .arg("--print-prefix")
            .output()
            .expect("query pinned slean prefix");
        assert!(
            prefix_out.status.success(),
            "failed to query `{}` --print-prefix: {}",
            lean_bin.display(),
            String::from_utf8_lossy(&prefix_out.stderr)
        );
        let prefix = std::path::PathBuf::from(
            String::from_utf8(prefix_out.stdout)
                .expect("utf8 prefix")
                .trim(),
        );
        let release_path = prefix.join("slean-release.json");
        let release: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(&release_path).unwrap_or_else(|err| {
                panic!(
                    "expected pinned slean at {} (missing {}): {err}; official Lean fallback is disallowed",
                    prefix.display(),
                    release_path.display()
                )
            }),
        )
        .expect("parse slean-release.json");
        assert_eq!(release["tag"], pin["tag"], "wrong slean release tag");
        assert_eq!(
            release["lean_version"], pin["lean_version"],
            "wrong slean Lean version"
        );
        assert_eq!(
            release["commit"], pin["commit"],
            "wrong slean release commit"
        );

        let mut lean = Command::new(&lean_bin)
            .args(["--stdin", "-DautoImplicit=false", "-DwarningAsError=true"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start Lean");
        writeln!(
            lean.stdin.take().unwrap(),
            "{}
    open Bitmagnet.Crawler.Queues
    abbrev Edges := List ((Nat × Nat) × (Nat × Nat))
    def compiled : Edges := {edges:?}
    def returns : Edges := {returns:?}
    def observed : Edges := {observed:?}
    #eval IO.println (checkedLength compiled returns observed
      (no_circle compiled Prod.snd (by decide))
      (uses_return compiled Prod.snd returns observed (by decide) (by decide)))",
            include_str!("../../../../bitmagnet-lean/Bitmagnet/Crawler/Queues.lean")
        )
        .unwrap();
        let answer = lean.wait_with_output().unwrap();
        let checked = String::from_utf8(answer.stdout).unwrap();
        assert!(answer.status.success(), "{checked}");
        assert_eq!(checked.trim(), (QUEUES.len() + observed.len()).to_string());
    }
}
