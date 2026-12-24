//! The loop of a crawler stage that works on several items at once.
//!
//! [`run`] takes the items from the stage's queue, works on each in a task of its
//! own, hands on what was found, and counts. A stage decides what to do with one
//! item and where its results go ([`Stage`]). It cannot change what follows here:
//!
//! - **The limit.** An item has its place from the moment it is taken until its
//!   last result is handed on. So a next queue that is full holds up this stage,
//!   and the results that wait for room there are no more than the limit.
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
//!   leaves, also if the future of [`run`] is dropped. At the end
//!
//!   ```text
//!   items:    taken = worked + gave_up + dropped + failed
//!   results:  found = handed_on + refused + results_dropped
//!   ```
//!
//!   and what was still in the queue is `queue_dropped`. Before the end, the
//!   difference is what the stage works on.

use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::resume_unwind;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bitmagnet_dht::{DhtGetPeersReceiver, DhtInfoHashTriageRequest, DhtScrapeReceiver};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::task::{JoinError, JoinSet};

/// What a stage does with an item. [`run`] does the rest.
pub(crate) trait Stage: Send + Sync + 'static {
    type Item: Send + 'static;
    /// What goes to the next stage.
    type Found: Send + 'static;

    /// Works on one item, and puts what it finds into `held` as soon as it has it.
    ///
    /// `None` if it gave up the item because the crawler stops
    /// ([`crate::search::Search::ask`]). What it had found is handed on all the
    /// same. When the time is up, this is dropped wherever it waits, and what it
    /// did until then stays.
    fn work(
        &self,
        item: Self::Item,
        held: &mut Held<Self::Found>,
    ) -> impl Future<Output = Option<()>> + Send;

    /// Puts a result into the next queue, and waits for room there.
    fn hand_on(&self, found: Self::Found) -> impl Future<Output = HandedOn> + Send;
}

/// Whether the next stage took a result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HandedOn {
    Taken,
    /// Its queue is closed. The result is lost, and the stage goes on.
    Refused,
}

impl<E> From<Result<(), E>> for HandedOn {
    /// A route refuses a request only when its receiver has closed it.
    fn from(sent: Result<(), E>) -> Self {
        match sent {
            Ok(()) => Self::Taken,
            Err(_) => Self::Refused,
        }
    }
}

/// The queue of a stage.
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
    DhtGetPeersReceiver => DhtInfoHashTriageRequest,
    DhtScrapeReceiver => DhtInfoHashTriageRequest,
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
        usize::try_from(self.get()).unwrap_or(usize::MAX)
    }
}

/// What became of the items and results of a stage. Only this module writes it.
#[derive(Default)]
pub(crate) struct StageCounts {
    pub(crate) taken: Counter,
    /// Worked on, and every result handed on or refused.
    pub(crate) worked: Counter,
    /// Given up by the stage itself, as the crawler stops.
    pub(crate) gave_up: Counter,
    /// Dropped with their task: the time was up, or another task panicked.
    pub(crate) dropped: Counter,
    /// Their task panicked.
    pub(crate) failed: Counter,
    /// Never taken: still in the queue at the end.
    pub(crate) queue_dropped: Counter,
    pub(crate) found: Counter,
    pub(crate) handed_on: Counter,
    pub(crate) refused: Counter,
    pub(crate) results_dropped: Counter,
}

/// An item that a stage works on, by what it found. It is counted when this is
/// dropped.
pub(crate) struct Held<F> {
    counts: Arc<StageCounts>,
    waiting: VecDeque<F>,
    /// The results that wait, and the one that is being handed on.
    left: usize,
    outcome: Option<Outcome>,
}

#[derive(Clone, Copy)]
enum Outcome {
    Worked,
    GaveUp,
}

impl<F> Held<F> {
    fn new(counts: &Arc<StageCounts>) -> Self {
        counts.taken.one();
        Self {
            counts: Arc::clone(counts),
            waiting: VecDeque::new(),
            left: 0,
            outcome: None,
        }
    }

    pub(crate) fn found(&mut self, result: F) {
        self.counts.found.one();
        self.left += 1;
        self.waiting.push_back(result);
    }

    fn handed_on(&mut self, how: HandedOn) {
        self.left -= 1;
        match how {
            HandedOn::Taken => self.counts.handed_on.one(),
            HandedOn::Refused => self.counts.refused.one(),
        }
    }
}

impl<F> Drop for Held<F> {
    fn drop(&mut self) {
        self.counts.results_dropped.add(self.left);
        let items = match self.outcome {
            Some(Outcome::Worked) => &self.counts.worked,
            Some(Outcome::GaveUp) => &self.counts.gave_up,
            None if std::thread::panicking() => &self.counts.failed,
            None => &self.counts.dropped,
        };
        items.one();
    }
}

/// Runs a stage until its queue closes or `time_is_up` resolves, as the module's
/// documentation says.
pub(crate) async fn run<S: Stage>(
    stage: S,
    queue: &mut impl Queue<Item = S::Item>,
    at_once: NonZeroUsize,
    counts: &Arc<StageCounts>,
    time_is_up: impl Future<Output = ()>,
) -> Ended {
    let stage = Arc::new(stage);
    let mut time_is_up = pin!(time_is_up);
    let intake = Intake { queue, counts };
    let mut tasks = JoinSet::new();
    let mut is_open = true;
    while is_open || !tasks.is_empty() {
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
            item = intake.queue.recv(), if is_open && tasks.len() < at_once.get() => {
                match item {
                    Some(item) => {
                        let held = Held::new(counts);
                        tasks.spawn(see_through(Arc::clone(&stage), item, held));
                    }
                    None => is_open = false,
                }
            }
        }
    }
    Ended::Done
}

/// One item, until its last result is handed on.
async fn see_through<S: Stage>(stage: Arc<S>, item: S::Item, mut held: Held<S::Found>) {
    let worked = stage.work(item, &mut held).await;
    while let Some(result) = held.waiting.pop_front() {
        let how = stage.hand_on(result).await;
        held.handed_on(how);
    }
    held.outcome = Some(match worked {
        Some(()) => Outcome::Worked,
        None => Outcome::GaveUp,
    });
}

/// The receiving end. When it is dropped, nobody can send any more, and what is
/// left in the queue is counted.
struct Intake<'a, Q: Queue> {
    queue: &'a mut Q,
    counts: &'a StageCounts,
}

impl<Q: Queue> Intake<'_, Q> {
    /// Ends the stage at once: empties the queue, drops the tasks, and waits until
    /// they are gone. A panic goes on, the first one if there are several.
    async fn finish(self, mut tasks: JoinSet<()>, mut panic: Option<JoinError>) {
        self.queue.close();
        tasks.abort_all();
        // This also waits for a sender that has its place in the queue already.
        while self.queue.recv().await.is_some() {
            self.counts.queue_dropped.one();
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
        self.queue.close();
        while self.queue.try_recv().is_ok() {
            self.counts.queue_dropped.one();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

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
        Panics,
    }
    use Item::{Finds, FindsAndGivesUp, FindsAndNeverEnds, Panics};

    /// Hands a unit to the next stage for each result.
    struct Scripted(mpsc::Sender<()>);

    impl Stage for Scripted {
        type Item = Item;
        type Found = ();

        async fn work(&self, item: Item, held: &mut Held<()>) -> Option<()> {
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

    queues! {
        mpsc::Receiver<Item> => Item,
    }

    /// A stage, and what is before and after it.
    struct Running {
        input: Option<mpsc::Sender<Item>>,
        output: mpsc::Receiver<()>,
        counts: Arc<StageCounts>,
        time_is_up: Option<oneshot::Sender<()>>,
        run: JoinHandle<Ended>,
    }

    impl Running {
        /// Gives it as many items as it can take. The queues have room for ten items
        /// and one result.
        async fn start(at_once: usize, items: &[Item]) -> Self {
            let (input, mut queue) = mpsc::channel(10);
            let (next, output) = mpsc::channel(1);
            let (time_is_up, ends) = oneshot::channel();
            let counts = Arc::<StageCounts>::default();
            for item in items {
                input.try_send(*item).unwrap();
            }
            let run = tokio::spawn({
                let counts = Arc::clone(&counts);
                let at_once = NonZeroUsize::new(at_once).unwrap();
                async move {
                    let ends = async {
                        let _ = ends.await;
                    };
                    run(Scripted(next), &mut queue, at_once, &counts, ends).await
                }
            });
            let running = Self {
                input: Some(input),
                output,
                counts,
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
        /// whose task panicked, and that never left the queue.
        fn items(&self) -> [u64; 6] {
            let counts = &self.counts;
            [
                &counts.taken,
                &counts.worked,
                &counts.gave_up,
                &counts.dropped,
                &counts.failed,
                &counts.queue_dropped,
            ]
            .map(Counter::get)
        }

        /// The results that were found, handed on, refused and dropped.
        fn results(&self) -> [u64; 4] {
            let counts = &self.counts;
            [
                &counts.found,
                &counts.handed_on,
                &counts.refused,
                &counts.results_dropped,
            ]
            .map(Counter::get)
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
}
