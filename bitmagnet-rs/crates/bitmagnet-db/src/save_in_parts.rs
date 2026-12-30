//! Saves a batch, in parts if it must.
//!
//! One item that can't be saved costs no other one, and a database that can't save for a while costs
//! nothing. **Each item ends exactly once: as saved, as refused with the reason, or as unknown.** Nothing
//! that may be saved ends as refused. Only if it makes a difference whether something is saved twice, a
//! whole part ends as unknown together.
//!
//! What follows from an error is decided in `bitmagnet-save-tries`. [`SavesInParts::save`] is the loop
//! around that decision: it has the batch and the clock. It halves what is to blame, tries again what is
//! not, and asks the database whether it can save anything before it gives something up.
//!
//! **While the database can save nothing, this waits, and has no limit.** Whoever has one drops the
//! future. Then the items that have not ended are not saved, but for two kinds that may be: those that
//! [`SaveInParts::save`] was at work on, and those about which it has ever said [`SaveError::Unknown`].

use std::future::Future;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bitmagnet_save_tries::{Answer, End, Next, Step, Trying};
use sqlx::PgPool;
use tokio::time::Instant;

use crate::{save_nothing, Pauses, SaveError};

/// How long the database may take to say whether it can save anything.
const PROBE: Duration = Duration::from_secs(30);

/// Whoever has something to save.
pub trait SaveInParts: Send {
    type Item: Send + Sync;

    /// Whether it makes no difference if an item is saved twice. If it does, what may be saved is not
    /// tried again.
    const TWICE_IS_THE_SAME: bool;

    /// Tries once to carry out the writer's operation on this whole part, including an empty one.
    /// A writer that leaves out ineligible items must keep track of them for [`Self::ended`].
    fn save(&mut self, items: &[Self::Item]) -> impl Future<Output = Result<(), SaveError>> + Send;

    /// What became of these items. Each item gets here exactly once.
    ///
    /// They come in the order of the batch, and before anything else is tried. So all items before the
    /// ones that [`Self::save`] gets have ended.
    fn ended(&mut self, items: Vec<Self::Item>, end: Ended);
}

/// What became of some items, all of them together. The reason is the last error.
#[derive(Debug)]
pub enum Ended {
    /// The operation succeeded for the part. The writer may have left individual items out.
    Saved,
    /// Not saved, and one item, unless the batch was empty: the database refuses it, or each try has failed.
    Refused(SaveError),
    /// Not saved, and one item: it took too long, while the database could save something else.
    TooSlow(SaveError),
    /// Saved or not.
    Unknown(SaveError),
}

/// Whoever can say whether the database saves anything at the moment.
pub trait CanSave: Sync {
    fn can_save(&self) -> impl Future<Output = bool> + Send;
}

impl CanSave for PgPool {
    async fn can_save(&self) -> bool {
        let saved = save_nothing(self, Instant::now() + PROBE).await;
        if let Err(error) = &saved {
            tracing::warn!(%error, "PostgreSQL can't save anything");
        }
        saved.is_ok()
    }
}

/// Saves batches of one kind, and counts what gets in the way. Several can be under way at once.
#[derive(Debug)]
pub struct SavesInParts {
    first_pause: Duration,
    seen: Mutex<Seen>,
}

#[derive(Debug, Default)]
struct Seen {
    halved: u64,
    busy: u64,
    /// One for each batch that waits.
    waiting: Vec<Instant>,
}

/// What has got in the way, up to now.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InTheWay {
    /// How often something was halved. Each time makes one more part that ends.
    pub halved: u64,
    /// Tries that have failed without fault of the batch.
    pub busy: u64,
    /// Since when a batch has been waiting for a database that can't save, the one that waits longest.
    pub waiting_since: Option<Instant>,
}

/// A batch that waits. It no longer does when this is dropped, however that comes about.
struct Waits<'a> {
    saves: &'a SavesInParts,
    since: Instant,
}

impl Drop for Waits<'_> {
    fn drop(&mut self) {
        let waiting = &mut self.saves.seen().waiting;
        if let Some(index) = waiting.iter().position(|since| *since == self.since) {
            waiting.swap_remove(index);
        }
    }
}

impl SavesInParts {
    /// The pause before something is tried again is `first_pause`, then twice as long each time, up to
    /// 30 times as much.
    pub const fn new(first_pause: Duration) -> Self {
        let seen = Seen {
            halved: 0,
            busy: 0,
            waiting: Vec::new(),
        };
        Self {
            first_pause,
            seen: Mutex::new(seen),
        }
    }

    pub fn in_the_way(&self) -> InTheWay {
        let seen = self.seen();
        InTheWay {
            halved: seen.halved,
            busy: seen.busy,
            waiting_since: seen.waiting.iter().min().copied(),
        }
    }

    /// Has `whose` save all of `items`, until each of them has [`SaveInParts::ended`]. The module's
    /// documentation says what it means to drop this before.
    pub async fn save<S: SaveInParts>(
        &self,
        whose: &mut S,
        items: Vec<S::Item>,
        database: &impl CanSave,
    ) {
        let mut trying = Trying::new(items.len() as u64, S::TWICE_IS_THE_SAME);
        let mut current = items;
        // What comes after the current part. The next one is the last.
        let mut open = vec![];
        let mut pauses = Pauses::new(self.first_pause);
        let mut waits = None;
        loop {
            let tried = whose.save(&current).await;
            if let Err(error) = &tried {
                tracing::warn!(items = current.len(), %error, "a batch, or a part of one");
            }
            let next = match trying.answered(answer(&tried)) {
                Step::Ask(asking) => asking.answered(database.can_save().await),
                Step::Go(next) => next,
            };
            trying = match next {
                Next::Again { trying, is_busy } => {
                    if is_busy {
                        self.seen().busy += 1;
                        waits.get_or_insert_with(|| self.waits());
                    }
                    pauses.wait().await;
                    trying
                }
                Next::Halve { trying, first } => {
                    self.seen().halved += 1;
                    open.push(current.split_off(first as usize));
                    pauses = Pauses::new(self.first_pause);
                    trying
                }
                Next::Ended { end, next } => {
                    (waits, pauses) = (None, Pauses::new(self.first_pause));
                    whose.ended(current, ended(end, tried));
                    let (Some(trying), Some(part)) = (next, open.pop()) else {
                        return;
                    };
                    current = part;
                    trying
                }
            };
        }
    }

    fn waits(&self) -> Waits<'_> {
        let since = Instant::now();
        self.seen().waiting.push(since);
        Waits { saves: self, since }
    }

    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The answer to the retry policy. Keep the error for whoever hears the end.
fn answer(tried: &Result<(), SaveError>) -> Answer {
    tried
        .as_ref()
        .err()
        .map_or(Answer::Saved, SaveError::answer)
}

/// The end of a part, with the last error that it has had.
fn ended(end: End, tried: Result<(), SaveError>) -> Ended {
    match (tried, end) {
        (Ok(()), _) => Ended::Saved,
        (Err(error), End::Rejected) => Ended::Refused(error),
        (Err(error), End::TooSlow) => Ended::TooSlow(error),
        // The first one can't be: no error ends as saved.
        (Err(error), End::Saved | End::Unknown) => Ended::Unknown(error),
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet, VecDeque};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    use tokio::task::yield_now;
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::save_error::Means;

    // Different tries can say exactly the same thing.
    #[derive(Debug, thiserror::Error)]
    #[error("trouble")]
    struct Trouble(Arc<()>);

    /// A database with its troubles, and whoever saves numbers in it.
    #[derive(Default)]
    struct Numbers<const TWICE: bool = true> {
        /// What the next tries say, whatever they are about.
        says: VecDeque<Means>,
        last: Option<(Arc<()>, usize)>,
        refused: BTreeSet<u32>,
        /// Too slow, unless they are left out.
        slow: BTreeSet<u32>,
        tried: Vec<Vec<u32>>,
        ended: Vec<(Vec<u32>, String)>,
    }

    impl<const TWICE: bool> SaveInParts for Numbers<TWICE> {
        type Item = u32;
        const TWICE_IS_THE_SAME: bool = TWICE;

        async fn save(&mut self, items: &[u32]) -> Result<(), SaveError> {
            let settled: Vec<_> = self.ended.iter().flat_map(|(items, _)| items).collect();
            let first = settled.len() as u32;
            assert!(
                items.first().is_none_or(|item| *item == first),
                "{items:?} is tried, and so many have ended: {settled:?}"
            );
            self.tried.push(items.to_vec());
            self.last = None;
            if let Some(says) = self.says.pop_front() {
                let cause = Box::new(Trouble(Arc::new(())));
                self.last = Some((Arc::clone(&cause.0), std::ptr::from_ref(&*cause).addr()));
                return Err(says(cause));
            }
            if let Some(item) = items.iter().find(|item| self.refused.contains(item)) {
                return Err(SaveError::Rejected(format!("no {item}").into()));
            }
            if let Some(item) = items.iter().find(|item| self.slow.contains(item)) {
                return Err(SaveError::TooMuch(format!("slow {item}").into()));
            }
            Ok(())
        }

        fn ended(&mut self, items: Vec<u32>, end: Ended) {
            if let Some((token, address)) = self.last.take() {
                let (Ended::Refused(error) | Ended::TooSlow(error) | Ended::Unknown(error)) = &end
                else {
                    panic!("an error ended as saved");
                };
                let cause = std::error::Error::source(error)
                    .unwrap()
                    .downcast_ref::<Trouble>()
                    .expect("keep the writer's cause");
                assert!(Arc::ptr_eq(&token, &cause.0), "keep the last try's cause");
                assert!(std::ptr::from_ref(cause).addr() == address, "keep its box");
            }
            let end = match end {
                Ended::Saved => "saved".to_owned(),
                Ended::Refused(error) => error.to_string(),
                Ended::TooSlow(error) => format!("gave up, {error}"),
                Ended::Unknown(error) => format!("saved or not, {error}"),
            };
            self.ended.push((items, end));
        }
    }

    /// It can't save so many times.
    struct Stuck(AtomicU32);

    impl CanSave for Stuck {
        async fn can_save(&self) -> bool {
            let less = |left: u32| left.checked_sub(1);
            let left = &self.0;
            left.try_update(Ordering::Relaxed, Ordering::Relaxed, less)
                .is_err()
        }
    }

    async fn save<const TWICE: bool>(
        numbers: &mut Numbers<TWICE>,
        items: u32,
        stuck: u32,
    ) -> InTheWay {
        let saves = SavesInParts::new(Duration::from_secs(1));
        let database = Stuck(AtomicU32::new(stuck));
        saves.save(numbers, (0..items).collect(), &database).await;
        saves.in_the_way()
    }

    #[tokio::test(start_paused = true)]
    async fn each_part_ends_with_the_last_error_itself() {
        use SaveError::{Failed, Rejected, TooMuch, Unknown};

        async fn check(says: &[Means], stuck: u32, tries: usize, end: &str) {
            let mut numbers = Numbers::<true> {
                says: says.iter().copied().collect(),
                ..Numbers::default()
            };
            let seen = save(&mut numbers, 1, stuck).await;
            assert_eq!(seen.busy, u64::from(stuck));
            assert_eq!(numbers.tried, vec![vec![0]; tries]);
            assert_eq!(numbers.ended, [(vec![0], end.to_owned())]);
        }

        check(&[Rejected], 0, 1, "refused: trouble").await;
        check(&[Failed, Failed, Failed], 0, 3, "not saved: trouble").await;
        check(
            &[TooMuch, TooMuch],
            1,
            2,
            "gave up, too much at once: trouble",
        )
        .await;
        check(&[Unknown, Rejected], 0, 2, "saved or not, refused: trouble").await;
        check(&[Failed], 1, 2, "saved").await;
    }

    /// Whichever of up to six items are refused or too slow, also if the first try may have saved them.
    #[tokio::test(start_paused = true)]
    async fn a_bad_item_costs_no_other_and_each_ends_once_in_order() {
        for items in 0..=6_u32 {
            for kinds in 0..2 * 3_u32.pow(items) {
                let is_in_doubt = kinds >= 3_u32.pow(items);
                let kind = |item: u32| kinds / 3_u32.pow(item) % 3;
                let of_kind = |wanted| (0..items).filter(move |item| kind(*item) == wanted);
                let lost = is_in_doubt.then_some(SaveError::Unknown as Means);
                let mut numbers = Numbers::<true> {
                    says: lost.into_iter().collect(),
                    refused: of_kind(1).collect(),
                    slow: of_kind(2).collect(),
                    ..Numbers::default()
                };
                let seen = save(&mut numbers, items, 0).await;

                let mut ends = BTreeMap::new();
                let mut order = vec![];
                for (part, end) in &numbers.ended {
                    order.extend(part.iter().copied());
                    ends.extend(part.iter().map(|item| (*item, end.clone())));
                }
                assert_eq!(order, (0..items).collect::<Vec<_>>(), "{kinds}");
                let expected = (0..items).map(|item| {
                    let end = match (kind(item), is_in_doubt) {
                        (0, _) => "saved".to_owned(),
                        (1, false) => format!("refused: no {item}"),
                        (1, true) => format!("saved or not, refused: no {item}"),
                        (_, false) => format!("gave up, too much at once: slow {item}"),
                        (_, true) => format!("saved or not, too much at once: slow {item}"),
                    };
                    (item, end)
                });
                assert_eq!(ends, expected.collect::<BTreeMap<_, _>>(), "{kinds}");
                assert_eq!(numbers.ended.len() as u64, seen.halved + 1);
                assert_eq!((seen.busy, seen.waiting_since), (0, None));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_database_that_cannot_save_costs_nothing_but_time() {
        let mut numbers = Numbers::<true> {
            says: VecDeque::from([
                SaveError::Busy as Means,
                SaveError::Failed,
                SaveError::Unknown,
                SaveError::Failed,
            ]),
            ..Numbers::default()
        };
        let began = Instant::now();
        // It is stuck when it is asked after the second try and after the third one.
        let seen = save(&mut numbers, 3, 2).await;
        assert_eq!(numbers.tried, vec![vec![0, 1, 2]; 5]);
        assert_eq!(numbers.ended, [(vec![0, 1, 2], "saved".to_owned())]);
        assert_eq!((seen.halved, seen.busy, seen.waiting_since), (0, 3, None));
        assert_eq!(began.elapsed(), Duration::from_secs(1 + 2 + 4 + 8));
    }

    #[tokio::test(start_paused = true)]
    async fn each_part_starts_with_the_first_pause_and_only_one_that_ends_stops_waiting() {
        let mut numbers = Numbers::<true> {
            says: VecDeque::from([
                SaveError::Busy as Means,
                SaveError::Busy,
                // Now it is halved, after 1 and 2 seconds.
                SaveError::Rejected,
                SaveError::Failed,
                // The first half ends, after one more.
                SaveError::Rejected,
                SaveError::Failed,
            ]),
            ..Numbers::default()
        };
        let saves = SavesInParts::new(Duration::from_secs(1));
        let stuck = Stuck(AtomicU32::new(0));
        let began = Instant::now();
        let look = |after| {
            let saves = &saves;
            async move {
                sleep(Duration::from_millis(after)).await;
                let since = saves.in_the_way().waiting_since;
                since.map(|since| since.duration_since(began))
            }
        };
        let ((), before, after) = tokio::join!(
            saves.save(&mut numbers, vec![0, 1], &stuck),
            look(3_500),
            look(4_500)
        );
        assert_eq!((before, after), (Some(Duration::ZERO), None));
        assert_eq!(began.elapsed(), Duration::from_secs(1 + 2 + 1 + 1));
        assert_eq!(numbers.ended.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn what_may_be_saved_is_halved_and_not_said_to_be_refused() {
        let mut numbers = Numbers::<true> {
            says: VecDeque::from([SaveError::Unknown as Means]),
            refused: BTreeSet::from([1]),
            ..Numbers::default()
        };
        let seen = save(&mut numbers, 3, 0).await;
        assert_eq!(
            numbers.tried,
            [
                vec![0, 1, 2],
                vec![0, 1, 2],
                vec![0],
                vec![1, 2],
                vec![1],
                vec![2]
            ]
        );
        let ends = [
            (vec![0], "saved".to_owned()),
            (vec![1], "saved or not, refused: no 1".to_owned()),
            (vec![2], "saved".to_owned()),
        ];
        assert_eq!(numbers.ended, ends);
        assert_eq!(seen.halved, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn what_must_not_be_saved_twice_ends_once_it_may_be_saved() {
        let says = [
            SaveError::Busy as Means,
            SaveError::Rejected,
            SaveError::Unknown,
        ];
        let mut numbers = Numbers::<false> {
            says: says.into(),
            ..Numbers::default()
        };
        save(&mut numbers, 4, 0).await;
        assert_eq!(
            numbers.tried,
            [vec![0, 1, 2, 3], vec![0, 1, 2, 3], vec![0, 1], vec![2, 3]]
        );
        let ends = [
            (
                vec![0, 1],
                "saved or not, unknown whether it is saved: trouble".to_owned(),
            ),
            (vec![2, 3], "saved".to_owned()),
        ];
        assert_eq!(numbers.ended, ends);
    }

    #[tokio::test(start_paused = true)]
    async fn whoever_waits_can_be_seen_until_it_is_dropped() {
        let saves = SavesInParts::new(Duration::from_secs(1));
        let stuck = Stuck(AtomicU32::new(0));
        let busy = || Numbers::<true> {
            says: vec![SaveError::Busy as Means; 100].into(),
            ..Numbers::default()
        };
        let began = Instant::now();
        let since = || {
            let since = saves.in_the_way().waiting_since;
            since.map(|since| since.duration_since(began))
        };
        let (mut one, mut other) = (busy(), busy());
        let first = saves.save(&mut one, vec![0], &stuck);
        let second = async {
            sleep(Duration::from_secs(10)).await;
            saves.save(&mut other, vec![0], &stuck).await;
        };
        let look = async {
            sleep(Duration::from_secs(60)).await;
            assert_eq!(since(), Some(Duration::ZERO));
        };
        let first = timeout(Duration::from_secs(100), first);
        let second = timeout(Duration::from_secs(200), second);
        let (first, second, ()) = tokio::join!(
            async {
                let ended = first.await;
                assert_eq!(since(), Some(Duration::from_secs(10)));
                ended
            },
            second,
            look
        );
        assert!(first.is_err() && second.is_err());
        assert_eq!(since(), None);
        assert!(one.ended.is_empty() && other.ended.is_empty());
        // After 1, 2, 4, 8, 16 and then 30 seconds each time.
        assert_eq!(one.tried.len(), 8);
    }

    /// Its caller would wait for as long as the database is busy, and no stop would get through.
    #[tokio::test]
    async fn also_without_a_pause_it_can_be_dropped_between_two_tries() {
        let tries = 100;
        let mut numbers = Numbers::<true> {
            says: vec![SaveError::Busy as Means; tries].into(),
            ..Numbers::default()
        };
        let saves = SavesInParts::new(Duration::ZERO);
        let stuck = Stuck(AtomicU32::new(0));
        tokio::select! {
            biased;
            () = saves.save(&mut numbers, vec![0], &stuck) => {}
            () = yield_now() => {}
        }
        assert!(numbers.ended.is_empty(), "{:?}", numbers.ended);
        assert!(numbers.tried.len() < tries);
    }
}
