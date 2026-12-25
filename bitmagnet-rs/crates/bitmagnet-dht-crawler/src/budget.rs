//! One limit for the memory of what all peers together have sent, until their torrents are saved.

use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bitmagnet_metadata_exchange::TOO_LARGE;
use bitmagnet_metainfo::ParsedInfo;
use tokio::sync::futures::Notified;
use tokio::sync::Notify;
use tokio::time::{timeout_at, Instant};

/// How many bytes we hold at most. A torrent with 30,000 files takes about 32 MiB of it.
pub(crate) const HELD_LIMIT: usize = 1024 * 1024 * 1024;

// The bytes of an info always fit into one share, and with them the copy that is made when the last piece
// has arrived. So [`BudgetError::NeverFits`] says something about a torrent, and not about one of its peers.
const _: () = assert!(2 * TOO_LARGE <= HELD_LIMIT / 4);

#[derive(Clone, Copy, Debug, thiserror::Error, Eq, PartialEq)]
pub(crate) enum BudgetError {
    #[error("too much is held of what others have sent")]
    NoRoom,
    #[error("more than one sender may ever make us hold")]
    NeverFits,
}

/// How many bytes we hold at most of what others send. Each of them has a [`Share`], which only grows with
/// what has arrived.
///
/// One share gets a quarter of it at most. A large one, which is more than 1/128, only gets room while half
/// of the budget stays free. So a few large ones do not keep out the small ones.
///
/// If there is no room, a share that has nothing yet waits. Of those that have something already, one small
/// and one large one can wait. The others get [`BudgetError::NoRoom`] at once, and give back what they have,
/// so they never all wait for each other.
/// `docs/dev/rust-rewrite/spec/dht_memory_budget.spock` is the model of this.
#[derive(Clone, Debug)]
pub(crate) struct Budget(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    limits: Limits,
    state: Mutex<State>,
    /// Wakes all who wait as soon as somebody gives something back.
    freed: Notify,
}

#[derive(Clone, Copy, Debug)]
struct Limits {
    /// For all shares together.
    all: usize,
    /// How much all may have together after a large one has grown.
    growing: usize,
    /// For each of them.
    share: usize,
    /// Up to here a share is not a large one.
    small: usize,
}

#[derive(Debug, Default)]
struct State {
    held: usize,
    waits: u64,
    shares: u64,
    /// The share that waits although it has something: a small one, and a large one.
    waiting: [Option<u64>; 2],
    /// When the log last said that somebody got nothing.
    said: Option<Instant>,
}

/// How much of a [`Budget`] is in use.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DhtBudgetStats {
    /// How many bytes all shares have together.
    pub held: usize,
    /// How often somebody found no room and had to wait for it.
    pub waits: u64,
}

impl Budget {
    pub(crate) fn new(limit: usize) -> Self {
        Self::with_limits(Limits {
            all: limit,
            growing: limit / 2,
            share: limit / 4,
            small: limit / 128,
        })
    }

    fn with_limits(limits: Limits) -> Self {
        Self(Arc::new(Inner {
            limits,
            state: Mutex::default(),
            freed: Notify::new(),
        }))
    }

    /// An empty share.
    pub(crate) fn share(&self) -> Share {
        let mut state = self.0.lock();
        state.shares += 1;
        Share {
            budget: Arc::clone(&self.0),
            id: state.shares,
            held: 0,
        }
    }

    pub(crate) fn stats(&self) -> DhtBudgetStats {
        let state = self.0.lock();
        DhtBudgetStats {
            held: state.held,
            waits: state.waits,
        }
    }

    /// Whether a quarter is taken. The large shares can have twice as much together, so there is still time to
    /// give something back before anybody has to wait.
    pub(crate) fn is_filling(&self) -> bool {
        self.stats().held >= self.0.limits.all / 4
    }
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Says that somebody got nothing, but not each time. How often it happens is in the metrics.
    fn say_that_it_is_full(&self) {
        let mut state = self.lock();
        if state.is_worth_a_line(Instant::now()) {
            let held = state.held;
            drop(state);
            tracing::warn!(
                held,
                limit = self.limits.all,
                "there is no memory left for the metadata that a peer sends"
            );
        }
    }
}

/// What we hold of one sender. It goes back when this is dropped.
#[derive(Debug)]
pub(crate) struct Share {
    budget: Arc<Inner>,
    id: u64,
    held: usize,
}

impl Share {
    /// Makes the share this large. If that is more than before and there is no room, it waits, but no longer
    /// than `until`. After an error the share is as it was, and whoever has it should drop it.
    pub(crate) async fn resize(&mut self, size: usize, until: Instant) -> Result<(), BudgetError> {
        let resized = self.resize_or_wait(size, until).await;
        if resized == Err(BudgetError::NoRoom) {
            self.budget.say_that_it_is_full();
        }
        resized
    }

    async fn resize_or_wait(&mut self, size: usize, until: Instant) -> Result<(), BudgetError> {
        let budget = Arc::clone(&self.budget);
        // It stops waiting in any case, also if whoever asked has gone away.
        let _waits = StopWaiting {
            budget: &budget,
            id: self.id,
        };
        let mut has_waited = false;
        while let Some(freed) = self.take(&budget, size)? {
            if !has_waited {
                has_waited = true;
                budget.lock().waits += 1;
            }
            let heard = timeout_at(until, freed).await;
            heard.map_err(|_| BudgetError::NoRoom)?;
        }
        Ok(())
    }

    /// Makes the share this large if there is room. If there is none and this share can wait for it, it returns
    /// what to wait for.
    fn take<'a>(
        &mut self,
        budget: &'a Inner,
        size: usize,
    ) -> Result<Option<Notified<'a>>, BudgetError> {
        let mut state = budget.lock();
        if !state.take(&budget.limits, self.id, self.held, size)? {
            // Nobody can give anything back without the lock, so this hears of all that is given back later.
            return Ok(Some(budget.freed.notified()));
        }
        drop(state);
        let gives_back = size < self.held;
        self.held = size;
        if gives_back {
            budget.freed.notify_waiters();
        }
        Ok(None)
    }
}

impl State {
    /// Decides whether the share `id`, which has `has` bytes, gets `size` instead. See [`Share::take`].
    fn take(
        &mut self,
        limits: &Limits,
        id: u64,
        has: usize,
        size: usize,
    ) -> Result<bool, BudgetError> {
        if size > limits.share {
            return Err(BudgetError::NeverFits);
        }
        let (limit, kind) = if size > limits.small {
            (limits.growing, 1)
        } else {
            (limits.all, 0)
        };
        let held = self.held - has + size;
        if size <= has || held <= limit {
            self.forget(id);
            self.held = held;
            return Ok(true);
        }
        if has > 0 {
            if self.waiting[kind].is_some_and(|other| other != id) {
                return Err(BudgetError::NoRoom);
            }
            self.waiting[kind] = Some(id);
        }
        Ok(false)
    }

    /// One line a minute.
    fn is_worth_a_line(&mut self, now: Instant) -> bool {
        let is_worth_it = self
            .said
            .is_none_or(|said| now.duration_since(said) >= Duration::from_secs(60));
        if is_worth_it {
            self.said = Some(now);
        }
        is_worth_it
    }

    /// Lets another share wait in place of this one, if it does.
    fn forget(&mut self, id: u64) {
        for waiting in &mut self.waiting {
            if *waiting == Some(id) {
                *waiting = None;
            }
        }
    }
}

struct StopWaiting<'a> {
    budget: &'a Inner,
    id: u64,
}

impl Drop for StopWaiting<'_> {
    fn drop(&mut self) {
        self.budget.lock().forget(self.id);
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        // Nothing is always there.
        let _ = self.take(&Arc::clone(&self.budget), 0);
    }
}

/// An info that a peer has sent, with its share of the memory. That goes back when this is dropped.
#[derive(Debug)]
pub struct DhtHeldInfo {
    info: ParsedInfo,
    _share: Option<Share>,
}

impl DhtHeldInfo {
    pub(crate) const fn new(info: ParsedInfo, share: Share) -> Self {
        Self {
            info,
            _share: Some(share),
        }
    }
}

/// For an info that did not come from a peer. It counts for nothing.
impl From<ParsedInfo> for DhtHeldInfo {
    fn from(info: ParsedInfo) -> Self {
        Self { info, _share: None }
    }
}

impl Deref for DhtHeldInfo {
    type Target = ParsedInfo;

    fn deref(&self) -> &Self::Target {
        &self.info
    }
}

/// Two are the same if their infos are.
impl PartialEq for DhtHeldInfo {
    fn eq(&self, other: &Self) -> bool {
        self.info == other.info
    }
}

impl Eq for DhtHeldInfo {}

#[cfg(test)]
mod drive;

#[cfg(test)]
mod tests {
    use futures::FutureExt as _;

    use super::*;

    const LIMIT: usize = 1024;

    fn later(seconds: u64) -> Instant {
        Instant::now() + Duration::from_secs(seconds)
    }

    #[test]
    fn it_says_once_a_minute_that_it_is_full() {
        let (mut state, start) = (State::default(), Instant::now());
        let says = [0, 1, 59, 60, 61, 119, 120, 1_000, 1_059, 1_060].map(|second| {
            let now = start + Duration::from_secs(second);
            state.is_worth_a_line(now).then_some(second)
        });
        let said: Vec<_> = says.into_iter().flatten().collect();
        assert_eq!(said, [0, 60, 120, 1_000, 1_060]);
    }

    /// A share with this much, which has to be there at once.
    fn taken(budget: &Budget, size: usize) -> Share {
        let mut share = budget.share();
        let grown = share.resize(size, later(1)).now_or_never();
        assert_eq!(grown, Some(Ok(())));
        share
    }

    /// Several shares, none of them a large one, that have this much together.
    fn small_ones(budget: &Budget, size: usize) -> Vec<Share> {
        let small = LIMIT / 128;
        assert_eq!(size % small, 0);
        (0..size / small).map(|_| taken(budget, small)).collect()
    }

    async fn settle() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn a_share_gives_back_what_it_has() {
        let budget = Budget::new(LIMIT);
        let mut share = taken(&budget, 200);
        let other = taken(&budget, 50);
        assert_eq!(budget.stats().held, 250);
        assert_eq!(share.resize(20, later(1)).await, Ok(()));
        assert_eq!(budget.stats().held, 70);
        drop(share);
        assert_eq!(budget.stats().held, 50);
        drop(other);
        assert_eq!(budget.stats(), DhtBudgetStats::default());
    }

    #[tokio::test]
    async fn one_share_gets_a_quarter_at_most() {
        let budget = Budget::new(LIMIT);
        let mut share = taken(&budget, LIMIT / 4);
        let more = share.resize(LIMIT / 4 + 1, later(1)).now_or_never();
        assert_eq!(more, Some(Err(BudgetError::NeverFits)));
        assert_eq!(budget.stats().held, LIMIT / 4);
    }

    #[tokio::test]
    async fn large_ones_leave_half_of_it_to_the_small_ones() {
        let budget = Budget::new(LIMIT);
        let _large = [taken(&budget, LIMIT / 4), taken(&budget, LIMIT / 4)];
        let mut another = budget.share();
        assert_eq!(another.resize(9, later(1)).now_or_never(), None);
        let _small = small_ones(&budget, LIMIT / 2);
        assert_eq!(budget.stats().held, LIMIT);
        assert_eq!(another.resize(1, later(1)).now_or_never(), None);
    }

    #[test]
    fn it_fills_up_from_a_quarter_on() {
        let budget = Budget::new(LIMIT);
        let mut shares = small_ones(&budget, LIMIT / 4 - 8);
        assert!(!budget.is_filling());
        shares.push(taken(&budget, 8));
        assert!(budget.is_filling());
    }

    #[tokio::test(start_paused = true)]
    async fn a_share_waits_until_there_is_room_or_its_time_is_up() {
        let budget = Budget::new(LIMIT);
        let mut small = small_ones(&budget, LIMIT);
        let mut share = budget.share();
        let began = Instant::now();
        assert_eq!(share.resize(8, later(5)).await, Err(BudgetError::NoRoom));
        assert_eq!(began.elapsed(), Duration::from_secs(5));

        let waits = tokio::spawn(async move {
            let grown = share.resize(8, later(5)).await;
            (share, grown)
        });
        settle().await;
        assert!(!waits.is_finished());
        small.pop();
        let (share, grown) = waits.await.unwrap();
        assert_eq!(grown, Ok(()));
        assert_eq!(budget.stats().held, LIMIT);
        // Each wait counts once, however often it was woken up.
        assert_eq!(budget.stats().waits, 2);
        drop(share);
    }

    #[tokio::test(start_paused = true)]
    async fn one_small_and_one_large_share_wait_with_what_they_have() {
        let budget = Budget::new(LIMIT);
        let mut large = [taken(&budget, 16), taken(&budget, 16)];
        let mut small = [taken(&budget, 4), taken(&budget, 4)];
        let mut empty = budget.share();
        let rest = small_ones(&budget, LIMIT - 40);
        let busy = Some(Err(BudgetError::NoRoom));

        let [first_large, second_large] = &mut large;
        let [first_small, second_small] = &mut small;
        {
            let mut large_waits = Box::pin(first_large.resize(17, later(9)));
            let mut small_waits = Box::pin(first_small.resize(5, later(9)));
            assert_eq!((&mut large_waits).now_or_never(), None);
            assert_eq!((&mut small_waits).now_or_never(), None);
            assert_eq!(second_large.resize(17, later(9)).now_or_never(), busy);
            assert_eq!(second_small.resize(5, later(9)).now_or_never(), busy);
            // One that has nothing keeps nobody from anything.
            assert_eq!(empty.resize(1, later(9)).now_or_never(), None);
        }
        // They went away, so others can wait now.
        assert_eq!(second_large.resize(17, later(9)).now_or_never(), None);
        assert_eq!(second_small.resize(5, later(9)).now_or_never(), None);
        assert_eq!(budget.stats().held, LIMIT);
        drop(rest);
        assert_eq!(
            second_large.resize(17, later(9)).now_or_never(),
            Some(Ok(()))
        );
    }
}
