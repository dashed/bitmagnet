//! How often we answer an address, how often we answer in all, and how often we ask an address.
//!
//! Only full buckets may be dropped. We check for them when taking a token, at intervals of
//! at least one refill time for the whole burst. A retained bucket's last reservation is then
//! younger than the longest wait plus twice that refill time. For incoming queries this is
//! 20 seconds. The global limit therefore bounds the number of these buckets at 1,019.
//!
//! What a bucket gives out is decided in `rate`, without a clock and without a lock.

use std::collections::HashMap;
use std::future::{pending, ready, Future};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::{sleep_until, Instant};

#[cfg(test)]
mod drive;
mod rate;

use rate::{both, Bucket, Nanos, Rate, Token};

const INBOUND_PER_ADDRESS: Rate = Rate::new(Duration::from_secs(1), 10);
const INBOUND_TOTAL: Rate = Rate::new(Duration::from_millis(20), 20);
const OUTBOUND_PER_ADDRESS: Rate = Rate::new(Duration::from_secs(1), 4);
/// One sample has up to twenty hashes, and we ask the same node for the peers of each. So the last
/// of them has to wait for about as many seconds.
const OUTBOUND_LONGEST_WAIT: Duration = Duration::from_secs(20);

/// Whom we answer: ten queries at once and one a second from an address, twenty at once and fifty
/// a second in all.
///
/// Ports and IPv6 flow information are not part of an address, the IPv6 scope is. A query that is
/// refused uses nothing.
#[derive(Clone)]
pub struct DhtInboundRateLimiter(Arc<Mutex<Inbound>>);

struct Inbound {
    per_address: Buckets,
    /// The bucket for all of them.
    total: Bucket,
}

/// Which limit has refused a query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DhtInboundRateLimitDenial {
    /// That of the address that has asked.
    PerIp,
    /// That for all addresses together.
    Global,
}

impl DhtInboundRateLimiter {
    /// The limits of a DHT node, with nothing used.
    #[must_use]
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Inbound {
            per_address: Buckets::new(INBOUND_PER_ADDRESS),
            total: Bucket::default(),
        })))
    }

    /// Whether [`Self::admit`] admits it.
    pub fn allow(&self, addr: SocketAddr) -> bool {
        self.admit(addr).is_ok()
    }

    /// Admits one query now, or says which limit refuses it.
    pub fn admit(&self, addr: SocketAddr) -> Result<(), DhtInboundRateLimitDenial> {
        let mut limits = lock(&self.0);
        let now = limits.per_address.now();
        let own = limits.per_address.next(addr, now);
        let total = INBOUND_TOTAL.next(Some(limits.total), now);
        both(own, total, now)?;
        limits.per_address.take(addr, own, now);
        limits.total = total.left;
        Ok(())
    }
}

impl Default for DhtInboundRateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

/// By default each address gets four turns at once, then one a second.
///
/// The limiter assigns turns in reservation order. It refuses a request immediately if
/// the turn would exceed the maximum wait. Callers may resume after their turns and in
/// a different order.
#[derive(Clone)]
pub struct DhtOutboundRateLimiter {
    buckets: Arc<Mutex<Buckets>>,
    longest_wait: Duration,
    counts: Arc<Counts>,
}

#[derive(Default)]
struct Counts {
    waiting: AtomicU64,
    refused: AtomicU64,
}

/// Too many wait already for their turn to ask this address. That says nothing about the node
/// there, because it was not asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("too many wait for their turn to ask the same address")]
pub struct DhtAddressBusy;

/// A caller-controlled outbound DHT wait did not produce an admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DhtRateLimitWaitError {
    /// The caller's cancellation future completed before admission.
    #[error("DHT rate-limit wait cancelled")]
    Cancelled,
    /// The next admission would occur after the caller's deadline, or later than the limiter
    /// lets anybody wait.
    #[error("DHT rate-limit reservation would exceed deadline")]
    WouldExceedDeadline,
}

/// Invalid configurable refill interval for an outbound keyed limiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DhtOutboundRateLimiterConfigError {
    /// A zero interval cannot define a finite token rate.
    #[error("outbound keyed rate-limit interval must be nonzero")]
    ZeroInterval,
    /// This seam accepts only policies at least as fast as the DHT default.
    #[error("outbound keyed rate-limit interval {interval:?} exceeds the DHT default {maximum:?}")]
    IntervalExceedsDhtDefault {
        interval: Duration,
        maximum: Duration,
    },
}

/// One granted turn from [`DhtOutboundRateLimiter`], bound to the admitted remote address.
///
/// Only [`DhtOutboundRateLimiter`] can construct this witness, and it does not implement `Clone`
/// or `Copy`, so each granted turn authorizes at most one outbound query to that address.
#[must_use = "the outbound rate limiter has counted a turn for this address"]
pub(crate) struct DhtOutboundTurn {
    addr: SocketAddr,
}

impl DhtOutboundTurn {
    pub(crate) const fn addr(&self) -> SocketAddr {
        self.addr
    }
}

impl DhtOutboundRateLimiter {
    /// The limits of a DHT node, with nothing used.
    #[must_use]
    pub fn new() -> Self {
        Self::with_rate(OUTBOUND_PER_ADDRESS, OUTBOUND_LONGEST_WAIT)
    }

    /// The same with another interval and another longest wait, for protocols that may ask an
    /// address more often.
    pub fn try_with_interval(
        interval: Duration,
        longest_wait: Duration,
    ) -> Result<Self, DhtOutboundRateLimiterConfigError> {
        let maximum = OUTBOUND_PER_ADDRESS.interval();
        if interval.is_zero() {
            return Err(DhtOutboundRateLimiterConfigError::ZeroInterval);
        }
        if interval > maximum {
            return Err(
                DhtOutboundRateLimiterConfigError::IntervalExceedsDhtDefault { interval, maximum },
            );
        }
        let rate = OUTBOUND_PER_ADDRESS.with_interval(interval);
        Ok(Self::with_rate(rate, longest_wait))
    }

    fn with_rate(rate: Rate, longest_wait: Duration) -> Self {
        Self {
            buckets: Arc::new(Mutex::new(Buckets::new(rate))),
            longest_wait,
            counts: Arc::default(),
        }
    }

    /// How many wait for their turn now.
    #[must_use]
    pub(crate) fn waiting(&self) -> u64 {
        self.counts.waiting.load(Ordering::Relaxed)
    }

    /// How many were refused, because their turn would have come too late.
    #[must_use]
    pub(crate) fn refused(&self) -> u64 {
        self.counts.refused.load(Ordering::Relaxed)
    }

    /// Waits for a turn to ask `addr`. A refusal is immediate and uses nothing. Dropping a
    /// pending wait gives its place back only if it is still the latest for this address.
    pub async fn wait(&self, addr: SocketAddr) -> Result<(), DhtAddressBusy> {
        let _turn = self.wait_turn(addr).await?;
        Ok(())
    }

    /// Waits for a turn to ask `addr` and returns a one-shot witness that the limiter granted it.
    pub(crate) async fn wait_turn(
        &self,
        addr: SocketAddr,
    ) -> Result<DhtOutboundTurn, DhtAddressBusy> {
        let turn = self.wait_turn_with(addr, None, pending()).await;
        turn.map_err(|error| match error {
            DhtRateLimitWaitError::WouldExceedDeadline => DhtAddressBusy,
            DhtRateLimitWaitError::Cancelled => unreachable!("nobody cancels this wait"),
        })
    }

    /// Waits as [`Self::wait`] does, but refuses a turn after `deadline`.
    pub async fn wait_until(
        &self,
        addr: SocketAddr,
        deadline: Instant,
    ) -> Result<(), DhtRateLimitWaitError> {
        self.wait_with(addr, Some(deadline), pending()).await
    }

    /// Waits as [`Self::wait_until`] does, or until `cancellation` is ready, which goes first if
    /// both are.
    ///
    /// As with [`Self::wait`], only the latest reservation can go back. Later turns keep
    /// their assigned times if an earlier wait is cancelled.
    pub async fn wait_with<F>(
        &self,
        addr: SocketAddr,
        deadline: Option<Instant>,
        cancellation: F,
    ) -> Result<(), DhtRateLimitWaitError>
    where
        F: Future<Output = ()>,
    {
        let _turn = self.wait_turn_with(addr, deadline, cancellation).await?;
        Ok(())
    }

    /// Waits as [`Self::wait_with`] does and returns a one-shot witness bound to `addr`.
    pub(crate) async fn wait_turn_with<F>(
        &self,
        addr: SocketAddr,
        deadline: Option<Instant>,
        cancellation: F,
    ) -> Result<DhtOutboundTurn, DhtRateLimitWaitError>
    where
        F: Future<Output = ()>,
    {
        tokio::pin!(cancellation);
        tokio::select! {
            biased;
            () = &mut cancellation => return Err(DhtRateLimitWaitError::Cancelled),
            () = ready(()) => {}
        }

        let place = self.reserve(addr, deadline)?;
        let _waits = Waits::begin(&self.counts.waiting);
        #[expect(clippy::disallowed_methods, reason = "a rate limit")]
        let its_turn = sleep_until(place.ready);
        tokio::select! {
            biased;
            () = &mut cancellation => Err(DhtRateLimitWaitError::Cancelled),
            () = its_turn => {
                place.used();
                Ok(DhtOutboundTurn { addr })
            }
        }
    }

    fn reserve(
        &self,
        addr: SocketAddr,
        deadline: Option<Instant>,
    ) -> Result<Place<'_>, DhtRateLimitWaitError> {
        let mut buckets = lock(&self.buckets);
        let now = buckets.now();
        let token = buckets.next(addr, now);
        let ready = buckets.start + Duration::from_nanos(token.ready);
        let too_long = Duration::from_nanos(token.ready - now) > self.longest_wait;
        if too_long || deadline.is_some_and(|deadline| ready > deadline) {
            self.counts.refused.fetch_add(1, Ordering::Relaxed);
            return Err(DhtRateLimitWaitError::WouldExceedDeadline);
        }
        buckets.take(addr, token, now);
        Ok(Place {
            buckets: &self.buckets,
            addr,
            token,
            ready,
        })
    }
}

impl Default for DhtOutboundRateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

/// Somebody waits for as long as there is this.
struct Waits<'a>(&'a AtomicU64);

impl<'a> Waits<'a> {
    fn begin(waiting: &'a AtomicU64) -> Self {
        waiting.fetch_add(1, Ordering::Relaxed);
        Self(waiting)
    }
}

impl Drop for Waits<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A token that is taken but not used yet.
struct Place<'a> {
    buckets: &'a Mutex<Buckets>,
    addr: SocketAddr,
    token: Token,
    ready: Instant,
}

impl Place<'_> {
    #[expect(
        clippy::mem_forget,
        reason = "dropping it gives the token back, and it holds nothing else"
    )]
    fn used(self) {
        std::mem::forget(self);
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        lock(self.buckets).give_back(self.addr, self.token);
    }
}

struct Buckets {
    rate: Rate,
    /// Those that were not full when we last looked, and those that came since.
    buckets: HashMap<(IpAddr, u32), Bucket>,
    looked_at: Nanos,
    start: Instant,
}

impl Buckets {
    fn new(rate: Rate) -> Self {
        Self {
            rate,
            buckets: HashMap::new(),
            looked_at: 0,
            start: Instant::now(),
        }
    }

    /// Ask for it while you hold the lock, so that it never goes back.
    fn now(&self) -> Nanos {
        Nanos::try_from(self.start.elapsed().as_nanos()).expect("less than 584 years")
    }

    fn next(&self, addr: SocketAddr, now: Nanos) -> Token {
        self.rate.next(self.buckets.get(&key(addr)).copied(), now)
    }

    fn take(&mut self, addr: SocketAddr, token: Token, now: Nanos) {
        if self.rate.looks_again(self.looked_at, now) {
            self.buckets.retain(|_, bucket| !bucket.is_full(now));
            self.buckets.shrink_to_fit();
            self.looked_at = now;
        }
        self.buckets.insert(key(addr), token.left);
    }

    /// Only the last token that was taken can go back: the later ones already have their time.
    fn give_back(&mut self, addr: SocketAddr, token: Token) {
        if let Some(bucket) = self.buckets.get_mut(&key(addr)) {
            *bucket = self.rate.after_return(*bucket, token);
        }
    }
}

fn key(addr: SocketAddr) -> (IpAddr, u32) {
    let scope = match addr {
        SocketAddr::V4(_) => 0,
        SocketAddr::V6(addr) => addr.scope_id(),
    };
    (addr.ip(), scope)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    fn address(number: u32) -> SocketAddr {
        (Ipv4Addr::from(0x0a00_0000 + number), 6_881).into()
    }

    #[tokio::test(start_paused = true)]
    async fn full_buckets_are_dropped_and_no_others() {
        let limiter = DhtOutboundRateLimiter::new();
        for number in 0..100_000 {
            limiter.wait(address(number)).await.unwrap();
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        // One is full after a second, a thousand others take as long, and every four seconds the
        // full ones go.
        assert!(lock(&limiter.buckets).buckets.len() <= 5_000);

        let busy = address(100_000);
        tokio::time::advance(Duration::from_secs(3)).await;
        for _ in 0..4 {
            limiter.wait(busy).await.unwrap();
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        limiter.wait(busy).await.unwrap();
        assert_eq!(lock(&limiter.buckets).buckets.len(), 1);
        let soon = Instant::now() + Duration::from_millis(999);
        assert_eq!(
            limiter.wait_until(busy, soon).await,
            Err(DhtRateLimitWaitError::WouldExceedDeadline)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_rush_does_not_keep_its_memory() {
        let limiter = DhtOutboundRateLimiter::new();
        for number in 0..100_000 {
            limiter.wait(address(number)).await.unwrap();
        }
        assert!(lock(&limiter.buckets).buckets.capacity() >= 100_000);
        tokio::time::advance(Duration::from_secs(4)).await;
        limiter.wait(address(0)).await.unwrap();
        assert!(lock(&limiter.buckets).buckets.capacity() < 100);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_query_takes_no_room() {
        let limiter = DhtInboundRateLimiter::new();
        let admitted = (0..10_000).filter(|number| limiter.allow(address(*number)));
        assert_eq!(admitted.count(), 20);
        assert_eq!(lock(&limiter.0).per_address.buckets.len(), 20);
    }

    #[tokio::test(start_paused = true)]
    async fn a_crowd_never_has_more_than_1019_buckets() {
        let limiter = DhtInboundRateLimiter::new();
        let mut most = 0;
        for number in 0..20_000 {
            limiter.allow(address(number));
            most = most.max(lock(&limiter.0).per_address.buckets.len());
            tokio::time::advance(Duration::from_millis(5)).await;
        }
        // Twenty at once and fifty a second. Every ten seconds the full ones go.
        assert!((520..=1_019).contains(&most), "{most}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_deadline_that_is_over_is_too_early_for_any_token() {
        let before = Instant::now();
        tokio::time::advance(Duration::from_secs(1)).await;
        let limiter = DhtOutboundRateLimiter::new();
        for deadline in [before, Instant::now() - Duration::from_nanos(1)] {
            assert_eq!(
                limiter.wait_until(address(1), deadline).await,
                Err(DhtRateLimitWaitError::WouldExceedDeadline)
            );
        }
        assert_eq!(limiter.wait_until(address(1), Instant::now()).await, Ok(()));
        assert_eq!(lock(&limiter.buckets).buckets.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_interval_may_be_shorter_but_not_longer_or_nothing() {
        assert_eq!(
            DhtOutboundRateLimiter::try_with_interval(Duration::ZERO, Duration::ZERO).err(),
            Some(DhtOutboundRateLimiterConfigError::ZeroInterval)
        );
        let maximum = Duration::from_secs(1);
        let interval = maximum + Duration::from_nanos(1);
        assert_eq!(
            DhtOutboundRateLimiter::try_with_interval(interval, maximum).err(),
            Some(
                DhtOutboundRateLimiterConfigError::IntervalExceedsDhtDefault { interval, maximum }
            )
        );
        assert!(DhtOutboundRateLimiter::try_with_interval(maximum, maximum).is_ok());

        let half = Duration::from_millis(500);
        let limiter = DhtOutboundRateLimiter::try_with_interval(half, 2 * half).unwrap();
        let start = Instant::now();
        for _ in 0..6 {
            limiter.wait(address(1)).await.unwrap();
        }
        assert_eq!(start.elapsed(), 2 * half);
    }

    #[tokio::test(start_paused = true)]
    async fn only_so_many_wait_for_an_address() {
        let half = Duration::from_millis(500);
        let limiter = DhtOutboundRateLimiter::try_with_interval(half, 2 * half).unwrap();
        let start = Instant::now();
        let mut refused = 0;
        let mut waiting = Vec::new();
        for _ in 0..100 {
            let mut wait = Box::pin(limiter.wait(address(1)));
            match now(&mut wait).await {
                None => waiting.push(wait),
                Some(answer) => refused += usize::from(answer == Err(DhtAddressBusy)),
            }
        }
        assert_eq!((refused, waiting.len()), (94, 2));
        assert_eq!((limiter.refused(), limiter.waiting()), (94, 2));
        assert_eq!(start.elapsed(), Duration::ZERO);
        // The others are not affected, and once it is less busy, neither is this one.
        assert_eq!(limiter.wait(address(2)).await, Ok(()));
        for wait in waiting {
            assert_eq!(wait.await, Ok(()));
        }
        assert_eq!(start.elapsed(), 2 * half);
        assert_eq!(limiter.wait(address(1)).await, Ok(()));
        assert_eq!((limiter.refused(), limiter.waiting()), (94, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn who_gives_up_does_not_wait_any_more_and_was_not_refused() {
        let limiter = DhtOutboundRateLimiter::new();
        for _ in 0..4 {
            limiter.wait(address(1)).await.unwrap();
        }
        let mut wait = Box::pin(limiter.wait(address(1)));
        assert_eq!(now(&mut wait).await, None);
        assert_eq!(limiter.clone().waiting(), 1);
        drop(wait);
        assert_eq!((limiter.waiting(), limiter.refused()), (0, 0));
        // This one is refused because of its own deadline.
        let too_soon = limiter.wait_until(address(1), Instant::now()).await;
        assert_eq!(too_soon, Err(DhtRateLimitWaitError::WouldExceedDeadline));
        assert_eq!((limiter.waiting(), limiter.refused()), (0, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn who_would_wait_longer_than_anybody_may_is_refused_at_once() {
        let limiter = DhtOutboundRateLimiter::new();
        let started = Instant::now();
        let mut waits = tokio::task::JoinSet::new();
        for number in 0..30 {
            let limiter = limiter.clone();
            waits.spawn(async move {
                let turn = limiter.wait(address(1)).await;
                (number, turn, started.elapsed().as_secs())
            });
        }
        let mut turns = waits.join_all().await;
        turns.sort_unstable_by_key(|(number, ..)| *number);
        for (number, turn, waited) in turns {
            let expected = match number {
                0..4 => (Ok(()), 0),
                4..24 => (Ok(()), number - 3),
                _ => (Err(DhtAddressBusy), 0),
            };
            assert_eq!((turn, waited), expected, "wait {number}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_turn_costs_nobody_a_turn() {
        let limiter = DhtOutboundRateLimiter::new();
        let started = Instant::now();
        let mut waits = tokio::task::JoinSet::new();
        for _ in 0..24 {
            let limiter = limiter.clone();
            waits.spawn(async move { limiter.wait(address(1)).await });
        }
        tokio::task::yield_now().await;
        for _ in 0..100 {
            assert_eq!(limiter.wait(address(1)).await, Err(DhtAddressBusy));
        }
        assert_eq!(limiter.wait(address(2)).await, Ok(()));
        let almost = Duration::from_millis(999);
        tokio::time::advance(almost).await;
        assert_eq!(limiter.wait(address(1)).await, Err(DhtAddressBusy));
        tokio::time::advance(Duration::from_secs(1) - almost).await;
        assert_eq!(limiter.wait(address(1)).await, Ok(()));
        assert_eq!(started.elapsed(), Duration::from_secs(21));
        assert!(waits.join_all().await.iter().all(Result::is_ok));
    }

    #[tokio::test(start_paused = true)]
    async fn a_later_deadline_does_not_make_the_longest_wait_longer() {
        let second = Duration::from_secs(1);
        let limiter = DhtOutboundRateLimiter::try_with_interval(second, second).unwrap();
        for _ in 0..4 {
            limiter.wait(address(1)).await.unwrap();
        }
        let next = tokio::spawn({
            let limiter = limiter.clone();
            async move { limiter.wait(address(1)).await }
        });
        tokio::task::yield_now().await;
        let much_later = Instant::now() + 60 * second;
        assert_eq!(
            limiter.wait_until(address(1), much_later).await,
            Err(DhtRateLimitWaitError::WouldExceedDeadline)
        );
        assert_eq!(next.await.unwrap(), Ok(()));
    }

    /// Only the last place in the line can go back, because the later ones have their time already.
    /// So if the first of two gives up before the second, its token is lost. That allows less than
    /// the rate, and never more.
    #[tokio::test(start_paused = true)]
    async fn a_place_goes_back_only_from_the_end_of_the_line() {
        for (last_goes_first, next_turn) in [(true, 1), (false, 2)] {
            let limiter = DhtOutboundRateLimiter::new();
            for _ in 0..4 {
                limiter.wait(address(1)).await.unwrap();
            }
            let start = Instant::now();
            let mut first = Box::pin(limiter.wait(address(1)));
            let mut last = Box::pin(limiter.wait(address(1)));
            assert_eq!(now(&mut first).await, None);
            assert_eq!(now(&mut last).await, None);
            if last_goes_first {
                drop(last);
                drop(first);
            } else {
                drop(first);
                drop(last);
            }
            limiter.wait(address(1)).await.unwrap();
            assert_eq!(start.elapsed(), Duration::from_secs(next_turn));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_at_the_first_turn_leaves_the_second_and_its_waiter() {
        let limits = DhtOutboundRateLimiter::new();
        let other = limits.clone();
        let second = Duration::from_secs(1);
        let start = Instant::now();
        for _ in 0..4 {
            limits.wait(address(1)).await.unwrap();
        }

        let cancel = tokio::time::sleep_until(start + second);
        let mut first = Box::pin(limits.wait_with(address(1), None, cancel));
        let mut second_wait = Box::pin(other.wait_until(address(1), start + 2 * second));
        assert_eq!(now(&mut first).await, None);
        assert_eq!(now(&mut second_wait).await, None);
        assert_eq!(other.waiting(), 2);

        tokio::time::advance(second).await;
        assert_eq!(first.await, Err(DhtRateLimitWaitError::Cancelled));
        assert_eq!(now(&mut second_wait).await, None);
        assert_eq!((limits.waiting(), limits.refused()), (1, 0));
        assert_eq!(
            limits.wait_until(address(1), start + 2 * second).await,
            Err(DhtRateLimitWaitError::WouldExceedDeadline)
        );
        other.wait(address(2)).await.unwrap();
        assert_eq!(start.elapsed(), second);

        second_wait.await.unwrap();
        assert_eq!(start.elapsed(), 2 * second);
        assert_eq!((other.waiting(), other.refused()), (0, 1));
        limits.wait(address(1)).await.unwrap();
        assert_eq!(start.elapsed(), 3 * second);
    }

    /// What it says now, if it does.
    async fn now<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
        tokio::select! {
            biased;
            output = future => Some(output),
            () = ready(()) => None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_needs_no_send_bound_on_its_cancellation() {
        let limiter = DhtOutboundRateLimiter::new();
        let here = std::rc::Rc::new(());
        let cancellation = async move {
            let _here = here;
            pending::<()>().await;
        };
        let wait = limiter.wait_with(address(1), None, cancellation);
        assert_eq!(wait.await, Ok(()));
    }
}
