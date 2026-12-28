//! Kani checks individual bucket steps. Unless stated otherwise, input times are at most 2^62 ns,
//! intervals are positive and at most one second, and the refill time ranges from one interval to a minute.
//!
//! The expected values are those of a bucket of tokens in words: so many at once, one more for each
//! interval, and never more than so many in it. Tokens are counted as time here, one interval for each.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use super::super::{INBOUND_PER_ADDRESS, INBOUND_TOTAL, OUTBOUND_PER_ADDRESS};
use super::*;

/// About 146 years in nanoseconds, leaving room for intermediate sums in `u64`.
const LONG: Nanos = 1 << 62;
const SECOND: Nanos = 1_000_000_000;

fn any_time() -> Nanos {
    kani::any_where(|&time| time <= LONG)
}

fn any_bucket() -> Option<Bucket> {
    kani::any::<bool>().then(|| Bucket { full: any_time() })
}

fn any_interval() -> Nanos {
    Nanos::from(kani::any_where(|&interval: &u32| {
        0 < interval && Nanos::from(interval) <= SECOND
    }))
}

/// How long an empty bucket takes to fill, in most of these proofs: any time from an interval to a minute. So
/// they hold for each burst that fills in a minute. The multiplication of the two would cost Kani minutes.
static TIME_TO_FILL: AtomicU64 = AtomicU64::new(0);

fn any_rate() -> Rate {
    let interval = any_interval();
    let time = kani::any_where(|&time| interval <= time && time <= 60 * SECOND);
    TIME_TO_FILL.store(time, Relaxed);
    Rate {
        interval,
        burst: kani::any(),
    }
}

/// Written again for the numbers of the program, where the code multiplies by itself.
fn fills_in(rate: Rate) -> Nanos {
    rate.interval * Nanos::from(rate.burst)
}

/// Stands for `Rate::time_to_fill`.
fn any_time_to_fill(_: Rate) -> Nanos {
    TIME_TO_FILL.load(Relaxed)
}

/// One step from any state. `given` counts the tokens that could be used since any point in time, and what
/// the bucket says is at least as much. That is still so after the next token, after a drop of the bucket
/// before it, and after the token has come back. The bound extends by induction while each step's
/// input times, initial full time and `given` stay in range. It counts tokens by their assigned turns,
/// even if the caller resumes later.
#[kani::proof]
#[kani::stub(Rate::time_to_fill, any_time_to_fill)]
fn nobody_gets_more_than_the_burst_and_one_for_each_interval() {
    let rate = any_rate();
    let (since, given, before) = (any_time(), any_time(), any_time());
    let full_at = |bucket: Option<Bucket>, now: Nanos| bucket.map_or(now, |b| b.full.max(now));
    let mut bucket = any_bucket();
    kani::assume(given == 0 || since + given <= full_at(bucket, before));

    let now = kani::any_where(|&now| before <= now && now <= LONG);
    let is_dropped = bucket.is_some_and(|bucket| bucket.is_full(now)) && kani::any();
    if is_dropped {
        bucket = None;
    }
    let token = rate.next(bucket, now);
    kani::assume(since <= token.ready);
    let given = given + rate.interval;

    assert!(
        since + given <= full_at(Some(token.left), now),
        "the bucket says at least as much"
    );
    assert!(
        given <= token.ready - since + any_time_to_fill(rate),
        "no more than the burst and one for each interval"
    );
    let back = rate.after_return(token.left, token);
    assert!(
        given == rate.interval || since + (given - rate.interval) <= full_at(Some(back), now),
        "also after it has come back"
    );
    kani::cover!(
        given == any_time_to_fill(rate) && token.ready == since && now == since,
        "the last of a burst"
    );
    kani::cover!(
        given > any_time_to_fill(rate) && token.ready == now,
        "one that has come back since"
    );
    kani::cover!(is_dropped && given > rate.interval, "after a drop");
    kani::cover!(token.ready > now, "one to wait for");
}

/// The other direction: a token has to wait only if the burst is used up, and for no longer than it takes
/// until there is one again.
#[kani::proof]
#[kani::stub(Rate::time_to_fill, any_time_to_fill)]
fn a_token_is_ready_as_soon_as_the_burst_allows() {
    let rate = any_rate();
    let (bucket, now) = (any_bucket(), any_time());

    let token = rate.next(bucket, now);

    let full = bucket.map_or(now, |bucket| bucket.full.max(now));
    let in_use = full - now;
    assert!(token.ready >= now, "never before now");
    assert!(
        (token.ready == now) == (in_use + rate.interval <= any_time_to_fill(rate)),
        "at once if there is one"
    );
    if token.ready > now {
        assert!(
            full - token.ready + rate.interval == any_time_to_fill(rate),
            "or as soon as there is one"
        );
    }
    assert!(token.left.full == full + rate.interval, "one is taken");
    kani::cover!(token.ready == now && in_use > 0, "at once");
    kani::cover!(token.ready > now, "later");
}

/// Whatever was used before, with the numbers of the program. A step for any token of a burst: it leaves the
/// bucket as the next one finds it. For any other interval it follows by hand from the proof before this one:
/// each token that is taken adds one interval to what is in use, so there is room for a whole burst.
#[kani::proof]
fn an_address_that_asks_has_its_whole_burst_after_a_pause() {
    has_its_whole_burst_after_a_pause(INBOUND_PER_ADDRESS);
}

#[kani::proof]
fn all_that_ask_have_their_whole_burst_after_a_pause() {
    has_its_whole_burst_after_a_pause(INBOUND_TOTAL);
}

#[kani::proof]
fn an_address_that_we_ask_has_its_whole_burst_after_a_pause() {
    has_its_whole_burst_after_a_pause(OUTBOUND_PER_ADDRESS);
}

fn has_its_whole_burst_after_a_pause(rate: Rate) {
    let now = any_time();
    let after = |used: u32| now + rate.interval * Nanos::from(used);

    let bucket = any_bucket().filter(|bucket| bucket.is_full(now));
    let first = rate.next(bucket, now);
    assert!(first.ready == now, "the first of them at once");
    assert!(first.left.full == after(1), "one is taken");
    let used = kani::any_where(|used| (1..rate.burst).contains(used));
    let token = rate.next(Some(Bucket { full: after(used) }), now);
    assert!(token.ready == now, "each of them at once");
    assert!(token.left.full == after(used + 1), "one more is taken");

    let used_up = Bucket {
        full: after(rate.burst),
    };
    assert!(
        rate.next(Some(used_up), now).ready == now + rate.interval,
        "and the next after an interval"
    );
    assert!(
        used_up.is_full(now + fills_in(rate)),
        "it is full again after that long"
    );
    assert!(!used_up.is_full(now + fills_in(rate) - 1), "and not before");
    kani::cover!(
        bucket.is_some_and(|bucket| bucket.full == now),
        "one that is just full"
    );
    kani::cover!(used == rate.burst - 1, "the last one of a burst");
}

/// So dropping it changes nothing, at any later time. Dropping any other one would.
#[kani::proof]
#[kani::stub(Rate::time_to_fill, any_time_to_fill)]
fn a_bucket_is_as_good_as_none_exactly_if_it_is_full() {
    let rate = any_rate();
    let now = any_time();
    let bucket = Bucket { full: any_time() };
    let later = kani::any_where(|&later| now <= later && later <= LONG);

    if bucket.is_full(now) {
        assert!(
            rate.next(Some(bucket), later) == rate.next(None, later),
            "a full one says nothing"
        );
    } else {
        assert!(
            rate.next(Some(bucket), now) != rate.next(None, now),
            "any other does"
        );
    }
    kani::cover!(bucket.full == now, "just full");
    kani::cover!(!bucket.is_full(now), "not full");
}

/// How long nobody has to come for a bucket to be as good as none.
#[kani::proof]
#[kani::stub(Rate::time_to_fill, any_time_to_fill)]
fn a_bucket_is_full_as_long_after_its_last_token_as_it_takes_to_fill_one() {
    let rate = any_rate();
    let token = rate.next(any_bucket(), any_time());
    assert!(
        token.left.is_full(token.ready + any_time_to_fill(rate)),
        "it is full by then"
    );
    kani::cover!(
        !token.left.is_full(token.ready + any_time_to_fill(rate) - 1),
        "but not before"
    );
}

/// A look drops the full ones. `taken` is when the last token of this one was taken, and by the proof before
/// this one the bucket is full after the wait for it and the time to fill.
#[kani::proof]
#[kani::stub(Rate::time_to_fill, any_time_to_fill)]
fn a_bucket_is_kept_less_than_the_longest_wait_and_twice_the_time_to_fill() {
    let rate = any_rate();
    let (taken, longest_wait) = (any_time(), any_time());
    let bucket = Bucket {
        full: kani::any_where(|&full| full <= taken + longest_wait + any_time_to_fill(rate)),
    };

    let now = kani::any_where(|&now| taken <= now && now <= 2 * LONG);
    let mut looked_at = kani::any_where(|&looked_at| looked_at <= now);
    if rate.looks_again(looked_at, now) {
        looked_at = now;
    }
    let is_kept = looked_at <= taken || !bucket.is_full(looked_at);

    let limit = longest_wait + 2 * any_time_to_fill(rate);
    assert!(!is_kept || now - taken < limit, "it is gone by then");
    kani::cover!(
        is_kept && longest_wait == 0 && now - taken == limit - 2,
        "but not before"
    );
    kani::cover!(is_kept && looked_at == now, "kept by a look");
    kani::cover!(!is_kept, "dropped by a look");
}

/// What this and the first proof say about the queries that we answer: each bucket belongs to one that was
/// admitted less than twice the time to fill ago, and the bucket for all of them has not given out more.
#[kani::proof]
fn there_are_never_more_than_1019_buckets_for_those_we_answer() {
    let (own, total) = (INBOUND_PER_ADDRESS, INBOUND_TOTAL);
    let (now, given) = (any_time(), any_time());
    let since = kani::any_where(|&since: &Nanos| since <= now && now - since < 2 * fills_in(own));
    let buckets = kani::any_where(|&buckets: &Nanos| buckets <= 10_000);
    kani::assume(buckets * total.interval == given);

    kani::assume(given <= now - since + fills_in(total));

    assert!(buckets <= 1_019, "never more");
    kani::cover!(buckets == 1_019, "the sum allows as many as that");
}

/// At any later time.
#[kani::proof]
#[kani::stub(Rate::time_to_fill, any_time_to_fill)]
fn a_token_that_comes_back_leaves_no_trace_unless_a_later_one_is_out() {
    let rate = any_rate();
    let now = any_time();
    let bucket = any_bucket();
    let token = rate.next(bucket, now);
    let later = kani::any_where(|&later| now <= later && later <= LONG);

    let back = rate.after_return(token.left, token);
    assert!(
        rate.next(Some(back), later) == rate.next(bucket, later),
        "as if it had never been taken"
    );

    let other = rate.next(Some(token.left), later);
    assert!(
        rate.after_return(other.left, token) == other.left,
        "the later one keeps its time"
    );
    kani::cover!(token.ready > now, "one that was waited for");
    kani::cover!(back.is_full(now), "the first one");
}

/// A query that is refused gets no token to take, whichever of the two has none.
#[kani::proof]
fn a_query_is_admitted_exactly_if_both_buckets_have_a_token() {
    let now = any_time();
    let any_token = || Token {
        ready: kani::any_where(|&ready| now <= ready && ready <= LONG),
        left: Bucket { full: any_time() },
    };
    let (own, total) = (any_token(), any_token());

    let admitted = both(own, total, now);

    let (has_own, has_total) = (own.ready == now, total.ready == now);
    assert!(
        admitted.is_ok() == (has_own && has_total),
        "if both have one"
    );
    assert!(
        (admitted == Err(DhtInboundRateLimitDenial::PerIp)) == !has_own,
        "that of the address comes first"
    );
    kani::cover!(admitted.is_ok(), "admitted");
    kani::cover!(has_own && !has_total, "refused for all of them together");
    kani::cover!(!has_own && has_total, "refused for its address");
}
