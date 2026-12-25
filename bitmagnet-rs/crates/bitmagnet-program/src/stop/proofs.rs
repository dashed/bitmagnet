//! Proofs about how the time of a stop is shared out, run by Kani. Each holds for every limit, to the
//! nanosecond.
//!
//! The expected values are those that [`StopLimit`] and [`Times`] promise in words. They are only sums,
//! small multiples and comparisons of [`Duration`]s. With nanoseconds as numbers of 128 bits, two of the
//! proofs took more than two minutes.

use super::*;

const NANOSECOND: Duration = Duration::from_nanos(1);
const SECOND: Duration = Duration::from_secs(1);
const FIVE_SECONDS: Duration = Duration::from_secs(5);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

fn any_duration() -> Duration {
    Duration::new(kani::any(), kani::any_where(|&nanos| nanos < 1_000_000_000))
}

/// "This long at most. The work has three quarters of it, or all but five seconds if that is more."
#[kani::proof]
fn a_stop_takes_its_whole_limit_and_the_work_has_the_greater_part() {
    let limit = any_duration();

    let times = Times::new(any_duration(), StopLimit::Whole(limit));

    let limit = limit.min(DAY);
    let rest = times.count + times.last;
    assert!(
        times.stop() == limit,
        "the parts add up to the limit"
    );
    assert!(rest * 4 <= limit, "the work has three quarters");
    assert!(rest <= FIVE_SECONDS, "or all but five seconds");
    assert!(
        rest == FIVE_SECONDS || (rest + NANOSECOND) * 4 > limit,
        "and no more"
    );
    kani::cover!(
        times.finish == SECOND * 15 && limit == SECOND * 20,
        "15 of 20 seconds"
    );
    kani::cover!(limit == DAY, "a day");
    kani::cover!(limit.is_zero(), "no time at all");
}

/// "The work has this long, and what comes after it another five seconds at most."
#[kani::proof]
fn the_work_can_have_a_time_of_its_own() {
    let time = any_duration();

    let times = Times::new(any_duration(), StopLimit::OfTheWork(time));

    assert!(times.finish == time.min(DAY), "the work has its time");
    assert!(
        times.count + times.last == FIVE_SECONDS,
        "the rest has five seconds"
    );
    kani::cover!(times.finish == time, "less than a day");
}

fn any_limit() -> StopLimit {
    if kani::any() {
        StopLimit::Whole(any_duration())
    } else {
        StopLimit::OfTheWork(any_duration())
    }
}

/// What comes after the work is shared out evenly, and a client can only take half of the last share.
#[kani::proof]
fn each_part_of_the_end_has_its_share() {
    let start = any_duration();

    let times = Times::new(start, any_limit());

    let Times {
        count, last, http, ..
    } = times;
    assert!(times.start == start.min(DAY), "the start has its limit");
    assert!(last == count || last == count + NANOSECOND, "two halves");
    assert!(
        http * 2 == last || http * 2 + NANOSECOND == last,
        "a client has half of the last share"
    );
    kani::cover!(last == count + NANOSECOND, "a nanosecond is left over");
}

/// A pod needs the stop and two seconds more, in whole seconds, unless the 30 of Kubernetes are enough.
#[kani::proof]
fn the_grace_period_is_the_shortest_that_is_enough() {
    let times = Times::new(any_duration(), any_limit());

    let grace = times.grace_period();

    let needed = times.finish + times.count + times.last + SECOND * 2;
    match grace {
        Some(seconds) => {
            let given = Duration::from_secs(seconds);
            assert!(given >= needed, "it is enough");
            assert!(given < needed + SECOND, "and no longer than it has to be");
            assert!(seconds > 30, "30 seconds are there anyway");
        }
        None => assert!(needed <= SECOND * 30, "30 seconds are enough"),
    }
    kani::cover!(grace.is_none(), "30 seconds are enough");
    kani::cover!(grace == Some(31), "a second more is needed");
}

/// The second signal ends the time to finish, and can't make it longer.
#[kani::proof]
fn a_second_signal_can_only_shorten_the_time_to_finish() {
    let times = Times::new(any_duration(), any_limit());
    let hurried = kani::any::<bool>().then(any_duration);

    let ends = times.finish_ends_after(hurried);

    match hurried {
        Some(hurried) if hurried < times.finish => assert!(ends == hurried, "at the signal"),
        _ => assert!(ends == times.finish, "when its limit is over"),
    }
    kani::cover!(ends < times.finish, "shortened");
    kani::cover!(hurried.is_none(), "no second signal");
}

/// The limit for a program that only answers requests leaves each of them its time, if that is less than
/// a day by a second at least.
#[kani::proof]
fn a_stop_leaves_a_request_its_time_if_that_is_less_than_a_day() {
    let limit = any_duration();
    kani::assume(limit <= DAY - SECOND);

    let times = Times::new(any_duration(), StopLimit::for_requests_within(limit));

    assert!(
        times.finish == limit + SECOND,
        "with a second for the answer"
    );
    kani::cover!(limit.is_zero(), "no time at all");
    kani::cover!(times.finish == DAY, "the longest");
}
