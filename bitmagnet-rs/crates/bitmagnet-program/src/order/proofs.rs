//! Proofs about what a program does after what, run by Kani, for every answer and any number of closers.
//!
//! The expected values are those of `docs/dev/rust-rewrite/spec/program_frame.spock`: what was opened last is
//! closed first, nobody loses what it may still use, and a program is clean only if nothing was lost.
//!
//! The closers are numbers here. Closer 0 was registered first.

use std::ops::Range;

use super::*;

fn any_work() -> WorkEnd {
    match kani::any_where(|&end: &u8| end < 4) {
        0 => WorkEnd::NeverBegan,
        1 => WorkEnd::Ended,
        2 => WorkEnd::Panicked,
        _ => WorkEnd::Dropped,
    }
}

fn any_http() -> HttpEnd {
    match kani::any_where(|&end: &u8| end < 4) {
        0 => HttpEnd::Closed,
        1 => HttpEnd::Cut,
        2 => HttpEnd::Broken,
        _ => HttpEnd::StillThere,
    }
}

fn any_closed() -> Closed {
    match kani::any_where(|&closed: &u8| closed < 3) {
        0 => Closed::Well,
        1 => Closed::Panicked,
        _ => Closed::NotInTime,
    }
}

/// Everything that can happen until something may be closed, and what comes next.
struct Left {
    work: WorkEnd,
    http: HttpEnd,
    is_gone: bool,
    clients_are_the_work: bool,
    next: Next<Range<usize>>,
}

fn any_left(closers: usize) -> Left {
    let (work, http) = (any_work(), any_http());
    let (is_gone, clients_are_the_work) = (kani::any(), kani::any());
    let leaving = Working::begins(0..closers).over(work);
    Left {
        work,
        http,
        is_gone,
        clients_are_the_work,
        next: leaving.over(is_gone, http, clients_are_the_work),
    }
}

/// The first to be closed is the last that was registered. Nothing is closed that the work, a part beside
/// it or a handler may still use, and then all of it is left over.
#[kani::proof]
fn nothing_is_closed_while_somebody_may_use_it() {
    let closers: usize = kani::any();

    let left = any_left(closers);

    let nobody_is_there = left.is_gone && left.http != HttpEnd::StillThere;
    match left.next {
        Next::Close(closer, closing) => {
            assert!(nobody_is_there, "nobody may use it any more");
            assert!(closers > 0 && closer == closers - 1, "the last one first");
            assert!(closing.left == (0..closers - 1), "the others come later");
        }
        Next::Metrics(_, not_closed) => {
            assert!(!nobody_is_there || closers == 0, "none is left out");
            assert!(not_closed == (0..closers), "all are left over");
        }
    }
    kani::cover!(nobody_is_there && closers == 2, "two are closed");
    kani::cover!(nobody_is_there && closers == 0, "nothing to close");
    kani::cover!(!left.is_gone && closers == 2, "a part is still there");
}

/// Wherever a program is in closing: the next is the one that was registered before this one, also after
/// a panic. If the time is over, it closes no other. What one closer does is not forgotten.
#[kani::proof]
fn each_closer_comes_after_the_one_that_was_registered_behind_it() {
    let left: usize = kani::any();
    let so_far = SoFar {
        work: any_work(),
        is_gone: kani::any(),
        http: any_http(),
        clients_are_the_work: kani::any(),
        closed_well: kani::any(),
    };
    let closing = Closing {
        left: 0..left,
        so_far,
    };
    let closed = any_closed();

    let next = closing.over(closed);

    let goes_on = closed != Closed::NotInTime && left > 0;
    let (after, not_closed) = match next {
        Next::Close(closer, closing) => {
            assert!(goes_on, "only while there is time");
            assert!(closer == left - 1, "one after the other");
            (closing.so_far, closing.left)
        }
        Next::Metrics(watched, not_closed) => {
            assert!(!goes_on, "none is left out");
            (watched.0, not_closed)
        }
    };
    let still_open = if goes_on { left - 1 } else { left };
    assert!(not_closed == (0..still_open), "the others stay as they are");
    assert!(
        after.closed_well == (so_far.closed_well && closed == Closed::Well),
        "a closer that failed is not forgotten"
    );
    assert!(
        after.work == so_far.work
            && after.is_gone == so_far.is_gone
            && after.http == so_far.http
            && after.clients_are_the_work == so_far.clients_are_the_work,
        "nor is what came before"
    );
    kani::cover!(goes_on && closed == Closed::Panicked, "on after a panic");
    kani::cover!(
        closed == Closed::NotInTime && left == 2,
        "two are left over"
    );
    kani::cover!(closed == Closed::Well && left == 0, "that was the last");
}

/// A program whose start fails closes what it has registered until then.
#[kani::proof]
fn a_start_that_fails_closes_what_it_has_opened() {
    let closers: usize = kani::any();

    let next = Next::without_work(0..closers);

    let so_far = match next {
        Next::Close(closer, closing) => {
            assert!(closers > 0 && closer == closers - 1, "the last one first");
            assert!(closing.left == (0..closers - 1), "the others come later");
            closing.so_far
        }
        Next::Metrics(watched, _) => {
            assert!(closers == 0, "none is left out");
            watched.0
        }
    };
    assert!(so_far.work == WorkEnd::NeverBegan, "there was no work");
    assert!(
        so_far.is_gone && so_far.http == HttpEnd::Closed,
        "and no client"
    );
    kani::cover!(closers == 2, "two are closed");
}

/// The most closers in the proof about whole programs.
const CLOSERS: usize = 4;

/// Closes until there is nothing left to close, or no time. It says how many were closed well.
fn close_all(mut next: Next<Range<usize>>) -> (Watched, usize) {
    let mut well = 0;
    loop {
        next = match next {
            Next::Close(_, closing) => {
                let closed = any_closed();
                well += usize::from(closed == Closed::Well);
                closing.over(closed)
            }
            Next::Metrics(watched, _) => return (watched, well),
        }
    }
}

/// A whole program: it is clean if and only if a signal stopped it, its work ended well or never began,
/// nothing is left of it, and all that it had opened was closed well. Whatever comes later, it says how the
/// work and the server ended.
#[kani::proof]
#[kani::unwind(6)]
fn a_program_is_clean_exactly_if_nothing_was_lost() {
    let closers = kani::any_where(|&closers: &usize| closers <= CLOSERS);
    let left = any_left(closers);
    let (by_a_signal, was_well, metrics_ended) = (kani::any(), kani::any(), kani::any());

    let (watched, closed_well) = close_all(left.next);
    let over = watched.over(metrics_ended);

    let is_clean = over.is_clean(by_a_signal, was_well);
    let work_ended = matches!(left.work, WorkEnd::Ended | WorkEnd::NeverBegan);
    let clients_ended = match left.http {
        HttpEnd::Closed => true,
        // Clients that are the work have lost theirs.
        HttpEnd::Cut => !left.clients_are_the_work,
        HttpEnd::Broken | HttpEnd::StillThere => false,
    };
    let expected = by_a_signal
        && was_well
        && work_ended
        && left.is_gone
        && clients_ended
        && closed_well == closers
        && metrics_ended;
    assert!(is_clean == expected, "clean exactly if nothing was lost");
    assert!(
        over.work() == left.work && over.work_is_gone() == left.is_gone,
        "nothing hides how the work ended"
    );
    assert!(over.http() == left.http, "nor how the server did");
    kani::cover!(is_clean && closers == CLOSERS, "a clean end");
    kani::cover!(
        is_clean && left.http == HttpEnd::Cut,
        "a client of the health check was cut"
    );
    kani::cover!(
        closers == CLOSERS && closed_well == CLOSERS - 1 && !is_clean,
        "one closer failed"
    );
}
