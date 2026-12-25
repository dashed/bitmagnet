//! Proofs about the loop that takes every datagram, run by Kani, for everything that can happen to it.
//!
//! The expected values are those of `docs/dev/rust-rewrite/spec/dht_loop.spock`: only a stop, a bug in this
//! program and a socket that is gone end the loop, a place is taken only by a reply, and a query without a
//! place uses up nothing.
//!
//! Errors and faults are numbers here. The code can't look into them, so they can be any type.

use std::cell::Cell;

use super::*;

fn any_event() -> Event<u32, u32> {
    match kani::any_where(|&event: &u8| event < 5) {
        0 => Event::Stop,
        1 => Event::Answered,
        2 => Event::Fault(kani::any()),
        3 => Event::Received,
        _ => Event::ReceiveFailed(kani::any()),
    }
}

/// Whatever has happened before, a datagram never ends the loop, and neither does a reply. Everything that
/// ends it is said with its cause.
#[kani::proof]
fn neither_a_datagram_nor_a_reply_ends_the_loop() {
    let failed_in_a_row: u32 = kani::any();
    let mut memory = Memory { failed_in_a_row };
    let event = any_event();
    let (told, cause) = match event {
        Event::Stop => (0, 0),
        Event::Answered => (1, 0),
        Event::Fault(fault) => (2, fault),
        Event::Received => (3, 0),
        Event::ReceiveFailed(error) => (4, error),
    };

    let next = memory.after(event);

    match next {
        Next::GoOn => assert!(told == 1 || told == 3, "it goes on after these"),
        Next::Pause(wait, error) => {
            assert!(told == 4 && error == cause, "a pause is for a failure");
            assert!(!wait.is_zero(), "it never spins");
            assert!(failed_in_a_row < 4, "the fifth is the last");
        }
        Next::End(Ending::Stopped) => assert!(told == 0, "it was asked to stop"),
        Next::End(Ending::Fault(fault)) => assert!(told == 2 && fault == cause, "a bug"),
        Next::End(Ending::SocketGone(error)) => {
            assert!(told == 4 && error == cause, "only a receive says so");
            assert!(failed_in_a_row >= 4, "one failure is not enough");
        }
    }
    kani::cover!(
        told == 3 && failed_in_a_row == 4,
        "a datagram after four failures"
    );
    kani::cover!(
        told == 1 && failed_in_a_row == 4,
        "a reply after four failures"
    );
    kani::cover!(told == 4 && failed_in_a_row == 3, "the fourth failure");
    kani::cover!(told == 4 && failed_in_a_row == 4, "the fifth failure");
}

/// Two times four failures, with a datagram between them, and two more events.
const EVENTS: usize = 11;

/// The socket is gone if and only if the last five receives have failed, whatever else has happened between
/// them. Until then the loop goes on.
#[kani::proof]
#[kani::unwind(13)]
fn only_five_failed_receives_in_a_row_mean_that_the_socket_is_gone() {
    let mut memory = Memory::default();
    // All receives, the last one in the lowest bit. A one is a failure.
    let mut receives = 0_u32;
    let mut failures = 0;

    for number in 0..EVENTS {
        let event = any_event();
        let (failed, is_receive) = match event {
            Event::ReceiveFailed(_) => (1, true),
            Event::Received => (0, true),
            _ => (0, false),
        };
        if is_receive {
            receives = receives << 1 | failed;
            failures += failed;
        }

        let next = memory.after(event);

        let is_gone = failed == 1 && receives & 0b1_1111 == 0b1_1111;
        assert!(
            matches!(next, Next::End(Ending::SocketGone(_))) == is_gone,
            "gone exactly after five in a row"
        );
        if matches!(next, Next::End(_)) {
            kani::cover!(is_gone && number == EVENTS - 1, "gone at last");
            return;
        }
    }
    assert!(receives & 0b1_1111 != 0b1_1111);
    kani::cover!(failures == 8, "twice four failures don't end it");
}

/// A place that says when it is free again.
struct Place<'a>(&'a Cell<u32>);

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

/// A query has its answer if and only if there is a place for it and it is admitted. Its place is given back
/// once, and not before the answer has ended. Without a place nobody asks whether it is admitted.
#[kani::proof]
fn each_place_is_for_one_answer_or_given_back_at_once() {
    let (given_back, asked) = (Cell::new(0), Cell::new(0));
    let has_place: bool = kani::any();
    let denial = kani::any::<bool>().then(kani::any::<u32>);
    let place = has_place.then(|| Place(&given_back));

    let taken = take(place, || {
        asked.set(asked.get() + 1);
        assert!(given_back.get() == 0, "it has its place already");
        denial.map_or(Ok(()), Err)
    });

    assert!(asked.get() == u32::from(has_place), "asked once at most");
    match taken {
        Taken::Answer(place) => {
            assert!(has_place && denial.is_none(), "a place, and admitted");
            assert!(given_back.get() == 0, "the answer keeps it");
            drop(place);
            assert!(given_back.get() == 1, "until its end");
            kani::cover!(true, "an answer");
        }
        Taken::Refuse(why) => {
            assert!(!has_place || denial.is_some(), "not without a reason");
            assert!(
                why == denial.filter(|_| has_place),
                "and with the right one"
            );
            assert!(given_back.get() == u32::from(has_place), "given back once");
            kani::cover!(!has_place, "no place");
            kani::cover!(has_place, "not admitted");
        }
    }
}
