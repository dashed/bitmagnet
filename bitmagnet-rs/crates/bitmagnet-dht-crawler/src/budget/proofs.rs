//! One resize under the budget lock. The caller has its share's current size
//! and a distinct live ID. Even a failed growth to the maximum share must fit
//! in the arithmetic. This includes the 1 GiB budget and the model's limits.

use super::{BudgetError, Limits, State};

#[kani::proof]
#[kani::unwind(4)]
fn each_share_uses_only_the_room_left_for_it() {
    let (all, growing, share, small): (usize, usize, usize, usize) = kani::any();
    kani::assume(small <= share && share <= growing && growing <= all);
    kani::assume(all <= usize::MAX - share);
    let limits = Limits {
        all,
        growing,
        share,
        small,
    };
    let (held, has, size): (usize, usize, usize) = kani::any();
    kani::assume(has <= held && held <= all && has <= share);
    let id: u64 = kani::any();
    let may_wait: bool = kani::any();
    let waiting: [Option<u64>; 2] = kani::any();
    let mut state = State {
        held,
        waiting,
        ..State::default()
    };

    // Subtract the others' charge from the applicable ceiling. A shrink
    // needs no room even if the others alone exceed the large ceiling.
    let others = held - has;
    let ceiling = if size <= small { all } else { growing };
    let fits = size <= has || size <= ceiling.saturating_sub(others);
    let kind = usize::from(size > small);
    let busy = waiting[kind].is_some() && waiting[kind] != Some(id);
    let expected = if size > share {
        Err(BudgetError::NeverFits)
    } else if fits {
        Ok(true)
    } else if !may_wait || (has > 0 && busy) {
        Err(BudgetError::NoRoom)
    } else {
        Ok(false)
    };
    let answer = state.take(&limits, id, has, size, may_wait);
    assert!(
        answer == expected,
        "a share gets exactly the room available to it"
    );
    let own = if answer == Ok(true) { size } else { has };
    assert!(
        own <= state.held && state.held <= all && state.held - own == others,
        "only the caller's charge changes on a grant"
    );

    let remaining = waiting.map(|owner| owner.filter(|&who| who != id));
    let mut slots = waiting;
    if answer == Ok(true) {
        slots = remaining;
    } else if answer == Ok(false) && has > 0 {
        slots[kind] = Some(id);
    }
    assert!(
        state.waiting == slots,
        "only a waiting holder claims its own place"
    );

    // StopWaiting drops on cancellation and on return. The share still
    // owns its charge until it too is dropped, by taking zero.
    let charged = state.held;
    state.forget(id);
    assert!(
        state.waiting == remaining && state.held == charged,
        "ending a wait frees only that caller's place"
    );
    let released = state.take(&limits, id, own, 0, false);
    assert!(
        released == Ok(true) && state.held == others && state.waiting == remaining,
        "dropping a share returns all and only its bytes"
    );

    kani::cover!(
        size == small && size > has && charged == all && all > growing && answer == Ok(true)
    );
    kani::cover!(
        size == share && size > small && size > has && charged == growing && answer == Ok(true)
    );
    kani::cover!(small < size && size < has && charged > growing && answer == Ok(true));
    kani::cover!(size == usize::MAX && answer == Err(BudgetError::NeverFits));
    kani::cover!(may_wait && has == 0 && busy && answer == Ok(false));
    kani::cover!(may_wait && has > 0 && kind == 0 && waiting[0].is_none() && answer == Ok(false));
    kani::cover!(may_wait && has > 0 && kind == 1 && waiting[1].is_none() && answer == Ok(false));
    kani::cover!(may_wait && has > 0 && waiting[kind] == Some(id) && answer == Ok(false));
    kani::cover!(may_wait && answer == Err(BudgetError::NoRoom) && remaining[1 - kind].is_some());
    kani::cover!(!may_wait && has == 0 && answer == Err(BudgetError::NoRoom));
    kani::cover!(
        !may_wait && has > 0 && waiting[kind].is_none() && answer == Err(BudgetError::NoRoom)
    );
    kani::cover!(!may_wait && fits && size > has && answer == Ok(true));
}

/// Two distinct shares starting from any valid allocation and interleaving grants, waits,
/// cancellations, and drops never share the same room, never exceed the total limit, and can never
/// both wait while holding bytes of the same kind.
#[kani::proof]
#[kani::unwind(4)]
fn two_shares_never_exceed_the_limit_or_deadlock_waiting() {
    let (all, growing, share, small): (usize, usize, usize, usize) = kani::any();
    kani::assume(small <= share && share <= growing && growing <= all);
    kani::assume(all <= usize::MAX - share);
    let limits = Limits {
        all,
        growing,
        share,
        small,
    };

    let mut held: [usize; 2] = [kani::any(), kani::any()];
    kani::assume(held[0] <= share && held[1] <= share);
    kani::assume(held[0] <= all - held[1]);
    let mut state = State {
        held: held[0] + held[1],
        ..State::default()
    };
    let ids = [1_u64, 2_u64];
    let mut saw_deadlock_refusal = false;
    let mut saw_both_positive = false;

    for _ in 0..2 {
        let who = usize::from(kani::any::<bool>());
        let id = ids[who];
        if kani::any() {
            let size: usize = kani::any();
            let may_wait: bool = kani::any();
            let kind = usize::from(size > small);
            let other_waiting = state.waiting[kind] == Some(ids[1 - who]);
            let had = held[who];
            match state.take(&limits, id, had, size, may_wait) {
                Ok(true) => {
                    held[who] = size;
                }
                Ok(false) => {
                    assert!(may_wait, "a non-waiting take never waits");
                    assert!(
                        !(had > 0 && other_waiting),
                        "two holders of the same kind never wait together"
                    );
                }
                Err(BudgetError::NoRoom) => {
                    assert!(
                        !may_wait || (had > 0 && other_waiting),
                        "no-room only refuses non-waiting growth or a second waiting holder"
                    );
                    if may_wait {
                        saw_deadlock_refusal = true;
                    }
                }
                Err(BudgetError::NeverFits) => {
                    assert!(size > share, "never-fits only refuses above share limit");
                }
            }
        } else {
            state.forget(id);
        }

        assert!(
            held[0] <= share && held[1] <= share,
            "each share stays within its own limit"
        );
        assert!(
            state.held == held[0] + held[1] && state.held <= all,
            "total held equals the sum of live shares within the budget"
        );
        if held[0] > 0 && held[1] > 0 {
            saw_both_positive = true;
        }
    }

    for who in 0..2 {
        state.forget(ids[who]);
        assert!(
            state.take(&limits, ids[who], held[who], 0, false) == Ok(true),
            "dropping a share always succeeds"
        );
    }
    assert!(
        state.held == 0 && state.waiting == [None, None],
        "dropping all shares restores an empty budget"
    );

    kani::cover!(saw_both_positive, "two shares hold bytes together");
    kani::cover!(
        saw_deadlock_refusal,
        "a second holder is refused instead of deadlocking"
    );
}
