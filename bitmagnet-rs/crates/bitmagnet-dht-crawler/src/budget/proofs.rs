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
    } else if has > 0 && busy {
        Err(BudgetError::NoRoom)
    } else {
        Ok(false)
    };
    let answer = state.take(&limits, id, has, size);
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
    let released = state.take(&limits, id, own, 0);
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
    kani::cover!(has == 0 && busy && answer == Ok(false));
    kani::cover!(has > 0 && kind == 0 && waiting[0].is_none() && answer == Ok(false));
    kani::cover!(has > 0 && kind == 1 && waiting[1].is_none() && answer == Ok(false));
    kani::cover!(has > 0 && waiting[kind] == Some(id) && answer == Ok(false));
    kani::cover!(answer == Err(BudgetError::NoRoom) && remaining[1 - kind].is_some());
}
