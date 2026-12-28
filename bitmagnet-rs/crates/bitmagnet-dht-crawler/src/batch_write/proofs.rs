//! One reply and one release of a prefix. The previous prefix, the two lengths and the
//! position are arbitrary. A busy writer that is still in flight belongs to the stage ledger.

use super::{InDoubt, SaveError};

#[kani::proof]
#[kani::unwind(3)]
fn only_items_still_in_doubt_keep_the_group_unsure() {
    assert!(InDoubt::default().maybe_saved == 0);
    let (old, tried, left, at): (usize, usize, usize, usize) = kani::any();
    let mut group = InDoubt { maybe_saved: old };
    let reply = kani::any_where(|&n: &u8| n <= 5);
    let error = match reply {
        0 => None,
        1 => Some(SaveError::Busy(Box::new(std::fmt::Error))),
        2 => Some(SaveError::Rejected(Box::new(std::fmt::Error))),
        3 => Some(SaveError::TooMuch(Box::new(std::fmt::Error))),
        4 => Some(SaveError::Failed(Box::new(std::fmt::Error))),
        _ => Some(SaveError::Unknown(Box::new(std::fmt::Error))),
    };
    let lost = reply == 5;
    let covered = at < old || (lost && at < tried);
    let unsure = group.tried(tried, error.as_ref());
    assert!(
        (at < group.maybe_saved) == covered,
        "an unheard try adds exactly its own items"
    );
    assert!(
        unsure == (old > 0 || (lost && tried > 0)),
        "only a nonempty unheard prefix makes the group unsure"
    );

    let still = group.left(left);
    assert!(
        (at >= left && at - left < group.maybe_saved) == (at >= left && covered),
        "only outstanding items retain uncertainty"
    );
    assert!(
        still == (old > left || (lost && tried > left)),
        "the group clears exactly when the last uncertain item leaves"
    );

    kani::cover!(lost && tried > 0 && old == 0 && still);
    kani::cover!(lost && old > tried && tried > 0 && left == tried && still);
    kani::cover!(reply == 1 && old > 0 && left == 0 && still);
    kani::cover!(reply == 0 && old > 0 && old == left && !still);
    kani::cover!(lost && tried == 0 && old == 0 && !unsure);
}
