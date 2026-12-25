//! How many places each stage of the crawler gets.
//!
//! The stages work one after the other, and each has a fixed number of places. A piece of
//! work holds one until it is done. So the stage with the fewest places for what a saved
//! torrent needs there is the brake, and more places anywhere else change nothing.
//! [`places`] divides a budget so that no stage is the brake alone.
//!
//! What is proven about it is in `bitmagnet-proofs/StagePlaces`. The crate has no
//! dependency and is written plainly, with loops over an index, so that it can be
//! translated for that.
//!
//! **What this doesn't know.** [`Stage::held`] is measured, and an average. It grows if
//! the crawler asks more often for what it has already. Nothing here says that a real
//! network behaves as it did when somebody measured it.
//!
//! Nor does it know a rate limit. A stage that may start `L` pieces of work a second, and
//! needs `r` of them for a saved torrent, saves at most `L / r` a second. If that is less
//! than its places let through, more places change nothing in any stage. No stage has such
//! a limit today. The crawler's limits are for each address that it asks, and more places
//! still reach other addresses.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

/// What the places of a stage cost, and what a saved torrent needs of them.
#[derive(Clone, Copy)]
pub struct Stage {
    /// What one place costs, in the unit of the budget: bytes, or sockets. The budget is
    /// a limit only if this is the most that a place can take.
    pub cost: u32,
    /// For how long one saved torrent holds places of this stage, all its pieces of work
    /// together. The unit is the same for all stages, and otherwise doesn't matter.
    ///
    /// Only time that would be the same with more places counts, such as a round trip, or
    /// the wait for a node that never answers. That a piece waits for room in the next stage
    /// or for its turn at a busy address doesn't, although it holds its place meanwhile. Such
    /// a wait grows with the places, so with it a stage would get about as many as it had
    /// when somebody measured. For the places that it takes, see [`places`].
    pub held: u32,
}

/// Divides `budget` between the stages: one place for each, and the rest in proportion to
/// [`Stage::held`], rounded down.
///
/// `None` if the budget isn't enough for one place in each stage, or if a number of a
/// stage is 0.
///
/// **Places that are held back.** While a piece waits for its turn at a busy address, its
/// place is taken all the same. So take the cost of these places off the budget first, and
/// add them to the answer. Their number is an average too, and depends on the answer: with
/// other places it is another one.
#[must_use]
pub fn places<const N: usize>(budget: u64, stages: &[Stage; N]) -> Option<[u64; N]> {
    let budget = budget as u128;
    match needs(stages) {
        Some(needs) if needs.one_each <= budget => {
            let rest = budget - needs.one_each;
            Some(divide(rest, needs.per_torrent, stages))
        }
        _ => None,
    }
}

/// One place for each stage, and its part of the rest.
fn divide<const N: usize>(rest: u128, per_torrent: u128, stages: &[Stage; N]) -> [u64; N] {
    let mut places = [1; N];
    let mut i = 0;
    while i < N {
        places[i] = 1 + (rest * stages[i].held as u128 / per_torrent) as u64;
        i += 1;
    }
    places
}

struct Needs {
    /// What one place in each stage costs.
    one_each: u128,
    /// What it costs to save one torrent in each unit of time.
    per_torrent: u128,
}

/// `None` if a number is 0. Nothing here overflows: that would take 2^64 stages.
fn needs<const N: usize>(stages: &[Stage; N]) -> Option<Needs> {
    let mut one_each = 0;
    let mut per_torrent = 0;
    let mut i = 0;
    while i < N {
        let cost = stages[i].cost as u128;
        let held = stages[i].held as u128;
        if cost == 0 || held == 0 {
            return None;
        }
        one_each += cost;
        per_torrent += cost * held;
        i += 1;
    }
    Some(Needs {
        one_each,
        per_torrent,
    })
}

#[cfg(test)]
mod tests {
    use super::{places, Stage};

    fn divide<const N: usize>(budget: u64, stages: [(u32, u32); N]) -> Option<[u64; N]> {
        places(budget, &stages.map(|(cost, held)| Stage { cost, held }))
    }

    #[test]
    fn the_budget_is_divided_by_what_a_torrent_needs() {
        assert_eq!(divide(63, [(1, 10), (1, 20), (1, 30)]), Some([11, 21, 31]));
        // A place that costs more doesn't get its stage fewer places, but all of them.
        assert_eq!(divide(105, [(1, 10), (1, 10), (3, 10)]), Some([21, 21, 21]));
    }

    /// Rounded down, the second stage would have none. With one in that case, and nothing
    /// else changed, the two would cost 4.
    #[test]
    fn a_small_stage_has_a_place_within_the_budget() {
        assert_eq!(divide(3, [(1, 4), (2, 1)]), Some([1, 1]));
        assert_eq!(divide(100, [(1, 1), (1, 1_000)]), Some([1, 98]));
    }

    #[test]
    fn without_a_place_for_each_stage_there_is_no_answer() {
        assert_eq!(divide(2, [(1, 4), (2, 1)]), None);
        assert_eq!(divide(100, [(1, 4), (0, 1)]), None);
        assert_eq!(divide(100, [(1, 0), (2, 1)]), None);
        assert_eq!(divide(0, []), Some([]));
    }

    #[test]
    fn the_largest_numbers_do_not_overflow() {
        let most = (u32::MAX, u32::MAX);
        let each = u64::MAX / (3 * u64::from(u32::MAX));
        assert_eq!(divide(u64::MAX, [most; 3]), Some([each; 3]));
        assert_eq!(divide(u64::MAX, [(1, u32::MAX)]), Some([u64::MAX]));
    }
}
