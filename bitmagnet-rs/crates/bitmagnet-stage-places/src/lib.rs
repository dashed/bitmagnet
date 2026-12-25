//! How many places each stage of the crawler gets.
//!
//! The stages work one after the other, and each has a fixed number of places. A piece of
//! work holds one until it is done. A stage with `n` places, in which one saved torrent
//! holds places for `held` units of time, lets `n / held` torrents through in each of them.
//! The stage that lets the fewest through is the brake, and more places anywhere else
//! change nothing. [`places`] finds the split of a budget with the fastest brake.
//!
//! What is proven about it is in `bitmagnet-proofs/StagePlaces`. The crate has no
//! dependency and is written plainly, with loops over an index, so that it can be
//! translated for that.
//!
//! **What this doesn't know.** [`Stage::held`] is measured, and an average. It grows if
//! the crawler asks more often for what it has already. Nothing here says that a real
//! network behaves as it did when somebody measured it. Bandwidth and the database are
//! limits as well, and it knows nothing about them.
//! What it answers is the best split for these numbers, and no promise of a rate.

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
    /// Only time that would be the same with more places counts, such as a round trip. Time
    /// that grows with the places, such as the wait for room in the next stage, doesn't.
    /// With it a stage would get about as many places as it had when somebody measured.
    /// Places can also be taken although nothing is being done with them. For those, see
    /// [`places`].
    pub held: u32,
    /// The most places that this stage can use, because of a rate limit. `None` without one.
    ///
    /// A stage that may start `L` pieces of work a second, one by one, and is done with each
    /// after `t` seconds at most, never has more than `L * t` of them at work, rounded up. If
    /// it may start some at once, add their number. More places would stay empty.
    pub most: Option<u64>,
}

/// Divides `budget` between the stages, so that as many torrents as possible get through
/// all of them. No split that costs as much or less lets more through, and none lets as
/// many through for less. So a part of the budget that wouldn't help stays unused.
///
/// `None` if there is no split at all: the budget isn't enough for one place in each stage,
/// or a stage can't use even one. Also `None` if `cost` or `held` of a stage is 0, because
/// then somebody has not measured it.
///
/// **Places that are taken although nothing is being done with them:** take their cost
/// off the budget first, and add them to the answer. The total is still within the budget.
/// Their number is an average too, and depends on the answer: with other places it is
/// another one.
#[must_use]
pub fn places<const N: usize>(budget: u64, stages: &[Stage; N]) -> Option<[u64; N]> {
    let nothing = Rate { saved: 0, ticks: 1 };
    if !are_measured(stages) || !fits(budget, stages, nothing) {
        return None;
    }
    Some(split(stages, best_rate(budget, stages, nothing)))
}

/// So many torrents are `saved` in so many `ticks`, the unit of [`Stage::held`].
///
/// A fraction, and never a rounded number: two of them are compared by multiplying.
#[derive(Clone, Copy)]
struct Rate {
    saved: u64,
    ticks: u32,
}

fn are_measured<const N: usize>(stages: &[Stage; N]) -> bool {
    let mut i = 0;
    while i < N {
        if stages[i].cost == 0 || stages[i].held == 0 {
            return false;
        }
        i += 1;
    }
    true
}

/// The highest rate that fits into the budget, if the rate `best` does.
///
/// A split is as fast as its brake, and that has a whole number of places `n`. So the
/// highest rate is `n / held` for one of the stages, and it is enough to try these.
fn best_rate<const N: usize>(budget: u64, stages: &[Stage; N], nothing: Rate) -> Rate {
    let mut best = nothing;
    let mut i = 0;
    while i < N {
        let ticks = stages[i].held;
        let saved = most_saved(budget, stages, ticks);
        best = faster(best, Rate { saved, ticks });
        i += 1;
    }
    best
}

fn faster(one: Rate, other: Rate) -> Rate {
    if (one.saved as u128) * (other.ticks as u128) < (other.saved as u128) * (one.ticks as u128) {
        other
    } else {
        one
    }
}

/// How many torrents can be saved in so many `ticks` within the budget, if `ticks` is
/// [`Stage::held`] of one of the stages. That stage needs a place for each of them, so they
/// are never more than the budget.
///
/// Halves what is left to try each time, so it asks at most 64 times.
fn most_saved<const N: usize>(budget: u64, stages: &[Stage; N], ticks: u32) -> u64 {
    let mut fit = 0;
    let mut most = budget;
    while fit < most {
        let saved = most - (most - fit) / 2;
        if fits(budget, stages, Rate { saved, ticks }) {
            fit = saved;
        } else {
            most = saved - 1;
        }
    }
    fit
}

/// Whether all stages together can have the places that this rate needs.
fn fits<const N: usize>(budget: u64, stages: &[Stage; N], rate: Rate) -> bool {
    let mut left = budget as u128;
    let mut i = 0;
    while i < N {
        let need = need(stages[i], rate);
        let price = stages[i].cost as u128 * need;
        if price > left || !can_use(stages[i], need) {
            return false;
        }
        left -= price;
        i += 1;
    }
    true
}

fn can_use(stage: Stage, need: u128) -> bool {
    match stage.most {
        Some(most) => need <= most as u128,
        None => true,
    }
}

/// How many places a stage needs for this rate: `rate * held`, rounded up, and at least one.
///
/// It is less than 2^96. So even with the highest `cost` its price is less than 2^128.
fn need(stage: Stage, rate: Rate) -> u128 {
    let places = (rate.saved as u128 * stage.held as u128).div_ceil(rate.ticks as u128);
    if places == 0 {
        1
    } else {
        places
    }
}

/// The places that each stage needs for this rate. They fit into a `u64` if the rate fits
/// into a budget.
fn split<const N: usize>(stages: &[Stage; N], rate: Rate) -> [u64; N] {
    let mut places = [1; N];
    let mut i = 0;
    while i < N {
        places[i] = need(stages[i], rate) as u64;
        i += 1;
    }
    places
}

#[cfg(test)]
mod tests {
    use super::{places, Stage};

    fn stage(cost: u32, held: u32, most: Option<u64>) -> Stage {
        Stage { cost, held, most }
    }

    fn divide<const N: usize>(budget: u64, stages: [(u32, u32); N]) -> Option<[u64; N]> {
        places(budget, &stages.map(|(cost, held)| stage(cost, held, None)))
    }

    #[test]
    fn the_budget_is_divided_by_what_a_torrent_needs() {
        assert_eq!(divide(7, [(1, 1), (1, 2), (1, 4)]), Some([1, 2, 4]));
        assert_eq!(divide(700, [(1, 1), (1, 2), (1, 4)]), Some([100, 200, 400]));
        assert_eq!(divide(700, [(1, 1), (1, 2), (1, 7)]), Some([70, 140, 490]));
        // A place that costs more doesn't get its stage fewer places, but all of them.
        assert_eq!(divide(105, [(1, 10), (1, 10), (3, 10)]), Some([21, 21, 21]));
    }

    #[test]
    fn a_small_stage_has_a_place_within_the_budget() {
        assert_eq!(divide(3, [(1, 4), (2, 1)]), Some([1, 1]));
        assert_eq!(divide(100, [(1, 1), (1, 1_000)]), Some([1, 99]));
    }

    #[test]
    fn as_many_places_as_the_budget_pays_for() {
        assert_eq!(divide(1, [(1, 1)]), Some([1]));
        assert_eq!(divide(2, [(1, 1)]), Some([2]));
        assert_eq!(divide(3, [(1, 1), (1, 2)]), Some([1, 2]));
    }

    #[test]
    fn what_would_not_help_stays_unused() {
        // The second stage could have a third place, but then the first is the brake.
        assert_eq!(divide(4, [(1, 1), (1, 2)]), Some([1, 2]));
        // For more, all three need a place more.
        assert_eq!(divide(8, [(1, 5), (1, 5), (1, 5)]), Some([2, 2, 2]));
        assert_eq!(divide(9, [(1, 5), (1, 5), (1, 5)]), Some([3, 3, 3]));
    }

    #[test]
    fn a_rate_limit_leaves_the_others_no_more_than_they_can_use() {
        let limited = |most| {
            places(
                700,
                &[stage(1, 1, None), stage(1, 2, most), stage(1, 4, None)],
            )
        };
        assert_eq!(limited(None), Some([100, 200, 400]));
        assert_eq!(limited(Some(200)), Some([100, 200, 400]));
        assert_eq!(limited(Some(20)), Some([10, 20, 40]));
        assert_eq!(limited(Some(1)), Some([1, 1, 2]));
        assert_eq!(limited(Some(0)), None);
    }

    #[test]
    fn a_rate_limit_holds_for_its_own_stage() {
        assert_eq!(places(1, &[stage(1, 1, Some(0))]), None);
        let second = [stage(1, 1, None), stage(1, 2, Some(1))];
        assert_eq!(places(3, &second), Some([1, 1]));
    }

    #[test]
    fn without_a_place_for_each_stage_there_is_no_answer() {
        assert_eq!(divide(0, [(1, 1)]), None);
        assert_eq!(divide(2, [(1, 4), (2, 1)]), None);
        assert_eq!(divide(0, []), Some([]));
    }

    #[test]
    fn a_stage_that_nobody_measured_is_refused() {
        assert_eq!(divide(100, [(1, 0), (2, 1)]), None);
        assert_eq!(divide(100, [(1, 4), (0, 1)]), None);
    }

    #[test]
    fn the_largest_numbers_do_not_overflow() {
        let most = (u32::MAX, u32::MAX);
        let each = u64::MAX / (3 * u64::from(u32::MAX));
        assert_eq!(divide(u64::MAX, [most; 3]), Some([each; 3]));
        assert_eq!(divide(u64::MAX, [(1, u32::MAX)]), Some([u64::MAX]));
        assert_eq!(divide(u64::MAX, [(1, 1)]), Some([u64::MAX]));
        assert_eq!(divide(u64::MAX, [(1, 2)]), Some([u64::MAX]));
        // The first attempt is a rate of 2^64 - 1, at which the second stage costs nearly 2^128.
        let uneven = divide(u64::MAX, [(1, 1), (u32::MAX, u32::MAX)]);
        assert_eq!(uneven, Some([2, 1 << 32]));
    }

    /// The best split, found by trying all of them. It shares nothing with the code above.
    ///
    /// `a` is as fast as `b` if the brake of `a` is: `min a[i]/held[i] >= min b[i]/held[i]`.
    fn best_of_all<const N: usize>(budget: u64, stages: &[Stage; N]) -> Option<[u64; N]> {
        let brake = |split: &[u64; N]| {
            let each = split
                .iter()
                .zip(stages)
                .map(|(n, s)| (*n, u64::from(s.held)));
            each.min_by(|a, b| (a.0 * b.1).cmp(&(b.0 * a.1)))
                .unwrap_or((0, 1))
        };
        let price = |split: &[u64; N]| -> u64 {
            split
                .iter()
                .zip(stages)
                .map(|(n, s)| n * u64::from(s.cost))
                .sum()
        };
        let mut best: Option<[u64; N]> = None;
        let mut split = [1; N];
        loop {
            let usable = split
                .iter()
                .zip(stages)
                .all(|(n, s)| s.most.is_none_or(|most| *n <= most));
            if usable && price(&split) <= budget {
                let better = best.is_none_or(|best| {
                    let (new, old) = (brake(&split), brake(&best));
                    let order = (new.0 * old.1).cmp(&(old.0 * new.1));
                    order.then(price(&best).cmp(&price(&split))).is_gt()
                });
                if better {
                    best = Some(split);
                }
            }
            // The next one: count up, one digit for each stage.
            let mut i = 0;
            loop {
                if i == N {
                    return best;
                }
                split[i] += 1;
                if split[i] <= budget {
                    break;
                }
                split[i] = 1;
                i += 1;
            }
        }
    }

    /// Compares with all splits, for each combination of these numbers. Returns how many had
    /// an answer and how many had none.
    fn compare<const N: usize>(
        budgets: u64,
        costs: &[u32],
        helds: &[u32],
        mosts: &[Option<u64>],
    ) -> (u32, u32) {
        let kinds: Vec<Stage> = costs
            .iter()
            .flat_map(|cost| helds.iter().map(move |held| (*cost, *held)))
            .flat_map(|(cost, held)| mosts.iter().map(move |most| stage(cost, held, *most)))
            .collect();
        let (mut some, mut none) = (0, 0);
        for number in 0..kinds.len().pow(N as u32) {
            let stages: [Stage; N] =
                std::array::from_fn(|i| kinds[number / kinds.len().pow(i as u32) % kinds.len()]);
            for budget in 0..=budgets {
                let answer = places(budget, &stages);
                assert_eq!(
                    answer,
                    best_of_all(budget, &stages),
                    "budget {budget}, stages (cost, held, most) {:?}",
                    stages.map(|s| (s.cost, s.held, s.most))
                );
                if answer.is_some() {
                    some += 1;
                } else {
                    none += 1;
                }
            }
        }
        (some, none)
    }

    #[test]
    fn no_split_is_better_and_none_as_good_costs_less() {
        let limits = [None, Some(0), Some(1), Some(2), Some(5)];
        let one = compare::<1>(20, &[1, 2, 3, 7], &[1, 2, 5], &limits);
        let two = compare::<2>(12, &[1, 2, 3], &[1, 2, 3, 7], &limits);
        let three = compare::<3>(9, &[1, 2], &[1, 2, 5], &[None, Some(2)]);
        assert_eq!(
            (one.0 + one.1, two.0 + two.1, three.0 + three.1),
            (1_260, 46_800, 17_280)
        );
        for (some, none) in [one, two, three] {
            assert!(
                some > 0 && none > 0,
                "{some} with an answer, {none} without"
            );
        }
    }
}
