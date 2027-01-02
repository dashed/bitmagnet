//! How many places the crawler's stages get, out of one budget.
//!
//! The split itself, and what is proven about it, is in `bitmagnet-stage-places`. Here is
//! what it is called with, and which stage gets which part. Nobody else makes the numbers
//! that the stages run with: each is a [`DhtStagePlaces`] of its stage, and Semguard's rule
//! `stage-places` finds whoever makes one elsewhere.

use std::num::NonZeroUsize;

use bitmagnet_dht::{DhtStagePlaces, GetPeersStage, RequestMetaInfoStage, SampleInfoHashesStage};
use bitmagnet_stage_places::{places, Stage};

/// The stages one after the other: asking nodes for hashes, looking up peers, and fetching
/// metadata.
///
/// The budget counts places, so each costs 1. None has a `most`: no per-stage rate-limit cap
/// is set.
///
/// `held` is empirically measured steady-state `work_seconds / torrents_persisted`
/// (slot-seconds per saved torrent, excluding `hand_on_seconds` and `held_back_seconds`; see
/// [`Stage::held`]) from a 12.1-hour run (`43,660s`, `25,109` persisted torrents,
/// `DHT_CRAWLER_REST_FAILED_HASHES=all`, `OneEach`, `NodeHandover`, `CachedBlockedTorrents`):
/// - `sample_infohashes`: `69,912,218.55 s / 25,109` -> `2,784` (~60.7%)
/// - `get_peers`: `5,934,670.95 s / 25,109` -> `236` (~5.1%)
/// - `request_meta_info`: `39,398,493.01 s / 25,109` -> `1,569` (~34.2%)
///
/// Total `perTorrent` is `4,589` slot-seconds per saved torrent.
const STAGES: [Stage; 3] = [held_for(2_784), held_for(236), held_for(1_569)];

/// Go's provisional 1 : 2 : 4 stage proportions (10, 20 and 40 places for each unit of the
/// scaling factor), retained only for [`StagePlaces::without_budget`] so Go scaling-factor
/// parity is preserved when `DHT_CRAWLER_PLACES` is not set.
const GO_STAGES: [Stage; 3] = [held_for(1), held_for(2), held_for(4)];

const fn held_for(held: u32) -> Stage {
    Stage {
        cost: 1,
        held,
        most: None,
    }
}

/// How many pieces of work each stage has in hand at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StagePlaces {
    pub(crate) sample_infohashes: DhtStagePlaces<SampleInfoHashesStage>,
    pub(crate) get_peers: DhtStagePlaces<GetPeersStage>,
    pub(crate) request_meta_info: DhtStagePlaces<RequestMetaInfoStage>,
}

impl StagePlaces {
    /// The parts of a budget. `None` if it is not enough for one place in each stage.
    pub(crate) fn divide(budget: u64) -> Option<Self> {
        Self::divide_for(budget, &STAGES)
    }

    fn divide_for(budget: u64, stages: &[Stage; 3]) -> Option<Self> {
        let whole = |places: u64| usize::try_from(places).ok().and_then(NonZeroUsize::new);
        let [sample_infohashes, get_peers, request_meta_info] = places(budget, stages)?;
        Some(Self {
            sample_infohashes: DhtStagePlaces::new(whole(sample_infohashes)?),
            get_peers: DhtStagePlaces::new(whole(get_peers)?),
            request_meta_info: DhtStagePlaces::new(whole(request_meta_info)?),
        })
    }

    /// Without a budget: the numbers that somebody sets, and for the other stages what Go
    /// gives them with this scaling factor. `None` if that overflows.
    pub(crate) fn without_budget(
        scaling_factor: usize,
        sample_infohashes: Option<NonZeroUsize>,
        get_peers: Option<NonZeroUsize>,
        request_meta_info: Option<NonZeroUsize>,
    ) -> Option<Self> {
        // The sum of Go's numbers.
        let budget = u64::try_from(scaling_factor).ok()?.checked_mul(70)?;
        let go = Self::divide_for(budget, &GO_STAGES)?;
        Some(Self {
            sample_infohashes: sample_infohashes.map_or(go.sample_infohashes, DhtStagePlaces::new),
            get_peers: get_peers.map_or(go.get_peers, DhtStagePlaces::new),
            request_meta_info: request_meta_info.map_or(go.request_meta_info, DhtStagePlaces::new),
        })
    }
}

#[cfg(test)]
mod tests {
    use bitmagnet_stage_places::places;

    use super::{StagePlaces, GO_STAGES, STAGES};

    fn numbers(places: Option<StagePlaces>) -> Option<[usize; 3]> {
        places.map(|places| {
            [
                places.sample_infohashes.get().get(),
                places.get_peers.get().get(),
                places.request_meta_info.get().get(),
            ]
        })
    }

    fn divide(budget: u64) -> Option<[usize; 3]> {
        numbers(StagePlaces::divide(budget))
    }

    fn go(scaling_factor: usize) -> Option<[usize; 3]> {
        numbers(StagePlaces::without_budget(
            scaling_factor,
            None,
            None,
            None,
        ))
    }

    /// Exact brake `min_i(places[i] / held[i])` as `(num, den)` under `STAGES`.
    fn measured_brake(split: [u64; 3]) -> (u128, u128) {
        let held = STAGES.map(|stage| u128::from(stage.held));
        let mut best = (u128::from(split[0]), held[0]);
        for i in 1..3 {
            let candidate = (u128::from(split[i]), held[i]);
            if candidate.0 * best.1 < best.0 * candidate.1 {
                best = candidate;
            }
        }
        best
    }

    #[test]
    fn without_a_budget_each_stage_gets_what_go_gives_it() {
        for factor in (1..=20_000).chain([1 << 40, usize::MAX / 70]) {
            assert_eq!(
                go(factor),
                Some([10 * factor, 20 * factor, 40 * factor]),
                "scaling factor {factor}"
            );
        }
        assert_eq!(go(usize::MAX / 70 + 1), None);
    }

    #[test]
    fn a_budget_is_divided_in_measured_proportions() {
        assert_eq!(divide(2), None, "not enough for one place in each stage");
        assert_eq!(divide(3), Some([1, 1, 1]));
        assert_eq!(divide(1_000), Some([606, 52, 342]));
        assert_eq!(divide(4_589), Some([2_784, 236, 1_569]));
        assert_eq!(
            divide(4_590),
            Some([2_784, 236, 1_569]),
            "an extra place that cannot raise the brake stays unused"
        );
        assert_eq!(divide(8_000), Some([4_853, 412, 2_735]));
        assert_eq!(divide(10_000), Some([6_066, 515, 3_419]));

        for budget in [
            3,
            1_000,
            4_589,
            4_590,
            8_000,
            10_000,
            u64::from(u32::MAX),
            u64::MAX,
        ] {
            let split = places(budget, &STAGES).expect("budget fits");
            assert_eq!(
                divide(budget).map(|s| s.map(|n| n as u64)),
                Some(split),
                "budget {budget}"
            );
            let (num, den) = measured_brake(split);
            let held = STAGES.map(|stage| u128::from(stage.held));
            let needed = held.map(|h| (num * h).div_ceil(den).max(1));
            assert_eq!(split.map(u128::from), needed, "minimal cost for {budget}");
            let strictly_faster_budget: u128 = held.into_iter().map(|h| (num * h) / den + 1).sum();
            assert!(
                strictly_faster_budget > u128::from(budget),
                "no split within budget {budget} can exceed the brake"
            );
        }
    }

    #[test]
    fn provisional_go_split_is_much_slower_under_measured_held() {
        for budget in [1_000, 4_589, 8_000, 10_000] {
            let measured = divide(budget).expect("measured split").map(|n| n as u64);
            let provisional = places(budget, &GO_STAGES).expect("provisional Go split");

            let (opt_num, opt_den) = measured_brake(measured);
            let (go_num, go_den) = measured_brake(provisional);

            // Under measured held (2784 : 236 : 1569), Go's 1 : 2 : 4 gives sample_infohashes
            // only ~14.3% of places instead of ~60.7%, making it the sole tightest stage and
            // yielding a brake more than 4x slower (Lean: places_in_proportion_are_the_best).
            assert_eq!(
                (go_num, go_den),
                (u128::from(provisional[0]), u128::from(STAGES[0].held)),
                "sample_infohashes is the bottleneck under Go's 1 : 2 : 4 split (budget {budget})"
            );
            assert!(
                opt_num * go_den > 4 * go_num * opt_den,
                "measured split brake {opt_num}/{opt_den} should exceed 4x Go split brake \
                 {go_num}/{go_den} for budget {budget}"
            );

            // Adding places to non-tight stages changes nothing
            // (Lean: more_places_change_nothing_iff_another_is_as_tight).
            let more_non_tight = [provisional[0], provisional[1] + 500, provisional[2] + 500];
            assert_eq!(measured_brake(more_non_tight), (go_num, go_den));

            // Moving a place to the tightest stage raises the brake in full
            // (Lean: more_places_for_the_tightest_help).
            let more_tightest = [provisional[0] + 1, provisional[1], provisional[2]];
            let (next_num, next_den) = measured_brake(more_tightest);
            assert_eq!(
                (next_num, next_den),
                (u128::from(provisional[0] + 1), u128::from(STAGES[0].held))
            );
            assert!(next_num * go_den > go_num * next_den);
        }
    }
}
