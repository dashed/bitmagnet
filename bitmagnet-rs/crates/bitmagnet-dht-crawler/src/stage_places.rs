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
/// The budget counts places, so each costs 1. None has a `most`: nobody has measured how long
/// a piece of work takes, so how many places a rate limit leaves empty is not known.
///
/// **`held` is provisional.** Nobody has measured it. 1 : 2 : 4 is how Go divides its places
/// between the three (10, 20 and 40 for each unit of the scaling factor), and so the split
/// that changes nothing. Measured values replace it, see [`Stage::held`] for what counts.
const STAGES: [Stage; 3] = [held_for(1), held_for(2), held_for(4)];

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
        let whole = |places: u64| usize::try_from(places).ok().and_then(NonZeroUsize::new);
        let [sample_infohashes, get_peers, request_meta_info] = places(budget, &STAGES)?;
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
        let go = Self::divide(budget)?;
        Some(Self {
            sample_infohashes: sample_infohashes.map_or(go.sample_infohashes, DhtStagePlaces::new),
            get_peers: get_peers.map_or(go.get_peers, DhtStagePlaces::new),
            request_meta_info: request_meta_info.map_or(go.request_meta_info, DhtStagePlaces::new),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::StagePlaces;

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
    fn a_budget_is_divided_in_the_same_proportions() {
        assert_eq!(divide(2), None, "not enough for one place in each stage");
        assert_eq!(divide(3), Some([1, 1, 1]));
        assert_eq!(divide(7), Some([1, 2, 4]));
        assert_eq!(divide(1_000), Some([143, 286, 571]));
    }
}
