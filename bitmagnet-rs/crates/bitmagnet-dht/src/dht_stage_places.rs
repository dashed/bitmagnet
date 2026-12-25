//! How many pieces of work a stage of the crawler has in hand at once, as a type of its own.

use std::marker::PhantomData;
use std::num::NonZeroUsize;

/// The places of one `Stage`. Those of another stage are another type, so two of them can't be
/// swapped, and no other number can stand in for them.
///
/// `stage_places.rs` of the crawler divides the budget and makes these. Besides it only the two
/// configurations that hold them do, for their defaults. Semguard's rule `stage-places` finds
/// anybody else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtStagePlaces<Stage> {
    number: NonZeroUsize,
    stage: PhantomData<Stage>,
}

impl<Stage> DhtStagePlaces<Stage> {
    #[must_use]
    pub const fn new(number: NonZeroUsize) -> Self {
        Self {
            number,
            stage: PhantomData,
        }
    }

    #[must_use]
    pub const fn get(&self) -> NonZeroUsize {
        self.number
    }
}

/// The stage that asks nodes for hashes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SampleInfoHashesStage {}

/// The stage that looks up the peers of a hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GetPeersStage {}

/// The stage that fetches metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestMetaInfoStage {}
