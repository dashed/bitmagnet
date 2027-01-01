//! How many pieces of work a stage of the crawler has in hand at once, as a type of its own.

use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::time::Duration;

/// The places of a stage, each for one batch or item at work, and what they do.
///
/// `free + working + held_back + handing_on` is how many it has, at every moment.
///
/// If all of them hand on, more places would not help: the brake is a stage somewhere after
/// it, and all places of that one work or are held back. While they wait for the maintenance,
/// for a second at most, the brake can be there.
///
/// If none is free, the stage is not yet the brake: it can be just large enough for what
/// arrives. The brake is here if the queue in front of it stays full too (`in_queue`), and not
/// all places hand on.
///
/// If many are held back, more places don't help much.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtCrawlerStagePlaces {
    pub free: u64,
    /// Those of the batches that are worked on. That takes as long with more places as with
    /// fewer. Waiting for an answer is work, and so is waiting for a free connection to the
    /// database: nobody can tell that from the query.
    pub working: u64,
    /// Those of the batches whose work waits for one of the crawler's own rate limits.
    pub held_back: u64,
    /// Those of the batches that are through with their work, and only wait for somebody
    /// else to have room: the next stage, or the maintenance, which gets back the nodes of
    /// an answer.
    pub handing_on: u64,
    /// How many batches are through with their work, whichever way it ended.
    pub works_ended: u64,
    /// How long the places have worked, all together. Between two moments, this over
    /// `works_ended` is the average time of the work alone. The work that goes on is in it.
    pub work_time: Duration,
    /// How long they were held back, all together.
    pub held_back_time: Duration,
    /// How long they have handed on, all together.
    pub hand_on_time: Duration,
    /// How many items wait in the queue in front of the stage. If they are as many as
    /// `queue_limit`, whoever sends one more waits. It is 0 before the stage runs, and again
    /// once nobody can send any more.
    pub in_queue: u64,
    /// How many items the queue has room for. It is 0 before the stage runs.
    pub queue_limit: u64,
}

impl DhtCrawlerStagePlaces {
    /// How many there are.
    #[must_use]
    pub const fn all(&self) -> u64 {
        self.free + self.working + self.held_back + self.handing_on
    }
}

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
