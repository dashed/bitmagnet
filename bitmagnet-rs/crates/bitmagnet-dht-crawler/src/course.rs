//! The course of a crawler: when it is ready, what ends it, and what ends after what.
//!
//! This is a machine without a clock, a task or a channel. The supervisor
//! (`pipeline_supervisor.rs`) says what has happened, and [`Course::after`] says which orders
//! are due now. It gives each order once. What is said twice or too late changes nothing.
//!
//! The order of the end:
//!
//! 1. The clock of the stop starts, no stage begins to ask a node or a peer any more, and the
//!    maintenance is told to end.
//! 2. Once the maintenance has ended, nobody gives the crawler a new hash. Its first queue is
//!    closed then, and not before: what the maintenance still had would be lost. Each stage
//!    ends once its queue is empty and closed, and lets go of the queue of the next one.
//! 3. Once all of these have ended, nobody asks the network any more, and it is told to end.
//!
//! If the time is up, or a stage ends too early or badly, the others don't get to be empty: they
//! are told to drop what they have, and count it.
//!
//! The network has no order to be dropped. Once it is told to end, it waits for nobody.
//!
//! `course/proofs.rs` has what holds after every history: each proof takes any state that the
//! machine can be in, and anything that can happen then.

#[cfg(kani)]
mod proofs;

/// One downstream child with a stable identity in terminal evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub enum DhtCrawlerPipelineDownstreamChild {
    Triage,
    GetPeers,
    RequestMetaInfo,
    PersistTorrent,
    Scrape,
    PersistSource,
}

/// The first terminal trigger observed by the supervisor.
///
/// This is deliberately not called a root cause: concurrently ready events and
/// failures observed during cleanup remain represented in the full exit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub enum DhtCrawlerPipelineTrigger {
    ExternalShutdown,
    Runtime,
    Maintenance,
    Downstream(DhtCrawlerPipelineDownstreamChild),
}

/// Observable one-shot lifecycle of a crawler pipeline run.
///
/// `Ready` is published only after all six downstream workers and all nine
/// nested maintenance children have entered their run futures while no
/// terminal event is observable at either supervisor boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DhtCrawlerPipelineLifecycle {
    /// The supervisor has been constructed but has not proved every child
    /// entered its run future.
    Starting,
    /// Every required child entered its run future and the supervisor had not
    /// observed shutdown or a component terminal result at that boundary.
    Ready,
    /// A terminal trigger began staged cleanup, or cancellation invalidated a
    /// previously ready run.
    Stopping,
    /// Staged cleanup and runtime shutdown completed.
    Stopped,
}

/// What runs as a task. The network is not one: the supervisor polls it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Part {
    /// It finds the hashes.
    Maintenance,
    Stage(DhtCrawlerPipelineDownstreamChild),
}

/// What has happened to the crawler.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Happened {
    Started(Part),
    /// Somebody wants it to end.
    StopAsked,
    /// `badly`: not because it was told to.
    RuntimeEnded {
        badly: bool,
    },
    /// The maintenance ends by itself, and still has to finish.
    MaintenanceStops,
    /// `badly`: it panicked, was dropped, or a stage dropped what it had because it was told to.
    /// If the maintenance ends badly, the stages go on all the same, as none of them needs it.
    /// The ends may be said in another order than that of the stages: a stage lets go of the
    /// next queue shortly before its task ends.
    Ended {
        part: Part,
        badly: bool,
    },
    /// The stop has taken as long as it may.
    TimeIsUp,
}

/// What the supervisor has to do now. If it is more than one thing, in this order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
#[must_use]
pub(crate) struct Orders {
    /// Start the clock, end the search, and tell the maintenance to end.
    pub(crate) begin: bool,
    /// The maintenance has had its time.
    pub(crate) drop_maintenance: bool,
    /// The first queue gets no more hashes.
    pub(crate) close_first_queue: bool,
    /// Each stage drops what it has.
    pub(crate) stop_stages: bool,
    pub(crate) stop_runtime: bool,
}

/// How far the crawler is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) struct Course {
    started: Parts,
    ended: Parts,
    runtime_ended: bool,
    /// What the stop began with. `None` as long as nothing ends the crawler.
    trigger: Option<DhtCrawlerPipelineTrigger>,
    is_time_up: bool,
    /// A stage has ended that should not have, or not in this way.
    is_broken: bool,
    /// Something has ended badly.
    has_failed: bool,
    given: Orders,
}

/// Each part that is in here is one bit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
struct Parts(u8);

impl Course {
    /// Of a crawler whose parts are about to start.
    pub(crate) const fn new() -> Self {
        Self {
            started: Parts::NONE,
            ended: Parts::NONE,
            runtime_ended: false,
            trigger: None,
            is_time_up: false,
            is_broken: false,
            has_failed: false,
            given: Orders {
                begin: false,
                drop_maintenance: false,
                close_first_queue: false,
                stop_stages: false,
                stop_runtime: false,
            },
        }
    }

    /// Of a crawler whose parts never start, since it was told to end before. Only the network
    /// is there to end.
    pub(crate) const fn without_parts() -> Self {
        Self {
            ended: Parts::ALL,
            ..Self::new()
        }
    }

    /// The orders that are due after this, and that have not been given yet.
    pub(crate) fn after(&mut self, happened: Happened) -> Orders {
        match happened {
            Happened::Started(part) => self.started = self.started.and(part),
            Happened::StopAsked | Happened::MaintenanceStops => {}
            Happened::RuntimeEnded { badly } => {
                self.has_failed |= badly;
                self.runtime_ended = true;
            }
            Happened::Ended { part, badly } => {
                self.has_failed |= badly;
                if part != Part::Maintenance && (badly || !self.maintenance_ended()) {
                    self.is_broken = true;
                }
                self.ended = self.ended.and(part);
            }
            // The clock starts with the stop, so no time is up before that.
            Happened::TimeIsUp => self.is_time_up = self.has_begun_to_end(),
        }
        self.trigger = self.trigger.or(happened.ends_the_crawler());
        let due = self.due();
        let new = due.but_not(self.given);
        self.given = self.given.and(due);
        new
    }

    /// What everybody else may know of it.
    pub(crate) const fn lifecycle(&self) -> DhtCrawlerPipelineLifecycle {
        if self.is_over() {
            DhtCrawlerPipelineLifecycle::Stopped
        } else if self.has_begun_to_end() {
            DhtCrawlerPipelineLifecycle::Stopping
        } else if self.started.has_all() {
            DhtCrawlerPipelineLifecycle::Ready
        } else {
            DhtCrawlerPipelineLifecycle::Starting
        }
    }

    /// The first thing that ended the crawler. Nothing that comes later changes it.
    pub(crate) const fn trigger(&self) -> Option<DhtCrawlerPipelineTrigger> {
        self.trigger
    }

    pub(crate) const fn has_begun_to_end(&self) -> bool {
        self.trigger.is_some()
    }

    /// Everything has ended.
    pub(crate) const fn is_over(&self) -> bool {
        self.ended.has_all() && self.runtime_ended
    }

    /// Whether somebody asked for this end, and everything has ended as it should: the queues are
    /// empty, and nothing was dropped.
    pub(crate) fn is_clean(&self) -> bool {
        self.is_over()
            && self.trigger == Some(DhtCrawlerPipelineTrigger::ExternalShutdown)
            && !self.is_broken
            && !self.has_failed
    }

    /// What has to be under way or done by now.
    const fn due(&self) -> Orders {
        let ends = self.has_begun_to_end();
        let (maintenance_ended, all_ended) = (self.maintenance_ended(), self.ended.has_all());
        Orders {
            begin: ends,
            drop_maintenance: self.is_time_up && !maintenance_ended,
            close_first_queue: ends && maintenance_ended,
            stop_stages: (self.is_time_up || self.is_broken) && !all_ended,
            stop_runtime: ends && all_ended,
        }
    }

    const fn maintenance_ended(&self) -> bool {
        self.ended.has(Part::Maintenance)
    }
}

impl Happened {
    /// Of these, the first one begins the stop, whichever it is.
    const fn ends_the_crawler(self) -> Option<DhtCrawlerPipelineTrigger> {
        Some(match self {
            Self::Started(_) | Self::TimeIsUp => return None,
            Self::StopAsked => DhtCrawlerPipelineTrigger::ExternalShutdown,
            Self::RuntimeEnded { .. } => DhtCrawlerPipelineTrigger::Runtime,
            Self::MaintenanceStops
            | Self::Ended {
                part: Part::Maintenance,
                ..
            } => DhtCrawlerPipelineTrigger::Maintenance,
            Self::Ended {
                part: Part::Stage(stage),
                ..
            } => DhtCrawlerPipelineTrigger::Downstream(stage),
        })
    }
}

impl Orders {
    const fn and(self, more: Self) -> Self {
        Self {
            begin: self.begin || more.begin,
            drop_maintenance: self.drop_maintenance || more.drop_maintenance,
            close_first_queue: self.close_first_queue || more.close_first_queue,
            stop_stages: self.stop_stages || more.stop_stages,
            stop_runtime: self.stop_runtime || more.stop_runtime,
        }
    }

    const fn but_not(self, these: Self) -> Self {
        Self {
            begin: self.begin && !these.begin,
            drop_maintenance: self.drop_maintenance && !these.drop_maintenance,
            close_first_queue: self.close_first_queue && !these.close_first_queue,
            stop_stages: self.stop_stages && !these.stop_stages,
            stop_runtime: self.stop_runtime && !these.stop_runtime,
        }
    }
}

impl Parts {
    const NONE: Self = Self(0);
    const ALL: Self = Self(0b111_1111);

    const fn and(self, part: Part) -> Self {
        Self(self.0 | Self::bit(part))
    }

    const fn has(self, part: Part) -> bool {
        self.0 & Self::bit(part) != 0
    }

    const fn has_all(self) -> bool {
        self.0 == Self::ALL.0
    }

    const fn bit(part: Part) -> u8 {
        use DhtCrawlerPipelineDownstreamChild as Stage;
        match part {
            Part::Maintenance => 1,
            Part::Stage(Stage::Triage) => 1 << 1,
            Part::Stage(Stage::GetPeers) => 1 << 2,
            Part::Stage(Stage::RequestMetaInfo) => 1 << 3,
            Part::Stage(Stage::PersistTorrent) => 1 << 4,
            Part::Stage(Stage::Scrape) => 1 << 5,
            Part::Stage(Stage::PersistSource) => 1 << 6,
        }
    }
}
