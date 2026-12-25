//! What the ends of the tasks say about the end of the maintenance. There is no task, no channel and no
//! clock in here: the supervisor tells what it sees, in the order in which it sees it.

use super::DhtCrawlerMaintenanceChild as Child;

#[cfg(kani)]
mod proofs;

/// Who has ended, and when.
#[derive(Default)]
pub(super) struct Ends {
    /// The stop came from outside.
    is_asked: bool,
    /// The tasks have been told to stop. Whoever ended before that did so by itself.
    is_told: bool,
    ended_early: Vec<Child>,
    /// A task panicked or was cancelled, so it has no result.
    is_one_lost: bool,
}

/// What is left when all tasks are over.
pub(super) struct Over {
    /// The task whose end stopped the others, or nobody if the stop came from outside.
    pub(super) first: Option<Child>,
    pub(super) ended_early: Vec<Child>,
}

impl Ends {
    /// A stop comes from outside, before any end is seen.
    pub(super) fn ask(&mut self) {
        self.is_asked = true;
    }

    /// The tasks are told to stop. Say this before they can hear it.
    pub(super) fn tell(&mut self) {
        self.is_told = true;
    }

    /// This task has ended with a result.
    pub(super) fn end(&mut self, child: Child) {
        if !self.is_told {
            self.ended_early.push(child);
        }
    }

    /// A task has ended without a result.
    pub(super) fn lose(&mut self) {
        self.is_one_lost = true;
    }

    /// Nothing if a task was lost. Then the maintenance can't end as if all had a result.
    pub(super) fn over(self) -> Option<Over> {
        (!self.is_one_lost).then(|| Over {
            first: match self.ended_early.first() {
                Some(child) if !self.is_asked => Some(*child),
                _ => None,
            },
            ended_early: self.ended_early,
        })
    }
}

/// Whether the stop came from outside and nothing had gone wrong: no task had ended by itself, and none
/// has failed.
pub(super) fn is_good(first: Option<Child>, ended_early: &[Child], has_failed: bool) -> bool {
    first.is_none() && ended_early.is_empty() && !has_failed
}
