//! What becomes of a batch that a stage has the database save.
//!
//! The two stages that save share this, so "unknown" can't mean something else in one of
//! them. A stage can't say how many items it has saved: [`Writes::run`] takes that number
//! from the stage's books, and sorts it by the writer's answer. What may only follow a save
//! that is confirmed takes a [`Saved`], and there is no other way to get one.

use std::error::Error;
use std::future::Future;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::stage::Held;

/// Why a writer doesn't say that a batch is saved.
#[derive(Debug, thiserror::Error)]
pub enum DhtBatchWriteError {
    /// Nothing of it is saved.
    #[error("the batch is not saved: {source}")]
    Rejected {
        source: Box<dyn Error + Send + Sync>,
    },
    /// All of it is saved, or nothing, such as when no reply came to a `COMMIT`.
    #[error("unknown whether the batch is saved: {source}")]
    OutcomeUnknown {
        source: Box<dyn Error + Send + Sync>,
    },
}

impl DhtBatchWriteError {
    pub(crate) fn rejected(source: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self::Rejected {
            source: source.into(),
        }
    }

    pub(crate) fn outcome_unknown(source: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self::OutcomeUnknown {
            source: source.into(),
        }
    }
}

/// The writer has confirmed a batch.
pub(crate) struct Saved(());

/// Batches, and the items in them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    pub(crate) batches: u64,
    pub(crate) items: u64,
}

/// Every batch that was sent is in one of the others, unless the writer has not answered.
/// Those that never will are in the stage's books, as `unsure`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WriteCounts {
    pub(crate) sent: Tally,
    pub(crate) saved: Tally,
    pub(crate) rejected: Tally,
    /// Saved or not.
    pub(crate) unknown: Tally,
}

#[derive(Default)]
pub(crate) struct Writes(Mutex<WriteCounts>);

impl Writes {
    /// Runs `write`, which is about all items of the batch that are not [`Held::done`].
    ///
    /// They are done once there is an answer, whatever it is. So if the time is up while the
    /// results of a saved batch wait for the next stage, its items don't count as dropped.
    pub(crate) async fn run<F>(
        &self,
        held: &mut Held<F>,
        write: impl Future<Output = Result<(), DhtBatchWriteError>>,
    ) -> Option<Saved> {
        let items = held.items();
        let count = |tally: &mut Tally| {
            tally.batches += 1;
            tally.items += items as u64;
        };
        count(&mut self.lock().sent);
        let answer = held.act(write).await;
        held.done(items);
        let mut counts = self.lock();
        match answer {
            Ok(()) => {
                count(&mut counts.saved);
                Some(Saved(()))
            }
            Err(error) => {
                tracing::warn!(items, %error, "a batch of the crawler");
                count(match error {
                    DhtBatchWriteError::Rejected { .. } => &mut counts.rejected,
                    DhtBatchWriteError::OutcomeUnknown { .. } => &mut counts.unknown,
                });
                None
            }
        }
    }

    pub(crate) fn counts(&self) -> WriteCounts {
        *self.lock()
    }

    fn lock(&self) -> MutexGuard<'_, WriteCounts> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
