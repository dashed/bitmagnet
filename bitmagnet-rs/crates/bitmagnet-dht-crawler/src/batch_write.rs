//! What becomes of a batch that a stage has the database save.
//!
//! The two stages that save share this, so "unknown" can't mean something else in one of
//! them. A stage can't say how many items it has saved: [`Writes::run`] takes that number
//! from the stage's books, and sorts it by the writer's answer. What may only follow a save
//! that is confirmed takes a [`Saved`], and there is no other way to get one.

use std::error::Error;
use std::future::Future;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::stage::{Held, Rest, Stage};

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

/// What the writer says of the items that were sent to it. That is why they leave, so each
/// stage that saves makes one of its reasons of it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Answer {
    Saved,
    Rejected,
    /// Saved or not.
    Unknown,
}

/// The batches. Each one that was sent is in one of the others, unless the writer has not
/// answered. Those that never get an answer are in the stage's books, as `acts_dropped`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WriteCounts {
    pub(crate) sent: u64,
    pub(crate) items_sent: u64,
    pub(crate) saved: u64,
    pub(crate) rejected: u64,
    pub(crate) unknown: u64,
}

#[derive(Default)]
pub(crate) struct Writes(Mutex<WriteCounts>);

impl Writes {
    /// Runs `write`, which is about all items of the batch that are still at work.
    ///
    /// They leave once there is an answer, whatever it is. So if the time is up while the
    /// results of a saved batch wait for the next stage, its items don't count as dropped.
    pub(crate) async fn run<S>(
        &self,
        held: &mut Held<S>,
        write: impl Future<Output = Result<(), DhtBatchWriteError>>,
    ) -> (Option<Saved>, Rest<S::Reason>)
    where
        S: Stage,
        S::Reason: From<Answer>,
    {
        let items = held.items();
        {
            let mut counts = self.lock();
            counts.sent += 1;
            counts.items_sent += items as u64;
        }
        let answer = match held.act(write).await {
            Ok(()) => Answer::Saved,
            Err(error) => {
                tracing::warn!(items, %error, "a batch of the crawler");
                match error {
                    DhtBatchWriteError::Rejected { .. } => Answer::Rejected,
                    DhtBatchWriteError::OutcomeUnknown { .. } => Answer::Unknown,
                }
            }
        };
        let rest = held.all_leave(answer.into());
        let mut counts = self.lock();
        let (batches, saved) = match answer {
            Answer::Saved => (&mut counts.saved, Some(Saved(()))),
            Answer::Rejected => (&mut counts.rejected, None),
            Answer::Unknown => (&mut counts.unknown, None),
        };
        *batches += 1;
        (saved, rest)
    }

    pub(crate) fn counts(&self) -> WriteCounts {
        *self.lock()
    }

    fn lock(&self) -> MutexGuard<'_, WriteCounts> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
