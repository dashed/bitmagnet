//! What becomes of a batch that a stage has the database save.
//!
//! The two stages that save share this. A writer tries once and says why that has failed
//! ([`DhtBatchWriteError`]). What follows from that is decided in `bitmagnet-save-tries`: the same again,
//! halve it, or give it up. [`Writes::run`] has the batch, the writer and the clock, does what the decision
//! says, and counts. While the database can save nothing, the stage's queue fills up, and
//! [`WriteCounts::not_saving_since`] says why.
//!
//! A stage can't say how many items it has saved: they are taken from the stage's books, and sorted by
//! the writer's answer. What may only follow a save that is confirmed takes a [`Saved`], and there is no
//! other way to get one.
//!
//! The rules are those of `docs/dev/rust-rewrite/spec/crawler_save.spock`.

use std::collections::BTreeSet;
use std::error::Error;
use std::future::Future;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_common::backoff::doubled;
use bitmagnet_dht::Id20;
use bitmagnet_save_tries::{Answer, End, Next, Step, Trying};
use tokio::time::Instant;

use crate::stage::Held;

/// The pause before the second try, unless the stage says otherwise.
pub(crate) const PAUSE: Duration = Duration::from_secs(1);
/// So many times the first pause is the longest.
const LONGEST_PAUSE: u64 = 30;

type Source = Box<dyn Error + Send + Sync>;

/// Why one try has not saved a batch, as far as a writer can tell.
#[derive(Debug, thiserror::Error)]
pub enum DhtBatchWriteError {
    /// Nothing of it is saved, and the batch is not to blame. The next one would fail as well.
    #[error("the database is busy, or out of reach: {source}")]
    Busy { source: Source },
    /// Nothing of it is saved. It has something that can't be saved.
    #[error("the batch is refused: {source}")]
    Rejected { source: Source },
    /// Nothing of it is saved. It needs more time or memory than it gets.
    #[error("the batch is too much at once: {source}")]
    TooMuch { source: Source },
    /// Nothing of it is saved, and why says little about the batch.
    #[error("the batch is not saved: {source}")]
    Failed { source: Source },
    /// All of it is saved, or nothing, such as when no reply came to a `COMMIT`.
    #[error("unknown whether the batch is saved: {source}")]
    OutcomeUnknown { source: Source },
}

impl DhtBatchWriteError {
    fn answer(&self) -> Answer {
        match self {
            Self::Busy { .. } => Answer::Busy,
            Self::Rejected { .. } => Answer::Rejected,
            Self::TooMuch { .. } => Answer::TooMuch,
            Self::Failed { .. } => Answer::Failed,
            Self::OutcomeUnknown { .. } => Answer::Unknown,
        }
    }

    pub(crate) fn rejected(source: impl Into<Source>) -> Self {
        Self::Rejected {
            source: source.into(),
        }
    }
}

/// Saves batches of one kind.
#[async_trait]
pub trait DhtBatchWriter<B>: Send + Sync {
    /// Tries once to save the batch. All of it is saved, or nothing. `Ok` says that it is saved, but for
    /// the torrents that it names: the database doesn't have them, or not any more, and what belongs to a
    /// torrent can't be saved without it.
    ///
    /// Every batch gets a call, also an empty one. When the time is up, the call is dropped wherever it
    /// waits.
    async fn write_batch(&self, batch: &B) -> Result<Vec<Id20>, DhtBatchWriteError>;

    /// Has the database save something that has nothing to do with a batch, and says whether it can.
    async fn can_save(&self) -> bool;
}

/// What a stage has saved in one go.
pub(crate) trait SavedTogether: Sized + Send + Sync {
    /// Whether it makes no difference if it is saved twice.
    const MAY_BE_SAVED_TWICE: bool;

    /// The torrents of its items. No two items have the same.
    fn torrents(&self) -> Vec<Id20>;

    /// Its first items, so many, and the others. There are some of both.
    fn cut(self, first: usize) -> (Self, Self);
}

/// The items that the writer has confirmed.
pub(crate) struct Saved(BTreeSet<Id20>);

impl Saved {
    pub(crate) fn has(&self, torrent: &Id20) -> bool {
        self.0.contains(torrent)
    }
}

/// Batches or parts of them, and the items in them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    pub(crate) batches: u64,
    pub(crate) items: u64,
}

impl Tally {
    fn add(&mut self, items: usize) {
        self.batches += 1;
        self.items += items as u64;
    }
}

/// Every item that was sent is in one of the others, unless its writer has not answered. Those that never
/// will are in the stage's books, as `unsure`. So is every part: there is one for each batch, and one more
/// for each time that something was halved.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WriteCounts {
    pub(crate) sent: Tally,
    pub(crate) halved: u64,
    pub(crate) saved: Tally,
    /// Items of saved parts that were left out, as the database doesn't have the torrent.
    pub(crate) without_torrent: u64,
    /// The database refuses it, or each try has failed.
    pub(crate) rejected: Tally,
    /// One item took too long by itself.
    pub(crate) too_slow: Tally,
    /// Saved or not.
    pub(crate) unknown: Tally,
    /// Tries that have failed without fault of the batch.
    pub(crate) busy: u64,
    /// Since when a batch waits for a database that can't save. `None` if none does.
    pub(crate) not_saving_since: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct Writes(Mutex<WriteCounts>);

impl Writes {
    /// Has the batch saved, whose items are those that are not [`Held::done`] yet. Calls `on_saved` for
    /// each part that is.
    ///
    /// The items of a part are done once it has ended, however that is. So if the time is up while the
    /// results of a saved part wait for the next stage, its items don't count as dropped. The others count
    /// as unsure if a writer is at work then.
    pub(crate) async fn run<F, B: SavedTogether>(
        &self,
        held: &mut Held<F>,
        batch: B,
        writer: &dyn DhtBatchWriter<B>,
        pause: Duration,
        mut on_saved: impl FnMut(&mut Held<F>, &Saved) + Send,
    ) {
        debug_assert_eq!(batch.torrents().len(), held.items());
        self.lock().sent.add(held.items());
        let first = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
        let longest = first.saturating_mul(LONGEST_PAUSE);
        let mut tries = 0;
        let mut current = batch;
        // What comes after the current part. The next one is the last.
        let mut open = vec![];
        let mut trying = Trying::new(held.items() as u64, B::MAY_BE_SAVED_TWICE);
        loop {
            let torrents = current.torrents();
            debug_assert_eq!(torrents.len() as u64, trying.items());
            let mut left_out = vec![];
            let answer = match held.act(writer.write_batch(&current)).await {
                Ok(torrents) => {
                    left_out = torrents;
                    Answer::Saved
                }
                Err(error) => {
                    tracing::warn!(items = torrents.len(), %error, "a batch of the crawler");
                    error.answer()
                }
            };
            let next = match trying.answered(answer) {
                Step::Ask(asking) => {
                    let can_save = Self::wait(held, asking.maybe_saved(), writer.can_save()).await;
                    asking.answered(can_save)
                }
                Step::Go(next) => next,
            };
            trying = match next {
                Next::Again { trying, is_busy } => {
                    if is_busy {
                        let mut counts = self.lock();
                        counts.busy += 1;
                        counts.not_saving_since.get_or_insert_with(Instant::now);
                    }
                    tries += 1;
                    let pause = Duration::from_millis(doubled(first, tries, longest));
                    if !pause.is_zero() {
                        Self::wait(held, trying.maybe_saved(), tokio::time::sleep(pause)).await;
                    }
                    trying
                }
                Next::Halve { trying, first } => {
                    self.lock().halved += 1;
                    let (part, other) = current.cut(first as usize);
                    open.push(other);
                    (current, tries) = (part, 0);
                    trying
                }
                Next::Ended { end, next } => {
                    held.done(torrents.len());
                    if let Some(saved) = self.ended(end, torrents, &left_out) {
                        on_saved(held, &saved);
                    }
                    let (Some(trying), Some(part)) = (next, open.pop()) else {
                        return;
                    };
                    (current, tries) = (part, 0);
                    trying
                }
            };
        }
    }

    /// Counts the items of a part that has ended, and says which of them are saved, if it is.
    fn ended(&self, end: End, torrents: Vec<Id20>, left_out: &[Id20]) -> Option<Saved> {
        let mut counts = self.lock();
        counts.not_saving_since = None;
        let tally = match end {
            End::Saved => {
                let mut saved = BTreeSet::from_iter(torrents);
                let all = saved.len();
                for torrent in left_out {
                    saved.remove(torrent);
                }
                counts.saved.add(saved.len());
                counts.without_torrent += (all - saved.len()) as u64;
                return Some(Saved(saved));
            }
            End::Rejected => &mut counts.rejected,
            End::TooSlow => &mut counts.too_slow,
            End::Unknown => &mut counts.unknown,
        };
        tally.add(torrents.len());
        drop(counts);
        if let [info_hash] = torrents[..] {
            tracing::warn!(%info_hash, ?end, "a torrent of the crawler is given up");
        } else {
            tracing::warn!(
                items = torrents.len(),
                ?end,
                "a batch of the crawler is given up"
            );
        }
        None
    }

    /// Between two tries. If the time is up meanwhile, the items are not saved, unless an earlier try has
    /// saved them.
    async fn wait<F, T>(held: &mut Held<F>, maybe_saved: bool, what: impl Future<Output = T>) -> T {
        if maybe_saved {
            held.act(what).await
        } else {
            what.await
        }
    }

    pub(crate) fn counts(&self) -> WriteCounts {
        *self.lock()
    }

    fn lock(&self) -> MutexGuard<'_, WriteCounts> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
