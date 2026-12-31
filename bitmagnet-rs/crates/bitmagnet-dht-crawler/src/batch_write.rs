//! What becomes of a batch that a stage has the database save.
//!
//! The two stages that save share this. A writer tries once and says why that has failed ([`SaveError`]).
//! What follows from that is the business of [`SavesInParts`]: the same again, halve it, or give it up.
//! [`Writes`] has a stage's books beside it, and counts. While the database can save nothing, the stage's
//! queue fills up, and [`WriteCounts::not_saving_since`] says why.
//!
//! A stage can't say how many items it has saved: they are taken from the stage's books, and sorted by
//! the writer's answer. What may only follow a save that is confirmed takes a [`Saved`], and there is no
//! other way to get one.
//!
//! The rules are those of `docs/dev/rust-rewrite/spec/crawler_save.spock`.

use std::collections::BTreeSet;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_db::{CanSave, Ended, InTheWay, SaveError, SaveInParts, SavesInParts};
use bitmagnet_dht::InfoHash;
use tokio::time::Instant;

use crate::stage::{Held, Rest, Stage};

/// The pause before the second try, unless the stage says otherwise.
pub(crate) const PAUSE: Duration = Duration::from_secs(1);

/// Saves batches of one kind of item.
#[async_trait]
pub trait DhtBatchWriter<T>: Send + Sync {
    /// Tries once to save the batch. All of it is saved, or nothing. `Ok` says that it is saved, but for
    /// the torrents that it names. Somebody has blocked them, or the database doesn't have them, and what
    /// belongs to a torrent can't be saved without it.
    ///
    /// Every batch gets a call, also an empty one. When the time is up, the call is dropped wherever it
    /// waits.
    async fn write_batch(&self, items: &[T]) -> Result<Vec<InfoHash>, SaveError>;

    /// Has the database save something that has nothing to do with a batch, and says whether it can.
    async fn can_save(&self) -> bool;
}

/// What is saved of one torrent. No two items of a batch are about the same one.
pub(crate) trait OfTorrent: Send + Sync {
    /// Whether it makes no difference if it is saved twice.
    const TWICE_IS_THE_SAME: bool;

    fn torrent(&self) -> InfoHash;
}

/// What the writer has said about a part that is saved: the torrents that it has confirmed, and those that
/// it has left out.
pub(crate) struct Saved {
    submitted: usize,
    torrents: BTreeSet<InfoHash>,
    left_out: Vec<InfoHash>,
}

impl Saved {
    /// A reply names omissions, in no particular order. Derive both
    /// counts and membership from the same part, keeping that reply intact.
    fn from_reply(items: &[impl OfTorrent], left_out: Vec<InfoHash>) -> Self {
        let mut torrents: BTreeSet<_> = items.iter().map(OfTorrent::torrent).collect();
        for torrent in &left_out {
            torrents.remove(torrent);
        }
        Self {
            submitted: items.len(),
            torrents,
            left_out,
        }
    }

    fn confirmed(&self) -> usize {
        self.torrents.len()
    }

    fn omitted(&self) -> usize {
        self.submitted - self.confirmed()
    }

    pub(crate) fn has(&self, torrent: &InfoHash) -> bool {
        self.torrents.contains(torrent)
    }

    pub(crate) fn left_out(&self) -> &[InfoHash] {
        &self.left_out
    }
}

/// What became of an item that was sent to the writer. That is why it leaves, so each stage that saves
/// makes one of its reasons of it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Answer {
    Saved,
    /// Left out of a part that is saved, because the torrent is blocked or the source has no torrent.
    LeftOut,
    /// The writer has not confirmed the part.
    Unconfirmed(Problem),
}

/// Why a part ended without a confirmation. Uncertainty can survive a later refusal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Problem {
    /// The database refuses it, or each try has failed.
    Rejected,
    /// One item took too long by itself.
    TooSlow,
    /// Saved or not.
    Unknown,
}

type Outcome = Result<(), (Problem, SaveError)>;

impl Answer {
    fn of(outcome: &Outcome) -> Self {
        match outcome {
            Ok(()) => Self::Saved,
            Err((problem, _)) => Self::Unconfirmed(*problem),
        }
    }
}

/// Each batch starts with one part. Each split adds one. Outcomes count parts
/// that have ended. At shutdown a batch can still have several unfinished
/// parts, but it adds at most one to the stage's `acts_dropped`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WriteCounts {
    /// The batches.
    pub(crate) sent: u64,
    pub(crate) items_sent: u64,
    pub(crate) halved: u64,
    pub(crate) saved: u64,
    pub(crate) rejected: u64,
    pub(crate) too_slow: u64,
    pub(crate) unknown: u64,
    /// Tries that have failed without fault of the batch.
    pub(crate) busy: u64,
    /// Since when a batch waits for a database that can't save. `None` if none does.
    pub(crate) not_saving_since: Option<Instant>,
}

impl WriteCounts {
    /// Count one terminal part. Only a confirmed part can give rise to scrapes.
    /// For anything else keep both the decision and the last error.
    fn finish(&mut self, end: Ended) -> Outcome {
        let (parts, result) = match end {
            Ended::Saved => (&mut self.saved, Ok(())),
            Ended::Refused(error) => (&mut self.rejected, Err((Problem::Rejected, error))),
            Ended::TooSlow(error) => (&mut self.too_slow, Err((Problem::TooSlow, error))),
            Ended::Unknown(error) => (&mut self.unknown, Err((Problem::Unknown, error))),
        };
        *parts += 1;
        result
    }
}

/// The writes of a stage.
pub(crate) struct Writes {
    in_parts: SavesInParts,
    /// Without what `in_parts` counts.
    counts: Mutex<WriteCounts>,
}

impl Writes {
    /// With the pause before something is tried again. It doubles each time, up to 30 times as much.
    pub(crate) fn new(pause: Duration) -> Self {
        Self {
            in_parts: SavesInParts::new(pause),
            counts: Mutex::default(),
        }
    }

    /// Has the batch saved, whose items are all that are still at work. Calls `on_saved` for each part that
    /// is.
    ///
    /// The items of a part leave once it has ended, however that is. So if the time is up while the results
    /// of a saved part wait for the next stage, its items don't count as dropped. The others count as unsure
    /// if a writer is at work then, or if some of them may be saved already.
    pub(crate) async fn run<S, T>(
        &self,
        held: &mut Held<S>,
        batch: Vec<T>,
        writer: &dyn DhtBatchWriter<T>,
        on_saved: impl FnMut(&mut Held<S>, &Saved) + Send,
    ) -> Rest<S::Reason>
    where
        S: Stage,
        S::Reason: From<Answer>,
        T: OfTorrent,
    {
        let items = held.items();
        debug_assert_eq!(batch.len(), items);
        {
            let mut counts = self.lock();
            counts.sent += 1;
            counts.items_sent += items as u64;
        }
        let mut saving = Saving {
            writes: self,
            held,
            writer,
            on_saved,
            left_out: vec![],
            in_doubt: InDoubt::default(),
            answer: Answer::Unconfirmed(Problem::Unknown),
        };
        let database = Database(writer);
        self.in_parts.save(&mut saving, batch, &database).await;
        Rest::Leave(saving.answer.into())
    }

    pub(crate) fn counts(&self) -> WriteCounts {
        let InTheWay {
            halved,
            busy,
            waiting_since,
        } = self.in_parts.in_the_way();
        WriteCounts {
            halved,
            busy,
            not_saving_since: waiting_since,
            ..*self.lock()
        }
    }

    fn lock(&self) -> MutexGuard<'_, WriteCounts> {
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The database behind a writer.
struct Database<'a, T>(&'a dyn DhtBatchWriter<T>);

impl<T> CanSave for Database<'_, T> {
    async fn can_save(&self) -> bool {
        self.0.can_save().await
    }
}

/// The outstanding items that may already be saved form a prefix. Every try starts at its
/// front, and the next part starts only after this one has left. Between tries the stage
/// counts the outstanding group as unsure if any of that prefix remains.
#[derive(Default)]
struct InDoubt {
    maybe_saved: usize,
}

impl InDoubt {
    /// Restore the stage's uncertainty before a failed try can lead to a wait.
    /// Only a success replaces the omissions for the part that ends.
    fn tried(
        &mut self,
        items: usize,
        tried: Result<Vec<InfoHash>, SaveError>,
        left_out: &mut Vec<InfoHash>,
        mark: impl FnOnce(bool),
    ) -> Result<(), SaveError> {
        if matches!(&tried, Err(SaveError::Unknown(_))) {
            self.maybe_saved = self.maybe_saved.max(items);
        }
        mark(self.maybe_saved > 0);
        *left_out = tried?;
        Ok(())
    }

    fn left(&mut self, items: usize) -> bool {
        self.maybe_saved = self.maybe_saved.saturating_sub(items);
        self.maybe_saved > 0
    }
}

/// A batch on its way, with the books of its stage.
struct Saving<'a, S: Stage, T, G> {
    writes: &'a Writes,
    held: &'a mut Held<S>,
    writer: &'a dyn DhtBatchWriter<T>,
    on_saved: G,
    /// What the last try has left out.
    left_out: Vec<InfoHash>,
    in_doubt: InDoubt,
    /// What became of the last part that has ended.
    answer: Answer,
}

impl<S, T, G> SaveInParts for Saving<'_, S, T, G>
where
    S: Stage,
    S::Reason: From<Answer>,
    T: OfTorrent,
    G: FnMut(&mut Held<S>, &Saved) + Send,
{
    type Item = T;
    const TWICE_IS_THE_SAME: bool = T::TWICE_IS_THE_SAME;

    async fn save(&mut self, items: &[T]) -> Result<(), SaveError> {
        let tried = self.held.act(self.writer.write_batch(items)).await;
        self.in_doubt
            .tried(items.len(), tried, &mut self.left_out, |unsure| {
                self.held.may_have_acted(unsure);
            })
    }

    fn ended(&mut self, items: Vec<T>, end: Ended) {
        let outcome = self.writes.lock().finish(end);
        let answer = Answer::of(&outcome);
        self.answer = answer;
        let Err((_, error)) = outcome else {
            let saved = Saved::from_reply(&items, std::mem::take(&mut self.left_out));
            self.leave(saved.omitted(), Answer::LeftOut);
            self.leave(saved.confirmed(), answer);
            return (self.on_saved)(self.held, &saved);
        };
        self.leave(items.len(), answer);
        if let [item] = &items[..] {
            let info_hash = item.torrent();
            tracing::warn!(%info_hash, %error, "a torrent of the crawler is given up");
        } else {
            tracing::warn!(items = items.len(), %error, "a batch of the crawler is given up");
        }
    }
}

impl<S, T, G> Saving<'_, S, T, G>
where
    S: Stage,
    S::Reason: From<Answer>,
{
    /// So many items have ended. They are the first of those that have not.
    fn leave(&mut self, items: usize, answer: Answer) {
        self.held.leave(items, answer.into());
        self.held.may_have_acted(self.in_doubt.left(items));
    }
}

#[cfg(kani)]
pub(crate) mod proofs;

#[cfg(test)]
mod tests {
    use super::{InfoHash, Saved};
    use crate::persist_source::DhtSourceWrite;

    #[test]
    fn the_saved_part_counts_the_keys_it_confirms() {
        let items = [7, 1, 6, 2, 5].map(|n| {
            let mut key = [0; 20];
            key[19] = n;
            DhtSourceWrite {
                info_hash: InfoHash::from(key),
                seeders: 0,
                leechers: 0,
            }
        });
        // The reply can name the last omission first. Its order must not
        // change what each position contributed to the two counts.
        for mask in 0_u8..(1 << items.len()) {
            let mut omitted = Vec::new();
            for (i, item) in items.iter().enumerate().rev() {
                if mask & (1 << i) != 0 {
                    omitted.push(item.info_hash);
                }
            }
            let saved = Saved::from_reply(&items, omitted.clone());
            assert_eq!(saved.left_out(), omitted, "original reply for mask {mask}");
            assert_eq!(saved.omitted(), omitted.len(), "width for mask {mask}");
            assert_eq!(saved.confirmed(), items.len() - omitted.len());
            for (i, item) in items.iter().enumerate() {
                assert_eq!(
                    saved.has(&item.info_hash),
                    mask & (1 << i) == 0,
                    "saved position {i} for mask {mask}"
                );
            }
        }
    }
}
