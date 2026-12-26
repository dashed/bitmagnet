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
use bitmagnet_dht::Id20;
use tokio::time::Instant;

use crate::stage::Held;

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
    async fn write_batch(&self, items: &[T]) -> Result<Vec<Id20>, SaveError>;

    /// Has the database save something that has nothing to do with a batch, and says whether it can.
    async fn can_save(&self) -> bool;
}

/// What is saved of one torrent. No two items of a batch are about the same one.
pub(crate) trait OfTorrent: Send + Sync {
    /// Whether it makes no difference if it is saved twice.
    const TWICE_IS_THE_SAME: bool;

    fn torrent(&self) -> Id20;
}

/// What the writer has said about a part that is saved: the torrents that it has confirmed, and those that
/// it has left out.
pub(crate) struct Saved {
    torrents: BTreeSet<Id20>,
    left_out: Vec<Id20>,
}

impl Saved {
    pub(crate) fn has(&self, torrent: &Id20) -> bool {
        self.torrents.contains(torrent)
    }

    pub(crate) fn left_out(&self) -> &[Id20] {
        &self.left_out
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
    /// Items of saved parts that the writer has left out.
    pub(crate) left_out: u64,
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

    /// Has the batch saved, whose items are those that are not [`Held::done`] yet. Calls `on_saved` for
    /// each part that is.
    ///
    /// The items of a part are done once it has ended, however that is. So if the time is up while the
    /// results of a saved part wait for the next stage, its items don't count as dropped. The others count
    /// as unsure if a writer is at work then, or if some of them may be saved already.
    pub(crate) async fn run<F: Send, T: OfTorrent>(
        &self,
        held: &mut Held<F>,
        batch: Vec<T>,
        writer: &dyn DhtBatchWriter<T>,
        on_saved: impl FnMut(&mut Held<F>, &Saved) + Send,
    ) {
        debug_assert_eq!(batch.len(), held.items());
        self.lock().sent.add(batch.len());
        let mut saving = Saving {
            writes: self,
            held,
            writer,
            on_saved,
            left_out: vec![],
            maybe_saved: 0,
        };
        let database = Database(writer);
        self.in_parts.save(&mut saving, batch, &database).await;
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

/// A batch on its way, with the books of its stage.
struct Saving<'a, F, T, G> {
    writes: &'a Writes,
    held: &'a mut Held<F>,
    writer: &'a dyn DhtBatchWriter<T>,
    on_saved: G,
    /// What the last try has left out.
    left_out: Vec<Id20>,
    /// How many of the items that have not ended may be saved. They are the first ones, as no part is tried
    /// before those in front of it have ended.
    maybe_saved: usize,
}

impl<F, T, G> SaveInParts for Saving<'_, F, T, G>
where
    F: Send,
    T: OfTorrent,
    G: FnMut(&mut Held<F>, &Saved) + Send,
{
    type Item = T;
    const TWICE_IS_THE_SAME: bool = T::TWICE_IS_THE_SAME;

    async fn save(&mut self, items: &[T]) -> Result<(), SaveError> {
        let tried = self.held.act(self.writer.write_batch(items)).await;
        if matches!(tried, Err(SaveError::Unknown(_))) {
            self.maybe_saved = self.maybe_saved.max(items.len());
        }
        // If the time is up between two tries, the items are not saved, unless one of them did it.
        self.held.may_have_acted(self.maybe_saved > 0);
        self.left_out = tried?;
        Ok(())
    }

    fn ended(&mut self, items: Vec<T>, end: Ended) {
        self.held.done(items.len());
        self.maybe_saved = self.maybe_saved.saturating_sub(items.len());
        self.held.may_have_acted(self.maybe_saved > 0);
        let mut counts = self.writes.lock();
        let (tally, error) = match end {
            Ended::Saved => {
                let mut torrents: BTreeSet<_> = items.iter().map(T::torrent).collect();
                let left_out = std::mem::take(&mut self.left_out);
                for torrent in &left_out {
                    torrents.remove(torrent);
                }
                counts.saved.add(torrents.len());
                counts.left_out += (items.len() - torrents.len()) as u64;
                drop(counts);
                let saved = Saved { torrents, left_out };
                return (self.on_saved)(self.held, &saved);
            }
            Ended::Refused(error) => (&mut counts.rejected, error),
            Ended::TooSlow(error) => (&mut counts.too_slow, error),
            Ended::Unknown(error) => (&mut counts.unknown, error),
        };
        tally.add(items.len());
        drop(counts);
        if let [item] = &items[..] {
            let info_hash = item.torrent();
            tracing::warn!(%info_hash, %error, "a torrent of the crawler is given up");
        } else {
            tracing::warn!(items = items.len(), %error, "a batch of the crawler is given up");
        }
    }
}
