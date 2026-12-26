//! What becomes of a batch that a stage has the database save.
//!
//! The two stages that save share this. A writer tries once and says why that has failed
//! ([`DhtBatchWriteError`]). [`Writes::run`] decides what follows from it:
//!
//! - **It says nothing about the batch**, such as a lock that somebody keeps, or a deadlock. The same
//!   batch again, for as long as it takes. Meanwhile the stage's queue fills up, and
//!   [`WriteCounts::not_saving_since`] says why.
//! - **The batch is to blame**, and maybe only one item in it. It is halved, down to one item, so no item
//!   is lost because of another one.
//! - **It doesn't say**, such as a broken connection. The same batch again. After three times the batch is
//!   to blame.
//!
//! Before an item is given up that the database has not refused, the database has to save something else.
//! If it can't, that was the reason, and the item stays. A batch that may be saved already is not halved,
//! and if no later try succeeds, what became of it stays unknown.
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
use tokio::time::Instant;

use crate::stage::{Held, Rest, Stage};

/// How often the same items are tried before they are to blame.
const TRIES: u32 = 3;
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

    /// The first half and the second. Only called if it has two items or more. None of the halves is
    /// empty.
    fn halves(self) -> (Self, Self);
}

/// The items that the writer has confirmed.
pub(crate) struct Saved(BTreeSet<Id20>);

impl Saved {
    pub(crate) fn has(&self, torrent: &Id20) -> bool {
        self.0.contains(torrent)
    }
}

/// What became of an item that was sent to the writer. That is why it leaves, so each stage that saves
/// makes one of its reasons of it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Answer {
    Saved,
    /// Left out of a part that is saved, as the database doesn't have the torrent.
    WithoutTorrent,
    /// The database refuses it, or each try has failed.
    Rejected,
    /// One item took too long by itself.
    TooSlow,
    /// Saved or not.
    Unknown,
}

/// The parts of batches. There is one for each batch, and one more for each time that something was halved.
/// Every part is in one of the others, unless its writer has not answered. Those that never will are in the
/// stage's books, as `acts_dropped`. What became of the items is in the books too.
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

/// How a try ends for the items of a part.
#[derive(Debug, PartialEq, Eq)]
enum End {
    /// But for these torrents.
    Saved(Vec<Id20>),
    Halved,
    Rejected,
    TooSlow,
    Unknown,
}

#[derive(Default)]
pub(crate) struct Writes(Mutex<WriteCounts>);

impl Writes {
    /// Has the batch saved, whose items are all that are still at work. Calls `on_saved` for each part that
    /// is.
    ///
    /// The items of a part leave once it has ended, however that is. So if the time is up while the results
    /// of a saved part wait for the next stage, its items don't count as dropped. The others count as unsure
    /// if a writer is at work then.
    pub(crate) async fn run<S, B>(
        &self,
        held: &mut Held<S>,
        batch: B,
        writer: &dyn DhtBatchWriter<B>,
        pause: Duration,
        mut on_saved: impl FnMut(&mut Held<S>, &Saved) + Send,
    ) -> Rest<S::Reason>
    where
        S: Stage,
        S::Reason: From<Answer>,
        B: SavedTogether,
    {
        let items = held.items();
        debug_assert_eq!(batch.torrents().len(), items);
        {
            let mut counts = self.lock();
            counts.sent += 1;
            counts.items_sent += items as u64;
        }
        let mut part = batch;
        // The next one is the last.
        let mut later = Vec::new();
        loop {
            let torrents = part.torrents();
            let end = self.save(held, &part, torrents.len(), writer, pause).await;
            let Some(answer) = self.count(&end) else {
                let (first, second) = part.halves();
                later.push(second);
                part = first;
                continue;
            };
            if let End::Saved(left_out) = end {
                let mut saved = BTreeSet::from_iter(torrents);
                let all = saved.len();
                for torrent in &left_out {
                    saved.remove(torrent);
                }
                held.leave(all - saved.len(), Answer::WithoutTorrent.into());
                held.leave(saved.len(), answer.into());
                on_saved(held, &Saved(saved));
            } else {
                held.leave(torrents.len(), answer.into());
                if let [info_hash] = torrents[..] {
                    tracing::warn!(%info_hash, ?answer, "a torrent of the crawler is given up");
                } else {
                    tracing::warn!(
                        items = torrents.len(),
                        ?answer,
                        "a batch of the crawler is given up"
                    );
                }
            }
            match later.pop() {
                Some(next) => part = next,
                None => return Rest::Leave(answer.into()),
            }
        }
    }

    /// Counts the end of a part, and says why its items leave. `None` if they are still to be saved, in its
    /// halves.
    fn count(&self, end: &End) -> Option<Answer> {
        let mut counts = self.lock();
        let (parts, answer) = match end {
            End::Halved => {
                counts.halved += 1;
                return None;
            }
            End::Saved(_) => (&mut counts.saved, Answer::Saved),
            End::Rejected => (&mut counts.rejected, Answer::Rejected),
            End::TooSlow => (&mut counts.too_slow, Answer::TooSlow),
            End::Unknown => (&mut counts.unknown, Answer::Unknown),
        };
        *parts += 1;
        counts.not_saving_since = None;
        Some(answer)
    }

    /// Tries to save a part until it is clear what becomes of it.
    async fn save<S: Stage, B: SavedTogether>(
        &self,
        held: &mut Held<S>,
        part: &B,
        items: usize,
        writer: &dyn DhtBatchWriter<B>,
        pause: Duration,
    ) -> End {
        let is_one = items <= 1;
        let mut maybe_saved = false;
        let mut failed = 0;
        let first = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
        let mut tries = 0;
        loop {
            let error = match held.act(writer.write_batch(part)).await {
                Ok(left_out) => return End::Saved(left_out),
                Err(error) => error,
            };
            tracing::warn!(items, %error, "a batch of the crawler");
            maybe_saved |= matches!(error, DhtBatchWriteError::OutcomeUnknown { .. });
            if maybe_saved && !B::MAY_BE_SAVED_TWICE {
                return End::Unknown;
            }
            let is_busy = match error {
                DhtBatchWriteError::Busy { .. } => true,
                DhtBatchWriteError::Rejected { .. } if !maybe_saved => {
                    return if is_one { End::Rejected } else { End::Halved };
                }
                DhtBatchWriteError::TooMuch { .. } if !maybe_saved && !is_one => {
                    return End::Halved;
                }
                _ if !Self::wait(held, maybe_saved, writer.can_save()).await => true,
                DhtBatchWriteError::TooMuch { .. } if !maybe_saved => return End::TooSlow,
                _ => {
                    failed += 1;
                    if failed == TRIES {
                        return match (maybe_saved, is_one) {
                            (true, _) => End::Unknown,
                            (false, true) => End::Rejected,
                            (false, false) => End::Halved,
                        };
                    }
                    false
                }
            };
            if is_busy {
                let mut counts = self.lock();
                counts.busy += 1;
                counts.not_saving_since.get_or_insert_with(Instant::now);
            }
            tries += 1;
            let longest = first.saturating_mul(LONGEST_PAUSE);
            let pause = Duration::from_millis(doubled(first, tries, longest));
            let pause = async {
                if pause.is_zero() {
                    // A task that never waits can't be dropped, and then the stage could not end.
                    tokio::task::yield_now().await;
                } else {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "the shared wait after a failure"
                    )]
                    tokio::time::sleep(pause).await;
                }
            };
            Self::wait(held, maybe_saved, pause).await;
        }
    }

    /// Between two tries. If the time is up meanwhile, the items are not saved, unless an earlier try has
    /// saved them.
    async fn wait<S: Stage, T>(
        held: &mut Held<S>,
        maybe_saved: bool,
        what: impl Future<Output = T>,
    ) -> T {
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
