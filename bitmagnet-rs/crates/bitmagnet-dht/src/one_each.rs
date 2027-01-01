//! One of each at a time.
//!
//! Some lanes, each a bounded queue to the workers of one stage. A lane has at most one item of each
//! key, from the offer until the work on it has ended.
//!
//! What a lane sends is [`Held`]: the item together with the [`Permit`] for its key. Only this module
//! makes one, so nobody can queue an item without a permit. Nobody can forget to give one back either.
//! It comes back when it is dropped: when the work ends, also by a panic or an abort, when an offer is
//! given up, and when a queue is dropped with what is still in it. A worker has to keep the item until
//! it is done, and that is all that it has to do.
//!
//! The rules are in `docs/dev/rust-rewrite/spec/one_question.spock`,
//! `docs/dev/rust-rewrite/spec/one_question/OneQuestion.tla`, and
//! `bitmagnet-lean/Bitmagnet/Crawler/OneEach.lean`.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::mpsc;

use crate::queue::QueueLength;

/// Why an item was not queued.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub(crate) enum NotQueued {
    /// An item with this key is queued already, or a worker has it.
    #[error("one with this key is there already")]
    AlreadyThere,
    /// Nobody takes items any more.
    #[error("the receiver is closed")]
    Closed,
}

/// The keys that each lane has. A bit stands for a lane.
struct Permits<K>(Arc<Mutex<HashMap<K, u8>>>);

impl<K> Clone for Permits<K> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<K: Copy + Eq + Hash> Permits<K> {
    fn none() -> Self {
        Self(Arc::default())
    }

    /// Nothing that is done with the lock can leave the map half changed.
    fn lock(&self) -> MutexGuard<'_, HashMap<K, u8>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The key in all of these lanes, or in none.
    fn take(&self, key: K, lanes: u8) -> Result<Permit<K>, NotQueued> {
        let mut permits = self.lock();
        let has = permits.get(&key).copied().unwrap_or_default();
        if has & lanes != 0 {
            return Err(NotQueued::AlreadyThere);
        }
        permits.insert(key, has | lanes);
        Ok(Permit {
            key,
            lanes,
            of: self.clone(),
        })
    }

    fn give_back(&self, key: K, lanes: u8) {
        let mut permits = self.lock();
        let left = permits.get(&key).copied().unwrap_or_default() & !lanes;
        if left == 0 {
            permits.remove(&key);
        } else {
            permits.insert(key, left);
        }
    }
}

/// Whoever has this has the key in these lanes. There is no other way to give it back than to drop it.
struct Permit<K: Copy + Eq + Hash> {
    key: K,
    lanes: u8,
    of: Permits<K>,
}

impl<K: Copy + Eq + Hash> Permit<K> {
    fn keep_only(&mut self, lane: u8) {
        self.of.give_back(self.key, self.lanes & !lane);
        self.lanes &= lane;
    }

    fn release(&mut self, lane: u8) {
        self.of.give_back(self.key, self.lanes & lane);
        self.lanes &= !lane;
    }
}

impl<K: Copy + Eq + Hash> Drop for Permit<K> {
    fn drop(&mut self) {
        self.of.give_back(self.key, self.lanes);
    }
}

/// An item from a lane. The lane takes no other one with this key until this is dropped.
pub(crate) struct Held<K: Copy + Eq + Hash, T> {
    item: T,
    permit: Permit<K>,
}

impl<K: Copy + Eq + Hash, T> Held<K, T> {
    /// The key when it was offered. The item can have another one by now.
    pub(crate) fn key(&self) -> K {
        self.permit.key
    }

    /// One that never was in a lane.
    #[cfg(test)]
    pub(crate) fn alone(key: K, item: T) -> Self {
        let permit = Permits::none().take(key, 1).expect("nobody has it");
        Self { item, permit }
    }
}

impl<K: Copy + Eq + Hash, T> Deref for Held<K, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.item
    }
}

/// Three lanes that know of each other.
pub(crate) struct OneEach<K: Copy + Eq + Hash, T> {
    lanes: [Lane<K, T>; 3],
    next_lane: AtomicUsize,
}

/// Where the workers of a lane take their items.
pub(crate) type Receiver<K, T> = mpsc::Receiver<Held<K, T>>;

impl<K: Copy + Eq + Hash, T> OneEach<K, T> {
    pub(crate) fn new(capacities: [NonZeroUsize; 3]) -> (Self, [Receiver<K, T>; 3]) {
        let permits = Permits::none();
        let lane = |number: usize| {
            let (queue, receiver) = mpsc::channel(capacities[number].get());
            let lane = Lane {
                permits: permits.clone(),
                bit: 1 << number,
                queue,
            };
            (lane, receiver)
        };
        let ((a, for_a), (b, for_b), (c, for_c)) = (lane(0), lane(1), lane(2));
        (
            Self {
                lanes: [a, b, c],
                next_lane: AtomicUsize::new(0),
            },
            [for_a, for_b, for_c],
        )
    }

    pub(crate) fn lanes(&self) -> &[Lane<K, T>; 3] {
        &self.lanes
    }

    /// Queues the item in the lane that has room first, rotating the starting lane when several
    /// have room so work spreads evenly and deterministically across open lanes. It does so only
    /// if none of them has the key. It answers with the number of the lane.
    pub(crate) async fn offer_to_any(&self, key: K, item: T) -> Result<usize, NotQueued> {
        let [a, b, c] = &self.lanes;
        let with_workers = self.lanes.iter().filter(|lane| !lane.queue.is_closed());
        let mut permit = a
            .permits
            .take(key, with_workers.map(|lane| lane.bit).sum())?;
        loop {
            let start = self.next_lane.fetch_add(1, Ordering::Relaxed) % 3;
            let (number, room) = match start {
                0 => tokio::select! {
                    biased;
                    room = a.queue.reserve(), if !a.queue.is_closed() => (0, room),
                    room = b.queue.reserve(), if !b.queue.is_closed() => (1, room),
                    room = c.queue.reserve(), if !c.queue.is_closed() => (2, room),
                    else => return Err(NotQueued::Closed),
                },
                1 => tokio::select! {
                    biased;
                    room = b.queue.reserve(), if !b.queue.is_closed() => (1, room),
                    room = c.queue.reserve(), if !c.queue.is_closed() => (2, room),
                    room = a.queue.reserve(), if !a.queue.is_closed() => (0, room),
                    else => return Err(NotQueued::Closed),
                },
                _ => tokio::select! {
                    biased;
                    room = c.queue.reserve(), if !c.queue.is_closed() => (2, room),
                    room = a.queue.reserve(), if !a.queue.is_closed() => (0, room),
                    room = b.queue.reserve(), if !b.queue.is_closed() => (1, room),
                    else => return Err(NotQueued::Closed),
                },
            };
            // Otherwise the workers of this lane are gone since, and it is left to the others.
            if let Ok(room) = room {
                permit.keep_only(self.lanes[number].bit);
                room.send(Held { item, permit });
                return Ok(number);
            }
            permit.release(self.lanes[number].bit);
        }
    }
}

/// Where items are offered to a lane. All clones share its queue.
pub(crate) struct Lane<K: Copy + Eq + Hash, T> {
    permits: Permits<K>,
    bit: u8,
    queue: mpsc::Sender<Held<K, T>>,
}

impl<K: Copy + Eq + Hash, T> Clone for Lane<K, T> {
    fn clone(&self) -> Self {
        Self {
            permits: self.permits.clone(),
            bit: self.bit,
            queue: self.queue.clone(),
        }
    }
}

impl<K: Copy + Eq + Hash, T> Lane<K, T> {
    /// Waits for room, and keeps it. The key counts as there from now on.
    pub(crate) async fn reserve(&self, key: K, item: T) -> Result<Place<K, T>, NotQueued> {
        if self.queue.is_closed() {
            return Err(NotQueued::Closed);
        }
        let permit = self.permits.take(key, self.bit)?;
        let room = self.queue.clone().reserve_owned().await;
        Ok(Place {
            room: room.map_err(|_closed| NotQueued::Closed)?,
            held: Held { item, permit },
        })
    }

    /// Waits until its workers are gone.
    pub(crate) async fn closed(&self) {
        self.queue.closed().await;
    }

    /// The keys that the lane has now: queued, at work, or waiting for room.
    pub(crate) fn keys(&self) -> HashSet<K> {
        let permits = self.permits.lock();
        let ours = permits.iter().filter(|(_, lanes)| *lanes & self.bit != 0);
        ours.map(|(key, _)| *key).collect()
    }

    /// The same queue, but nobody else knows of its permits.
    #[cfg(test)]
    pub(crate) fn without_permits(&self) -> Self {
        Self {
            permits: Permits::none(),
            ..self.clone()
        }
    }
}

impl<K: Copy + Eq + Hash + Send + 'static, T: Send + 'static> Lane<K, T> {
    /// How many items wait in this lane, without keeping the lane open.
    pub(crate) fn length(&self) -> QueueLength {
        QueueLength::from_mpsc(self.queue.downgrade(), self.queue.max_capacity())
    }
}

/// Room for an item that is not queued yet. If it is dropped, room and key are free again.
pub(crate) struct Place<K: Copy + Eq + Hash, T> {
    room: mpsc::OwnedPermit<Held<K, T>>,
    held: Held<K, T>,
}

impl<K: Copy + Eq + Hash, T> Place<K, T> {
    /// Queues the item, also if the receiver was closed in the meantime.
    pub(crate) fn fill(self) {
        drop(self.room.send(self.held));
    }
}

#[cfg(test)]
#[path = "one_each_tests.rs"]
mod tests;
