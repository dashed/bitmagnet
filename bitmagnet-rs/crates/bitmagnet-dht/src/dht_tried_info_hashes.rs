//! Which hashes of a sample go on to a lookup.
//!
//! A process-local filter can suppress a new hash or forget an old one.
//! A lookup that ran out of room can get a retry. If configured, a failed
//! lookup can also start a separate timed rest of up to six hours.
//!
//! Every stage in which a lookup can end says so here, with [`DhtTriedInfoHashes::ended`].
//! Nobody else decides whether a hash gets another turn. How long a rest is, and what is
//! remembered of it, is in `bitmagnet-hash-rest`, where it is proven. This module adds what
//! can't be proven there: the memory, the clock and the secret key.

use std::hash::{BuildHasher, RandomState};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bitmagnet_hash_rest::{ended, group_of, known, Entry, Group, Key, Known};
use tokio::time::Instant;

use crate::dht_info_hash_deduper::DhtInfoHashDeduper;
use crate::InfoHash;

/// How a lookup ends, and which hashes rest.
pub use bitmagnet_hash_rest::{End as DhtLookupEnd, Which as DhtWhichHashesRest};

/// Together they take 128 MiB.
const BUCKETS: usize = 1 << 21;
const PLACES_OF_A_BUCKET: usize = 8;

/// Knows which hashes have had their turn. Every clone has the same memory.
#[derive(Clone)]
pub struct DhtTriedInfoHashes {
    /// Every inspected hash refreshes this filter, even when it is suppressed.
    lately: DhtInfoHashDeduper,
    resting: Option<Arc<Resting>>,
}

struct Resting {
    which: DhtWhichHashesRest,
    /// For groups that can rest, a hit here does not extend its own lifetime.
    /// A hash still in this filter may be suppressed after its timed rest ends.
    lately: DhtInfoHashDeduper,
    /// Another one in each process, so nobody can look for a hash that another is taken for.
    key: RandomState,
    began: Instant,
    /// One bucket after the other.
    entries: Mutex<Box<[Entry]>>,
    places_of_a_bucket: usize,
    counts: Counts,
}

impl DhtTriedInfoHashes {
    /// Without `which`, no hash rests, and nothing more is remembered.
    #[must_use]
    pub fn new(which: Option<DhtWhichHashesRest>) -> Self {
        Self::with_size(which, BUCKETS, PLACES_OF_A_BUCKET)
    }

    fn with_size(
        which: Option<DhtWhichHashesRest>,
        buckets: usize,
        places_of_a_bucket: usize,
    ) -> Self {
        let resting = which.map(|which| {
            Arc::new(Resting {
                which,
                lately: DhtInfoHashDeduper::new(),
                key: RandomState::new(),
                began: Instant::now(),
                entries: Mutex::new(vec![Entry::FREE; buckets * places_of_a_bucket].into()),
                places_of_a_bucket,
                counts: Counts::default(),
            })
        });
        Self {
            lately: DhtInfoHashDeduper::new(),
            resting,
        }
    }

    /// Whether a hash named by the node at `sender` passes this stage.
    /// The later persistent block filter and lookup still decide how triage routes it.
    #[must_use]
    pub fn goes_on(&self, info_hash: InfoHash, sender: IpAddr) -> bool {
        // Also for a hash that rests: this filter forgets faster, the more is added to it, and
        // the others should be treated as if there were no rests.
        let is_known = self.lately.test_and_add(info_hash);
        let Some(resting) = &self.resting else {
            return !is_known;
        };
        let key = resting.key(info_hash, sender);
        let Known { rests, .. } = resting.with_bucket(key, |bucket, now| known(bucket, key, now));
        let went_on_lately = match key.group {
            Group::AsBefore => is_known,
            Group::ByHash | Group::ByAddress => !rests && resting.lately.test_or_add(info_hash),
        };
        let sampled = if rests {
            Sampled::Rests
        } else if went_on_lately {
            Sampled::WentOnLately
        } else {
            Sampled::GoesOn
        };
        resting.counts.sampled[key.group as usize][sampled as usize]
            .fetch_add(1, Ordering::Relaxed);
        matches!(sampled, Sampled::GoesOn)
    }

    /// A lookup of this hash has ended, which the node at `sender` had named. It isn't for a
    /// lookup that ends only because the crawler stops, or for a hash that nobody was asked for.
    pub fn ended(&self, info_hash: InfoHash, sender: IpAddr, end: DhtLookupEnd) {
        let Some(resting) = &self.resting else {
            if end == DhtLookupEnd::NoRoom {
                self.lately.take_again(info_hash);
            }
            return;
        };
        let key = resting.key(info_hash, sender);
        let Known { failures, .. } = resting.with_bucket(key, |bucket, now| {
            let before = known(bucket, key, now);
            ended(bucket, key, now, end);
            before
        });
        // That is no fault of the hash, so it has another turn at once.
        if end == DhtLookupEnd::NoRoom {
            match key.group {
                Group::AsBefore => self.lately.take_again(info_hash),
                Group::ByHash | Group::ByAddress => resting.lately.take_again(info_hash),
            }
        }
        let failures = usize::try_from(failures).expect("it is a small number");
        resting.counts.lookups[key.group as usize][failures][end as usize]
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Nobody was asked for this hash, so the bloom filter forgets it without counting a failure.
    pub fn not_asked(&self, info_hash: InfoHash, sender: IpAddr) {
        let Some(resting) = &self.resting else {
            self.lately.take_again(info_hash);
            return;
        };
        match resting.key(info_hash, sender).group {
            Group::AsBefore => self.lately.take_again(info_hash),
            Group::ByHash | Group::ByAddress => resting.lately.take_again(info_hash),
        }
    }

    #[cfg(test)]
    pub(crate) fn which_for_test(&self) -> Option<DhtWhichHashesRest> {
        self.resting.as_ref().map(|resting| resting.which)
    }

    /// Nothing if no hash can rest, and nothing is counted.
    #[must_use]
    pub fn counts(&self) -> DhtTriedInfoHashesCounts {
        self.resting
            .as_ref()
            .map_or_else(DhtTriedInfoHashesCounts::default, |resting| {
                resting.counts.get()
            })
    }
}

impl Resting {
    fn key(&self, info_hash: InfoHash, sender: IpAddr) -> Key {
        let hash = info_hash.as_bytes();
        let group = group_of(self.which, hash);
        let mark = match group {
            Group::AsBefore | Group::ByHash => self.key.hash_one(hash),
            Group::ByAddress => self.key.hash_one((hash, sender.to_canonical())),
        };
        Key { group, mark }
    }

    fn with_bucket<T>(&self, key: Key, act: impl FnOnce(&mut [Entry], u64) -> T) -> T {
        let now = self.began.elapsed().as_secs() / 60;
        let mut entries = self
            .entries
            .lock()
            .expect("the lock of the resting hashes is poisoned");
        let buckets = entries.len() / self.places_of_a_bucket;
        // The first bits tell the hashes of a bucket from each other, so these are the last ones.
        let bucket = usize::try_from(key.mark % buckets as u64).expect("it is less than a usize");
        let first = bucket * self.places_of_a_bucket;
        act(&mut entries[first..first + self.places_of_a_bucket], now)
    }
}

/// What becomes of a hash of a sample.
#[derive(Clone, Copy)]
enum Sampled {
    GoesOn,
    Rests,
    WentOnLately,
}

const GROUPS: [(Group, &str); 3] = [
    (Group::AsBefore, "as_before"),
    (Group::ByHash, "by_hash"),
    (Group::ByAddress, "by_address"),
];
const SAMPLED: [(Sampled, &str); 3] = [
    (Sampled::GoesOn, "goes_on"),
    (Sampled::Rests, "rests"),
    (Sampled::WentOnLately, "ignored"),
];
const FAILURES: [&str; 5] = ["0", "1", "2", "3", "4+"];
const ENDS: [(DhtLookupEnd, &str); 6] = [
    (DhtLookupEnd::Found, "found"),
    (DhtLookupEnd::Failed, "failed"),
    (DhtLookupEnd::Unreadable, "unreadable"),
    (DhtLookupEnd::Busy, "busy"),
    (DhtLookupEnd::NoAnswer, "no_answer"),
    (DhtLookupEnd::NoRoom, "no_room"),
];

#[derive(Default)]
struct Counts {
    sampled: [[AtomicU64; SAMPLED.len()]; GROUPS.len()],
    lookups: [[[AtomicU64; ENDS.len()]; FAILURES.len()]; GROUPS.len()],
}

/// How many hashes and lookups there were, with the words of the metrics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DhtTriedInfoHashesCounts {
    /// By how the hash rests, and by whether it goes on.
    pub sampled: Vec<([&'static str; 2], u64)>,
    /// By how the hash rests, by how many of its lookups have failed before, and by the end.
    pub lookups: Vec<([&'static str; 3], u64)>,
}

impl Counts {
    fn get(&self) -> DhtTriedInfoHashesCounts {
        let mut counts = DhtTriedInfoHashesCounts::default();
        for (group, of_group) in GROUPS {
            for (sampled, result) in SAMPLED {
                let count = &self.sampled[group as usize][sampled as usize];
                let count = count.load(Ordering::Relaxed);
                counts.sampled.push(([of_group, result], count));
            }
            for (failures, of_failures) in FAILURES.into_iter().enumerate() {
                for (end, result) in ENDS {
                    let count = &self.lookups[group as usize][failures][end as usize];
                    let count = count.load(Ordering::Relaxed);
                    counts
                        .lookups
                        .push(([of_group, of_failures, result], count));
                }
            }
        }
        counts
    }
}

#[cfg(test)]
#[path = "dht_tried_info_hashes_drive.rs"]
mod drive;
#[cfg(test)]
#[path = "dht_tried_info_hashes_stable.rs"]
mod stable;
#[cfg(test)]
#[path = "dht_tried_info_hashes_tests.rs"]
mod tests;
