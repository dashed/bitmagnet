//! Fixed, process-local stable Bloom deduplication for sampled DHT info hashes.
//!
//! This is a probabilistic observation filter, not a set. False positives and
//! false negatives are possible. Ordinary observations refresh a hit. For hashes that
//! can rest, a second filter lets hits age. A restart loses both filters and retries.
//! The fixed cell geometry and hash/index derivation match the Go crawler's pinned
//! BoomFilters dependency; exact random decrement offsets and retention age
//! deliberately do not.

use std::collections::HashSet;
#[cfg(test)]
use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
#[cfg(test)]
use std::time::Duration;

use bitmagnet_bloom::{
    DecrementStartSource as BloomDecrementStartSource, RandomDecrementStartSource,
    StableBloomFilter, StableBloomGeometry,
};

use crate::InfoHash;

const CELL_COUNT: usize = 10_000_000;
const BITS_PER_CELL: usize = 2;
const HASH_FUNCTIONS: usize = 5;
const DECREMENT_CELLS: usize = 49;
/// When the retry set fills, the next request clears it before inserting its hash.
const MAX_AGAIN: usize = 10_000;
#[cfg(test)]
const MAX_CELL_VALUE: u8 = 3;
#[cfg(test)]
const CELL_PAYLOAD_BYTES: usize = CELL_COUNT * BITS_PER_CELL / 8;

/// Cloneable, fixed-geometry stable Bloom deduper for v1 info hashes.
///
/// Every clone shares one process-local filter and one random decrement stream.
/// [`Self::test_and_add`] serializes its complete membership test and mutation
/// under a blocking mutex, starts no task, and performs no I/O. A fresh value
/// allocates exactly 2,500,000 bytes for packed cells, excluding ordinary Rust
/// allocation and synchronization overhead.
#[derive(Clone)]
pub(crate) struct DhtInfoHashDeduper {
    inner: Arc<Mutex<DhtInfoHashDeduperState>>,
}

struct DhtInfoHashDeduperState {
    filter: Filter,
    /// Info hashes that the filter knows, and that are new once more all the same.
    again: HashSet<InfoHash>,
}

enum Filter {
    Stable {
        cells: StableBloomFilter,
        decrement_starts: DecrementStartSource,
    },
    /// Forgets each info hash after this time, and not at random. That is for a driver.
    #[cfg(test)]
    Timed {
        time: Duration,
        until: HashMap<InfoHash, tokio::time::Instant>,
    },
}

impl Filter {
    fn test(&self, info_hash: InfoHash) -> bool {
        match self {
            Self::Stable { cells, .. } => cells.test(info_hash.as_bytes()),
            #[cfg(test)]
            Self::Timed { until, .. } => until
                .get(&info_hash)
                .is_some_and(|until| *until > tokio::time::Instant::now()),
        }
    }

    fn add(&mut self, info_hash: InfoHash) {
        match self {
            Self::Stable {
                cells,
                decrement_starts,
            } => {
                cells.add(info_hash.as_bytes(), decrement_starts);
            }
            #[cfg(test)]
            Self::Timed { time, until } => {
                until.insert(info_hash, tokio::time::Instant::now() + *time);
            }
        }
    }

    fn test_and_add(&mut self, info_hash: InfoHash) -> bool {
        match self {
            Self::Stable {
                cells,
                decrement_starts,
            } => cells.test_and_add(info_hash.as_bytes(), decrement_starts),
            #[cfg(test)]
            Self::Timed { .. } => {
                let is_known = self.test(info_hash);
                self.add(info_hash);
                is_known
            }
        }
    }
}

enum DecrementStartSource {
    Random(RandomDecrementStartSource),
    #[cfg(test)]
    Scripted(VecDeque<usize>),
}

impl DhtInfoHashDeduper {
    /// Construct one fresh filter with the fixed Go production geometry.
    pub(crate) fn new() -> Self {
        Self::with_source(DecrementStartSource::Random(
            RandomDecrementStartSource::new(),
        ))
    }

    /// Test whether all membership cells were nonzero, then add the info hash.
    ///
    /// A hit suppresses this observation unless a retry is waiting. The next
    /// observation consumes that retry even if the filter has forgotten the hash.
    /// Both hits and misses refresh the cells.
    pub(crate) fn test_and_add(&self, info_hash: InfoHash) -> bool {
        let mut state = self
            .inner
            .lock()
            .expect("DHT info-hash deduper state lock poisoned");
        let is_known = state.filter.test_and_add(info_hash);
        let again = state.again.remove(&info_hash);
        is_known && !again
    }

    /// A hit without a retry leaves the filter untouched. Other additions can age it
    /// out, but time alone never does. A miss or retry adds the hash.
    pub(crate) fn test_or_add(&self, info_hash: InfoHash) -> bool {
        let mut state = self
            .inner
            .lock()
            .expect("DHT info-hash deduper state lock poisoned");
        let again = state.again.remove(&info_hash);
        if state.filter.test(info_hash) && !again {
            return true;
        }
        state.filter.add(info_hash);
        false
    }

    /// Allow one retry after a lookup ran out of room. Requests for the same
    /// hash coalesce. A restart or the next clear can discard an unused retry.
    pub(crate) fn take_again(&self, info_hash: InfoHash) {
        let mut state = self
            .inner
            .lock()
            .expect("DHT info-hash deduper state lock poisoned");
        if state.again.len() >= MAX_AGAIN {
            state.again.clear();
        }
        state.again.insert(info_hash);
    }

    fn with_source(decrement_starts: DecrementStartSource) -> Self {
        Self::with_filter(Filter::Stable {
            cells: StableBloomFilter::new(deduper_geometry()),
            decrement_starts,
        })
    }

    fn with_filter(filter: Filter) -> Self {
        Self {
            inner: Arc::new(Mutex::new(DhtInfoHashDeduperState {
                filter,
                again: HashSet::new(),
            })),
        }
    }

    /// Forgets each info hash after this time.
    #[cfg(test)]
    pub(crate) fn timed(time: Duration) -> Self {
        Self::with_filter(Filter::Timed {
            time,
            until: HashMap::new(),
        })
    }

    /// For how long it still has this info hash, if it forgets after a time.
    #[cfg(test)]
    pub(crate) fn time_left(&self, info_hash: InfoHash) -> Duration {
        let state = self.inner.lock().unwrap();
        let Filter::Timed { until, .. } = &state.filter else {
            panic!("this filter forgets at random");
        };
        match until.get(&info_hash) {
            Some(until) if !state.again.contains(&info_hash) => {
                until.saturating_duration_since(tokio::time::Instant::now())
            }
            _ => Duration::ZERO,
        }
    }

    /// Start every decrement at the same membership cell of the observed hash.
    #[cfg(test)]
    pub(super) fn aging(hash: InfoHash, steps: usize) -> Self {
        Self::with_decrement_starts(std::iter::repeat_n(hash_indices(hash)[0], steps * 2))
    }

    /// Read the packed cell and retry directly, without another observation.
    #[cfg(test)]
    pub(super) fn cell_and_retry(&self, hash: InfoHash) -> (u8, bool) {
        let state = self.inner.lock().unwrap();
        let Filter::Stable { cells, .. } = &state.filter else {
            panic!("expected the stable filter");
        };
        let index = hash_indices(hash)[0];
        let value = (cells.packed_cells()[index / 4] >> (2 * (index % 4))) & 3;
        (value, state.again.contains(&hash))
    }

    #[cfg(test)]
    fn with_decrement_starts(starts: impl IntoIterator<Item = usize>) -> Self {
        let starts = starts.into_iter().collect::<VecDeque<_>>();
        assert!(
            starts.iter().all(|&start| start < CELL_COUNT),
            "scripted decrement starts must be valid cell indexes"
        );
        Self::with_source(DecrementStartSource::Scripted(starts))
    }
}

impl BloomDecrementStartSource for DecrementStartSource {
    fn next_start(&mut self, cell_count: NonZeroUsize) -> usize {
        match self {
            Self::Random(source) => source.next_start(cell_count),
            #[cfg(test)]
            Self::Scripted(starts) => starts
                .pop_front()
                .expect("scripted decrement start exhausted"),
        }
    }
}

fn deduper_geometry() -> StableBloomGeometry {
    StableBloomGeometry::new(
        CELL_COUNT,
        BITS_PER_CELL as u8,
        HASH_FUNCTIONS,
        DECREMENT_CELLS,
    )
    .expect("fixed DHT info-hash deduper geometry is valid")
}

#[cfg(test)]
fn fnv1_64(bytes: &[u8]) -> u64 {
    bitmagnet_bloom::fnv1_64(bytes)
}

#[cfg(test)]
fn hash_indices(info_hash: InfoHash) -> [usize; HASH_FUNCTIONS] {
    bitmagnet_bloom::hash_indices(info_hash.as_bytes(), deduper_geometry())
        .try_into()
        .expect("fixed hash-function count")
}

#[cfg(test)]
#[path = "dht_info_hash_deduper_parity.rs"]
mod parity;

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};
    use std::thread;

    use super::*;

    fn id(value: &str) -> InfoHash {
        value.parse::<InfoHash>().unwrap()
    }

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn fixed_geometry_is_exact_bounded_and_taskless() {
        assert_eq!(CELL_COUNT, 10_000_000);
        assert_eq!(BITS_PER_CELL, 2);
        assert_eq!(HASH_FUNCTIONS, 5);
        assert_eq!(DECREMENT_CELLS, 49);
        assert_eq!(MAX_CELL_VALUE, 3);
        assert_eq!(CELL_PAYLOAD_BYTES, 2_500_000);
        assert_send_sync::<DhtInfoHashDeduper>();

        let deduper = DhtInfoHashDeduper::new();
        let state = deduper.inner.lock().unwrap();
        let Filter::Stable { cells, .. } = &state.filter else {
            panic!("the crawler has a stable Bloom filter");
        };
        assert_eq!(cells.geometry(), deduper_geometry());
        assert_eq!(cells.packed_cells().len(), CELL_PAYLOAD_BYTES);
    }

    #[test]
    fn fnv1_and_double_hash_vectors_match_go() {
        let vectors = [
            (
                "0000000000000000000000000000000000000000",
                0xee85_fafd_354b_0935,
                [4_110_005, 5_867_954, 7_625_903, 9_383_852, 1_141_801],
            ),
            (
                "00000000000000000000000000000000000000a1",
                0xee85_fafd_354b_0994,
                [4_110_100, 5_868_049, 7_625_998, 9_383_947, 1_141_896],
            ),
            (
                "00000000000000000000000000000000000000b2",
                0xee85_fafd_354b_0987,
                [4_110_087, 5_868_036, 7_625_985, 9_383_934, 1_141_883],
            ),
            (
                "00000000000000000000000000000000000000c3",
                0xee85_fafd_354b_09f6,
                [4_110_198, 5_868_147, 7_626_096, 9_384_045, 1_141_994],
            ),
            (
                "000102030405060708090a0b0c0d0e0f10111213",
                0x122b_1725_fda2_3eb1,
                [5_268_529, 82_390, 4_896_251, 9_710_112, 4_523_973],
            ),
        ];

        for (hex, sum, indices) in vectors {
            let info_hash = id(hex);
            assert_eq!(fnv1_64(info_hash.as_bytes()), sum, "{hex}");
            assert_eq!(hash_indices(info_hash), indices, "{hex}");
        }

        let runtime_indices = [
            hash_indices(id("00000000000000000000000000000000000000a1")),
            hash_indices(id("00000000000000000000000000000000000000b2")),
            hash_indices(id("00000000000000000000000000000000000000c3")),
        ];
        for left in 0..runtime_indices.len() {
            for right in left + 1..runtime_indices.len() {
                assert!(
                    runtime_indices[left]
                        .iter()
                        .all(|index| !runtime_indices[right].contains(index)),
                    "oracle A/B/C membership indexes must be pairwise disjoint"
                );
            }
        }
    }

    #[test]
    fn membership_test_precedes_decrement_and_every_call_restores_maximum() {
        let info_hash = id("00000000000000000000000000000000000000a1");
        let indices = hash_indices(info_hash);
        let deduper = DhtInfoHashDeduper::with_decrement_starts([5_000_000, indices[0], 5_000_000]);

        assert!(!deduper.test_and_add(info_hash));
        assert!(deduper.test_and_add(info_hash));
        assert!(deduper.test_and_add(info_hash));
    }

    #[test]
    fn fresh_observation_is_absent_and_adjacent_duplicate_is_present() {
        let info_hash = id("00000000000000000000000000000000000000a1");
        let deduper = DhtInfoHashDeduper::with_decrement_starts([0, 0]);

        assert!(!deduper.test_and_add(info_hash));
        assert!(deduper.test_and_add(info_hash));
    }

    /// There is a start for each hash that is added, and adding one more would panic.
    #[test]
    fn a_known_hash_is_not_added_again() {
        let info_hash = id("00000000000000000000000000000000000000a1");
        let deduper = DhtInfoHashDeduper::with_decrement_starts([5_000_000, 5_000_000]);

        assert!(!deduper.test_or_add(info_hash));
        assert!(deduper.test_or_add(info_hash));
        assert!(deduper.test_or_add(info_hash));
        deduper.take_again(info_hash);
        assert!(!deduper.test_or_add(info_hash));
        assert!(deduper.test_or_add(info_hash));
    }

    #[test]
    fn scripted_stable_eviction_can_make_a_prior_hash_absent() {
        let victim = id("00000000000000000000000000000000000000a1");
        let filler = InfoHash::ZERO;
        let victim_indices = hash_indices(victim);
        let starts = std::iter::once(5_000_000)
            .chain(
                victim_indices
                    .into_iter()
                    .flat_map(|index| [index, index, index]),
            )
            .chain(std::iter::once(5_000_000));
        let deduper = DhtInfoHashDeduper::with_decrement_starts(starts);

        assert!(!deduper.test_and_add(victim));
        for _ in 0..HASH_FUNCTIONS * usize::from(MAX_CELL_VALUE) {
            let _already_present = deduper.test_and_add(filler);
        }
        assert!(!deduper.test_and_add(victim));
    }

    #[test]
    fn clones_share_state_while_fresh_instances_are_process_local() {
        let info_hash = id("00000000000000000000000000000000000000b2");
        let first = DhtInfoHashDeduper::with_decrement_starts([0, 0]);
        let clone = first.clone();
        let separate = DhtInfoHashDeduper::with_decrement_starts([0]);

        assert!(!first.test_and_add(info_hash));
        assert!(clone.test_and_add(info_hash));
        assert!(!separate.test_and_add(info_hash));
    }

    #[test]
    fn an_info_hash_that_comes_again_is_new_once_more() {
        let info_hash = id("00000000000000000000000000000000000000a1");
        let deduper = DhtInfoHashDeduper::new();
        let again = deduper.clone();
        assert!(!deduper.test_and_add(info_hash));
        again.take_again(info_hash);
        assert!(!deduper.test_and_add(info_hash));
        assert!(deduper.test_and_add(info_hash));

        // Also if the filter did not know it.
        let other = id("00000000000000000000000000000000000000b2");
        again.take_again(other);
        assert!(!deduper.test_and_add(other));
        assert!(deduper.test_and_add(other));
    }

    #[test]
    fn it_remembers_a_limited_number_of_those_that_come_again() {
        let deduper = DhtInfoHashDeduper::new();
        let hash = |number: usize| {
            let mut bytes = [0; 20];
            bytes[..8].copy_from_slice(&(number as u64).to_be_bytes());
            InfoHash::from_slice(&bytes).unwrap()
        };
        let first = hash(0);
        let last = hash(MAX_AGAIN);
        assert!(!deduper.test_and_add(first));
        assert!(!deduper.test_and_add(last));
        for n in 0..MAX_AGAIN {
            deduper.take_again(hash(n));
        }
        assert_eq!(deduper.inner.lock().unwrap().again.len(), MAX_AGAIN);
        deduper.take_again(last);
        assert_eq!(deduper.inner.lock().unwrap().again.len(), 1);
        assert!(deduper.test_and_add(first));
        assert!(!deduper.test_and_add(last));
        assert!(deduper.test_and_add(last));
    }

    #[test]
    fn concurrent_clones_serialize_test_and_add_into_one_miss() {
        const CALLS: usize = 8;
        let info_hash = id("00000000000000000000000000000000000000c3");
        let deduper = DhtInfoHashDeduper::new();
        let barrier = Arc::new(Barrier::new(CALLS));
        let handles = (0..CALLS)
            .map(|_| {
                let deduper = deduper.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    deduper.test_and_add(info_hash)
                })
            })
            .collect::<Vec<_>>();
        let results = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();

        assert_eq!(results.iter().filter(|&&present| !present).count(), 1);
        assert_eq!(results.iter().filter(|&&present| present).count(), 7);
        assert!(deduper.test_and_add(info_hash));
    }
}
