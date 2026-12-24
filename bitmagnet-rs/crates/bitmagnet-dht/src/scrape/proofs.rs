//! Proofs about the scrape filter of BEP 33, run by Kani. Each holds for every content.
//!
//! BEP 33 sets a bit with "index %= m" and "bloom[index / 8] |= 0x01 << (index % 8)", where `m` is
//! "256 * 8". Which index an address has is not proven here: that comes from SHA-1.

use super::*;

fn bit(filter: &ScrapeBloomFilter, position: usize) -> bool {
    filter.0[position / 8] >> (position % 8) & 1 == 1
}

/// For a string of any length.
#[kani::proof]
fn only_strings_of_256_bytes_are_scrape_filters() {
    let value: &[u8] = kani::arbitrary::any_slice_ref_unbounded();

    match ScrapeBloomFilter::from_slice(value) {
        Ok(filter) => {
            assert_eq!(value.len(), 256);
            let place = kani::any_where(|&place: &usize| place < 256);
            assert_eq!(filter.as_bytes()[place], value[place]);
        }
        Err(error) => {
            assert_ne!(value.len(), 256);
            assert_eq!(error, ScrapeBloomError::InvalidLength(value.len()));
        }
    }
    kani::cover!(value.len() == 255, "a byte short");
    kani::cover!(value.len() == 256, "a filter");
    kani::cover!(value.len() == 257, "a byte long");
}

#[kani::proof]
fn an_index_sets_its_own_bit_and_no_other() {
    let mut filter = ScrapeBloomFilter(kani::any());
    let index: usize = kani::any();
    let position = kani::any_where(|&position: &usize| position < 256 * 8);
    let before = bit(&filter, position);

    filter.set_index(index);

    let own = position == index % (256 * 8);
    assert_eq!(bit(&filter, position), before || own);
    kani::cover!(own && !before && position == 0, "the first bit");
    kani::cover!(own && !before && position == 2047, "the last bit");
    kani::cover!(own && before, "a bit that is set already");
    kani::cover!(!own && !before, "a bit that stays as it is");
}
