//! How a node tells how many have a torrent (BEP 33): a filter with their addresses.

use sha1::{Digest as _, Sha1};

const BITS: usize = 256 * 8;

/// The filter of a node that has heard of so many. Two filters of the same number are the same.
#[must_use]
pub fn filter_of(count: u8) -> [u8; BITS / 8] {
    let mut filter = [0; BITS / 8];
    for number in 0..count {
        let hash = Sha1::digest([10, 0, 0, number]);
        for pair in [[hash[0], hash[1]], [hash[2], hash[3]]] {
            let bit = usize::from(u16::from_le_bytes(pair)) % BITS;
            filter[bit / 8] |= 1 << (bit % 8);
        }
    }
    filter
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_filter_has_two_bits_for_each() {
        let ones = |count| -> u32 { filter_of(count).iter().map(|byte| byte.count_ones()).sum() };
        assert_eq!(ones(0), 0);
        assert_eq!(ones(1), 2);
        // Few of them meet.
        assert!((90..=100).contains(&ones(50)), "{}", ones(50));
    }
}
