//! What a failed receive means for the loop that takes every datagram.
//!
//! It is only arithmetic, without a clock and without the error. No packet can make a receive fail on
//! the socket that the DHT uses, so nothing here depends on what a peer does. See
//! `TokioIpv4UdpReceiver` for the one kind of error that is about a peer.

use std::time::Duration;

use bitmagnet_common::backoff::doubled;

/// So many failed receives in a row mean that the socket is gone.
pub(crate) const GONE_AFTER: u32 = 5;
const FIRST_WAIT_MS: u64 = 100;
const LONGEST_WAIT_MS: u64 = 1_000;

/// How long to wait before the next receive, after `in_a_row` receives have failed.
///
/// `None` means that the socket is gone, and that the loop has to end. That is so one and a half
/// seconds after the first failure.
pub(crate) const fn wait_after(in_a_row: u32) -> Option<Duration> {
    if in_a_row >= GONE_AFTER {
        None
    } else {
        Some(Duration::from_millis(doubled(
            FIRST_WAIT_MS,
            in_a_row,
            LONGEST_WAIT_MS,
        )))
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn four_waits_and_then_the_socket_is_gone() {
        let waits = [0, 1, 2, 3, 4, 5, 6, u32::MAX]
            .map(|in_a_row| wait_after(in_a_row).map(|wait| wait.as_millis()));
        assert_eq!(
            waits,
            [
                Some(100),
                Some(100),
                Some(200),
                Some(400),
                Some(800),
                None,
                None,
                None
            ]
        );
    }
}
