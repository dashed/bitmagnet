//! Property tests that compare the Rust port with the running Go code.
//!
//! The other parity tests replay recorded Go answers, so they only cover
//! inputs that somebody chose. Here [`names`] generates the input,
//! [`oracle`] asks the real Go functions, and `tests/live_parity.rs` fails
//! with the smallest input on which the two disagree.

pub mod names;
pub mod oracle;
pub mod torrents;
