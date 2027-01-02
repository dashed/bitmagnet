//! Canonical file-search semantics, tri-state partition summary decisions, and
//! exact bounded minimax experiment (`dashed/bitmagnet#794`, `#797`, umbrella `#793`).
//!
//! Pure, deterministic decision logic separated from SQL, wire decoding, and
//! clocks so that it can be verified directly by Lean 4, Kani, and Ephyra.

pub mod file_filter;
pub mod minimax;
