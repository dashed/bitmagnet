//! Canonical file-search semantics, tri-state partition summary decisions,
//! exact bounded minimax experiment, and CEGIS + Pareto/Minimax offline storage
//! optimizer (`dashed/bitmagnet#794`, `#796`, `#797`, umbrella `#793`).
//!
//! Pure, deterministic decision logic separated from SQL, wire decoding, and
//! clocks so that it can be verified directly by Lean 4, Kani, Z3, and Ephyra.

pub mod cegis;
pub mod design;
pub mod file_filter;
pub mod manifest;
pub mod minimax;
pub mod optimizer;
pub mod repro;
