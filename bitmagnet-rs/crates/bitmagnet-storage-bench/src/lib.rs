//! Offline read-only snapshot storage footprint inventory, repeatable
//! disposable-restore benchmark + deterministic smoke workload harness (#795),
//! physical file-summary candidate benchmark & Pareto evaluation (#802), and
//! adaptive file-list encoding & data placement evaluator (#807).

pub mod adaptive_bench;
pub mod adaptive_codec;
mod benchmark;
mod cli;
pub mod internal_keys;
mod inventory;
pub mod pg_summary_compare;
mod reconcile;
mod safety;
mod schema;
mod stats;
pub mod summary_bench;
pub mod summary_candidates;
mod validation;
mod workload;

pub use cli::{run_cli, Cli};
