//! Offline read-only snapshot storage footprint inventory and repeatable
//! disposable-restore benchmark + deterministic smoke workload harness (#795).

mod benchmark;
mod cli;
mod inventory;
mod reconcile;
mod safety;
mod schema;
mod stats;
mod validation;
mod workload;

pub use cli::{run_cli, Cli};
