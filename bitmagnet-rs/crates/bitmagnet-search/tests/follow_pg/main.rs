//! The follow loop on a real PostgreSQL and a real index on disk (issue #56).
//!
//! ```sh
//! BITMAGNET_SEARCH_TEST_DATABASE_URL=postgres://…/bitmagnet_search_follow_test \
//!   cargo test -p bitmagnet-search --test follow_pg -- --ignored --test-threads=1
//! ```
//!
//! `loop_model` also needs `everystate` 0.4.6, or its path in `EVERYSTATE`.

mod cases;
#[path = "../support/disk.rs"]
mod disk;
mod fixture;
mod histories;
mod lane;
mod loop_model;
mod loop_pg;
mod merge_base;
