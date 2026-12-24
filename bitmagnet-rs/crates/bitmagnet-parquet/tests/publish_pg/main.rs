//! The real `bitmagnet-parquet` on a real PostgreSQL, and on a disk that loses what was not
//! synced (issue #82).
//!
//! ```sh
//! BITMAGNET_PARQUET_TEST_DATABASE_URL=postgres://…/a_migrated_database \
//!   cargo test -p bitmagnet-parquet --test publish_pg -- --ignored --test-threads=1
//! ```
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

mod cases;
#[path = "../support/disk.rs"]
mod disk;
mod histories;
#[path = "../support/traced.rs"]
mod traced;
#[path = "../support/tree.rs"]
mod tree;
#[path = "../support/world.rs"]
mod world;
