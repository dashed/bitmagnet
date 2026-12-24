//! The real `bitmagnet-parquet` on a real PostgreSQL, and on a disk that loses what was not
//! synced (issue #82).
//!
//! ```sh
//! BITMAGNET_PARQUET_TEST_DATABASE_URL=postgres://…/a_migrated_database \
//!   cargo test -p bitmagnet-parquet --test publish_pg -- --ignored --test-threads=1
//! ```
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]
// Tests write files as they like, and support/ is shared: each program uses a part of it.
#![allow(clippy::disallowed_methods, dead_code)]

mod cases;
#[path = "../support/disk.rs"]
mod disk;
mod histories;
mod seen;
#[path = "../support/traced.rs"]
mod traced;
#[path = "../support/tree.rs"]
mod tree;
mod versions;
#[path = "../support/world.rs"]
mod world;
