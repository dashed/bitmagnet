//! The follow loop on a real PostgreSQL and a real index on disk (issue #56).
//!
//! ```sh
//! BITMAGNET_SEARCH_TEST_DATABASE_URL=postgres://…/bitmagnet_search_follow_test \
//!   cargo test -p bitmagnet-search --test follow_pg -- --ignored --test-threads=1
//! ```

mod fixture;
mod loop_pg;
