//! What an import leaves on PostgreSQL, and what it says about it.
//!
//! The importer is the real [`import`], with a stream of lines that the test holds in its hands. Each
//! test works in a copy of the database that `BITMAGNET_IMPORTER_TEST_DATABASE_URL` names, and reads
//! what is left over connections of its own.
//!
//! [`import`]: bitmagnet_importer::import

mod cases;
mod command;
#[path = "../../../bitmagnet-processor/tests/worker_pg/commit_proxy.rs"]
#[allow(dead_code)] // Its other users need more of it.
mod commit_proxy;
mod database;
mod drive;
mod importer;
