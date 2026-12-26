//! Whether a job reads what a transaction has changed, on PostgreSQL.
//!
//! The transactions ask for their jobs with the real [`ensure_jobs_after_commit`],
//! or with Go's, and stop after each insert, until the test lets them go on. The jobs are
//! claimed and settled by the real [`QueueStore`], or by Go's real queue server.
//! Each test works in a copy of the database that `BITMAGNET_QUEUE_TEST_DATABASE_URL`
//! names, and reads what is left over connections of its own.
//!
//! [`ensure_jobs_after_commit`]: bitmagnet_queue::ensure_jobs_after_commit
//! [`QueueStore`]: bitmagnet_queue::QueueStore

mod caller;
mod cases;
#[path = "../consume/mod.rs"]
mod consume;
mod cover;
mod database;
mod drive;
mod due_drive;
mod due_now;
mod go;
mod session;
mod splits_drive;
mod talk;
mod worker;
