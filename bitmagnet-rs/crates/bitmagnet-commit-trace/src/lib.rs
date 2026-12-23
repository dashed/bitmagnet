//! Test support: what a program really committed to PostgreSQL, checked against a Spock model.
//!
//! A test that looks at the database between two calls sees only the sum of what was committed
//! in between, and a row that vanished can look like a row that was settled. Here every
//! transaction that writes is seen on its own:
//!
//! 1. [`observer`] records the writes of each committed transaction, in commit order, and what
//!    was rolled back. It knows nothing about the program.
//! 2. A projection says what the rows mean in the terms of a model, and which step of the model
//!    a transaction is. [`process_torrent`] is the one for the `process_torrent` queue. Another
//!    program needs its own.
//! 3. [`reader`] asks Spock whether the model allows the run, and compares its last state with
//!    an independent read of the database. It says why a run was turned down: a malformed trace
//!    is not a refusal.
//!
//! The models are in `docs/dev/rust-rewrite/spec`.

pub mod observer;
pub mod process_torrent;
pub mod reader;
