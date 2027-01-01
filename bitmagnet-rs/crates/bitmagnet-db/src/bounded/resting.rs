//! A transaction that stays open while its caller does something else.

use tokio::runtime::Handle;
use tokio::time::Instant;

use super::{roll_back, run, settings, BoundedError, BoundedTransaction};
use crate::connection::{Connection, ANSWERS_WITHIN};

/// The limit of the role, or of the database. Ours is for a caller that works in the transaction.
const AS_THE_ROLE_SAYS: &str = "SET LOCAL idle_in_transaction_session_timeout TO DEFAULT";

/// A transaction that stays open, with its locks, while its caller does something else.
///
/// Until [`Self::go_on`] it has no limit of its own, and no statement can be sent. PostgreSQL ends it if
/// it rests for longer than the `idle_in_transaction_session_timeout` of its role.
///
/// One that is dropped is rolled back. If PostgreSQL doesn't answer to that, its connection is closed.
#[must_use = "a transaction that is dropped is rolled back"]
#[derive(Debug)]
pub struct Resting(
    /// Until it goes on, or ends.
    Option<Connection>,
);

impl<T> BoundedTransaction<T> {
    /// What the last query returned, and the transaction, which now stays open without a limit.
    ///
    /// Nothing is saved yet. So this is for what the transaction has locked or read, and not for what it
    /// has written.
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::begin`].
    pub async fn rest(self) -> Result<(T, Resting), BoundedError> {
        let (returned, mut transaction) = self.split();
        run(
            &mut transaction.connection,
            transaction.until,
            AS_THE_ROLE_SAYS,
        )
        .await?;
        Ok((returned, Resting(Some(transaction.connection))))
    }
}

/// What happens to the underlying connection after a [`Resting`] transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectionFate {
    KeepInTransaction,
    ReturnToPool,
    Close,
}

/// What [`Resting::drop`] does with any held connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DropFate {
    SpawnBoundedRollback,
    CloseImmediately,
    NothingHeld,
}

/// Pure connection-disposal decision for [`Resting::go_on`].
const fn go_on_fate(left_is_zero: bool, settings_ok: bool) -> ConnectionFate {
    if left_is_zero || !settings_ok {
        ConnectionFate::Close
    } else {
        ConnectionFate::KeepInTransaction
    }
}

/// Pure connection-disposal decision for [`Resting::roll_back`].
const fn rollback_fate(rollback_ok: bool) -> ConnectionFate {
    if rollback_ok {
        ConnectionFate::ReturnToPool
    } else {
        ConnectionFate::Close
    }
}

/// Pure cleanup decision for [`Resting::drop`].
const fn drop_fate(has_connection: bool, has_runtime: bool) -> DropFate {
    match (has_connection, has_runtime) {
        (true, true) => DropFate::SpawnBoundedRollback,
        (true, false) => DropFate::CloseImmediately,
        (false, _) => DropFate::NothingHeld,
    }
}

impl Resting {
    fn connection(&mut self) -> Connection {
        self.0.take().expect("held until it goes on")
    }

    /// The transaction, in which everything has to be done at `until` now. A limit for locks is as before.
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::begin`], also if PostgreSQL has ended the transaction.
    pub async fn go_on(mut self, until: Instant) -> Result<BoundedTransaction, BoundedError> {
        let mut connection = self.connection();
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            if go_on_fate(true, false) == ConnectionFate::ReturnToPool {
                connection.give_back();
            }
            return Err(BoundedError::TimedOut);
        }
        let settings = settings(left, connection.server_version_num());
        match run(&mut connection, until, sqlx::AssertSqlSafe(settings)).await {
            Ok(()) => {
                debug_assert_eq!(go_on_fate(false, true), ConnectionFate::KeepInTransaction);
                Ok(BoundedTransaction {
                    connection,
                    until,
                    canceled: || BoundedError::TimedOut,
                    returned: (),
                })
            }
            Err(error) => {
                if go_on_fate(false, false) == ConnectionFate::ReturnToPool {
                    connection.give_back();
                }
                Err(error)
            }
        }
    }

    /// Rolls back, and says when that is done. Then its locks are free.
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::begin`]. The connection is closed then, and PostgreSQL rolls back once it
    /// notices.
    pub async fn roll_back(mut self) -> Result<(), BoundedError> {
        let mut connection = self.connection();
        match run(&mut connection, Instant::now() + ANSWERS_WITHIN, "ROLLBACK").await {
            Ok(()) => {
                if rollback_fate(true) == ConnectionFate::ReturnToPool {
                    connection.give_back();
                }
                Ok(())
            }
            Err(error) => {
                if rollback_fate(false) == ConnectionFate::ReturnToPool {
                    connection.give_back();
                }
                Err(error)
            }
        }
    }
}

impl Drop for Resting {
    fn drop(&mut self) {
        // Without a runtime the connection is closed.
        let connection = self.0.take();
        let runtime = Handle::try_current().ok();
        match (
            drop_fate(connection.is_some(), runtime.is_some()),
            connection,
            runtime,
        ) {
            (DropFate::SpawnBoundedRollback, Some(connection), Some(runtime)) => {
                runtime.spawn(roll_back(connection, Instant::now() + ANSWERS_WITHIN));
            }
            (DropFate::CloseImmediately | DropFate::NothingHeld, _, _)
            | (_, None, _)
            | (_, _, None) => {}
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::{drop_fate, go_on_fate, rollback_fate, ConnectionFate, DropFate};

    #[kani::proof]
    fn resting_go_on_and_rollback_never_return_silent_connection_to_pool() {
        let left_is_zero: bool = kani::any();
        let settings_ok: bool = kani::any();
        let go_on = go_on_fate(left_is_zero, settings_ok);

        assert!(
            go_on != ConnectionFate::ReturnToPool,
            "go_on must never return an open transaction connection to the pool"
        );
        if left_is_zero || !settings_ok {
            assert!(
                go_on == ConnectionFate::Close,
                "a timed-out or silent go_on must close the connection"
            );
        } else {
            assert!(
                go_on == ConnectionFate::KeepInTransaction,
                "a succeeded go_on must hand the connection to the bounded transaction"
            );
        }

        let rollback_ok: bool = kani::any();
        let rb = rollback_fate(rollback_ok);
        assert!(
            (rb == ConnectionFate::ReturnToPool) == rollback_ok,
            "roll_back may return the connection to the pool iff PostgreSQL answered ROLLBACK"
        );
        if !rollback_ok {
            assert!(
                rb == ConnectionFate::Close,
                "a silent or failed roll_back must close the connection"
            );
        }

        kani::cover!(go_on == ConnectionFate::Close);
        kani::cover!(go_on == ConnectionFate::KeepInTransaction);
        kani::cover!(rb == ConnectionFate::ReturnToPool);
        kani::cover!(rb == ConnectionFate::Close);
    }

    #[kani::proof]
    fn resting_drop_closes_or_spawns_bounded_rollback_for_every_held_connection() {
        let has_connection: bool = kani::any();
        let has_runtime: bool = kani::any();
        let fate = drop_fate(has_connection, has_runtime);

        if !has_connection {
            assert!(
                fate == DropFate::NothingHeld,
                "a Resting with no connection must do nothing on drop"
            );
        } else if has_runtime {
            assert!(
                fate == DropFate::SpawnBoundedRollback,
                "dropping a held Resting inside a Tokio runtime must spawn a bounded rollback"
            );
        } else {
            assert!(
                fate == DropFate::CloseImmediately,
                "dropping a held Resting without a runtime must close the connection immediately"
            );
        }

        kani::cover!(fate == DropFate::SpawnBoundedRollback);
        kani::cover!(fate == DropFate::CloseImmediately);
        kani::cover!(fate == DropFate::NothingHeld);
    }
}
