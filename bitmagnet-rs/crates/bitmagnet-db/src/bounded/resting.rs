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
            return Err(BoundedError::TimedOut);
        }
        let settings = settings(left, connection.server_version_num());
        run(&mut connection, until, sqlx::AssertSqlSafe(settings)).await?;
        Ok(BoundedTransaction {
            connection,
            until,
            canceled: || BoundedError::TimedOut,
            returned: (),
        })
    }

    /// Rolls back, and says when that is done. Then its locks are free.
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::begin`]. The connection is closed then, and PostgreSQL rolls back once it
    /// notices.
    pub async fn roll_back(mut self) -> Result<(), BoundedError> {
        let mut connection = self.connection();
        run(&mut connection, Instant::now() + ANSWERS_WITHIN, "ROLLBACK").await?;
        connection.give_back();
        Ok(())
    }
}

impl Drop for Resting {
    fn drop(&mut self) {
        // Without a runtime the connection is closed.
        if let (Some(connection), Ok(runtime)) = (self.0.take(), Handle::try_current()) {
            runtime.spawn(roll_back(connection, Instant::now() + ANSWERS_WITHIN));
        }
    }
}
