//! Error type for the database layer.

/// Result alias defaulting to [`DbError`].
pub type Result<T, E = DbError> = std::result::Result<T, E>;

/// Errors raised by the database layer.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// An error from SQLx (connection, query, or row decoding).
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    /// Invalid or missing configuration.
    #[error("configuration error: {0}")]
    Config(String),
    /// A row held data that could not be decoded into a domain type (e.g. an
    /// `info_hash` column that was not 20 bytes).
    #[error("decode error: {0}")]
    Decode(String),
    /// Rows that the caller has not read were pruned, so it can't go on from where it was.
    #[error("deletions up to {up_to} were pruned, and those after {since_epoch} are needed")]
    Pruned {
        /// When the newest of them was, as PostgreSQL prints it.
        up_to: String,
        /// The epoch second from which the caller reads.
        since_epoch: i64,
    },
}

impl From<DbError> for bitmagnet_common::Error {
    fn from(err: DbError) -> Self {
        bitmagnet_common::Error::Other(err.to_string())
    }
}

/// Why a query has no answer. Nothing was saved.
#[derive(Debug, thiserror::Error)]
pub enum BoundedError {
    /// The time limit was reached before there was a connection. PostgreSQL was asked nothing.
    #[error("there was no connection to PostgreSQL in time")]
    NoConnection,
    /// The time limit was reached, or an administrator canceled the query.
    #[error("the time limit was reached, or the query was canceled")]
    TimedOut,
    /// PostgreSQL ended the statement at the limit of [`crate::BoundedTransaction::with_limits`], or an
    /// administrator canceled it. PostgreSQL works, and the statement asks for too much.
    #[error("the statement took too long, or was canceled")]
    TooLong,
    /// PostgreSQL, or the way to it, failed.
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

/// For whoever tells only PostgreSQL's errors apart.
impl From<BoundedError> for sqlx::Error {
    fn from(error: BoundedError) -> Self {
        match error {
            BoundedError::NoConnection => Self::PoolTimedOut,
            BoundedError::TimedOut | BoundedError::TooLong => {
                Self::Io(std::io::ErrorKind::TimedOut.into())
            }
            BoundedError::Database(error) => error,
        }
    }
}
