//! Error type for the database layer.

/// Result alias defaulting to [`DbError`].
pub type Result<T, E = DbError> = std::result::Result<T, E>;

/// Errors raised by the database layer.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// An error from SQLx (connection, query, or row decoding).
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    /// A bounded read or transaction hit its silence/time limit.
    #[error("database error: {0}")]
    Bounded(#[from] crate::BoundedError),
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
