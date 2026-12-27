//! Why a search has no answer, and the values that more than one module reads from a row.

use bitmagnet_db::BoundedError;
use bitmagnet_model::InfoHash;

/// Errors from building or running a search query.
#[derive(Debug, thiserror::Error)]
pub enum SearchQueryError {
    /// The params could not be lowered to SQL (e.g. an identifier criterion
    /// with no source). Mirrors the Go builder's option/criteria errors.
    #[error("invalid search params: {0}")]
    InvalidParams(String),
    /// PostgreSQL failed or no connection became available in time.
    #[error(transparent)]
    Db(#[from] sqlx::Error),
    /// A statement reached its time limit or was canceled.
    #[error("the search reached its time limit")]
    TimedOut,
    /// A row that belongs to a result is not in the database. The log says which.
    #[error("the database is damaged")]
    Incomplete,
}

impl From<BoundedError> for SearchQueryError {
    fn from(error: BoundedError) -> Self {
        match error {
            BoundedError::TimedOut | BoundedError::TooLong => Self::TimedOut,
            BoundedError::NoConnection | BoundedError::Database(_) => Self::Db(error.into()),
        }
    }
}

/// A `SearchQueryError` result alias.
pub type Result<T> = std::result::Result<T, SearchQueryError>;

pub(crate) fn decode_info_hash(raw: &[u8]) -> Result<InfoHash> {
    InfoHash::from_slice(raw).map_err(|error| decode_error(format!("info_hash: {error}")))
}

pub(crate) fn decode_optional_u32(column: &str, value: Option<i64>) -> Result<Option<u32>> {
    value
        .map(|value| {
            u32::try_from(value)
                .map_err(|_| decode_error(format!("{column}: out-of-range bigint value {value}")))
        })
        .transpose()
}

pub(crate) fn decode_error(message: String) -> SearchQueryError {
    SearchQueryError::Db(sqlx::Error::Decode(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))))
}
