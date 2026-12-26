//! Why a search has no answer.

/// Why a search has no answer.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// This server was started without what it takes.
    #[error("{0} is not configured")]
    NotConfigured(&'static str),
    /// No backend can answer such a query.
    #[error("{0}")]
    Refused(String),
    /// A backend failed.
    #[error("{0}")]
    Unavailable(String),
    /// Others need the memory at the moment. This one was not tried.
    #[error("too many large requests at once")]
    Busy,
    /// The time was over, and there is nothing to show for it. The same search needs as long again,
    /// so only one that asks for less can help.
    #[error("the search reached its time limit")]
    TimedOut,
    /// A row that belongs to a result is missing, and will be the next time too.
    #[error("the database is damaged")]
    Damaged,
}

impl Error {
    /// The same search can work later.
    #[must_use]
    pub const fn is_temporary(&self) -> bool {
        match self {
            Self::Busy | Self::Unavailable(_) => true,
            Self::NotConfigured(_) | Self::Refused(_) | Self::TimedOut | Self::Damaged => false,
        }
    }
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        use sqlx::Error::{ColumnDecode, ColumnNotFound, Decode, TypeNotFound};

        match error {
            // PostgreSQL did answer, and the next time it will say the same.
            ColumnDecode { .. } | ColumnNotFound(_) | Decode(_) | TypeNotFound { .. } => {
                tracing::error!(%error, "a row of the database can't be read");
                Self::Damaged
            }
            error => Self::Unavailable(format!("PostgreSQL failed: {error}")),
        }
    }
}

/// The answer of a search, or why there is none.
pub type Result<T> = std::result::Result<T, Error>;
