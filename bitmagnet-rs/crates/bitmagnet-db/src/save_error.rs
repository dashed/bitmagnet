//! What an error says about what was to be saved.

use std::error::Error;

use bitmagnet_save_tries::Answer;

use crate::{BoundedError, CommitError};

type Source = Box<dyn Error + Send + Sync>;

/// Why one try has not saved something, as far as that can be told.
///
/// The error of a statement or of a `COMMIT` becomes one with `?`. Whoever fails at another point says
/// what that means: without a transaction, for example, the database is [`Self::Busy`].
#[derive(Debug, thiserror::Error)]
pub enum SaveError {
    /// Nothing of it is saved, and it is not to blame. Anything else would fail as well.
    #[error("the database is busy, or out of reach: {0}")]
    Busy(#[source] Source),
    /// Nothing of it is saved. It has something that can't be saved.
    #[error("refused: {0}")]
    Rejected(#[source] Source),
    /// Nothing of it is saved. It needs more time or memory than it gets.
    #[error("too much at once: {0}")]
    TooMuch(#[source] Source),
    /// Nothing of it is saved, and why says little about it.
    #[error("not saved: {0}")]
    Failed(#[source] Source),
    /// All of it is saved, or nothing: no reply came to the `COMMIT`.
    #[error("unknown whether it is saved: {0}")]
    Unknown(#[source] Source),
}

/// What an error means. The argument is that error, or one that says more, such as in which statement.
pub type Means = fn(Source) -> SaveError;

impl SaveError {
    /// What it means that a statement before the `COMMIT` has failed like this.
    pub fn of_statement(error: &BoundedError) -> Means {
        match error {
            BoundedError::NoConnection => Self::Busy,
            BoundedError::TooLong => Self::TooMuch,
            BoundedError::Database(sqlx::Error::Database(error)) => {
                let failed: Means = Self::Failed;
                error.code().map_or(failed, |code| of_code(&code))
            }
            // The connection is broken, or no answer came.
            BoundedError::Database(_) | BoundedError::TimedOut => Self::Failed,
        }
    }

    /// What it means that the `COMMIT` has failed like this.
    pub fn of_commit(error: &CommitError) -> Means {
        match error {
            CommitError::RolledBack(error) => Self::of_statement(error),
            CommitError::Unknown(_) => Self::Unknown,
        }
    }

    /// The error itself, without what it means for something that was to be saved.
    pub fn into_source(self) -> Source {
        match self {
            Self::Busy(source)
            | Self::Rejected(source)
            | Self::TooMuch(source)
            | Self::Failed(source)
            | Self::Unknown(source) => source,
        }
    }

    pub(crate) const fn answer(&self) -> Answer {
        match self {
            Self::Busy(_) => Answer::Busy,
            Self::Rejected(_) => Answer::Rejected,
            Self::TooMuch(_) => Answer::TooMuch,
            Self::Failed(_) => Answer::Failed,
            Self::Unknown(_) => Answer::Unknown,
        }
    }
}

impl From<BoundedError> for SaveError {
    fn from(error: BoundedError) -> Self {
        Self::of_statement(&error)(error.into())
    }
}

impl From<CommitError> for SaveError {
    fn from(error: CommitError) -> Self {
        Self::of_commit(&error)(error.into())
    }
}

/// By PostgreSQL's code for an error, or the class that it begins with.
fn of_code(code: &str) -> Means {
    match code {
        // Memory, the limit for temporary files, and the one for a statement: a smaller batch needs less.
        "53200" | "53400" | "57014" => SaveError::TooMuch,
        // Somebody keeps a lock.
        "55P03" => SaveError::Busy,
        // A constraint that is checked at the end.
        "40002" => SaveError::Rejected,
        // It is not known what became of the statement.
        "40003" => SaveError::Failed,
        _ => match code.get(..2) {
            // A value or a constraint, and the limits for a row and an index.
            Some("22" | "23" | "54") => SaveError::Rejected,
            // The server is read-only, has no room, shuts down or starts, or the program lacks a right, a
            // table or a column. Everything that is to be saved meets that. Or it was a deadlock or a
            // conflict with somebody who was there at the same time (`40`).
            Some("25" | "28" | "3D" | "40" | "42" | "53" | "57") => SaveError::Busy,
            _ => SaveError::Failed,
        },
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn expected_of_code(code: &[u8]) -> Answer {
        match code {
            b"53200" | b"53400" | b"57014" => Answer::TooMuch,
            b"55P03" => Answer::Busy,
            b"40002" => Answer::Rejected,
            b"40003" => Answer::Failed,
            _ if code.len() >= 2 => match [code[0], code[1]] {
                [b'2', b'2'] | [b'2', b'3'] | [b'5', b'4'] => Answer::Rejected,
                [b'2', b'5']
                | [b'2', b'8']
                | [b'3', b'D']
                | [b'4', b'0']
                | [b'4', b'2']
                | [b'5', b'3']
                | [b'5', b'7'] => Answer::Busy,
                _ => Answer::Failed,
            },
            _ => Answer::Failed,
        }
    }

    #[kani::proof]
    #[kani::unwind(7)]
    fn every_sqlstate_code_is_classified_by_the_table_and_never_unknown() {
        let bytes: [u8; 5] = kani::any();
        let len = kani::any_where(|&len: &usize| len <= 5);
        for &byte in &bytes[..len] {
            kani::assume(byte.is_ascii());
        }
        let code = std::str::from_utf8(&bytes[..len]).unwrap();
        let answer = of_code(code)(Box::new(std::fmt::Error)).answer();
        let expected = expected_of_code(&bytes[..len]);

        assert!(
            answer != Answer::Unknown,
            "a SQLSTATE code never means unknown"
        );
        assert!(answer == expected, "code matches specification");
        kani::cover!(answer == Answer::TooMuch, "too much");
        kani::cover!(
            answer == Answer::Busy && &bytes[..len] == b"55P03",
            "lock unavailable"
        );
        kani::cover!(
            answer == Answer::Busy && &bytes[..len] == b"40P01",
            "deadlock"
        );
        kani::cover!(
            answer == Answer::Rejected && &bytes[..len] == b"40002",
            "deferred constraint"
        );
        kani::cover!(
            answer == Answer::Rejected && &bytes[..len] == b"23505",
            "unique violation"
        );
        kani::cover!(
            answer == Answer::Failed && &bytes[..len] == b"40003",
            "statement completion unknown"
        );
        kani::cover!(answer == Answer::Failed && len == 0, "empty code");
    }

    #[kani::proof]
    #[kani::unwind(3)]
    fn only_an_unanswered_commit_is_unknown() {
        let kind: u8 = kani::any_where(|&kind| kind < 5);
        let bounded = || match kind {
            0 => BoundedError::NoConnection,
            1 => BoundedError::TooLong,
            2 => BoundedError::TimedOut,
            3 => BoundedError::Database(sqlx::Error::RowNotFound),
            _ => BoundedError::Database(sqlx::Error::PoolTimedOut),
        };
        let expected_statement = match kind {
            0 => Answer::Busy,
            1 => Answer::TooMuch,
            _ => Answer::Failed,
        };

        let error = bounded();
        let statement = SaveError::of_statement(&error)(Box::new(std::fmt::Error)).answer();
        std::mem::forget(error);
        assert!(
            statement != Answer::Unknown,
            "statement failure is never unknown"
        );
        assert!(
            statement == expected_statement,
            "statement matches specification"
        );

        let rolled_back_error = CommitError::RolledBack(bounded());
        let rolled_back =
            SaveError::of_commit(&rolled_back_error)(Box::new(std::fmt::Error)).answer();
        std::mem::forget(rolled_back_error);
        assert!(
            rolled_back != Answer::Unknown,
            "rolled-back commit is never unknown"
        );
        assert!(
            rolled_back == expected_statement,
            "rolled-back commit matches statement"
        );

        let unknown_error = CommitError::Unknown(bounded());
        let unknown = SaveError::of_commit(&unknown_error)(Box::new(std::fmt::Error)).answer();
        std::mem::forget(unknown_error);
        assert!(unknown == Answer::Unknown, "unanswered commit is unknown");

        kani::cover!(statement == Answer::Busy, "no connection");
        kani::cover!(statement == Answer::TooMuch, "statement too long");
        kani::cover!(statement == Answer::Failed, "other statement failure");
        kani::cover!(unknown == Answer::Unknown, "unanswered commit");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn io() -> BoundedError {
        sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into()).into()
    }

    #[test]
    fn a_code_says_whether_the_batch_is_to_blame() {
        for (answer, codes) in [
            (
                Answer::Rejected,
                &["22001", "22021", "23505", "40002", "54000"][..],
            ),
            (Answer::TooMuch, &["53200", "53400", "57014"]),
            (
                Answer::Busy,
                &[
                    "55P03", "40P01", "40001", "53100", "53300", "57P01", "57P03", "25006",
                    "42501", "42P01",
                ],
            ),
            (
                Answer::Failed,
                &["40003", "08006", "58030", "XX000", "P0001", ""],
            ),
        ] {
            for code in codes {
                assert_eq!(of_code(code)("no".into()).answer(), answer, "{code}");
            }
        }
    }

    #[test]
    fn only_a_commit_without_a_reply_is_unknown() {
        for (error, answer) in [
            (io(), Answer::Failed),
            (BoundedError::NoConnection, Answer::Busy),
            (BoundedError::TimedOut, Answer::Failed),
            (BoundedError::TooLong, Answer::TooMuch),
        ] {
            assert_eq!(SaveError::from(error).answer(), answer);
        }
        let errors = || [io(), BoundedError::TimedOut, BoundedError::TooLong];
        for error in errors() {
            let unknown = SaveError::from(CommitError::Unknown(error));
            assert_eq!(unknown.answer(), Answer::Unknown);
        }
        for error in errors() {
            let answer = SaveError::of_statement(&error)("no".into()).answer();
            let refused = SaveError::from(CommitError::RolledBack(error));
            assert_eq!(refused.answer(), answer);
        }
    }
}
