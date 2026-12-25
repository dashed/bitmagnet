//! What the web app can change.
//!
//! Each of these does all that it says, or nothing. Whoever gets no answer can send the same request
//! again: it does nothing twice.

mod delete;
mod queue;
mod reprocess;
mod tags;

use bitmagnet_service::{Change as ServiceChange, ChangeError};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::endpoint::{Body, Endpoint};
use crate::failure::{Code, Failure};
use crate::Server;

pub(crate) use delete::DeleteTorrents;
pub(crate) use queue::PurgeQueue;
pub(crate) use reprocess::{ReprocessMany, ReprocessTorrents};
pub(crate) use tags::ChangeTags;

/// Something that the web app can change. It says what to change, and [`Change`] does it.
pub(crate) trait Makes: 'static {
    const PATH: &'static str;
    /// One line for the description.
    const SUMMARY: &'static str;
    type Request: DeserializeOwned + JsonSchema + Send + 'static;
    /// What the request asks for.
    type Change: ServiceChange + Send;
    type Answer: From<<Self::Change as ServiceChange>::Answer> + Serialize + JsonSchema;

    fn change(request: Self::Request) -> Self::Change;
}

/// The endpoint of a change, and the only way from a request to one.
///
/// So what holds for all of them is here: a server that may not write refuses, and an answer that
/// says "done" comes after the commit.
pub(crate) struct Change<M>(std::marker::PhantomData<M>);

impl<M: Makes> Endpoint for Change<M> {
    const PATH: &'static str = M::PATH;
    const SUMMARY: &'static str = M::SUMMARY;
    type Request = Body<M::Request>;
    type Answer = M::Answer;

    async fn call(server: &Server, Body(request): Self::Request) -> Result<M::Answer, Failure> {
        let Some(changes) = &server.changes else {
            let message = "This server cannot change anything.";
            return Err(Failure::new(Code::ReadOnly, message));
        };
        let answer = changes.make(&M::change(request)).await?;
        Ok(answer.into())
    }

    fn too_late() -> Failure {
        outcome_unknown()
    }
}

fn outcome_unknown() -> Failure {
    let message = "Nobody knows whether this was done. Send the same request again.";
    Failure {
        temporary: true,
        ..Failure::new(Code::OutcomeUnknown, message)
    }
}

impl From<ChangeError> for Failure {
    fn from(error: ChangeError) -> Self {
        match error {
            ChangeError::NotFound(gone) => Self {
                info_hashes: Some(gone.iter().map(ToString::to_string).collect()),
                ..Self::new(
                    Code::TorrentsNotFound,
                    "Some of the torrents are not there, so nothing has changed.",
                )
            },
            ChangeError::Replaced(torrents) => Self {
                info_hashes: Some(torrents.iter().map(ToString::to_string).collect()),
                ..Self::new(
                    Code::TorrentsReplaced,
                    "Some of the torrents were deleted and imported again, so nothing has changed.",
                )
            },
            ChangeError::TimedOut => Self {
                temporary: true,
                ..Self::new(
                    Code::TimedOut,
                    "This took too long, and nothing has changed.",
                )
            },
            // The reason can name tables and addresses, so it is for the log only.
            ChangeError::Failed(error) => {
                tracing::warn!(%error, "a change failed");
                Self {
                    temporary: true,
                    ..Self::new(
                        Code::Unavailable,
                        "The database did not do it, and nothing has changed.",
                    )
                }
            }
            ChangeError::Unknown(error) => {
                tracing::warn!(%error, "a commit has no answer");
                outcome_unknown()
            }
        }
    }
}

/// For a number of torrents of one request, or of jobs of one transaction.
fn count(number: usize) -> u32 {
    number.try_into().unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use bitmagnet_db::BoundedError;
    use serde_json::json;

    use super::*;

    /// After these three, a client may send the request again as it is.
    #[test]
    fn a_failure_says_whether_something_can_have_changed() {
        let closed = || sqlx::Error::PoolClosed;
        for (error, code) in [
            (ChangeError::TimedOut, "timed_out"),
            (ChangeError::Failed(closed()), "unavailable"),
            (
                ChangeError::Unknown(BoundedError::Database(closed())),
                "outcome_unknown",
            ),
        ] {
            let failure = serde_json::to_value(Failure::from(error)).expect("JSON");
            assert_eq!(failure["code"], code);
            assert_eq!(failure["temporary"], true);
            let message = failure["message"].as_str().expect("a message");
            let is_certain = message.contains("nothing has changed");
            assert_eq!(is_certain, code != "outcome_unknown", "{message}");
        }
        let failure = serde_json::to_value(outcome_unknown()).expect("JSON");
        assert_eq!(
            failure,
            serde_json::to_value(Change::<ChangeTags>::too_late()).unwrap()
        );
        assert_eq!(failure["infoHashes"], json!(null));
    }
}
