//! Why a request has no answer. Every endpoint fails in this form.

use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use schemars::JsonSchema;
use serde::Serialize;

/// The body of every answer with a status of 400 or more.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ErrorAnswer {
    pub(crate) error: Failure,
}

/// What went wrong.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(rename = "Error")]
pub(crate) struct Failure {
    /// For programs.
    pub(crate) code: Code,
    /// For people, in English.
    pub(crate) message: String,
    /// The same request can work later. If this is false, it takes another request.
    pub(crate) temporary: bool,
    /// The part of the request that is wrong, for example `filters.size.min`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) field: Option<String>,
    /// The torrents that the code is about.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) info_hashes: Option<Vec<String>>,
}

/// The kinds of failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[schemars(rename = "ErrorCode")]
pub(crate) enum Code {
    /// The request makes no sense, and `field` says where.
    InvalidRequest,
    /// Nothing is at this path.
    NotFound,
    /// The path takes another method.
    MethodNotAllowed,
    /// The request is larger than any that makes sense.
    TooLarge,
    /// The body is not JSON, by its `Content-Type`.
    NotJson,
    /// A page of another site sent the request, by its `Origin`.
    ForeignPage,
    /// Too many requests at once.
    Busy,
    /// Something that the answer needs does not work at the moment.
    Unavailable,
    /// The answer took too long.
    TimedOut,
    /// This server never changes anything, so no request to change something works. `/api/health` says
    /// so before.
    ReadOnly,
    /// Some of the torrents are not there, and `infoHashes` names them. Nothing has changed.
    TorrentsNotFound,
    /// Some of the torrents are not those that the user saw, and `infoHashes` names them: they were
    /// deleted and imported again. Nothing has changed.
    TorrentsReplaced,
    /// Nobody knows whether the change was made. Send the same request again: that is safe for each
    /// of them, and its answer is certain.
    OutcomeUnknown,
    /// A mistake in the server.
    Internal,
}

impl Code {
    const fn status(self) -> StatusCode {
        match self {
            Self::InvalidRequest => StatusCode::BAD_REQUEST,
            Self::ForeignPage | Self::ReadOnly => StatusCode::FORBIDDEN,
            Self::NotFound | Self::TorrentsNotFound => StatusCode::NOT_FOUND,
            Self::TorrentsReplaced => StatusCode::CONFLICT,
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::NotJson => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::Busy | Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::TimedOut | Self::OutcomeUnknown => StatusCode::GATEWAY_TIMEOUT,
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl Failure {
    pub(crate) fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            temporary: false,
            field: None,
            info_hashes: None,
        }
    }

    /// The request is wrong in `field`, or as a whole.
    pub(crate) fn invalid(message: impl Into<String>, field: Option<String>) -> Self {
        Self {
            field,
            ..Self::new(Code::InvalidRequest, message)
        }
    }

    pub(crate) fn timed_out() -> Self {
        let message = "This took too long. Ask for less, for example with more filters.";
        Self::new(Code::TimedOut, message)
    }
}

impl From<bitmagnet_service::Error> for Failure {
    fn from(error: bitmagnet_service::Error) -> Self {
        use bitmagnet_service::Error;

        let temporary = error.is_temporary();
        let failure = match error {
            Error::Busy => {
                let message = "Too many large requests at once. Try again in a moment.";
                Self::new(Code::Busy, message)
            }
            Error::TimedOut => Self::timed_out(),
            Error::Refused(why) => Self::invalid(why, None),
            // The log has the row.
            Error::Damaged => Self::new(Code::Internal, "A result is incomplete in the database."),
            Error::NotConfigured(what) => {
                let message = format!("This server is not set up for {what}.");
                Self::new(Code::Unavailable, message)
            }
            Error::NoPathIndex { reason, instead } => {
                tracing::warn!(?reason, "the path index did not answer");
                let mut message =
                    "The index of file paths does not answer at the moment.".to_owned();
                if let Some(instead) = instead {
                    message.push(' ');
                    message.push_str(instead);
                }
                Self::new(Code::Unavailable, message)
            }
            // The reason can name tables and addresses, so it is for the log only.
            error @ Error::Unavailable(_) => {
                tracing::warn!(%error, "a request failed");
                Self::new(
                    Code::Unavailable,
                    "The database or an index did not answer.",
                )
            }
        };
        Self {
            temporary,
            ..failure
        }
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let status = self.code.status();
        let temporary = self.temporary;
        let mut response = (status, Json(ErrorAnswer { error: self })).into_response();
        if temporary {
            let seconds = HeaderValue::from_static("2");
            response.headers_mut().insert(header::RETRY_AFTER, seconds);
        }
        response
    }
}
