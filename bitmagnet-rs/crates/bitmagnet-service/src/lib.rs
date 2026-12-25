//! What the web UI can ask, as functions from a typed request to a typed answer.
//!
//! This crate knows neither HTTP nor GraphQL. A transport reads a request, calls [`TorrentSearch`]
//! and writes the answer. Which backend answers, how long it may take and what happens when one
//! fails is decided here: a transport cannot choose it, and sees only what the answer says of it.

mod backends;
mod error;
mod file_requests;
mod file_search_client;
#[cfg(test)]
mod search_drive;
mod service;
mod settings;
mod times;
mod torrents;

pub mod files;
pub mod present;
pub mod query;

pub use bitmagnet_search_serve::{Missing, PathsearchMetrics, Reason};
pub use error::{Error, Result};
pub use service::Service;
pub use settings::{Settings, StartError};
pub use torrents::{PageSize, Source, TorrentAnswer, TorrentQuery, TorrentSearch};
