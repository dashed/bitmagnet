//! What the web UI can ask, as functions from a typed request to a typed answer.
//!
//! This crate knows neither HTTP nor GraphQL. A transport reads a request, calls [`TorrentSearch`]
//! and writes the answer. Which backend answers, how long it may take and what happens when one
//! fails is decided here: a transport cannot choose it, and sees only what the answer says of it.

mod backends;
mod file_search_client;
#[cfg(test)]
mod search_drive;
mod service;
mod settings;
#[cfg(test)]
mod spock;
mod times;
mod torrents;

pub mod catalog;
pub mod files;
pub mod health;
pub mod present;
pub mod query;

pub use bitmagnet_search_serve::{Missing, PathsearchMetrics, Reason};
pub use service::{Service, StartError};
pub use settings::Settings;
pub use torrents::{Error, PageSize, Result, Source, TorrentAnswer, TorrentQuery, TorrentSearch};
