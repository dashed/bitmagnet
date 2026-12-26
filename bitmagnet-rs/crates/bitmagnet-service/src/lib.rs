//! What the web UI can ask and change, as functions from a typed request to a typed answer.
//!
//! This crate knows neither HTTP nor GraphQL. A transport reads a request, calls [`Search`]
//! and writes the answer. Which backend answers, how long it may take and what happens when one
//! fails is decided here: a transport cannot choose it, and sees only what the answer says of it.
//!
//! [`Changes`] makes what a user wants to change, each in a transaction of its own.

mod backends;
mod changes;
mod error;
mod file_index;
mod file_query;
mod pages;
mod route;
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

pub use bitmagnet_model::ContentType;
pub use bitmagnet_search_serve::{Missing, PathsearchMetrics, Reason};
pub use changes::{
    Change, ChangeError, ChangeTags, Changes, Classify, ContentSearch, DeleteTorrents, JobScope,
    PurgeQueue, Purged, QueueJobStatus, ReprocessMany, ReprocessTorrents, Tag, TagChange, Which,
};
pub use error::{Error, Result, StartError};
pub use query::PageSize;
pub use route::{Answer, Source};
pub use service::{Search, Service};
pub use settings::Settings;
pub use torrents::TorrentQuery;
