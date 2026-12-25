//! The JSON API of the web app.
//!
//! An endpoint is a type with a path, a request and an answer. [`Api::new`] lists them all, and
//! makes both the routes and the OpenAPI description from that list. So an endpoint cannot be there
//! without its description, and none has a way of its own around the size of a request, the time
//! limit or the form of an error.

mod change;
mod endpoint;
mod failure;
mod health;
mod input;
mod json;
mod queue;
mod search;
mod tags;
mod torrent;
mod version;

use std::sync::Arc;
use std::time::Duration;

use bitmagnet_service::{Changes, TorrentSearch};

use change::Change;

pub use endpoint::Api;

/// What the endpoints work with.
pub struct Server {
    /// Finds torrents.
    pub torrents: Arc<dyn TorrentSearch>,
    /// Makes what a user changes. Without it, the server refuses every change.
    pub changes: Option<Changes>,
    /// Shown to people, for example `1.2.3`.
    pub version: String,
    /// The longest that any request may take, with the time in which its body arrives. What an endpoint
    /// works with should have a shorter limit of its own, as this one only says that the time is over.
    pub time_limit: Duration,
}

impl Server {
    /// Whether this server refuses every change.
    pub(crate) const fn is_read_only(&self) -> bool {
        self.changes.is_none()
    }
}

impl Api {
    /// All endpoints.
    #[must_use]
    pub fn new() -> Self {
        endpoint::Builder::new()
            .add::<search::SearchTorrents>()
            .add::<torrent::GetTorrent>()
            .add::<torrent::ListTorrentFiles>()
            .add::<tags::SuggestTags>()
            .add::<queue::ListQueueJobs>()
            .add::<Change<change::ChangeTags>>()
            .add::<Change<change::ReprocessTorrents>>()
            .add::<Change<change::DeleteTorrents>>()
            .add::<Change<change::PurgeQueue>>()
            .add::<Change<change::ReprocessMany>>()
            .add::<health::GetHealth>()
            .add::<version::GetVersion>()
            .build()
    }
}

impl Default for Api {
    fn default() -> Self {
        Self::new()
    }
}
