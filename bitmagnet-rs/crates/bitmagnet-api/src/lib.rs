//! The JSON API of the web app.
//!
//! An endpoint is a type with a path, a request and an answer. [`Api::new`] lists them all, and
//! makes both the routes and the OpenAPI description from that list. So an endpoint cannot be there
//! without its description. An upload has limits for each line and wait for input. The other
//! requests have a limit on the whole body and the time to answer.

mod change;
mod endpoint;
mod failure;
mod files;
mod health;
mod import;
mod input;
mod json;
mod measure;
mod metrics;
mod queue;
mod react;
mod search;
mod tags;
mod torrent;
mod version;

use std::sync::Arc;
use std::time::Duration;

use bitmagnet_service::catalog::Catalog;
use bitmagnet_service::health::Health;
use bitmagnet_service::{Changes, Search};

use change::Change;

pub use endpoint::Api;
pub use health::local::json_peers;
pub use react::ReactPage;

/// What the endpoints work with.
pub struct Server {
    /// Finds torrents, files and paths.
    pub search: Arc<dyn Search>,
    /// Knows all about one torrent, the tags, the jobs of the queues, and how many there were.
    pub catalog: Catalog,
    /// Makes what a user changes. Without it, the server refuses every change.
    pub changes: Option<Changes>,
    /// Knows what works, here and on other servers.
    pub health: Health,
    /// Shown to people, for example `1.2.3`.
    pub version: String,
    /// The limit for an ordinary request, or the wait for more bytes of an import. What an endpoint
    /// works with should have a shorter limit of its own, as this one only says that the time is over.
    pub time_limit: Duration,
}

impl Api {
    /// All endpoints.
    #[must_use]
    pub fn new() -> Self {
        endpoint::Builder::new()
            .add::<search::SearchTorrents>()
            .add::<files::SearchFiles>()
            .add::<files::SearchPaths>()
            .add::<files::SuggestPaths>()
            .add::<torrent::GetTorrent>()
            .add::<torrent::ListTorrentFiles>()
            .add::<tags::SuggestTags>()
            .add::<queue::ListQueueJobs>()
            .add::<metrics::GetQueueMetrics>()
            .add::<metrics::GetTorrentMetrics>()
            .add::<health::GetHealth>()
            .add::<health::local::GetLocal>()
            .add::<Change<change::ChangeTags>>()
            .add::<Change<change::ReprocessTorrents>>()
            .add::<Change<change::DeleteTorrents>>()
            .add::<Change<change::PurgeQueue>>()
            .add::<Change<change::ReprocessMany>>()
            .add::<version::GetVersion>()
            .add::<health::GetLiveness>()
            .add_import()
            .build()
    }
}

impl Default for Api {
    fn default() -> Self {
        Self::new()
    }
}
