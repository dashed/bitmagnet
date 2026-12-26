use bitmagnet_service as service;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{count, Makes};
use crate::input::{Distinct, Hash, Moment};

pub(crate) struct DeleteTorrents;

impl Makes for DeleteTorrents {
    const PATH: &'static str = "/api/torrents/delete";
    const SUMMARY: &'static str =
        "Deletes torrents, and keeps the crawler from bringing them back.";
    type Request = DeleteTorrentsRequest;
    type Change = service::DeleteTorrents;
    type Answer = DeleteTorrentsAnswer;

    fn change(request: DeleteTorrentsRequest) -> service::DeleteTorrents {
        let Distinct(torrents) = request.torrents;
        let seen = torrents.into_iter().map(|torrent| {
            let (Hash(hash), Moment(created_at)) = (torrent.info_hash, torrent.created_at);
            (hash, created_at)
        });
        service::DeleteTorrents {
            seen: seen.collect(),
        }
    }
}

/// If one of the torrents is not the one that the user saw, nothing is deleted, and the error
/// `torrents_replaced` names it. One that is gone already is no error.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DeleteTorrentsRequest {
    torrents: Distinct<1, SeenTorrent>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SeenTorrent {
    info_hash: Hash,
    /// The `createdAt` of the torrent as the user saw it. Somebody can have deleted it and imported it
    /// again since, and then it is another one.
    created_at: Moment,
}

/// A torrent has one time, so a list with two for the same one makes no sense.
impl PartialEq for SeenTorrent {
    fn eq(&self, other: &Self) -> bool {
        self.info_hash == other.info_hash
    }
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeleteTorrentsAnswer {
    /// How many this request deleted. The others were gone already.
    deleted: u32,
}

impl From<usize> for DeleteTorrentsAnswer {
    fn from(deleted: usize) -> Self {
        let deleted = count(deleted);
        Self { deleted }
    }
}
