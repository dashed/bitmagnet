//! Torrents that somebody has blocked under another of their info hashes.
//!
//! A torrent of versions 1 and 2 at once has two info hashes, and the DHT knows it under both. Whoever
//! deletes and blocks one does it under the hash that it has here, and the triage only knows the hash
//! that it was asked about. That it is the same torrent shows once its metadata is there. How that goes
//! is in `docs/dev/rust-rewrite/spec/torrent_two_names.spock`.

use std::collections::HashSet;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_dht::Id20;

use crate::questions::Questions;
use crate::{
    DhtInfoHashBlockFilter, DhtInfoHashBlocker, DhtPersistTorrentRequest, DhtTorrentTriageLookup,
};

/// What the save asks before it saves a batch.
#[derive(Clone)]
pub struct DhtSaveFilter {
    filter: Arc<dyn DhtInfoHashBlockFilter>,
    blocker: Arc<dyn DhtInfoHashBlocker>,
    saved: Arc<dyn DhtTorrentTriageLookup>,
}

impl DhtSaveFilter {
    pub fn new(
        filter: Arc<dyn DhtInfoHashBlockFilter>,
        blocker: Arc<dyn DhtInfoHashBlocker>,
        saved: Arc<dyn DhtTorrentTriageLookup>,
    ) -> Self {
        Self {
            filter,
            blocker,
            saved,
        }
    }

    /// Takes the torrents out of the batch that are blocked under any of their hashes.
    ///
    /// The hash that we have asked for is blocked too, so that nobody is asked again.
    ///
    /// The filter takes about 1 of 1,000 hashes for a blocked one that isn't, and so a torrent with two
    /// hashes is left out wrongly about twice as often as one with a single hash. We accept that. But
    /// blocking also deletes the torrent, so that is not done if we have it.
    ///
    /// It asks until there is an answer: nothing is saved of which nobody knows whether it is blocked.
    pub(crate) async fn take_out(
        &self,
        batch: &mut Vec<DhtPersistTorrentRequest>,
        questions: &Questions,
        pause: Duration,
    ) {
        let all: Vec<_> = batch.iter().flat_map(info_hashes).collect();
        let allowed = questions.ask(pause, || self.filter.filter(&all));
        let allowed: HashSet<_> = match allowed.await {
            Ok(allowed) => allowed.into_iter().collect(),
            Err(error) => {
                // The triage has left out already what is blocked under the hash that we have asked for.
                tracing::warn!(%error, "the info hashes of torrents to save could not be filtered");
                return;
            }
        };
        let mut blocked = Vec::new();
        batch.retain(|torrent| {
            let stays = info_hashes(torrent).all(|hash| allowed.contains(&hash));
            if !stays {
                blocked.push(torrent.clone());
            }
            stays
        });
        let blocking = self.block_unless_saved(&blocked, questions, pause);
        if let Err(error) = blocking.await {
            tracing::warn!(%error, "the other hash of a blocked torrent could not be blocked");
        }
    }

    async fn block_unless_saved(
        &self,
        torrents: &[DhtPersistTorrentRequest],
        questions: &Questions,
        pause: Duration,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if torrents.is_empty() {
            return Ok(());
        }
        let all: Vec<_> = torrents.iter().flat_map(info_hashes).collect();
        let rows = questions.ask(pause, || self.saved.lookup(&all)).await?;
        let saved: HashSet<_> = rows.into_iter().map(|row| row.info_hash).collect();
        let to_block: Vec<_> = torrents
            .iter()
            .filter(|torrent| !info_hashes(torrent).any(|hash| saved.contains(&hash)))
            .map(|torrent| torrent.info_hash)
            .collect();
        for info_hash in to_block {
            self.blocker.block(info_hash).await?;
        }
        Ok(())
    }
}

/// All info hashes that the DHT knows the torrent under, first the one that we have asked for.
fn info_hashes(torrent: &DhtPersistTorrentRequest) -> impl Iterator<Item = Id20> {
    let asked = torrent.info_hash;
    let v1 = torrent.meta_info.info_hash_v1();
    let v2 = torrent.meta_info.info_hash_v2();
    let short_v2 = v2.and_then(|hash| hash.first_chunk().copied());
    let others = [v1, short_v2].into_iter().flatten().map(Id20::from);
    std::iter::once(asked).chain(others.filter(move |hash| *hash != asked))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::net::{Ipv4Addr, SocketAddr};
    use std::sync::Mutex;

    use async_trait::async_trait;
    use bitmagnet_metainfo::CheckedInfo;
    use bitmagnet_model::FilesStatus;
    use sha1::Sha1;
    use sha2::{Digest, Sha256};

    use crate::{DhtLookupError, DhtTorrentTriageRow, RequestMetaInfoCollaboratorError};

    use super::*;

    /// What says that these are blocked, and no others.
    pub(crate) fn blocked(info_hashes: &[Id20]) -> DhtSaveFilter {
        let database = Arc::new(Database {
            blocked: Mutex::new(info_hashes.to_vec()),
            ..Database::default()
        });
        DhtSaveFilter::new(database.clone(), database.clone(), database)
    }

    /// The database, with a filter that is never wrong.
    #[derive(Default)]
    struct Database {
        blocked: Mutex<Vec<Id20>>,
        saved: Vec<Id20>,
        fails: bool,
    }

    #[async_trait]
    impl DhtInfoHashBlockFilter for Database {
        async fn filter(&self, info_hashes: &[Id20]) -> Result<Vec<Id20>, DhtLookupError> {
            if self.fails {
                return Err(DhtLookupError::unusable("no filter"));
            }
            let blocked = self.blocked.lock().unwrap();
            let allowed = info_hashes.iter().filter(|hash| !blocked.contains(hash));
            Ok(allowed.copied().collect())
        }
    }

    #[async_trait]
    impl DhtInfoHashBlocker for Database {
        async fn block(&self, info_hash: Id20) -> Result<(), RequestMetaInfoCollaboratorError> {
            self.blocked.lock().unwrap().push(info_hash);
            Ok(())
        }
    }

    #[async_trait]
    impl DhtTorrentTriageLookup for Database {
        async fn lookup(
            &self,
            info_hashes: &[Id20],
        ) -> Result<Vec<DhtTorrentTriageRow>, DhtLookupError> {
            let saved = info_hashes.iter().filter(|hash| self.saved.contains(hash));
            Ok(saved
                .map(|hash| DhtTorrentTriageRow {
                    info_hash: *hash,
                    files_status: FilesStatus::Single,
                    files_count: None,
                    dht_seeders: None,
                    dht_leechers: None,
                    dht_updated_at_unix_micros: None,
                })
                .collect())
        }

        async fn saved_under_other_hash(
            &self,
            _: &[Id20],
        ) -> Result<HashSet<Id20>, DhtLookupError> {
            unreachable!("that is what the triage asks")
        }
    }

    /// A torrent of both versions, and its two hashes.
    fn hybrid(name: &str) -> (DhtPersistTorrentRequest, Id20, Id20) {
        let length = name.len();
        let mut raw = format!("d9:file treed{length}:{name}d0:d6:lengthi1024e11:pieces root32:");
        raw.push_str(&"r".repeat(32));
        raw.push_str("eee6:lengthi1024e12:meta versioni2e4:name");
        raw.push_str(&format!("{length}:{name}12:piece lengthi16384e6:pieces20:"));
        raw.push_str(&"p".repeat(20));
        raw.push('e');
        let v1: [u8; 20] = Sha1::digest(&raw).into();
        let v2 = Sha256::digest(&raw);
        let v2 = Id20::from_slice(&v2[..20]).unwrap();
        let torrent = DhtPersistTorrentRequest {
            info_hash: v1.into(),
            source_node_addr: SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), 6_881)),
            meta_info: Arc::new(
                CheckedInfo::new(v1, raw.as_bytes())
                    .and_then(CheckedInfo::admit)
                    .expect("a hybrid")
                    .into(),
            ),
        };
        (torrent, v1.into(), v2)
    }

    #[tokio::test]
    async fn a_torrent_is_blocked_under_all_its_hashes() {
        let (torrent, v1, v2) = hybrid("a hybrid torrent");
        let (other, ..) = hybrid("another torrent");
        let under_v2 = DhtPersistTorrentRequest {
            info_hash: v2,
            ..torrent.clone()
        };
        assert_eq!(info_hashes(&torrent).collect::<Vec<_>>(), [v1, v2]);
        assert_eq!(info_hashes(&under_v2).collect::<Vec<_>>(), [v2, v1]);

        for (torrent, blocked, saved, fails, stays, blocked_then) in [
            (&torrent, None, None, false, true, vec![]),
            (&torrent, Some(v2), None, false, false, vec![v2, v1]),
            (&under_v2, Some(v1), None, false, false, vec![v1, v2]),
            // The filter is wrong, since a blocked torrent has no row.
            (&torrent, Some(v2), Some(v1), false, false, vec![v2]),
            (&under_v2, Some(v2), Some(v1), false, false, vec![v2]),
            // Nothing is lost because the filter's answer can't be used.
            (&torrent, Some(v2), None, true, true, vec![v2]),
        ] {
            let database = Arc::new(Database {
                blocked: Mutex::new(blocked.into_iter().collect()),
                saved: saved.into_iter().collect(),
                fails,
            });
            let blocked = DhtSaveFilter::new(database.clone(), database.clone(), database.clone());
            let mut batch = vec![torrent.clone(), other.clone()];
            let questions = Questions::default();
            (blocked.take_out(&mut batch, &questions, Duration::ZERO)).await;
            let mut expected = vec![other.info_hash];
            if stays {
                expected.insert(0, torrent.info_hash);
            }
            let left: Vec<_> = batch.iter().map(|torrent| torrent.info_hash).collect();
            assert_eq!(left, expected);
            assert_eq!(*database.blocked.lock().unwrap(), blocked_then);
        }
    }
}
