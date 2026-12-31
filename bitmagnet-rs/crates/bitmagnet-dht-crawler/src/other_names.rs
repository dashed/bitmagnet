//! Torrents that the DHT knows under two info hashes.
//!
//! A torrent of versions 1 and 2 at once has two, and somebody deletes and blocks it under the one that it
//! has here. The triage only knows the hash that it was asked about. That it is the same torrent shows once
//! its metadata is there, so the writer asks about all [`names`]. How that goes is in
//! `docs/dev/rust-rewrite/spec/torrent_two_names.spock`.

use std::collections::HashSet;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_dht::InfoHash;

use crate::persist_torrent::{is_its_metadata, names};
use crate::questions::Questions;
use crate::{DhtOtherNameMarker, DhtPersistTorrentRequest, DhtTorrentTriageLookup};

fn names_of(torrent: &DhtPersistTorrentRequest) -> impl Iterator<Item = InfoHash> {
    let info = &torrent.meta_info;
    let v1 = info.info_hash_v1().map(InfoHash::from);
    names(torrent.info_hash, v1, info.info_hash_v2())
}

/// Blocks the hash that we have asked for if a torrent is blocked under its other one, so that nobody is
/// asked for it again.
#[derive(Clone)]
pub struct DhtOtherNameBlocker {
    marker: Arc<dyn DhtOtherNameMarker>,
    saved: Arc<dyn DhtTorrentTriageLookup>,
}

impl DhtOtherNameBlocker {
    pub fn new(
        marker: Arc<dyn DhtOtherNameMarker>,
        saved: Arc<dyn DhtTorrentTriageLookup>,
    ) -> Self {
        Self { marker, saved }
    }

    /// `left_out` are the torrents of the batch that aren't saved because somebody has blocked them.
    ///
    /// The filter takes about 1 of 1,000 hashes for a blocked one that isn't, and so a torrent with two
    /// hashes is left out wrongly about twice as often as one with a single hash. We accept that. But
    /// a second mark must leave any saved row untouched. This first lookup can
    /// only remove work. The final decision belongs to the filter writer.
    pub(crate) async fn block(
        &self,
        left_out: &[InfoHash],
        batch: &[DhtPersistTorrentRequest],
        questions: &Questions,
        pause: Duration,
    ) {
        if left_out.is_empty() {
            return;
        }
        // The planner can leave a second name out of the write. It can also drop a repeat
        // or a request whose metadata belongs to another torrent. Only a genuine name of the
        // blocked torrent can authorize a block, at most once for each name in the batch.
        let left_out: HashSet<_> = left_out.iter().copied().collect();
        let mut asked = HashSet::new();
        let pairs: Vec<_> = batch
            .iter()
            .filter(|torrent| is_its_metadata(torrent))
            .filter(|torrent| names_of(torrent).any(|name| left_out.contains(&name)))
            .filter(|torrent| asked.insert(torrent.info_hash))
            .filter_map(|torrent| {
                let requested = torrent.info_hash;
                let other = names_of(torrent).find(|name| *name != requested)?;
                Some([requested, other])
            })
            .collect();
        if pairs.is_empty() {
            return;
        }
        let blocking = self.block_unless_saved(&pairs, questions, pause);
        if let Err(error) = blocking.await {
            tracing::warn!(%error, "the other hash of a blocked torrent could not be blocked");
        }
    }

    async fn block_unless_saved(
        &self,
        pairs: &[[InfoHash; 2]],
        questions: &Questions,
        pause: Duration,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let rows = questions
            .ask(pause, || self.saved.lookup(pairs.as_flattened()))
            .await?;
        let saved: HashSet<_> = rows.into_iter().map(|row| row.info_hash).collect();
        let to_block = pairs
            .iter()
            .filter(|pair| !pair.iter().any(|name| saved.contains(name)));
        for &[requested, other] in to_block {
            self.marker.mark_if_absent(requested, other).await?;
        }
        Ok(())
    }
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

    use crate::persist_torrent::{DhtResolvedExistingV2, DhtTorrentPlanner};
    use crate::{DhtLookupError, DhtTorrentTriageRow, RequestMetaInfoCollaboratorError};

    use super::*;

    /// For a stage whose test doesn't look at what it blocks.
    pub(crate) fn blocker() -> DhtOtherNameBlocker {
        let database = Arc::new(Database::default());
        DhtOtherNameBlocker::new(database.clone(), database)
    }

    #[derive(Default)]
    struct Database {
        blocked: Mutex<Vec<(InfoHash, InfoHash)>>,
        saved: Vec<InfoHash>,
        fails: bool,
    }

    #[async_trait]
    impl DhtOtherNameMarker for Database {
        async fn mark_if_absent(
            &self,
            requested: InfoHash,
            other: InfoHash,
        ) -> Result<bool, RequestMetaInfoCollaboratorError> {
            self.blocked.lock().unwrap().push((requested, other));
            Ok(true)
        }
    }

    #[async_trait]
    impl DhtTorrentTriageLookup for Database {
        async fn lookup(
            &self,
            info_hashes: &[InfoHash],
        ) -> Result<Vec<DhtTorrentTriageRow>, DhtLookupError> {
            if self.fails {
                return Err(DhtLookupError::unusable("no answer that helps"));
            }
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
            _: &[InfoHash],
        ) -> Result<HashSet<InfoHash>, DhtLookupError> {
            unreachable!("that is what the triage asks")
        }
    }

    /// A torrent of both versions, and its two hashes.
    pub(crate) fn hybrid(name: &str) -> (DhtPersistTorrentRequest, InfoHash, InfoHash) {
        let length = name.len();
        let mut raw = format!("d9:file treed{length}:{name}d0:d6:lengthi1024e11:pieces root32:");
        raw.push_str(&"r".repeat(32));
        raw.push_str("eee6:lengthi1024e12:meta versioni2e4:name");
        raw.push_str(&format!("{length}:{name}12:piece lengthi16384e6:pieces20:"));
        raw.push_str(&"p".repeat(20));
        raw.push('e');
        let v1: [u8; 20] = Sha1::digest(&raw).into();
        let v2 = Sha256::digest(&raw);
        let v2 = InfoHash::from_slice(&v2[..20]).unwrap();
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
    async fn a_block_applies_once_to_each_real_name_of_the_torrent() {
        let (torrent, v1, v2) = hybrid("a hybrid torrent");
        let (_, unrelated, _) = hybrid("a different torrent");
        let request = |info_hash| DhtPersistTorrentRequest {
            info_hash,
            ..torrent.clone()
        };
        let batch = [request(v1), request(v1), request(unrelated), request(v2)];
        let plan = DhtTorrentPlanner::default().plan(&batch, &DhtResolvedExistingV2::new());
        assert_eq!(plan.counts.primary_dropped, 1);
        assert_eq!(plan.counts.projection_failed, 1);
        assert_eq!(plan.counts.v2_dropped, 1);
        let left_out: Vec<_> = plan.torrents.iter().map(|row| row.info_hash).collect();
        assert_eq!(left_out, [v1]);

        let database = Arc::new(Database::default());
        let blocker = DhtOtherNameBlocker::new(database.clone(), database.clone());
        blocker
            .block(&left_out, &batch, &Questions::default(), Duration::ZERO)
            .await;
        let blocked = database.blocked.lock().unwrap();
        assert!(
            blocked.iter().all(|(hash, _)| *hash != unrelated),
            "blocked an unrelated hash"
        );
        assert_eq!(
            *blocked,
            [(v1, v2), (v2, v1)],
            "expected one block per name"
        );
    }

    #[tokio::test]
    async fn what_is_left_out_is_blocked_under_the_hash_that_was_asked_for() {
        let (torrent, v1, v2) = hybrid("a hybrid torrent");
        let (other, ..) = hybrid("another torrent");
        let raw = b"d6:lengthi1024e4:name8:a series12:piece lengthi16384e6:pieces20:ppppppppppppppppppppe";
        let hash: [u8; 20] = Sha1::digest(raw).into();
        let single = DhtPersistTorrentRequest {
            info_hash: hash.into(),
            source_node_addr: torrent.source_node_addr,
            meta_info: Arc::new(CheckedInfo::new(hash, raw).unwrap().admit().unwrap().into()),
        };
        let under_v2 = DhtPersistTorrentRequest {
            info_hash: v2,
            ..torrent.clone()
        };
        assert_eq!(names_of(&torrent).collect::<Vec<_>>(), [v1, v2]);
        assert_eq!(names_of(&under_v2).collect::<Vec<_>>(), [v2, v1]);

        for (torrents, left_out, saved, fails, blocked) in [
            (vec![&torrent], None, None, false, vec![]),
            (vec![&single], Some(single.info_hash), None, false, vec![]),
            (vec![&torrent], Some(v1), None, false, vec![(v1, v2)]),
            (vec![&under_v2], Some(v2), None, false, vec![(v2, v1)]),
            // The writer has only got the first of them.
            (
                vec![&torrent, &under_v2],
                Some(v1),
                None,
                false,
                vec![(v1, v2), (v2, v1)],
            ),
            // The filter is wrong, since a blocked torrent has no row.
            (vec![&torrent], Some(v1), Some(v1), false, vec![]),
            (vec![&torrent], Some(v1), Some(v2), false, vec![]),
            (vec![&under_v2], Some(v2), Some(v1), false, vec![]),
            (vec![&under_v2], Some(v2), Some(v2), false, vec![]),
            // Nobody knows whether we have it.
            (vec![&torrent], Some(v1), None, true, vec![]),
        ] {
            let database = Arc::new(Database {
                blocked: Mutex::default(),
                saved: saved.into_iter().collect(),
                fails,
            });
            let blocker = DhtOtherNameBlocker::new(database.clone(), database.clone());
            let batch: Vec<_> = torrents.into_iter().chain([&other]).cloned().collect();
            let questions = Questions::default();
            let left_out: Vec<_> = left_out.into_iter().collect();
            (blocker.block(&left_out, &batch, &questions, Duration::ZERO)).await;
            assert_eq!(*database.blocked.lock().unwrap(), blocked);
        }
    }
}
