//! The database of a simulated crawler, in memory. It takes its time, and may fail.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bitmagnet_crawler_network::{is_one_of, At, Draws, HashOf, Info};
use bitmagnet_dht::Id20;
use bitmagnet_model::FilesStatus;
use tokio::time::{sleep, Instant};

use super::Scene;
use crate::batch_write::{DhtBatchWriteError, DhtBatchWriter};
use crate::{
    DhtExistingV2Row, DhtInfoHashBlockFilter, DhtInfoHashBlocker, DhtSourceWrite,
    DhtTorrentTransactionPlan, DhtTorrentTriageLookup, DhtTorrentTriageRow, DhtTorrentV2Lookup,
    RequestMetaInfoCollaboratorError, TriageCollaboratorError,
};

#[derive(Default)]
struct Rows {
    torrents: BTreeMap<Id20, DhtTorrentTriageRow>,
    /// Both hashes of each torrent that has two and is here.
    of_hybrids: BTreeSet<Id20>,
    by_v2: BTreeMap<[u8; 32], Id20>,
    blocked: BTreeSet<Id20>,
    /// The numbers of the torrents that the crawler has saved, and when.
    saved: BTreeMap<usize, Instant>,
    torrents_written: u64,
    counts_saved: BTreeSet<Id20>,
}

pub(super) struct Database {
    scene: Arc<Scene>,
    calls: AtomicUsize,
    rows: Mutex<Rows>,
}

enum Answer {
    Fine,
    Fails,
    /// It does what it is told, and nobody hears of it.
    Unheard,
}

fn micros_now() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.expect("it is after 1970").as_micros();
    now.try_into().expect("it is before the year 294,000")
}

/// The one that it has a row under comes first.
fn hashes_of(info: &Info) -> Vec<Id20> {
    info.hashes().into_iter().map(Id20::from).collect()
}

fn error(text: &str) -> Box<io::Error> {
    Box::new(io::Error::other(text))
}

impl Database {
    pub fn new(scene: Arc<Scene>) -> Self {
        let mut rows = Rows::default();
        for torrent in &scene.world.torrents {
            let hashes = hashes_of(&torrent.info);
            let updated_at = match torrent.at {
                At::New => continue,
                At::Blocked => {
                    rows.blocked.extend(hashes);
                    continue;
                }
                At::Known => micros_now(),
                At::Old => 0,
            };
            if hashes.len() > 1 {
                rows.of_hybrids.extend(&hashes);
            }
            let row = DhtTorrentTriageRow {
                info_hash: hashes[0],
                files_status: FilesStatus::Single,
                files_count: None,
                dht_seeders: Some(1),
                dht_leechers: Some(1),
                dht_updated_at_unix_micros: Some(updated_at),
            };
            rows.torrents.insert(hashes[0], row);
        }
        Self {
            scene,
            calls: AtomicUsize::new(0),
            rows: Mutex::new(rows),
        }
    }

    /// The torrents that the crawler has saved, and when.
    pub fn saved(&self) -> BTreeMap<usize, Instant> {
        self.rows.lock().unwrap().saved.clone()
    }

    /// How many torrents it was told to save, each time that it did.
    pub fn torrents_written(&self) -> u64 {
        self.rows.lock().unwrap().torrents_written
    }

    pub fn has_counts_of(&self, id: Id20) -> bool {
        self.rows.lock().unwrap().counts_saved.contains(&id)
    }

    async fn call(&self) -> Answer {
        let number = self.calls.fetch_add(1, Ordering::Relaxed);
        let around = &self.scene.around;
        let mut random = self.scene.draw(Draws::Database, number);
        sleep(around.database_takes.mul_f64(0.5 + random.f64())).await;
        if is_one_of(&mut random, around.failing_calls) {
            Answer::Fails
        } else if is_one_of(&mut random, around.unheard_calls) {
            Answer::Unheard
        } else {
            Answer::Fine
        }
    }

    async fn read(&self) -> Result<(), Box<io::Error>> {
        match self.call().await {
            Answer::Fine => Ok(()),
            Answer::Fails | Answer::Unheard => Err(error("the database is away")),
        }
    }

    async fn write<T>(
        &self,
        change: impl FnOnce(&mut Rows) -> T + Send,
    ) -> Result<T, DhtBatchWriteError> {
        match self.call().await {
            Answer::Fails => Err(DhtBatchWriteError::Rejected {
                source: error("the database refuses"),
            }),
            Answer::Fine => Ok(change(&mut self.rows.lock().unwrap())),
            Answer::Unheard => {
                change(&mut self.rows.lock().unwrap());
                Err(DhtBatchWriteError::OutcomeUnknown {
                    source: error("no answer"),
                })
            }
        }
    }
}

#[async_trait]
impl DhtInfoHashBlockFilter for Database {
    async fn filter(&self, info_hashes: &[Id20]) -> Result<Vec<Id20>, TriageCollaboratorError> {
        self.read().await?;
        let rows = self.rows.lock().unwrap();
        let free = info_hashes
            .iter()
            .filter(|hash| !rows.blocked.contains(hash));
        Ok(free.copied().collect())
    }
}

#[async_trait]
impl DhtInfoHashBlocker for Database {
    async fn block(&self, info_hash: Id20) -> Result<(), RequestMetaInfoCollaboratorError> {
        self.write(|rows| rows.blocked.insert(info_hash)).await?;
        Ok(())
    }
}

#[async_trait]
impl DhtTorrentTriageLookup for Database {
    async fn lookup(
        &self,
        info_hashes: &[Id20],
    ) -> Result<Vec<DhtTorrentTriageRow>, TriageCollaboratorError> {
        self.read().await?;
        let rows = self.rows.lock().unwrap();
        let known = info_hashes
            .iter()
            .filter_map(|hash| rows.torrents.get(hash));
        Ok(known.copied().collect())
    }

    async fn saved_under_other_hash(
        &self,
        info_hashes: &[Id20],
    ) -> Result<HashSet<Id20>, TriageCollaboratorError> {
        self.read().await?;
        let rows = self.rows.lock().unwrap();
        let is_one = |hash: &&Id20| rows.of_hybrids.contains(hash);
        Ok(info_hashes.iter().filter(is_one).copied().collect())
    }
}

#[async_trait]
impl DhtTorrentV2Lookup for Database {
    async fn lookup_existing_v2(
        &self,
        info_hashes_v2: &[[u8; 32]],
    ) -> Result<Vec<DhtExistingV2Row>, TriageCollaboratorError> {
        self.read().await?;
        let rows = self.rows.lock().unwrap();
        let known = info_hashes_v2.iter().filter_map(|v2| {
            rows.by_v2.get(v2).map(|primary| DhtExistingV2Row {
                info_hash_v2: *v2,
                primary_info_hash: *primary,
            })
        });
        Ok(known.collect())
    }
}

#[async_trait]
impl DhtBatchWriter<DhtTorrentTransactionPlan> for Database {
    async fn write_batch(
        &self,
        plan: &DhtTorrentTransactionPlan,
    ) -> Result<Vec<Id20>, DhtBatchWriteError> {
        self.write(|rows| {
            rows.torrents_written += plan.torrents.len() as u64;
            for torrent in &plan.torrents {
                let hash = self.scene.directory.find(torrent.info_hash.as_bytes());
                let HashOf {
                    torrent: number, ..
                } = hash.expect("the hash is of this world");
                rows.saved.entry(number).or_insert_with(Instant::now);
                rows.torrents
                    .entry(torrent.info_hash)
                    .or_insert(DhtTorrentTriageRow {
                        info_hash: torrent.info_hash,
                        files_status: torrent.files_status,
                        files_count: torrent.files_count.map(u64::from),
                        dht_seeders: None,
                        dht_leechers: None,
                        dht_updated_at_unix_micros: None,
                    });
                if let Some(v2) = torrent.info_hash_v2 {
                    rows.by_v2.insert(v2, torrent.info_hash);
                }
                let hashes = hashes_of(&self.scene.world.torrents[number].info);
                if hashes.len() > 1 {
                    rows.of_hybrids.extend(hashes);
                }
            }
            Vec::new()
        })
        .await
    }

    async fn can_save(&self) -> bool {
        matches!(self.call().await, Answer::Fine)
    }
}

#[async_trait]
impl DhtBatchWriter<Vec<DhtSourceWrite>> for Database {
    async fn write_batch(
        &self,
        sources: &Vec<DhtSourceWrite>,
    ) -> Result<Vec<Id20>, DhtBatchWriteError> {
        self.write(|rows| {
            let mut without_torrent = Vec::new();
            for source in sources {
                let Some(row) = rows.torrents.get_mut(&source.info_hash) else {
                    without_torrent.push(source.info_hash);
                    continue;
                };
                row.dht_seeders = Some(source.seeders.into());
                row.dht_leechers = Some(source.leechers.into());
                row.dht_updated_at_unix_micros = Some(micros_now());
                rows.counts_saved.insert(source.info_hash);
            }
            without_torrent
        })
        .await
    }

    async fn can_save(&self) -> bool {
        matches!(self.call().await, Answer::Fine)
    }
}
