//! The files of one generation, written torrent by torrent.

use std::path::Path;

use anyhow::Result;
use bitmagnet_model::{BlobError, BlobFile};

use crate::decode::{rows_from_files, DecodeStats};
use crate::delta::TombstoneWriter;
use crate::fact::{FactWriter, SortMode};
use crate::generation::artifact;
use crate::rollup::{AggExt, AggTorrentExt};

/// Totals for one build (base or delta).
#[derive(Debug, Clone, Default)]
pub struct BuildStats {
    pub decode: DecodeStats,
    pub fact_rows: u64,
    pub agg_ext_rows: u64,
    pub agg_torrent_ext_rows: u64,
    pub tombstones: u64,
}

impl BuildStats {
    /// V3: the first production base export must report **zero** decode errors.
    pub fn is_clean(&self) -> bool {
        self.decode.decode_errors == 0
    }
}

/// The fan-out: one torrent in, fact + both rollups (+ tombstone) updated.
pub struct Sinks {
    fact: FactWriter,
    agg_ext: AggExt,
    agg_torrent_ext: AggTorrentExt,
    tombstone: Option<TombstoneWriter>,
    stats: DecodeStats,
}

impl Sinks {
    /// Create the artifact writers inside generation dir `dir`. `with_tombstone`
    /// adds the delta supersession key set.
    pub fn create(dir: &Path, sort: SortMode, with_tombstone: bool) -> Result<Self> {
        let fact = FactWriter::create(&dir.join(artifact::FACT), sort)?;
        let agg_torrent_ext = AggTorrentExt::create(&dir.join(artifact::AGG_TORRENT_EXT))?;
        let tombstone = if with_tombstone {
            Some(TombstoneWriter::create(&dir.join(artifact::TOMBSTONES))?)
        } else {
            None
        };
        Ok(Self {
            fact,
            agg_ext: AggExt::default(),
            agg_torrent_ext,
            tombstone,
            stats: DecodeStats::default(),
        })
    }

    /// Feed one torrent. `decoded` is the blob-decode outcome; on a delta build
    /// the hash is tombstoned regardless of decode result (a changed torrent is
    /// always superseded — its rows, if any, come from the delta fact).
    pub fn push_torrent(
        &mut self,
        info_hash_hex: &str,
        decoded: Result<Vec<BlobFile>, BlobError>,
    ) -> Result<()> {
        if let Some(t) = self.tombstone.as_mut() {
            t.add(info_hash_hex)?;
        }
        match decoded {
            Ok(files) => {
                let rows = rows_from_files(info_hash_hex, &files);
                self.stats.torrents_ok += 1;
                self.stats.file_rows += rows.len() as u64;
                // Rollups are the DEFAULT-served aggregates — padding files
                // (alignment filler, 3.74% of the corpus) are excluded here so
                // facets/collapse/counts are clean without losing the rows:
                // the fact keeps them, flagged, behind `include_padding`.
                let content: Vec<_> = rows.iter().filter(|r| !r.is_padding).cloned().collect();
                self.stats.padding_rows += (rows.len() - content.len()) as u64;
                for r in &content {
                    self.agg_ext.add_file(&r.extension, r.size);
                }
                self.agg_torrent_ext.push_torrent(info_hash_hex, &content)?;
                self.fact.push_rows(rows)?;
            }
            Err(_) => self.stats.decode_errors += 1,
        }
        Ok(())
    }

    /// Tombstone a deleted torrent (delta builds only): key set entry, no fact
    /// rows — the anti-join makes it vanish.
    pub fn push_deleted(&mut self, info_hash_hex: &str) -> Result<()> {
        match self.tombstone.as_mut() {
            Some(t) => t.add(info_hash_hex),
            None => anyhow::bail!("push_deleted called on a non-delta build"),
        }
    }

    /// Close all writers, returning the totals. Writes `agg_ext.parquet`.
    pub fn finish(self, dir: &Path) -> Result<BuildStats> {
        self.finish_with_agg_ext(dir, true)
    }

    /// Close the segment artifact set. Segments do not carry `agg_ext.parquet`
    /// because the serve path does not read it.
    pub fn finish_segment(self, dir: &Path) -> Result<BuildStats> {
        self.finish_with_agg_ext(dir, false)
    }

    fn finish_with_agg_ext(self, dir: &Path, write_agg_ext: bool) -> Result<BuildStats> {
        let fact_rows = self.fact.finish()?;
        let agg_ext_rows = if write_agg_ext {
            self.agg_ext.write(&dir.join(artifact::AGG_EXT))?
        } else {
            0
        };
        let agg_torrent_ext_rows = self.agg_torrent_ext.finish()?;
        let tombstones = match self.tombstone {
            Some(t) => t.finish()?,
            None => 0,
        };
        Ok(BuildStats {
            decode: self.stats,
            fact_rows,
            agg_ext_rows,
            agg_torrent_ext_rows,
            tombstones,
        })
    }
}
