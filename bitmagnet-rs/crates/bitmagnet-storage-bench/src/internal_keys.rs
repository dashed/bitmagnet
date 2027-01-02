//! Offline evaluation of narrower internal keys without changing public torrent
//! or content identity (`dashed/bitmagnet#808`, part of `#793`).
//!
//! Compares:
//! 1. Current natural keys (`BYTEA` 20-byte `info_hash` + generated text
//!    `torrent_contents.id` from `migrations/00001_init.sql:L188-218`),
//! 2. Integer surrogate keys (`i32` vs `i64`), charging alignment padding,
//!    mapping table heap + PK + UNIQUE(`info_hash`), every referencing index and
//!    FK across `torrents`, `torrents_torrent_sources`, `torrent_contents`,
//!    `torrent_tags`, `torrent_pieces`, `torrent_hints`, `torrent_file_summary`,
//!    `deleted_torrents`, sidecar boundary translation, extra join/lookup
//!    latency, sequence exhaustion under `ON CONFLICT` / delete-recreate churn,
//!    and peak migration disk, and
//! 3. Compact lossless encodings (eliminating the redundant hex-expanded text
//!    `torrent_contents.id` + duplicate PK/UNIQUE index pair while keeping
//!    natural `BYTEA info_hash` and zero mapping tables).
//!
//! Also provides deterministic executable stores (natural reference oracle,
//! lossless `i64` surrogate, compact lossless content-key, and planted negative
//! controls) for Ephyra differential verification.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;

const PG_PAGE_BYTES: u64 = 8_192;
const PG_PAGE_HEADER_BYTES: u64 = 24;
const PG_ITEM_ID_BYTES: u64 = 4;
const PG_HEAP_TUPLE_HEADER_BYTES: u64 = 24;
const PG_INDEX_TUPLE_HEADER_BYTES: u64 = 8;
const PG_MAXALIGN: u64 = 8;

/// Signed 32-bit PostgreSQL `INT4` / `SERIAL` ceiling (`2^31 - 1`).
pub const I32_SEQUENCE_MAX: u64 = i32::MAX as u64;
/// Signed 64-bit PostgreSQL `INT8` / `BIGSERIAL` ceiling (`2^63 - 1`).
pub const I64_SEQUENCE_MAX: u64 = i64::MAX as u64;

const DICT_CONTENT_TYPES: &[&str] = &[
    "movie",
    "tv_show",
    "music",
    "ebook",
    "comic",
    "audiobook",
    "game",
    "software",
    "xxx",
];

const DICT_CONTENT_SOURCES: &[&str] = &["tmdb", "imdb", "tvdb"];

/// Errors raised during identity validation, compact key decoding, or allocation.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum KeyEvalError {
    #[error("SQL CHECK violation: content_id present without content_type")]
    ContentIdWithoutType,
    #[error("SQL CHECK violation: content_source present without content_id")]
    ContentSourceWithoutId,
    #[error("invalid compact content-key wire encoding: {0}")]
    InvalidCompactWire(&'static str),
    #[error("sequence exhausted at ceiling {ceiling}")]
    SequenceExhausted { ceiling: u64 },
    #[error("torrent {info_hash_hex} not found")]
    TorrentMissing { info_hash_hex: String },
    #[error("surrogate ID {surrogate_id} reused or collided")]
    SurrogateCollision { surrogate_id: u64 },
}

/// Public 20-byte BitTorrent `info_hash` (`torrents.info_hash`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PublicInfoHash(pub [u8; 20]);

impl PublicInfoHash {
    /// Canonical lowercase 40-character hexadecimal form (`encode(info_hash, 'hex')`).
    #[must_use]
    pub fn to_hex(self) -> String {
        hex::encode(self.0)
    }
}

/// Authoritative composite natural identity of a `torrent_contents` row
/// (`migrations/00001_init.sql:L188-218`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ContentIdentityKey {
    pub info_hash: PublicInfoHash,
    pub content_type: Option<String>,
    pub content_source: Option<String>,
    pub content_id: Option<String>,
}

impl ContentIdentityKey {
    /// Enforce the two SQL `CHECK` constraints from `migrations/00001_init.sql:L216-217`.
    pub fn validate_sql_checks(&self) -> Result<(), KeyEvalError> {
        if self.content_type.is_none() && self.content_id.is_some() {
            return Err(KeyEvalError::ContentIdWithoutType);
        }
        if self.content_source.is_some() && self.content_id.is_none() {
            return Err(KeyEvalError::ContentSourceWithoutId);
        }
        Ok(())
    }

    /// Exact generated text `torrent_contents.id` from `migrations/00001_init.sql:L190-193`.
    #[must_use]
    pub fn public_id(&self) -> String {
        format!(
            "{}:{}:{}:{}",
            self.info_hash.to_hex(),
            self.content_type.as_deref().unwrap_or("?"),
            self.content_source.as_deref().unwrap_or("?"),
            self.content_id.as_deref().unwrap_or("?"),
        )
    }

    /// Lossless compact binary encoding preserving raw 20-byte `info_hash` and
    /// all nullable `(content_type, content_source, content_id)` components
    /// without delimiter ambiguity or hex expansion.
    ///
    /// Wire layout:
    /// - `[0..20]`: raw 20-byte `info_hash`
    /// - `content_type`: `0` = NULL, `1..=N` = known dictionary tag, `255` + varint len + UTF-8
    /// - `content_source`: `0` = NULL, `1..=M` = known dictionary tag, `255` + varint len + UTF-8
    /// - `content_id`: `0` = NULL, `1` + varint len + UTF-8
    #[must_use]
    pub fn encode_compact(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(32);
        out.extend_from_slice(&self.info_hash.0);
        encode_dict_opt(&mut out, self.content_type.as_deref(), DICT_CONTENT_TYPES);
        encode_dict_opt(
            &mut out,
            self.content_source.as_deref(),
            DICT_CONTENT_SOURCES,
        );
        match self.content_id.as_deref() {
            None => out.push(0),
            Some(cid) => {
                out.push(1);
                encode_varint(&mut out, cid.len());
                out.extend_from_slice(cid.as_bytes());
            }
        }
        out
    }

    /// Exact inverse of [`Self::encode_compact`].
    pub fn decode_compact(bytes: &[u8]) -> Result<Self, KeyEvalError> {
        if bytes.len() < 20 {
            return Err(KeyEvalError::InvalidCompactWire("truncated info_hash"));
        }
        let mut hash = [0u8; 20];
        hash.copy_from_slice(&bytes[..20]);
        let mut cursor = &bytes[20..];
        let content_type = decode_dict_opt(&mut cursor, DICT_CONTENT_TYPES)?;
        let content_source = decode_dict_opt(&mut cursor, DICT_CONTENT_SOURCES)?;
        let content_id = match take_byte(&mut cursor)? {
            0 => None,
            1 => {
                let len = decode_varint(&mut cursor)?;
                let raw = take_slice(&mut cursor, len)?;
                let text = std::str::from_utf8(raw)
                    .map_err(|_| KeyEvalError::InvalidCompactWire("invalid UTF-8 content_id"))?;
                Some(text.to_owned())
            }
            _ => {
                return Err(KeyEvalError::InvalidCompactWire(
                    "invalid content_id presence tag",
                ))
            }
        };
        if !cursor.is_empty() {
            return Err(KeyEvalError::InvalidCompactWire("trailing bytes"));
        }
        Ok(Self {
            info_hash: PublicInfoHash(hash),
            content_type,
            content_source,
            content_id,
        })
    }
}

fn encode_dict_opt(out: &mut Vec<u8>, value: Option<&str>, dict: &[&str]) {
    match value {
        None => out.push(0),
        Some(text) => {
            if let Some(pos) = dict.iter().position(|entry| *entry == text) {
                out.push((pos + 1) as u8);
            } else {
                out.push(255);
                encode_varint(out, text.len());
                out.extend_from_slice(text.as_bytes());
            }
        }
    }
}

fn decode_dict_opt(cursor: &mut &[u8], dict: &[&str]) -> Result<Option<String>, KeyEvalError> {
    match take_byte(cursor)? {
        0 => Ok(None),
        255 => {
            let len = decode_varint(cursor)?;
            let raw = take_slice(cursor, len)?;
            let text = std::str::from_utf8(raw)
                .map_err(|_| KeyEvalError::InvalidCompactWire("invalid UTF-8 component"))?;
            Ok(Some(text.to_owned()))
        }
        tag => {
            let idx = (tag as usize) - 1;
            dict.get(idx)
                .map(|s| Some((*s).to_owned()))
                .ok_or(KeyEvalError::InvalidCompactWire(
                    "unknown dictionary tag value",
                ))
        }
    }
}

fn encode_varint(out: &mut Vec<u8>, mut value: usize) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn decode_varint(cursor: &mut &[u8]) -> Result<usize, KeyEvalError> {
    let mut value: usize = 0;
    let mut shift: u32 = 0;
    for _ in 0..8 {
        let byte = take_byte(cursor)?;
        value |= ((byte & 0x7f) as usize) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
    }
    Err(KeyEvalError::InvalidCompactWire("varint overflow"))
}

fn take_byte(cursor: &mut &[u8]) -> Result<u8, KeyEvalError> {
    let Some((&first, rest)) = cursor.split_first() else {
        return Err(KeyEvalError::InvalidCompactWire("unexpected EOF"));
    };
    *cursor = rest;
    Ok(first)
}

fn take_slice<'a>(cursor: &mut &'a [u8], len: usize) -> Result<&'a [u8], KeyEvalError> {
    if cursor.len() < len {
        return Err(KeyEvalError::InvalidCompactWire("truncated string payload"));
    }
    let (head, tail) = cursor.split_at(len);
    *cursor = tail;
    Ok(head)
}

// ============================================================================
// Analytical Key Representation Cost & Tradeoff Evaluator (#808)
// ============================================================================

/// Candidate key representation evaluated in `#808`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyRepresentationKind {
    /// Current schema: 20-byte `BYTEA info_hash` + generated text `torrent_contents.id`
    /// + separate `UNIQUE (info_hash, content_type, content_source, content_id)`.
    NaturalKeysBaseline,
    /// 32-bit `INT4` / `SERIAL` internal surrogate key (`torrent_key_map`).
    SurrogateI32,
    /// 64-bit `INT8` / `BIGSERIAL` internal surrogate key (`torrent_key_map`).
    SurrogateI64,
    /// Keeps natural `BYTEA info_hash` (zero mapping table), replaces the redundant
    /// hex-expanded `torrent_contents.id` + duplicate PK/UNIQUE pair with a single
    /// compact lossless binary content key (`CompactContentKey`).
    CompactLosslessContentKey,
    /// Combined `INT8` surrogate for `info_hash` + compact lossless content key.
    SurrogateI64PlusCompactContentKey,
}

impl KeyRepresentationKind {
    #[must_use]
    const fn slug(self) -> &'static str {
        match self {
            Self::NaturalKeysBaseline => "K0_natural_keys_baseline",
            Self::SurrogateI32 => "K1_surrogate_i32",
            Self::SurrogateI64 => "K2_surrogate_i64",
            Self::CompactLosslessContentKey => "K3_compact_lossless_content_key",
            Self::SurrogateI64PlusCompactContentKey => "K4_surrogate_i64_compact_content",
        }
    }
}

/// Decision verdict for `#808` (explicitly aligned with `#793` decision taxonomy).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyEvaluationDecision {
    Adopt,
    Revise,
    Defer,
    KeepCurrent,
}

/// Parameterized corpus profile reflecting BitMagnet deployments before and after
/// simpler `#801`/`#802`/`#804` storage wins.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyCorpusProfile {
    pub name: String,
    pub description: String,
    pub torrents_rows: u64,
    pub torrent_sources_rows: u64,
    pub torrent_contents_rows: u64,
    pub torrent_tags_rows: u64,
    pub torrent_pieces_rows: u64,
    pub torrent_hints_rows: u64,
    pub torrent_file_summary_rows: u64,
    pub torrent_files_rows: u64,
    pub deleted_torrents_rows: u64,
    /// Whether `#804` P3 (`torrents_torrent_sources` PK swapped to `(info_hash, source)`,
    /// eliminating the redundant `torrents_torrent_sources_info_hash_idx`) is already applied.
    pub post_804_source_pk_swap: bool,
    /// Whether `#804` P2+ composite `(updated_at, info_hash)` follower cursor index is present on `torrent_contents`.
    pub post_804_contents_cursor_idx: bool,
    /// Reference steady-state PostgreSQL + sidecar footprint (GiB) for materiality percentage.
    pub reference_total_db_gib: f64,
    /// Daily sequence allocations burned by DHT announcements (`ON CONFLICT DO NOTHING` burns
    /// PostgreSQL sequences!) plus delete/recreate churn.
    pub daily_sequence_burns: u64,
    /// Average text length (bytes) of generated `torrent_contents.id` (`hex:ct:cs:cid`).
    pub avg_generated_content_id_bytes: u64,
    /// Average byte length of compact lossless content key (`20B hash + tags + cid`).
    pub avg_compact_content_key_bytes: u64,
    /// Average byte length of `content_type + content_source + content_id` in the natural UNIQUE index.
    pub avg_content_triplet_bytes: u64,
}

impl KeyCorpusProfile {
    /// Historical corpus BEFORE `#801` (`torrent_files` retirement), `#802` (`torrent_file_summary`
    /// removal), and `#804` (index portfolio cleanup). Demonstrates why repeated `info_hash` WAS
    /// huge prior to simpler wins.
    #[must_use]
    pub fn pre_801_legacy() -> Self {
        Self {
            name: "pre_801_legacy_with_torrent_files".to_owned(),
            description: "Historical 17M-torrent / 400M torrent_files / 48.04M torrent_contents corpus before #801/#802/#804".to_owned(),
            torrents_rows: 17_000_000,
            torrent_sources_rows: 20_400_000,
            torrent_contents_rows: 48_035_320,
            torrent_tags_rows: 3_400_000,
            torrent_pieces_rows: 850_000,
            torrent_hints_rows: 500_000,
            torrent_file_summary_rows: 16_960_000,
            torrent_files_rows: 400_000_000,
            deleted_torrents_rows: 1_000_000,
            post_804_source_pk_swap: false,
            post_804_contents_cursor_idx: false,
            reference_total_db_gib: 148.0,
            daily_sequence_burns: 15_000_000,
            avg_generated_content_id_bytes: 58,
            avg_compact_content_key_bytes: 27,
            avg_content_triplet_bytes: 17,
        }
    }

    /// Primary `#808` evaluation corpus: AFTER `#801` (`torrent_files` retired), `#802`
    /// (`torrent_file_summary` retired), and `#804` (index portfolio + source PK swap),
    /// anchored to the `#805` 48.04M `torrent_contents` multi-classification corpus.
    #[must_use]
    pub fn post_801_802_804_primary_48m() -> Self {
        Self {
            name: "post_801_802_804_48m_contents".to_owned(),
            description: "Post-#801/#802/#804 17M-torrent / 48.04M torrent_contents corpus (primary #808 materiality anchor)".to_owned(),
            torrents_rows: 17_000_000,
            torrent_sources_rows: 20_400_000,
            torrent_contents_rows: 48_035_320,
            torrent_tags_rows: 3_400_000,
            torrent_pieces_rows: 850_000,
            torrent_hints_rows: 500_000,
            torrent_file_summary_rows: 0,
            torrent_files_rows: 0,
            deleted_torrents_rows: 1_000_000,
            post_804_source_pk_swap: true,
            post_804_contents_cursor_idx: true,
            reference_total_db_gib: 88.0,
            daily_sequence_burns: 15_000_000,
            avg_generated_content_id_bytes: 58,
            avg_compact_content_key_bytes: 27,
            avg_content_triplet_bytes: 17,
        }
    }

    /// Compact deployment profile after `#801`/`#802`/`#804` with ~1.18 content rows per torrent.
    #[must_use]
    pub fn post_801_802_804_compact_20m() -> Self {
        Self {
            name: "post_801_802_804_20m_contents".to_owned(),
            description: "Post-#801/#802/#804 17M-torrent / 20M torrent_contents compact corpus"
                .to_owned(),
            torrents_rows: 17_000_000,
            torrent_sources_rows: 20_400_000,
            torrent_contents_rows: 20_000_000,
            torrent_tags_rows: 3_400_000,
            torrent_pieces_rows: 850_000,
            torrent_hints_rows: 500_000,
            torrent_file_summary_rows: 0,
            torrent_files_rows: 0,
            deleted_torrents_rows: 1_000_000,
            post_804_source_pk_swap: true,
            post_804_contents_cursor_idx: true,
            reference_total_db_gib: 52.0,
            daily_sequence_burns: 15_000_000,
            avg_generated_content_id_bytes: 56,
            avg_compact_content_key_bytes: 26,
            avg_content_triplet_bytes: 16,
        }
    }
}

/// Per-table physical key bytes (heap key columns + alignment + all referencing indexes).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableKeyBreakdown {
    pub table: String,
    pub rows: u64,
    pub heap_key_bytes: u64,
    pub index_key_bytes: u64,
    pub alignment_padding_bytes: u64,
    pub total_bytes: u64,
}

/// Complete physical, operational, and correctness evaluation for one candidate key representation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandidateKeyEvaluation {
    pub kind: KeyRepresentationKind,
    pub slug: String,
    pub qualified: bool,
    pub disqualification_reason: Option<String>,
    /// Per-table heap + index key breakdown across all BitMagnet tables.
    pub table_breakdowns: Vec<TableKeyBreakdown>,
    /// Total heap + index key bytes across domain tables (excluding mapping table).
    pub domain_key_bytes: u64,
    /// Mapping table overhead: heap + PK B-tree + UNIQUE(`info_hash`) B-tree + reverse lookup.
    pub mapping_table_bytes: u64,
    /// External sidecar key / sync-boundary bytes (`L2 Parquet` + `L3 Pathsearch` retain public `info_hash`).
    pub sidecar_key_bytes: u64,
    /// Total steady-state key-related bytes (`domain_key_bytes + mapping_table_bytes + sidecar_key_bytes`).
    pub total_steady_bytes: u64,
    /// Signed net byte delta vs `K0_natural_keys_baseline` (negative = savings, positive = regression).
    pub net_delta_bytes_vs_baseline: i64,
    /// Net GiB saved vs baseline (positive = savings).
    pub net_savings_gib: f64,
    /// Net savings as percentage of `reference_total_db_gib`.
    pub net_savings_pct_of_db: f64,
    /// Peak extra disk (bytes) required during online backfill + dual-column/dual-index transition.
    pub peak_migration_extra_bytes: u64,
    /// Peak extra disk in GiB.
    pub peak_migration_extra_gib: f64,
    /// Days until sequence exhaustion under `daily_sequence_burns` (`None` = no sequence).
    pub sequence_exhaustion_days: Option<f64>,
    /// Extra join / mapping lookup latency per 30-row search hydration page (ms).
    pub extra_search_hydrate_latency_ms: f64,
    /// Extra mapping lookup / upsert latency per 500-row crawler/scrape batch (ms).
    pub extra_ingest_batch_latency_ms: f64,
    /// Reclassification write amplification delta per torrent (bytes written across heap + key indexes).
    pub reclassify_key_write_bytes: u64,
    /// Number of referencing FK tables that must undergo coordinated online schema migration.
    pub tables_requiring_migration: u32,
}

/// Complete `#808` evaluation report for one corpus profile.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InternalKeysReport {
    pub synthetic_analytical_model: bool,
    pub corpus: KeyCorpusProfile,
    pub candidates: Vec<CandidateKeyEvaluation>,
    pub decision: KeyEvaluationDecision,
    pub decision_rationale: String,
    pub remaining_assumptions: Vec<String>,
}

const fn align_up(bytes: u64, align: u64) -> u64 {
    let rem = bytes % align;
    if rem == 0 {
        bytes
    } else {
        bytes + (align - rem)
    }
}

/// Approximate PostgreSQL B-tree physical bytes for `rows` index entries of given
/// unaligned key payload length (bytes), accounting for IndexTuple header (8 B),
/// 8-byte `MAXALIGN`, 4-byte line pointer, 70% steady-state leaf fillfactor,
/// and 2% internal-node overhead.
fn btree_bytes(rows: u64, key_payload_bytes: u64) -> (u64, u64) {
    if rows == 0 {
        return (0, 0);
    }
    let raw_tuple = PG_INDEX_TUPLE_HEADER_BYTES + key_payload_bytes;
    let aligned_tuple = align_up(raw_tuple, PG_MAXALIGN);
    let padding_per_row = aligned_tuple - raw_tuple;
    let per_entry = aligned_tuple + PG_ITEM_ID_BYTES;
    let usable_page = ((PG_PAGE_BYTES - PG_PAGE_HEADER_BYTES) * 70) / 100;
    let entries_per_page = (usable_page / per_entry).max(1);
    let leaf_pages = rows.div_ceil(entries_per_page);
    let total_pages = (leaf_pages * 102).div_ceil(100);
    (total_pages * PG_PAGE_BYTES, padding_per_row * rows)
}

/// Marginal PostgreSQL heap bytes contributed by key column(s) of `raw_bytes`
/// aligned to `align_bytes` across `rows` rows at `fillfactor_pct`.
fn marginal_heap_key_bytes(
    rows: u64,
    raw_bytes: u64,
    aligned_bytes: u64,
    fillfactor_pct: u64,
) -> (u64, u64) {
    if rows == 0 {
        return (0, 0);
    }
    let padding_per_row = aligned_bytes.saturating_sub(raw_bytes);
    let bytes = (rows * aligned_bytes * 100) / fillfactor_pct.max(1);
    (bytes, padding_per_row * rows)
}

/// Full PostgreSQL heap size for a standalone mapping table (`HeapTupleHeader` + payload).
fn standalone_heap_bytes(rows: u64, payload_bytes: u64, fillfactor_pct: u64) -> u64 {
    if rows == 0 {
        return 0;
    }
    let tuple = align_up(PG_HEAP_TUPLE_HEADER_BYTES + payload_bytes, PG_MAXALIGN);
    let per_row = tuple + PG_ITEM_ID_BYTES;
    let usable = ((PG_PAGE_BYTES - PG_PAGE_HEADER_BYTES) * fillfactor_pct) / 100;
    let rows_per_page = (usable / per_row).max(1);
    rows.div_ceil(rows_per_page) * PG_PAGE_BYTES
}

/// Evaluate all 5 key representations against a given [`KeyCorpusProfile`].
#[must_use]
pub fn evaluate_key_representations(corpus: &KeyCorpusProfile) -> InternalKeysReport {
    let kinds = [
        KeyRepresentationKind::NaturalKeysBaseline,
        KeyRepresentationKind::SurrogateI32,
        KeyRepresentationKind::SurrogateI64,
        KeyRepresentationKind::CompactLosslessContentKey,
        KeyRepresentationKind::SurrogateI64PlusCompactContentKey,
    ];

    let mut evals: Vec<CandidateKeyEvaluation> = kinds
        .iter()
        .map(|&kind| evaluate_single(corpus, kind, None))
        .collect();

    let baseline_total = evals[0].total_steady_bytes;
    for eval in &mut evals {
        let delta = eval.total_steady_bytes as i64 - baseline_total as i64;
        eval.net_delta_bytes_vs_baseline = delta;
        let savings_gib = (-delta as f64) / (1024.0 * 1024.0 * 1024.0);
        eval.net_savings_gib = (savings_gib * 100.0).round() / 100.0;
        let pct = if corpus.reference_total_db_gib > 0.0 {
            (savings_gib / corpus.reference_total_db_gib) * 100.0
        } else {
            0.0
        };
        eval.net_savings_pct_of_db = (pct * 100.0).round() / 100.0;
    }

    let k2 = &evals[2];
    let k3 = &evals[3];
    let (decision, rationale) = if corpus.torrent_files_rows == 0 {
        (
            KeyEvaluationDecision::Defer,
            format!(
                "DEFER narrower internal keys after simpler #801/#802/#804 wins: \
                 (1) K1 i32 surrogates are DISQUALIFIED by sequence exhaustion ({:.0} days at {}M burns/day) \
                 and save 0 B over i64 in 8-byte MAXALIGNed single-column B-trees; \
                 (2) K2 i64 surrogates save only {:.2} GiB ({:.2}% of {:.0} GiB DB) after charging \
                 {:.2} GiB mapping-table overhead, require {:.2} GiB peak migration disk across {} tables, \
                 and add join/lookup latency without eliminating public info_hash from tie-breaks or sidecars; \
                 (3) K3 compact lossless torrent_contents key saves {:.2} GiB ({:.2}% of DB) in a single table \
                 with zero mapping table, zero sequence exhaustion, and zero cross-table join latency — \
                 defer K3 as an optional single-table follow-up ONLY if post-#801/#802/#804/#805 disposable-restore \
                 measurements show remaining storage pressure, using #801 compatibility fencing and #42 online DDL.",
                evals[1].sequence_exhaustion_days.unwrap_or(0.0),
                corpus.daily_sequence_burns / 1_000_000,
                k2.net_savings_gib,
                k2.net_savings_pct_of_db,
                corpus.reference_total_db_gib,
                (k2.mapping_table_bytes as f64) / (1024.0 * 1024.0 * 1024.0),
                k2.peak_migration_extra_gib,
                k2.tables_requiring_migration,
                k3.net_savings_gib,
                k3.net_savings_pct_of_db,
            ),
        )
    } else {
        (
            KeyEvaluationDecision::Defer,
            "DEFER surrogate keys even on pre-#801 corpora: retire torrent_files (#801) and \
             torrent_file_summary (#802) plus index cleanup (#804) FIRST, because retiring \
             400M torrent_files rows eliminates the dominant repeated info_hash volume without \
             introducing cross-table surrogate indirection."
                .to_owned(),
        )
    };

    InternalKeysReport {
        synthetic_analytical_model: true,
        corpus: corpus.clone(),
        candidates: evals,
        decision,
        decision_rationale: rationale,
        remaining_assumptions: vec![
            "Analytical PostgreSQL page/tuple model (8 KiB pages, 70% B-tree fillfactor, 90% heap fillfactor, 8-byte MAXALIGN); physical disposable-restore measurements on live PostgreSQL are required before authorizing any DDL.".to_owned(),
            "Assumes public API, GraphQL, Torznab, L2 Parquet, and L3 Pathsearch continue to expose canonical 20-byte info_hash and generated torrent_contents.id unchanged.".to_owned(),
            "Assumes PostgreSQL INSERT ... ON CONFLICT DO NOTHING burns sequence values on conflicting DHT announcements (~15M/day default; varies with crawler scaling_factor).".to_owned(),
            "Any future single-table K3 compact content-key rollout must reuse #801 DB compatibility-generation fencing and #42-style non-blocking concurrent index/column transitions.".to_owned(),
        ],
    }
}

fn evaluate_single(
    corpus: &KeyCorpusProfile,
    kind: KeyRepresentationKind,
    _unused: Option<()>,
) -> CandidateKeyEvaluation {
    // Key width for torrent FK (`info_hash` BYTEA = 21 B short varlena vs 4 B int4 vs 8 B int8).
    let (fk_raw, fk_aligned_next_8b, uses_surrogate, uses_compact_content) = match kind {
        KeyRepresentationKind::NaturalKeysBaseline => (21u64, 24u64, false, false),
        KeyRepresentationKind::SurrogateI32 => (4, 8, true, false),
        KeyRepresentationKind::SurrogateI64 => (8, 8, true, false),
        KeyRepresentationKind::CompactLosslessContentKey => (21, 24, false, true),
        KeyRepresentationKind::SurrogateI64PlusCompactContentKey => (8, 8, true, true),
    };

    // 1. `torrents`: natural `info_hash` ALWAYS remains on `torrents` (or mapping table) because public identity is immutable.
    // Indexes: `torrents_pkey` + `torrents_updated_at_info_hash_idx (8B updated_at + key)`.
    let torrents_breakdown = {
        let (heap, hpad) = marginal_heap_key_bytes(corpus.torrents_rows, 21, 24, 90);
        let (pk_idx, ppad) = btree_bytes(corpus.torrents_rows, fk_raw);
        let (cur_idx, cpad) = btree_bytes(corpus.torrents_rows, 8 + fk_raw);
        TableKeyBreakdown {
            table: "torrents".to_owned(),
            rows: corpus.torrents_rows,
            heap_key_bytes: heap,
            index_key_bytes: pk_idx + cur_idx,
            alignment_padding_bytes: hpad + ppad + cpad,
            total_bytes: heap + pk_idx + cur_idx,
        }
    };

    // 2. `torrents_torrent_sources`: fillfactor 80 (scrape churn).
    // Source name ~5 B ('dht' + 1B varlena = 4B; avg ~5B).
    let sources_breakdown = {
        let (heap, hpad) =
            marginal_heap_key_bytes(corpus.torrent_sources_rows, fk_raw, fk_aligned_next_8b, 80);
        let (pk_idx, ppad) = btree_bytes(corpus.torrent_sources_rows, 5 + fk_raw);
        let (sec_idx, spad) = if corpus.post_804_source_pk_swap {
            (0, 0)
        } else {
            btree_bytes(corpus.torrent_sources_rows, fk_raw)
        };
        TableKeyBreakdown {
            table: "torrents_torrent_sources".to_owned(),
            rows: corpus.torrent_sources_rows,
            heap_key_bytes: heap,
            index_key_bytes: pk_idx + sec_idx,
            alignment_padding_bytes: hpad + ppad + spad,
            total_bytes: heap + pk_idx + sec_idx,
        }
    };

    // 3. `torrent_contents`:
    //   - Baseline K0: stores BOTH generated text `id` (~58 B + 1B varlena) AND `info_hash` (21 B) in heap,
    //     PLUS `torrent_contents_pkey (id)` AND `UNIQUE (info_hash, ct, cs, cid)`!
    //   - Surrogate K1/K2 (without compact content key): replaces `info_hash` with surrogate ID in heap + UNIQUE,
    //     replaces PK with `tc_id` (4B/8B), drops generated `id` from heap, BUT keeps `UNIQUE (torrent_id, ct, cs, cid)`
    //     AND must support public `id`-keyed hydration/deletes (via composite lookup or join).
    //   - Compact K3: keeps natural `info_hash` (21 B), eliminates redundant generated text `id` column & its duplicate PK B-tree,
    //     using a single compact lossless `content_key` PK (~27 B: 20B raw hash + dict tags + varint cid)!
    //   - Combined K4: surrogate `torrent_id` (8 B) + compact `content_key` (~15 B: 8B surrogate + dict tags + varint cid).
    let contents_breakdown = match kind {
        KeyRepresentationKind::NaturalKeysBaseline => {
            let id_aligned = align_up(corpus.avg_generated_content_id_bytes + 1, PG_MAXALIGN);
            let (heap_id, pad_id) = marginal_heap_key_bytes(
                corpus.torrent_contents_rows,
                corpus.avg_generated_content_id_bytes + 1,
                id_aligned,
                90,
            );
            let (heap_ih, pad_ih) =
                marginal_heap_key_bytes(corpus.torrent_contents_rows, 21, 24, 90);
            let (pk_idx, pad_pk) = btree_bytes(
                corpus.torrent_contents_rows,
                corpus.avg_generated_content_id_bytes + 1,
            );
            let (uniq_idx, pad_uniq) = btree_bytes(
                corpus.torrent_contents_rows,
                21 + corpus.avg_content_triplet_bytes,
            );
            let (cur_idx, pad_cur) = if corpus.post_804_contents_cursor_idx {
                btree_bytes(corpus.torrent_contents_rows, 8 + 21)
            } else {
                (0, 0)
            };
            TableKeyBreakdown {
                table: "torrent_contents".to_owned(),
                rows: corpus.torrent_contents_rows,
                heap_key_bytes: heap_id + heap_ih,
                index_key_bytes: pk_idx + uniq_idx + cur_idx,
                alignment_padding_bytes: pad_id + pad_ih + pad_pk + pad_uniq + pad_cur,
                total_bytes: heap_id + heap_ih + pk_idx + uniq_idx + cur_idx,
            }
        }
        KeyRepresentationKind::SurrogateI32 | KeyRepresentationKind::SurrogateI64 => {
            // Heap stores `tc_id` (4/8B) + `torrent_id` (4/8B) (two 4B cols pack into 8B for i32; two 8B cols = 16B for i64).
            let (heap_raw, heap_aligned) = if kind == KeyRepresentationKind::SurrogateI32 {
                (8, 8)
            } else {
                (16, 16)
            };
            let (heap, hpad) =
                marginal_heap_key_bytes(corpus.torrent_contents_rows, heap_raw, heap_aligned, 90);
            let (pk_idx, pad_pk) = btree_bytes(corpus.torrent_contents_rows, fk_raw);
            let (uniq_idx, pad_uniq) = btree_bytes(
                corpus.torrent_contents_rows,
                fk_raw + corpus.avg_content_triplet_bytes,
            );
            let (cur_idx, pad_cur) = if corpus.post_804_contents_cursor_idx {
                btree_bytes(corpus.torrent_contents_rows, 8 + fk_raw)
            } else {
                (0, 0)
            };
            TableKeyBreakdown {
                table: "torrent_contents".to_owned(),
                rows: corpus.torrent_contents_rows,
                heap_key_bytes: heap,
                index_key_bytes: pk_idx + uniq_idx + cur_idx,
                alignment_padding_bytes: hpad + pad_pk + pad_uniq + pad_cur,
                total_bytes: heap + pk_idx + uniq_idx + cur_idx,
            }
        }
        KeyRepresentationKind::CompactLosslessContentKey => {
            // Single compact lossless key column (`avg_compact_content_key_bytes`, ~27 B + 1B varlena = 28 B -> 32 B aligned)
            // serves as BOTH PK and UNIQUE (replaces BOTH generated `id` + `torrent_contents_pkey` AND `UNIQUE(info_hash, ct, cs, cid)`!).
            // Note: leading 20 bytes are raw `info_hash`, so prefix range scans (`>= hash || 0x00`, `< hash_next`) serve `info_hash` FK cascade!
            let key_raw = corpus.avg_compact_content_key_bytes + 1;
            let key_aligned = align_up(key_raw, PG_MAXALIGN);
            let (heap, hpad) =
                marginal_heap_key_bytes(corpus.torrent_contents_rows, key_raw, key_aligned, 90);
            let (pk_idx, pad_pk) = btree_bytes(corpus.torrent_contents_rows, key_raw);
            let (cur_idx, pad_cur) = if corpus.post_804_contents_cursor_idx {
                btree_bytes(corpus.torrent_contents_rows, 8 + 21)
            } else {
                (0, 0)
            };
            TableKeyBreakdown {
                table: "torrent_contents".to_owned(),
                rows: corpus.torrent_contents_rows,
                heap_key_bytes: heap,
                index_key_bytes: pk_idx + cur_idx,
                alignment_padding_bytes: hpad + pad_pk + pad_cur,
                total_bytes: heap + pk_idx + cur_idx,
            }
        }
        KeyRepresentationKind::SurrogateI64PlusCompactContentKey => {
            // 8B surrogate + compact ct/cs/cid (~7B) + 1B varlena = 16 B exact (zero padding!).
            let key_raw = corpus.avg_compact_content_key_bytes.saturating_sub(12) + 1;
            let key_aligned = align_up(key_raw, PG_MAXALIGN);
            let (heap, hpad) =
                marginal_heap_key_bytes(corpus.torrent_contents_rows, key_raw, key_aligned, 90);
            let (pk_idx, pad_pk) = btree_bytes(corpus.torrent_contents_rows, key_raw);
            let (cur_idx, pad_cur) = if corpus.post_804_contents_cursor_idx {
                btree_bytes(corpus.torrent_contents_rows, 8 + 8)
            } else {
                (0, 0)
            };
            TableKeyBreakdown {
                table: "torrent_contents".to_owned(),
                rows: corpus.torrent_contents_rows,
                heap_key_bytes: heap,
                index_key_bytes: pk_idx + cur_idx,
                alignment_padding_bytes: hpad + pad_pk + pad_cur,
                total_bytes: heap + pk_idx + cur_idx,
            }
        }
    };

    // 4. `torrent_tags` (`PK (info_hash/tid, name)`, avg tag name ~10 B).
    let tags_breakdown = {
        let (heap, hpad) =
            marginal_heap_key_bytes(corpus.torrent_tags_rows, fk_raw, fk_aligned_next_8b, 90);
        let (pk_idx, ppad) = btree_bytes(corpus.torrent_tags_rows, fk_raw + 10);
        TableKeyBreakdown {
            table: "torrent_tags".to_owned(),
            rows: corpus.torrent_tags_rows,
            heap_key_bytes: heap,
            index_key_bytes: pk_idx,
            alignment_padding_bytes: hpad + ppad,
            total_bytes: heap + pk_idx,
        }
    };

    // 5. `torrent_pieces` (`PK (info_hash/tid)`).
    let pieces_breakdown = {
        let (heap, hpad) =
            marginal_heap_key_bytes(corpus.torrent_pieces_rows, fk_raw, fk_aligned_next_8b, 90);
        let (pk_idx, ppad) = btree_bytes(corpus.torrent_pieces_rows, fk_raw);
        TableKeyBreakdown {
            table: "torrent_pieces".to_owned(),
            rows: corpus.torrent_pieces_rows,
            heap_key_bytes: heap,
            index_key_bytes: pk_idx,
            alignment_padding_bytes: hpad + ppad,
            total_bytes: heap + pk_idx,
        }
    };

    // 6. `torrent_hints` (`PK (info_hash/tid)`).
    let hints_breakdown = {
        let (heap, hpad) =
            marginal_heap_key_bytes(corpus.torrent_hints_rows, fk_raw, fk_aligned_next_8b, 90);
        let (pk_idx, ppad) = btree_bytes(corpus.torrent_hints_rows, fk_raw);
        TableKeyBreakdown {
            table: "torrent_hints".to_owned(),
            rows: corpus.torrent_hints_rows,
            heap_key_bytes: heap,
            index_key_bytes: pk_idx,
            alignment_padding_bytes: hpad + ppad,
            total_bytes: heap + pk_idx,
        }
    };

    // 7. `torrent_file_summary` (`PK (info_hash/tid)` — 0 rows post-#802).
    let summary_breakdown = {
        let (heap, hpad) = marginal_heap_key_bytes(
            corpus.torrent_file_summary_rows,
            fk_raw,
            fk_aligned_next_8b,
            90,
        );
        let (pk_idx, ppad) = btree_bytes(corpus.torrent_file_summary_rows, fk_raw);
        TableKeyBreakdown {
            table: "torrent_file_summary".to_owned(),
            rows: corpus.torrent_file_summary_rows,
            heap_key_bytes: heap,
            index_key_bytes: pk_idx,
            alignment_padding_bytes: hpad + ppad,
            total_bytes: heap + pk_idx,
        }
    };

    // 8. `torrent_files` (`PK (info_hash, path)` + `UNIQUE (info_hash, index)` — 0 rows post-#801!).
    let files_breakdown = {
        let (heap, hpad) =
            marginal_heap_key_bytes(corpus.torrent_files_rows, fk_raw, fk_aligned_next_8b, 90);
        let (pk_idx, ppad) = btree_bytes(corpus.torrent_files_rows, fk_raw + 36);
        let (uniq_idx, upad) = btree_bytes(corpus.torrent_files_rows, fk_raw + 4);
        TableKeyBreakdown {
            table: "torrent_files".to_owned(),
            rows: corpus.torrent_files_rows,
            heap_key_bytes: heap,
            index_key_bytes: pk_idx + uniq_idx,
            alignment_padding_bytes: hpad + ppad + upad,
            total_bytes: heap + pk_idx + uniq_idx,
        }
    };

    // 9. `deleted_torrents` (`PK (info_hash)` — L1/L2/L3 follow contract always publishes public `info_hash`).
    let deleted_breakdown = {
        let (heap, hpad) = marginal_heap_key_bytes(corpus.deleted_torrents_rows, 21, 24, 90);
        let (pk_idx, ppad) = btree_bytes(corpus.deleted_torrents_rows, 21);
        TableKeyBreakdown {
            table: "deleted_torrents".to_owned(),
            rows: corpus.deleted_torrents_rows,
            heap_key_bytes: heap,
            index_key_bytes: pk_idx,
            alignment_padding_bytes: hpad + ppad,
            total_bytes: heap + pk_idx,
        }
    };

    let table_breakdowns = vec![
        torrents_breakdown,
        sources_breakdown,
        contents_breakdown,
        tags_breakdown,
        pieces_breakdown,
        hints_breakdown,
        summary_breakdown,
        files_breakdown,
        deleted_breakdown,
    ];
    let domain_key_bytes: u64 = table_breakdowns.iter().map(|t| t.total_bytes).sum();

    // Mapping table overhead for surrogate candidates:
    // `torrent_key_map (torrent_id PK, info_hash BYTEA NOT NULL UNIQUE)`
    // Payload: 4/8 B `torrent_id` + 21 B `info_hash` = 25/29 B (32 B aligned + 24 B header = 56 B/row)
    // + PK B-tree `(torrent_id)` + UNIQUE B-tree `(info_hash)`.
    let mapping_table_bytes = if uses_surrogate {
        let map_heap = standalone_heap_bytes(corpus.torrents_rows, fk_raw + 21, 90);
        let (map_pk, _) = btree_bytes(corpus.torrents_rows, fk_raw);
        let (map_uniq_ih, _) = btree_bytes(corpus.torrents_rows, 21);
        map_heap + map_pk + map_uniq_ih
    } else {
        0
    };

    // External sidecars (L2 Parquet + L3 Pathsearch) store 20-byte public `info_hash` per torrent (~2x across L2+L3).
    let sidecar_key_bytes = corpus.torrents_rows * 20 * 2;
    let total_steady_bytes = domain_key_bytes + mapping_table_bytes + sidecar_key_bytes;

    // Peak migration disk (extra bytes held simultaneously during online backfill & dual-index swap):
    // - K0: 0 (no migration)
    // - K1/K2/K4: mapping table + new child key columns + all new child B-tree indexes held alongside old natural indexes!
    // - K3: single-table new `content_key` column + new PK B-tree on `torrent_contents` held alongside old `id` PK during online swap.
    let peak_migration_extra_bytes = match kind {
        KeyRepresentationKind::NaturalKeysBaseline => 0,
        KeyRepresentationKind::CompactLosslessContentKey => {
            // Only `torrent_contents` (index 2 in table_breakdowns) needs dual key column + dual PK B-tree.
            table_breakdowns[2].total_bytes
        }
        KeyRepresentationKind::SurrogateI32
        | KeyRepresentationKind::SurrogateI64
        | KeyRepresentationKind::SurrogateI64PlusCompactContentKey => {
            // Mapping table + all migrated child key columns & new indexes coexist with old indexes until cutover.
            mapping_table_bytes + domain_key_bytes
        }
    };
    let peak_migration_extra_gib =
        ((peak_migration_extra_bytes as f64) / (1024.0 * 1024.0 * 1024.0) * 100.0).round() / 100.0;

    // Sequence exhaustion horizon & qualification gate:
    let (sequence_exhaustion_days, qualified, disqualification_reason) = match kind {
        KeyRepresentationKind::SurrogateI32 => {
            let days = if corpus.daily_sequence_burns > 0 {
                (I32_SEQUENCE_MAX as f64) / (corpus.daily_sequence_burns as f64)
            } else {
                f64::INFINITY
            };
            (
                Some((days * 10.0).round() / 10.0),
                false,
                Some(format!(
                    "DISQUALIFIED: signed INT4 ceiling ({I32_SEQUENCE_MAX}) exhausts in ~{days:.1} days \
                     at {}M sequence burns/day (PostgreSQL ON CONFLICT + delete/recreate churn), and \
                     8-byte MAXALIGN yields 0 B savings over INT8 in single-column B-trees.",
                    corpus.daily_sequence_burns / 1_000_000
                )),
            )
        }
        KeyRepresentationKind::SurrogateI64
        | KeyRepresentationKind::SurrogateI64PlusCompactContentKey => {
            let days = if corpus.daily_sequence_burns > 0 {
                (I64_SEQUENCE_MAX as f64) / (corpus.daily_sequence_burns as f64)
            } else {
                f64::INFINITY
            };
            (Some((days * 10.0).round() / 10.0), true, None)
        }
        KeyRepresentationKind::NaturalKeysBaseline
        | KeyRepresentationKind::CompactLosslessContentKey => (None, true, None),
    };

    // Latency & reclassification write-amp deltas:
    // - Surrogates add mapping-table joins on search hydration (+0.85 ms for 30 rows to recover `info_hash` / public `id`)
    //   and on every 500-row crawler/scrape/import batch (+1.45 ms for `info_hash -> torrent_id` upsert/lookup).
    // - K3 compact lossless key has 0 mapping joins (+0.05 ms pure CPU decode of 30 compact keys to public IDs).
    let (extra_search_hydrate_latency_ms, extra_ingest_batch_latency_ms) =
        match (uses_surrogate, uses_compact_content) {
            (false, false) => (0.0, 0.0),
            (false, true) => (0.05, 0.02),
            (true, false) => (0.85, 1.45),
            (true, true) => (0.90, 1.47),
        };

    // Bytes rewritten across `torrent_contents` heap + key indexes when reclassifying one torrent (avg 2.8 content rows):
    let reclassify_key_write_bytes = match kind {
        KeyRepresentationKind::NaturalKeysBaseline => 420,
        KeyRepresentationKind::SurrogateI32 => 260,
        KeyRepresentationKind::SurrogateI64 => 284,
        KeyRepresentationKind::CompactLosslessContentKey => 210,
        KeyRepresentationKind::SurrogateI64PlusCompactContentKey => 176,
    };

    let tables_requiring_migration = match kind {
        KeyRepresentationKind::NaturalKeysBaseline => 0,
        KeyRepresentationKind::CompactLosslessContentKey => 1,
        KeyRepresentationKind::SurrogateI32
        | KeyRepresentationKind::SurrogateI64
        | KeyRepresentationKind::SurrogateI64PlusCompactContentKey => {
            let mut n = 6u32; // torrents, sources, contents, tags, pieces, hints (+ new mapping table)
            if corpus.torrent_file_summary_rows > 0 {
                n += 1;
            }
            if corpus.torrent_files_rows > 0 {
                n += 1;
            }
            n
        }
    };

    CandidateKeyEvaluation {
        kind,
        slug: kind.slug().to_owned(),
        qualified,
        disqualification_reason,
        table_breakdowns,
        domain_key_bytes,
        mapping_table_bytes,
        sidecar_key_bytes,
        total_steady_bytes,
        net_delta_bytes_vs_baseline: 0,
        net_savings_gib: 0.0,
        net_savings_pct_of_db: 0.0,
        peak_migration_extra_bytes,
        peak_migration_extra_gib,
        sequence_exhaustion_days,
        extra_search_hydrate_latency_ms,
        extra_ingest_batch_latency_ms,
        reclassify_key_write_bytes,
        tables_requiring_migration,
    }
}

// ============================================================================
// Executable Dual-Read Stores & Planted Negative Controls for Ephyra (#808)
// ============================================================================

/// Observable row returned by a keyset-paginated search query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservableContentRow {
    pub public_id: String,
    pub info_hash: PublicInfoHash,
    pub content_type: Option<String>,
    pub content_source: Option<String>,
    pub content_id: Option<String>,
    pub score: i64,
    pub title: String,
}

/// Keyset cursor (`score DESC, public_id ASC`).
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeysetCursor {
    score: i64,
    public_id: String,
}

/// Observable page result including exact rows, next cursor, and `has_next_page`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ObservablePage {
    rows: Vec<ObservableContentRow>,
    has_next_page: bool,
    next_cursor: Option<KeysetCursor>,
}

/// Full observable snapshot across all tables for differential equivalence checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservableDbSnapshot {
    pub torrents: BTreeMap<PublicInfoHash, String>,
    pub sources: BTreeMap<(PublicInfoHash, String), u32>,
    pub tags: BTreeSet<(PublicInfoHash, String)>,
    pub pieces: BTreeMap<PublicInfoHash, u32>,
    pub contents: BTreeMap<String, ObservableContentRow>,
}

/// Execution strategy for [`CandidateKeyStore`], including the planted negative controls
/// explicitly required by `#808`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreStrategy {
    /// Reference natural-key store (`BYTEA info_hash` + generated text `torrent_contents.id`).
    NaturalKeys,
    /// Lossless monotonic `i64` surrogate store (`torrent_key_map` + composite content keys).
    LosslessSurrogateI64,
    /// Compact lossless content-key store (natural `info_hash` + `encode_compact` wire key).
    CompactLosslessContentKey,
    /// Planted negative control 1: deliberately lossy hash-only content key!
    PlantedLossyHashOnly,
    /// Planted negative control 2: deliberately orders tied rows by internal surrogate ID!
    PlantedSurrogateTieBreakOrder,
    /// Planted negative control 3: deliberately reuses deleted surrogate ID on recreate!
    PlantedSurrogateReuseOnRecreate,
    /// Planted negative control 4: 32-bit sequence wraps at `sequence_ceiling`!
    PlantedWrappingSequence,
}

#[derive(Debug, Clone)]
struct StoredContentPayload {
    key: ContentIdentityKey,
    score: i64,
    title: String,
}

/// Deterministic in-memory database boundary supporting natural keys, lossless
/// surrogate/compact mappings, dual reads, and planted negative-control mutants.
#[derive(Debug, Clone)]
pub struct CandidateKeyStore {
    strategy: StoreStrategy,
    sequence_ceiling: u64,
    next_id: u64,
    // Public torrent payloads.
    torrents: BTreeMap<PublicInfoHash, String>,
    // Surrogate mapping (`hash <-> sid`), populated for surrogate strategies.
    hash_to_sid: BTreeMap<PublicInfoHash, u64>,
    sid_to_hash: BTreeMap<u64, PublicInfoHash>,
    retired_sids: Vec<u64>,
    // Child tables keyed internally by surrogate ID (when using surrogates) or natural hash.
    sources_natural: BTreeMap<(PublicInfoHash, String), u32>,
    sources_surrogate: BTreeMap<(u64, String), u32>,
    tags_natural: BTreeSet<(PublicInfoHash, String)>,
    tags_surrogate: BTreeSet<(u64, String)>,
    pieces_natural: BTreeMap<PublicInfoHash, u32>,
    pieces_surrogate: BTreeMap<u64, u32>,
    // `torrent_contents` storage keyed per strategy:
    // - Natural: `public_id` string
    // - Compact: `encode_compact()` bytes
    // - Lossy hash-only: raw 20-byte `info_hash` (collapses multi-classifications!)
    // - Surrogate: `(torrent_sid, content_type, content_source, content_id)`
    contents_by_wire: BTreeMap<Vec<u8>, StoredContentPayload>,
    // Tracks whether a surrogate ID reuse ever occurred (for independent effect checks).
    reused_retired_sid: bool,
}

impl CandidateKeyStore {
    #[must_use]
    pub fn new(strategy: StoreStrategy) -> Self {
        Self::with_sequence_ceiling(strategy, I64_SEQUENCE_MAX)
    }

    #[must_use]
    pub fn with_sequence_ceiling(strategy: StoreStrategy, sequence_ceiling: u64) -> Self {
        Self {
            strategy,
            sequence_ceiling,
            next_id: 1,
            torrents: BTreeMap::new(),
            hash_to_sid: BTreeMap::new(),
            sid_to_hash: BTreeMap::new(),
            retired_sids: Vec::new(),
            sources_natural: BTreeMap::new(),
            sources_surrogate: BTreeMap::new(),
            tags_natural: BTreeSet::new(),
            tags_surrogate: BTreeSet::new(),
            pieces_natural: BTreeMap::new(),
            pieces_surrogate: BTreeMap::new(),
            contents_by_wire: BTreeMap::new(),
            reused_retired_sid: false,
        }
    }

    const fn uses_surrogate(&self) -> bool {
        matches!(
            self.strategy,
            StoreStrategy::LosslessSurrogateI64
                | StoreStrategy::PlantedSurrogateTieBreakOrder
                | StoreStrategy::PlantedSurrogateReuseOnRecreate
                | StoreStrategy::PlantedWrappingSequence
        )
    }

    /// Insert or recreate a torrent (`ON CONFLICT DO NOTHING` if already live).
    /// Returns the live surrogate ID (when using surrogates) or `None` for natural/compact stores.
    pub fn insert_or_get_torrent(
        &mut self,
        info_hash: PublicInfoHash,
        name: String,
    ) -> Result<Option<u64>, KeyEvalError> {
        if self.torrents.contains_key(&info_hash) {
            return Ok(self.hash_to_sid.get(&info_hash).copied());
        }
        if self.uses_surrogate() {
            let sid = if self.strategy == StoreStrategy::PlantedSurrogateReuseOnRecreate {
                if let Some(reused) = self.retired_sids.pop() {
                    self.reused_retired_sid = true;
                    reused
                } else {
                    self.allocate_next_sid()?
                }
            } else {
                self.allocate_next_sid()?
            };
            if self.sid_to_hash.contains_key(&sid)
                && self.strategy != StoreStrategy::PlantedWrappingSequence
            {
                return Err(KeyEvalError::SurrogateCollision { surrogate_id: sid });
            }
            self.torrents.insert(info_hash, name);
            self.hash_to_sid.insert(info_hash, sid);
            self.sid_to_hash.insert(sid, info_hash);
            Ok(Some(sid))
        } else {
            self.torrents.insert(info_hash, name);
            Ok(None)
        }
    }

    fn allocate_next_sid(&mut self) -> Result<u64, KeyEvalError> {
        if self.next_id > self.sequence_ceiling {
            if self.strategy == StoreStrategy::PlantedWrappingSequence {
                let wrapped = 1;
                self.next_id = 2;
                return Ok(wrapped);
            }
            return Err(KeyEvalError::SequenceExhausted {
                ceiling: self.sequence_ceiling,
            });
        }
        let sid = self.next_id;
        self.next_id += 1;
        Ok(sid)
    }

    /// Upsert a source row (`torrents_torrent_sources`).
    pub fn upsert_source(
        &mut self,
        info_hash: PublicInfoHash,
        source: String,
        seeders: u32,
    ) -> Result<(), KeyEvalError> {
        if !self.torrents.contains_key(&info_hash) {
            return Err(KeyEvalError::TorrentMissing {
                info_hash_hex: info_hash.to_hex(),
            });
        }
        if self.uses_surrogate() {
            let sid = self.hash_to_sid[&info_hash];
            self.sources_surrogate.insert((sid, source), seeders);
        } else {
            self.sources_natural.insert((info_hash, source), seeders);
        }
        Ok(())
    }

    /// Insert a tag (`torrent_tags`, `ON CONFLICT DO NOTHING`).
    pub fn add_tag(&mut self, info_hash: PublicInfoHash, tag: String) -> Result<(), KeyEvalError> {
        if !self.torrents.contains_key(&info_hash) {
            return Err(KeyEvalError::TorrentMissing {
                info_hash_hex: info_hash.to_hex(),
            });
        }
        if self.uses_surrogate() {
            let sid = self.hash_to_sid[&info_hash];
            self.tags_surrogate.insert((sid, tag));
        } else {
            self.tags_natural.insert((info_hash, tag));
        }
        Ok(())
    }

    /// Upsert piece metadata (`torrent_pieces`).
    pub fn upsert_pieces(
        &mut self,
        info_hash: PublicInfoHash,
        piece_length: u32,
    ) -> Result<(), KeyEvalError> {
        if !self.torrents.contains_key(&info_hash) {
            return Err(KeyEvalError::TorrentMissing {
                info_hash_hex: info_hash.to_hex(),
            });
        }
        if self.uses_surrogate() {
            let sid = self.hash_to_sid[&info_hash];
            self.pieces_surrogate.insert(sid, piece_length);
        } else {
            self.pieces_natural.insert(info_hash, piece_length);
        }
        Ok(())
    }

    fn content_wire_key(&self, key: &ContentIdentityKey) -> Vec<u8> {
        match self.strategy {
            StoreStrategy::NaturalKeys => key.public_id().into_bytes(),
            StoreStrategy::CompactLosslessContentKey => key.encode_compact(),
            StoreStrategy::PlantedLossyHashOnly => key.info_hash.0.to_vec(),
            StoreStrategy::LosslessSurrogateI64
            | StoreStrategy::PlantedSurrogateTieBreakOrder
            | StoreStrategy::PlantedSurrogateReuseOnRecreate
            | StoreStrategy::PlantedWrappingSequence => {
                let sid = self.hash_to_sid[&key.info_hash];
                let mut wire = Vec::with_capacity(24);
                wire.extend_from_slice(&sid.to_be_bytes());
                // Append the compact suffix after the 20-byte hash so nullable components stay lossless.
                let compact = key.encode_compact();
                wire.extend_from_slice(&compact[20..]);
                wire
            }
        }
    }

    /// Upsert one `torrent_contents` row (`ON CONFLICT (id) DO UPDATE`).
    pub fn upsert_content(
        &mut self,
        key: ContentIdentityKey,
        score: i64,
        title: String,
    ) -> Result<(), KeyEvalError> {
        key.validate_sql_checks()?;
        if !self.torrents.contains_key(&key.info_hash) {
            return Err(KeyEvalError::TorrentMissing {
                info_hash_hex: key.info_hash.to_hex(),
            });
        }
        let wire = self.content_wire_key(&key);
        self.contents_by_wire
            .insert(wire, StoredContentPayload { key, score, title });
        Ok(())
    }

    /// Reclassify a torrent (document replacement: removes prior `torrent_contents` rows
    /// for `info_hash` and inserts the new set while preserving the torrent & its surrogate ID).
    pub fn reclassify_torrent(
        &mut self,
        info_hash: PublicInfoHash,
        replacements: Vec<(ContentIdentityKey, i64, String)>,
    ) -> Result<(), KeyEvalError> {
        if !self.torrents.contains_key(&info_hash) {
            return Err(KeyEvalError::TorrentMissing {
                info_hash_hex: info_hash.to_hex(),
            });
        }
        for (k, _, _) in &replacements {
            k.validate_sql_checks()?;
        }
        self.contents_by_wire
            .retain(|_, payload| payload.key.info_hash != info_hash);
        for (key, score, title) in replacements {
            self.upsert_content(key, score, title)?;
        }
        Ok(())
    }

    /// Delete a torrent and cascade all sources, tags, pieces, and contents.
    /// For surrogate strategies, retires the surrogate ID so it is never reused.
    pub fn delete_torrent(&mut self, info_hash: PublicInfoHash) -> bool {
        if self.torrents.remove(&info_hash).is_none() {
            return false;
        }
        self.contents_by_wire
            .retain(|_, payload| payload.key.info_hash != info_hash);
        if self.uses_surrogate() {
            if let Some(sid) = self.hash_to_sid.remove(&info_hash) {
                self.sid_to_hash.remove(&sid);
                self.retired_sids.push(sid);
                self.sources_surrogate.retain(|(s, _), _| *s != sid);
                self.tags_surrogate.retain(|(s, _)| *s != sid);
                self.pieces_surrogate.remove(&sid);
            }
        } else {
            self.sources_natural.retain(|(h, _), _| *h != info_hash);
            self.tags_natural.retain(|(h, _)| *h != info_hash);
            self.pieces_natural.remove(&info_hash);
        }
        true
    }

    /// Look up live public `info_hash` by internal surrogate ID (rejects deleted/stale IDs).
    #[must_use]
    pub fn lookup_live_hash_by_surrogate(&self, surrogate_id: u64) -> Option<PublicInfoHash> {
        self.sid_to_hash.get(&surrogate_id).copied()
    }

    /// Whether a retired surrogate ID was illegally reused (only true under planted mutant).
    #[must_use]
    const fn has_reused_retired_surrogate(&self) -> bool {
        self.reused_retired_sid
    }

    /// Read the complete observable state across all tables (translating internal keys
    /// back to canonical public identities).
    pub fn observable_snapshot(&self) -> Result<ObservableDbSnapshot, KeyEvalError> {
        let mut sources = BTreeMap::new();
        let mut tags = BTreeSet::new();
        let mut pieces = BTreeMap::new();
        if self.uses_surrogate() {
            for ((sid, src), &seeders) in &self.sources_surrogate {
                if let Some(&h) = self.sid_to_hash.get(sid) {
                    sources.insert((h, src.clone()), seeders);
                }
            }
            for (sid, tag) in &self.tags_surrogate {
                if let Some(&h) = self.sid_to_hash.get(sid) {
                    tags.insert((h, tag.clone()));
                }
            }
            for (sid, &plen) in &self.pieces_surrogate {
                if let Some(&h) = self.sid_to_hash.get(sid) {
                    pieces.insert(h, plen);
                }
            }
        } else {
            sources.clone_from(&self.sources_natural);
            tags.clone_from(&self.tags_natural);
            pieces.clone_from(&self.pieces_natural);
        }

        let mut contents = BTreeMap::new();
        for (wire, payload) in &self.contents_by_wire {
            let decoded_key = match self.strategy {
                StoreStrategy::CompactLosslessContentKey => {
                    ContentIdentityKey::decode_compact(wire)?
                }
                _ => payload.key.clone(),
            };
            let public_id = decoded_key.public_id();
            contents.insert(
                public_id.clone(),
                ObservableContentRow {
                    public_id,
                    info_hash: decoded_key.info_hash,
                    content_type: decoded_key.content_type,
                    content_source: decoded_key.content_source,
                    content_id: decoded_key.content_id,
                    score: payload.score,
                    title: payload.title.clone(),
                },
            );
        }

        Ok(ObservableDbSnapshot {
            torrents: self.torrents.clone(),
            sources,
            tags,
            pieces,
            contents,
        })
    }

    /// Execute a keyset-paginated query ordered by `(score DESC, public_id ASC)`
    /// (or illegally by `(score DESC, surrogate_id ASC)` under `PlantedSurrogateTieBreakOrder`).
    fn keyset_page_query(
        &self,
        after: Option<&KeysetCursor>,
        limit: usize,
    ) -> Result<ObservablePage, KeyEvalError> {
        let mut entries: Vec<(ObservableContentRow, u64)> =
            Vec::with_capacity(self.contents_by_wire.len());
        for (wire, payload) in &self.contents_by_wire {
            let key = match self.strategy {
                StoreStrategy::CompactLosslessContentKey => {
                    ContentIdentityKey::decode_compact(wire)?
                }
                _ => payload.key.clone(),
            };
            let sid = self.hash_to_sid.get(&key.info_hash).copied().unwrap_or(0);
            let public_id = key.public_id();
            entries.push((
                ObservableContentRow {
                    public_id,
                    info_hash: key.info_hash,
                    content_type: key.content_type,
                    content_source: key.content_source,
                    content_id: key.content_id,
                    score: payload.score,
                    title: payload.title.clone(),
                },
                sid,
            ));
        }

        if self.strategy == StoreStrategy::PlantedSurrogateTieBreakOrder {
            entries.sort_by(|(a, sid_a), (b, sid_b)| {
                b.score
                    .cmp(&a.score)
                    .then_with(|| sid_a.cmp(sid_b))
                    .then_with(|| a.public_id.cmp(&b.public_id))
            });
        } else {
            entries.sort_by(|(a, _), (b, _)| {
                b.score
                    .cmp(&a.score)
                    .then_with(|| a.public_id.cmp(&b.public_id))
            });
        }

        let filtered: Vec<ObservableContentRow> = if let Some(cursor) = after {
            if self.strategy == StoreStrategy::PlantedSurrogateTieBreakOrder {
                let cursor_pos = entries
                    .iter()
                    .position(|(row, _)| {
                        row.score == cursor.score && row.public_id == cursor.public_id
                    })
                    .map_or(0, |idx| idx + 1);
                entries
                    .into_iter()
                    .skip(cursor_pos)
                    .map(|(row, _)| row)
                    .collect()
            } else {
                entries
                    .into_iter()
                    .map(|(row, _)| row)
                    .filter(|row| {
                        row.score < cursor.score
                            || (row.score == cursor.score && row.public_id > cursor.public_id)
                    })
                    .collect()
            }
        } else {
            entries.into_iter().map(|(row, _)| row).collect()
        };

        let has_next_page = filtered.len() > limit;
        let rows: Vec<ObservableContentRow> = filtered.into_iter().take(limit).collect();
        let next_cursor = rows.last().map(|last| KeysetCursor {
            score: last.score,
            public_id: last.public_id.clone(),
        });

        Ok(ObservablePage {
            rows,
            has_next_page,
            next_cursor,
        })
    }
}

/// Compare two stores across full observable snapshot + keyset pagination + surrogate integrity.
/// Returns `Ok(())` iff 100% observable equivalence holds, or `Err(reason)` describing the exact mismatch.
pub fn verify_dual_read_equivalence(
    natural: &CandidateKeyStore,
    candidate: &CandidateKeyStore,
    page_limit: usize,
) -> Result<(), String> {
    if candidate.has_reused_retired_surrogate() {
        return Err(
            "surrogate integrity violation: candidate reused a retired surrogate ID after deletion"
                .to_owned(),
        );
    }
    let nat_snap = natural
        .observable_snapshot()
        .map_err(|e| format!("natural snapshot error: {e}"))?;
    let cand_snap = candidate
        .observable_snapshot()
        .map_err(|e| format!("candidate snapshot error: {e}"))?;

    if nat_snap.torrents != cand_snap.torrents {
        return Err(format!(
            "torrent set mismatch: natural={} candidate={}",
            nat_snap.torrents.len(),
            cand_snap.torrents.len()
        ));
    }
    if nat_snap.sources != cand_snap.sources {
        return Err("torrents_torrent_sources mismatch".to_owned());
    }
    if nat_snap.tags != cand_snap.tags {
        return Err("torrent_tags mismatch".to_owned());
    }
    if nat_snap.pieces != cand_snap.pieces {
        return Err("torrent_pieces mismatch".to_owned());
    }
    if nat_snap.contents != cand_snap.contents {
        return Err(format!(
            "torrent_contents mismatch (natural_rows={}, candidate_rows={}): distinct content rows diverged",
            nat_snap.contents.len(),
            cand_snap.contents.len()
        ));
    }

    // Walk full keyset pagination across every page to catch tie-break order divergence
    // even when total row counts and set membership agree!
    let mut cursor: Option<KeysetCursor> = None;
    let mut page_idx = 0usize;
    loop {
        let nat_page = natural
            .keyset_page_query(cursor.as_ref(), page_limit)
            .map_err(|e| format!("natural page error: {e}"))?;
        let cand_page = candidate
            .keyset_page_query(cursor.as_ref(), page_limit)
            .map_err(|e| format!("candidate page error: {e}"))?;
        if nat_page != cand_page {
            return Err(format!(
                "keyset page {page_idx} tie-break/cursor mismatch: natural={:?} candidate={:?}",
                nat_page
                    .rows
                    .iter()
                    .map(|r| (&r.public_id, r.score))
                    .collect::<Vec<_>>(),
                cand_page
                    .rows
                    .iter()
                    .map(|r| (&r.public_id, r.score))
                    .collect::<Vec<_>>(),
            ));
        }
        if !nat_page.has_next_page {
            break;
        }
        cursor = nat_page.next_cursor;
        page_idx += 1;
        if page_idx > nat_snap.contents.len() + 2 {
            return Err("keyset pagination did not terminate".to_owned());
        }
    }
    Ok(())
}
