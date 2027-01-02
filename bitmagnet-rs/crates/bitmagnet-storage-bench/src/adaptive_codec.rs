//! Adaptive file-list codecs, bounded decoding, dictionary management, and
//! search refinement admission modeling (`dashed/bitmagnet#807`).
//!
//! Compares the deployed `bitmagnet_model::blob` MessagePack + ZSTD (level 3)
//! wire format against offline adaptive variants while enforcing:
//!
//! 1. **Exact logical round-trip** preserving order, `index`, `size`, `path`,
//!    duplicate occurrences, and declared `extension` metadata. Historical
//!    extension repair (`ConversionMode::HistoricalRepair`) is kept strictly
//!    distinct from lossless conversion (`ConversionMode::Lossless`).
//! 2. **Header-inclusive no-growth**: `CodecKind::AdaptivePassThrough` compares
//!    actual serialized bytes *including* every magic, codec tag, dictionary ID,
//!    file-count prefix, and block-table byte against the raw baseline ZSTD
//!    frame, emitting raw baseline bytes with zero wrapper bytes whenever the
//!    candidate would grow.
//! 3. **Bounded count-prefix reads**: preserves `bitmagnet_model::length_of_list`
//!    (`START_OF_LIST` = 128 KiB + 21 B) for baseline ZSTD frames and provides
//!    O(1) 11-byte prefix reads for `BMF\x02` containers.
//! 4. **Bounded decode & fail-closed error handling**: enforces compressed-byte,
//!    decompressed-byte, file-count, and owned-string-byte caps with zero
//!    panics on truncated, malformed, stale, or missing-dictionary inputs.
//! 5. **Exact `compressed_bytes` refinement admission mirror** of
//!    `bitmagnet-search-serve/src/composer.rs` (L472–L577).

use std::collections::BTreeMap;
use std::io::Read;

use bitmagnet_model::{
    deserialize_files_bounded, file_extension_from_path, length_of_list, serialize_files,
    BlobError, BlobFile, START_OF_LIST,
};
use serde::{Deserialize, Serialize};

/// Magic prefix for adaptive v2 containers (`"BMF\x02"`). Disjoint from
/// standard ZSTD magic (`0x28 0xB5 0x2F 0xFD`) so pass-through baseline blobs
/// carry zero wrapper bytes and remain 100% readable by existing Go/Rust code.
pub const ADAPTIVE_MAGIC: [u8; 4] = *b"BMF\x02";

/// Standard ZSTD frame magic bytes (little-endian `0xFD2FB528`).
pub const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

/// Fixed container header size for every `BMF\x02` blob:
/// 4 B magic + 1 B codec tag + 2 B dict_id + 4 B file_count + 4 B aux_u32.
pub const ADAPTIVE_HEADER_BYTES: usize = 15;

/// Default trained dictionary identifier used in `#807` experiments.
pub const DEFAULT_DICT_ID: u16 = 1;

const CODEC_TAG_PREFIX_DELTA: u8 = 1;
const CODEC_TAG_PREFIX_BLOCK_CHUNKED: u8 = 2;
const CODEC_TAG_DICT_MSGPACK: u8 = 3;
const CODEC_TAG_DICT_PREFIX_DELTA: u8 = 4;
const CODEC_TAG_PLANTED_WRAPPER_PASSTHROUGH: u8 = 250;

/// Explicitly separates lossless format conversion from historical metadata repair.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversionMode {
    /// Preserves every logical field verbatim, including stale or empty
    /// declared `extension` values from historical blobs.
    Lossless,
    /// Explicitly repairs `extension` via `file_extension_from_path(&path)`
    /// (matching `bitmagnet_model::serialize_files`) and counts repaired rows.
    HistoricalRepair,
}

/// File-list encoding variant evaluated in `#807`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CodecKind {
    /// Exact `bitmagnet_model::blob` baseline (MessagePack named maps + ZSTD L3).
    BaselineZstdL3,
    /// Wire-compatible MessagePack + ZSTD at a different compression level (e.g. 1, 6, 9).
    ZstdLevel { level: i32 },
    /// Sorted front-coded path-prefix sharing + explicit zigzag-delta order/index/size
    /// varint streams + lossless extension overrides, compressed with ZSTD.
    PathPrefixDeltaVarint { zstd_level: i32 },
    /// Block-chunked path-prefix delta/varint container allowing O(1)-block large-list paging.
    PathPrefixBlockChunked { block_files: usize, zstd_level: i32 },
    /// MessagePack compressed with a shared trained ZSTD dictionary (charges dict_id + dict storage).
    SharedDictMsgpack { dict_id: u16, zstd_level: i32 },
    /// Path-prefix delta/varint compressed with a shared trained ZSTD dictionary.
    SharedDictPrefixDelta { dict_id: u16, zstd_level: i32 },
    /// Adaptive pass-through: emits `inner` ONLY when its actual serialized length
    /// (including every header/dict-id/table byte) is `<= baseline.len()`; otherwise
    /// emits raw baseline bytes directly with zero wrapper overhead.
    AdaptivePassThrough { inner: Box<CodecKind> },
}

impl CodecKind {
    /// Stable machine-readable codec identifier for tables and JSON reports.
    #[must_use]
    pub fn id(&self) -> String {
        match self {
            Self::BaselineZstdL3 => "baseline_zstd_l3".to_owned(),
            Self::ZstdLevel { level } => format!("zstd_l{level}"),
            Self::PathPrefixDeltaVarint { zstd_level } => {
                format!("prefix_delta_zstd_l{zstd_level}")
            }
            Self::PathPrefixBlockChunked {
                block_files,
                zstd_level,
            } => format!("prefix_block{block_files}_zstd_l{zstd_level}"),
            Self::SharedDictMsgpack {
                dict_id,
                zstd_level,
            } => format!("dict{dict_id}_msgpack_l{zstd_level}"),
            Self::SharedDictPrefixDelta {
                dict_id,
                zstd_level,
            } => format!("dict{dict_id}_prefix_delta_l{zstd_level}"),
            Self::AdaptivePassThrough { inner } => format!("adaptive_pt_{}", inner.id()),
        }
    }

    /// Whether blobs produced by this codec are readable by unmodified legacy
    /// Go/Rust readers (`bitmagnet_model::deserialize_files`).
    #[must_use]
    pub(crate) fn legacy_reader_compatible(&self) -> bool {
        matches!(self, Self::BaselineZstdL3 | Self::ZstdLevel { .. })
    }

    /// Shared dictionary ID referenced by this codec, if any.
    #[must_use]
    pub(crate) fn dict_id(&self) -> Option<u16> {
        match self {
            Self::SharedDictMsgpack { dict_id, .. }
            | Self::SharedDictPrefixDelta { dict_id, .. } => Some(*dict_id),
            Self::AdaptivePassThrough { inner } => inner.dict_id(),
            _ => None,
        }
    }
}

/// Planted negative-control faults used exclusively in Ephyra and differential tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CodecFault {
    #[default]
    None,
    /// Drops the explicit original-position order table, returning path-sorted order.
    LossyReorder,
    /// Deduplicates identical file entries during encoding.
    LossyDedup,
    /// Compares payload bytes without counting the 15-byte `BMF\x02` header when
    /// deciding adaptive pass-through (breaks header-inclusive no-growth).
    UncountedHeaderGrowth,
    /// Adds a 1-byte pass-through wrapper tag onto baseline bytes (breaks no-growth).
    PassthroughWrapperTag,
}

/// Trained ZSTD dictionary artifact with explicit version ID and storage byte cost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrainedDictionary {
    pub dict_id: u16,
    pub bytes: Vec<u8>,
    pub sample_count: usize,
}

/// In-memory catalog of shared compression dictionaries keyed by `dict_id`.
#[derive(Debug, Clone, Default)]
pub struct DictionaryCatalog {
    dicts: BTreeMap<u16, Vec<u8>>,
}

impl DictionaryCatalog {
    /// Creates an empty dictionary catalog.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or replaces a dictionary by `dict_id`.
    pub fn register(&mut self, dict: &TrainedDictionary) {
        self.dicts.insert(dict.dict_id, dict.bytes.clone());
    }

    /// Removes a dictionary to simulate dictionary loss / premature eviction.
    pub fn remove(&mut self, dict_id: u16) -> Option<Vec<u8>> {
        self.dicts.remove(&dict_id)
    }

    /// Looks up dictionary bytes by `dict_id`.
    #[must_use]
    pub fn get(&self, dict_id: u16) -> Option<&[u8]> {
        self.dicts.get(&dict_id).map(Vec::as_slice)
    }

    /// Total serialized bytes held by the dictionary catalog (explicitly charged
    /// to any codec referencing a dictionary).
    #[must_use]
    pub(crate) fn dict_bytes(&self, dict_id: u16) -> usize {
        self.dicts.get(&dict_id).map_or(0, Vec::len)
    }
}

/// Trains a ZSTD dictionary on raw sample payloads (never on held-out test rows).
pub fn train_dictionary(
    dict_id: u16,
    samples: &[Vec<u8>],
    max_dict_bytes: usize,
) -> Result<TrainedDictionary, AdaptiveCodecError> {
    if dict_id == 0 {
        return Err(AdaptiveCodecError::MalformedPayload(
            "dictionary ID 0 is reserved for no-dictionary frames".to_owned(),
        ));
    }
    if samples.is_empty() || max_dict_bytes < 256 {
        return Err(AdaptiveCodecError::MalformedPayload(
            "dictionary training requires non-empty samples and max_dict_bytes >= 256".to_owned(),
        ));
    }
    let bytes = zstd::dict::from_samples(samples, max_dict_bytes)?;
    Ok(TrainedDictionary {
        dict_id,
        bytes,
        sample_count: samples.len(),
    })
}

/// Serialized encoding output with full logical vs wire byte accounting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncodeResult {
    pub bytes: Vec<u8>,
    pub logical_bytes: usize,
    pub uncompressed_wire_bytes: usize,
    pub header_bytes: usize,
    pub compressed_bytes: usize,
    pub used_passthrough: bool,
    pub dict_id: Option<u16>,
    pub repaired_extensions: usize,
}

/// Bounded decode resource ceilings enforced on every decode path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodeCaps {
    pub max_compressed_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub max_files: usize,
    pub max_owned_string_bytes: usize,
}

impl Default for DecodeCaps {
    fn default() -> Self {
        Self {
            max_compressed_bytes: 8 * 1024 * 1024,
            max_decompressed_bytes: 32 * 1024 * 1024,
            max_files: 100_000,
            max_owned_string_bytes: 32 * 1024 * 1024,
        }
    }
}

/// Decoded file list plus exact allocation and block-read telemetry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdaptiveDecodedFiles {
    pub files: Vec<BlobFile>,
    pub decompressed_bytes: usize,
    pub owned_string_bytes: usize,
    pub blocks_decoded: usize,
    pub total_blocks: usize,
}

/// Errors returned fail-closed by the adaptive codec and bounded decoder.
#[derive(Debug, thiserror::Error)]
pub enum AdaptiveCodecError {
    #[error("missing shared dictionary id {dict_id}")]
    MissingDictionary { dict_id: u16 },
    #[error("truncated adaptive blob header")]
    TruncatedHeader,
    #[error("unrecognized blob magic bytes")]
    InvalidMagic,
    #[error("unknown adaptive codec tag {0}")]
    UnknownCodecTag(u8),
    #[error("compressed blob length {actual} exceeds cap {limit}")]
    CompressedLimitExceeded { actual: usize, limit: usize },
    #[error("decompressed payload exceeds {limit} bytes")]
    DecompressedLimitExceeded { limit: usize },
    #[error("decoded file count {count} exceeds limit {limit}")]
    FileCountLimitExceeded { count: usize, limit: usize },
    #[error("owned string bytes {bytes} exceeds limit {limit}")]
    OwnedStringLimitExceeded { bytes: usize, limit: usize },
    #[error("declared payload length {declared} mismatches actual {actual}")]
    DeclaredLengthMismatch { declared: usize, actual: usize },
    #[error("malformed adaptive payload: {0}")]
    MalformedPayload(String),
    #[error("zstd error: {0}")]
    Zstd(#[from] std::io::Error),
    #[error("baseline blob error: {0}")]
    ModelBlob(#[from] BlobError),
    #[error("msgpack encode error: {0}")]
    Encode(#[from] rmp_serde::encode::Error),
    #[error("msgpack decode error: {0}")]
    Decode(#[from] rmp_serde::decode::Error),
}

/// Exact mirror of `bitmagnet-search-serve/src/composer.rs` L472–L531 refinement
/// admission caps (`file_cap`, `max_refine_decompressed_bytes`,
/// `refine_decoded_byte_budget`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefinementAdmissionCaps {
    pub file_cap: u32,
    pub max_refine_decompressed_bytes: u64,
    pub refine_decoded_byte_budget: u64,
}

impl RefinementAdmissionCaps {
    /// Exact mirror of `composer.rs` L472–L476 `compressed_blob_cap`.
    #[must_use]
    pub const fn compressed_blob_cap(self) -> u64 {
        if self.max_refine_decompressed_bytes < self.refine_decoded_byte_budget {
            self.max_refine_decompressed_bytes
        } else {
            self.refine_decoded_byte_budget
        }
    }
}

/// Refinement admission verdict mirroring `composer.rs` `decline_oversized`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefinementAdmissionDecision {
    Admitted,
    DeclinedFileCap,
    DeclinedCompressedBytesCap,
}

/// Evaluates candidate admission using the exact `composer.rs` L487–L531 rule.
#[must_use]
pub fn evaluate_refinement_admission(
    file_count: Option<i64>,
    compressed_bytes: Option<u64>,
    caps: RefinementAdmissionCaps,
) -> RefinementAdmissionDecision {
    if let Some(count) = file_count {
        if count > i64::from(caps.file_cap) {
            return RefinementAdmissionDecision::DeclinedFileCap;
        }
    }
    let byte_cap = caps.compressed_blob_cap();
    if let Some(bytes) = compressed_bytes {
        if bytes > byte_cap {
            return RefinementAdmissionDecision::DeclinedCompressedBytesCap;
        }
    }
    RefinementAdmissionDecision::Admitted
}

/// Pure logical size of a file list independent of wire encoding:
/// `sum(path.len() + extension.len() + 4 (index) + 8 (size))`.
#[must_use]
pub fn logical_list_bytes(files: &[BlobFile]) -> usize {
    files.iter().fold(0_usize, |acc, f| {
        acc.saturating_add(f.path.len())
            .saturating_add(f.extension.len())
            .saturating_add(12)
    })
}

/// Encodes `files` with the chosen codec, conversion mode, and dictionary catalog.
pub fn encode_files(
    files: &[BlobFile],
    codec: &CodecKind,
    mode: ConversionMode,
    dicts: &DictionaryCatalog,
) -> Result<EncodeResult, AdaptiveCodecError> {
    encode_files_with_fault(files, codec, mode, dicts, CodecFault::None)
}

/// Encodes `files` with an optional planted negative-control fault.
pub fn encode_files_with_fault(
    files: &[BlobFile],
    codec: &CodecKind,
    mode: ConversionMode,
    dicts: &DictionaryCatalog,
    fault: CodecFault,
) -> Result<EncodeResult, AdaptiveCodecError> {
    let (prepared, repaired_extensions) = prepare_files(files, mode, fault);
    let logical_bytes = logical_list_bytes(&prepared);

    match codec {
        CodecKind::BaselineZstdL3 => {
            encode_msgpack_raw(&prepared, 3, mode, logical_bytes, repaired_extensions)
        }
        CodecKind::ZstdLevel { level } => {
            encode_msgpack_raw(&prepared, *level, mode, logical_bytes, repaired_extensions)
        }
        CodecKind::PathPrefixDeltaVarint { zstd_level } => encode_prefix_delta_container(
            &prepared,
            *zstd_level,
            None,
            dicts,
            fault,
            logical_bytes,
            repaired_extensions,
        ),
        CodecKind::PathPrefixBlockChunked {
            block_files,
            zstd_level,
        } => encode_block_chunked_container(
            &prepared,
            *block_files,
            *zstd_level,
            fault,
            logical_bytes,
            repaired_extensions,
        ),
        CodecKind::SharedDictMsgpack {
            dict_id,
            zstd_level,
        } => encode_dict_msgpack_container(
            &prepared,
            *dict_id,
            *zstd_level,
            dicts,
            logical_bytes,
            repaired_extensions,
        ),
        CodecKind::SharedDictPrefixDelta {
            dict_id,
            zstd_level,
        } => encode_prefix_delta_container(
            &prepared,
            *zstd_level,
            Some(*dict_id),
            dicts,
            fault,
            logical_bytes,
            repaired_extensions,
        ),
        CodecKind::AdaptivePassThrough { inner } => {
            let baseline =
                encode_msgpack_raw(&prepared, 3, mode, logical_bytes, repaired_extensions)?;
            let candidate = encode_files_with_fault(files, inner, mode, dicts, fault)?;
            let pick_candidate = match fault {
                CodecFault::UncountedHeaderGrowth => {
                    // Planted bug: compares only payload bytes, ignoring container header!
                    candidate
                        .compressed_bytes
                        .saturating_sub(candidate.header_bytes)
                        <= baseline.compressed_bytes
                }
                _ => candidate.compressed_bytes <= baseline.compressed_bytes,
            };
            if pick_candidate {
                Ok(candidate)
            } else if fault == CodecFault::PassthroughWrapperTag {
                // Planted bug: prepends a 1-byte wrapper tag onto baseline bytes!
                let mut wrapped = Vec::with_capacity(baseline.bytes.len() + 1);
                wrapped.push(CODEC_TAG_PLANTED_WRAPPER_PASSTHROUGH);
                wrapped.extend_from_slice(&baseline.bytes);
                let compressed_bytes = wrapped.len();
                Ok(EncodeResult {
                    bytes: wrapped,
                    logical_bytes: baseline.logical_bytes,
                    uncompressed_wire_bytes: baseline.uncompressed_wire_bytes,
                    header_bytes: 1,
                    compressed_bytes,
                    used_passthrough: true,
                    dict_id: None,
                    repaired_extensions,
                })
            } else {
                Ok(EncodeResult {
                    used_passthrough: true,
                    ..baseline
                })
            }
        }
    }
}

/// Bounded count-prefix read: returns the declared file count without decoding
/// the full file list.
///
/// - For baseline ZSTD frames (`0x28 B5 2F FD`), delegates directly to
///   `bitmagnet_model::length_of_list` on at most `START_OF_LIST` bytes.
/// - For `BMF\x02` containers, reads the 4-byte `file_count` directly from
///   header bytes `[7..11]` in O(1) time without any decompression.
pub fn bounded_count_prefix(prefix: &[u8]) -> Result<u32, AdaptiveCodecError> {
    if prefix.len() < 4 {
        return Err(AdaptiveCodecError::TruncatedHeader);
    }
    if prefix[..4] == ZSTD_MAGIC {
        let slice = &prefix[..prefix.len().min(START_OF_LIST)];
        return Ok(length_of_list(slice)?);
    }
    if prefix[..4] == ADAPTIVE_MAGIC {
        if prefix.len() < ADAPTIVE_HEADER_BYTES {
            return Err(AdaptiveCodecError::TruncatedHeader);
        }
        let count = u32::from_le_bytes([prefix[7], prefix[8], prefix[9], prefix[10]]);
        return Ok(count);
    }
    Err(AdaptiveCodecError::InvalidMagic)
}

/// Decodes a baseline or adaptive file blob under strict compressed,
/// decompressed, file-count, and owned-string ceilings.
pub fn decode_files_bounded(
    data: &[u8],
    caps: DecodeCaps,
    dicts: &DictionaryCatalog,
) -> Result<AdaptiveDecodedFiles, AdaptiveCodecError> {
    if data.len() > caps.max_compressed_bytes {
        return Err(AdaptiveCodecError::CompressedLimitExceeded {
            actual: data.len(),
            limit: caps.max_compressed_bytes,
        });
    }
    if data.len() < 4 {
        return Err(AdaptiveCodecError::TruncatedHeader);
    }
    if data[..4] == ZSTD_MAGIC {
        let decoded = deserialize_files_bounded(data, caps.max_decompressed_bytes, caps.max_files)?;
        if decoded.owned_string_bytes > caps.max_owned_string_bytes {
            return Err(AdaptiveCodecError::OwnedStringLimitExceeded {
                bytes: decoded.owned_string_bytes,
                limit: caps.max_owned_string_bytes,
            });
        }
        return Ok(AdaptiveDecodedFiles {
            files: decoded.files,
            decompressed_bytes: decoded.decompressed_bytes,
            owned_string_bytes: decoded.owned_string_bytes,
            blocks_decoded: 1,
            total_blocks: 1,
        });
    }
    if data[..4] != ADAPTIVE_MAGIC {
        return Err(AdaptiveCodecError::InvalidMagic);
    }
    if data.len() < ADAPTIVE_HEADER_BYTES {
        return Err(AdaptiveCodecError::TruncatedHeader);
    }

    let codec_tag = data[4];
    let dict_id = u16::from_le_bytes([data[5], data[6]]);
    let declared_count = u32::from_le_bytes([data[7], data[8], data[9], data[10]]) as usize;
    let aux_u32 = u32::from_le_bytes([data[11], data[12], data[13], data[14]]) as usize;

    if declared_count > caps.max_files {
        return Err(AdaptiveCodecError::FileCountLimitExceeded {
            count: declared_count,
            limit: caps.max_files,
        });
    }

    let body = &data[ADAPTIVE_HEADER_BYTES..];
    match codec_tag {
        CODEC_TAG_PREFIX_DELTA => {
            if dict_id != 0 {
                return Err(AdaptiveCodecError::MalformedPayload(
                    "non-dictionary codec tag carries non-zero dict_id".to_owned(),
                ));
            }
            if aux_u32 > caps.max_decompressed_bytes {
                return Err(AdaptiveCodecError::DecompressedLimitExceeded {
                    limit: caps.max_decompressed_bytes,
                });
            }
            let raw = zstd_decompress_bounded(body, None, caps.max_decompressed_bytes)?;
            if raw.len() != aux_u32 {
                return Err(AdaptiveCodecError::DeclaredLengthMismatch {
                    declared: aux_u32,
                    actual: raw.len(),
                });
            }
            let (files, owned_string_bytes) = decode_prefix_delta_payload(&raw, caps)?;
            if files.len() != declared_count {
                return Err(AdaptiveCodecError::MalformedPayload(format!(
                    "header count {declared_count} != decoded count {}",
                    files.len()
                )));
            }
            Ok(AdaptiveDecodedFiles {
                files,
                decompressed_bytes: raw.len(),
                owned_string_bytes,
                blocks_decoded: 1,
                total_blocks: 1,
            })
        }
        CODEC_TAG_DICT_PREFIX_DELTA => {
            let dict = dicts
                .get(dict_id)
                .ok_or(AdaptiveCodecError::MissingDictionary { dict_id })?;
            if aux_u32 > caps.max_decompressed_bytes {
                return Err(AdaptiveCodecError::DecompressedLimitExceeded {
                    limit: caps.max_decompressed_bytes,
                });
            }
            let raw = zstd_decompress_bounded(body, Some(dict), caps.max_decompressed_bytes)?;
            if raw.len() != aux_u32 {
                return Err(AdaptiveCodecError::DeclaredLengthMismatch {
                    declared: aux_u32,
                    actual: raw.len(),
                });
            }
            let (files, owned_string_bytes) = decode_prefix_delta_payload(&raw, caps)?;
            if files.len() != declared_count {
                return Err(AdaptiveCodecError::MalformedPayload(format!(
                    "header count {declared_count} != decoded count {}",
                    files.len()
                )));
            }
            Ok(AdaptiveDecodedFiles {
                files,
                decompressed_bytes: raw.len(),
                owned_string_bytes,
                blocks_decoded: 1,
                total_blocks: 1,
            })
        }
        CODEC_TAG_DICT_MSGPACK => {
            let dict = dicts
                .get(dict_id)
                .ok_or(AdaptiveCodecError::MissingDictionary { dict_id })?;
            if aux_u32 > caps.max_decompressed_bytes {
                return Err(AdaptiveCodecError::DecompressedLimitExceeded {
                    limit: caps.max_decompressed_bytes,
                });
            }
            let raw = zstd_decompress_bounded(body, Some(dict), caps.max_decompressed_bytes)?;
            if raw.len() != aux_u32 {
                return Err(AdaptiveCodecError::DeclaredLengthMismatch {
                    declared: aux_u32,
                    actual: raw.len(),
                });
            }
            let files: Vec<BlobFile> = rmp_serde::from_slice(&raw)?;
            if files.len() > caps.max_files {
                return Err(AdaptiveCodecError::FileCountLimitExceeded {
                    count: files.len(),
                    limit: caps.max_files,
                });
            }
            if files.len() != declared_count {
                return Err(AdaptiveCodecError::MalformedPayload(format!(
                    "header count {declared_count} != decoded count {}",
                    files.len()
                )));
            }
            let owned_string_bytes = files
                .iter()
                .fold(0_usize, |acc, f| acc.saturating_add(f.owned_string_bytes()));
            if owned_string_bytes > caps.max_owned_string_bytes {
                return Err(AdaptiveCodecError::OwnedStringLimitExceeded {
                    bytes: owned_string_bytes,
                    limit: caps.max_owned_string_bytes,
                });
            }
            Ok(AdaptiveDecodedFiles {
                files,
                decompressed_bytes: raw.len(),
                owned_string_bytes,
                blocks_decoded: 1,
                total_blocks: 1,
            })
        }
        CODEC_TAG_PREFIX_BLOCK_CHUNKED => {
            decode_block_chunked_range(body, declared_count, aux_u32, 0, declared_count, caps)
        }
        other => Err(AdaptiveCodecError::UnknownCodecTag(other)),
    }
}

/// Decodes a logical page `[offset .. offset + limit)` under bounded caps.
///
/// For `PathPrefixBlockChunked`, decompresses ONLY the blocks intersecting
/// `[offset .. offset + limit)`; for full-list codecs, performs a bounded full
/// decode and slices the requested page.
pub fn decode_page_bounded(
    data: &[u8],
    offset: usize,
    limit: usize,
    caps: DecodeCaps,
    dicts: &DictionaryCatalog,
) -> Result<AdaptiveDecodedFiles, AdaptiveCodecError> {
    if data.len() > caps.max_compressed_bytes {
        return Err(AdaptiveCodecError::CompressedLimitExceeded {
            actual: data.len(),
            limit: caps.max_compressed_bytes,
        });
    }
    if data.len() >= ADAPTIVE_HEADER_BYTES
        && data[..4] == ADAPTIVE_MAGIC
        && data[4] == CODEC_TAG_PREFIX_BLOCK_CHUNKED
    {
        let declared_count = u32::from_le_bytes([data[7], data[8], data[9], data[10]]) as usize;
        let block_files = u32::from_le_bytes([data[11], data[12], data[13], data[14]]) as usize;
        return decode_block_chunked_range(
            &data[ADAPTIVE_HEADER_BYTES..],
            declared_count,
            block_files,
            offset,
            limit,
            caps,
        );
    }

    let mut full = decode_files_bounded(data, caps, dicts)?;
    let start = offset.min(full.files.len());
    let end = start.saturating_add(limit).min(full.files.len());
    full.files = full.files[start..end].to_vec();
    full.owned_string_bytes = full
        .files
        .iter()
        .fold(0_usize, |acc, f| acc.saturating_add(f.owned_string_bytes()));
    Ok(full)
}

/// Builds raw uncompressed payload samples suitable for dictionary training on
/// the training split (`use_prefix_delta = false` for MessagePack, `true` for
/// path-prefix delta/varint).
pub fn build_training_sample(
    files: &[BlobFile],
    use_prefix_delta: bool,
) -> Result<Vec<u8>, AdaptiveCodecError> {
    if use_prefix_delta {
        Ok(encode_prefix_delta_payload(files, CodecFault::None))
    } else {
        Ok(rmp_serde::to_vec_named(files)?)
    }
}

fn prepare_files(
    files: &[BlobFile],
    mode: ConversionMode,
    fault: CodecFault,
) -> (Vec<BlobFile>, usize) {
    let mut repaired = 0usize;
    let mut out: Vec<BlobFile> = files
        .iter()
        .map(|f| match mode {
            ConversionMode::Lossless => f.clone(),
            ConversionMode::HistoricalRepair => {
                let eff = f.effective_extension().unwrap_or_default();
                if eff != f.extension {
                    repaired += 1;
                }
                BlobFile {
                    index: f.index,
                    path: f.path.clone(),
                    extension: eff,
                    size: f.size,
                }
            }
        })
        .collect();

    if fault == CodecFault::LossyDedup {
        let mut deduped = Vec::with_capacity(out.len());
        for f in out {
            if !deduped.contains(&f) {
                deduped.push(f);
            }
        }
        out = deduped;
    }
    (out, repaired)
}

fn encode_msgpack_raw(
    files: &[BlobFile],
    level: i32,
    mode: ConversionMode,
    logical_bytes: usize,
    repaired_extensions: usize,
) -> Result<EncodeResult, AdaptiveCodecError> {
    let raw = rmp_serde::to_vec_named(files)?;
    let bytes = if level == 3 && mode == ConversionMode::HistoricalRepair {
        serialize_files(files)?
    } else {
        zstd::encode_all(raw.as_slice(), level)?
    };
    let compressed_bytes = bytes.len();
    Ok(EncodeResult {
        bytes,
        logical_bytes,
        uncompressed_wire_bytes: raw.len(),
        header_bytes: 0,
        compressed_bytes,
        used_passthrough: false,
        dict_id: None,
        repaired_extensions,
    })
}

fn encode_dict_msgpack_container(
    files: &[BlobFile],
    dict_id: u16,
    level: i32,
    dicts: &DictionaryCatalog,
    logical_bytes: usize,
    repaired_extensions: usize,
) -> Result<EncodeResult, AdaptiveCodecError> {
    let dict = dicts
        .get(dict_id)
        .ok_or(AdaptiveCodecError::MissingDictionary { dict_id })?;
    let raw = rmp_serde::to_vec_named(files)?;
    let compressed = zstd_compress_with_optional_dict(&raw, level, Some(dict))?;
    let bytes = pack_container(
        CODEC_TAG_DICT_MSGPACK,
        dict_id,
        files.len(),
        raw.len(),
        &compressed,
    )?;
    let compressed_bytes = bytes.len();
    Ok(EncodeResult {
        bytes,
        logical_bytes,
        uncompressed_wire_bytes: raw.len(),
        header_bytes: ADAPTIVE_HEADER_BYTES,
        compressed_bytes,
        used_passthrough: false,
        dict_id: Some(dict_id),
        repaired_extensions,
    })
}

fn encode_prefix_delta_container(
    files: &[BlobFile],
    level: i32,
    dict_id: Option<u16>,
    dicts: &DictionaryCatalog,
    fault: CodecFault,
    logical_bytes: usize,
    repaired_extensions: usize,
) -> Result<EncodeResult, AdaptiveCodecError> {
    let dict = match dict_id {
        Some(id) => Some(
            dicts
                .get(id)
                .ok_or(AdaptiveCodecError::MissingDictionary { dict_id: id })?,
        ),
        None => None,
    };
    let raw = encode_prefix_delta_payload(files, fault);
    let compressed = zstd_compress_with_optional_dict(&raw, level, dict)?;
    let (tag, wire_dict_id) = match dict_id {
        Some(id) => (CODEC_TAG_DICT_PREFIX_DELTA, id),
        None => (CODEC_TAG_PREFIX_DELTA, 0),
    };
    let bytes = pack_container(tag, wire_dict_id, files.len(), raw.len(), &compressed)?;
    let compressed_bytes = bytes.len();
    Ok(EncodeResult {
        bytes,
        logical_bytes,
        uncompressed_wire_bytes: raw.len(),
        header_bytes: ADAPTIVE_HEADER_BYTES,
        compressed_bytes,
        used_passthrough: false,
        dict_id,
        repaired_extensions,
    })
}

fn encode_block_chunked_container(
    files: &[BlobFile],
    block_files: usize,
    level: i32,
    fault: CodecFault,
    logical_bytes: usize,
    repaired_extensions: usize,
) -> Result<EncodeResult, AdaptiveCodecError> {
    let block_files = block_files.max(1);
    let mut blocks_comp: Vec<(Vec<u8>, usize)> = Vec::new();
    let mut total_uncompressed = 0usize;
    for chunk in files.chunks(block_files) {
        let raw = encode_prefix_delta_payload(chunk, fault);
        total_uncompressed = total_uncompressed.saturating_add(raw.len());
        let comp = zstd::encode_all(raw.as_slice(), level)?;
        blocks_comp.push((comp, raw.len()));
    }

    let num_blocks = u32::try_from(blocks_comp.len())
        .map_err(|_| AdaptiveCodecError::MalformedPayload("too many blocks".to_owned()))?;
    let table_bytes = 4 + blocks_comp.len() * 8;
    let payload_total: usize = blocks_comp.iter().map(|(c, _)| c.len()).sum();
    let mut body = Vec::with_capacity(table_bytes + payload_total);
    body.extend_from_slice(&num_blocks.to_le_bytes());
    for (comp, raw_len) in &blocks_comp {
        let comp_u32 = u32::try_from(comp.len())
            .map_err(|_| AdaptiveCodecError::MalformedPayload("block too large".to_owned()))?;
        let raw_u32 = u32::try_from(*raw_len)
            .map_err(|_| AdaptiveCodecError::MalformedPayload("raw block too large".to_owned()))?;
        body.extend_from_slice(&comp_u32.to_le_bytes());
        body.extend_from_slice(&raw_u32.to_le_bytes());
    }
    for (comp, _) in &blocks_comp {
        body.extend_from_slice(comp);
    }

    let bytes = pack_container(
        CODEC_TAG_PREFIX_BLOCK_CHUNKED,
        0,
        files.len(),
        block_files,
        &body,
    )?;
    let compressed_bytes = bytes.len();
    Ok(EncodeResult {
        bytes,
        logical_bytes,
        uncompressed_wire_bytes: total_uncompressed,
        header_bytes: ADAPTIVE_HEADER_BYTES + table_bytes,
        compressed_bytes,
        used_passthrough: false,
        dict_id: None,
        repaired_extensions,
    })
}

fn pack_container(
    codec_tag: u8,
    dict_id: u16,
    file_count: usize,
    aux_u32: usize,
    body: &[u8],
) -> Result<Vec<u8>, AdaptiveCodecError> {
    let count_u32 = u32::try_from(file_count)
        .map_err(|_| AdaptiveCodecError::MalformedPayload("file count exceeds u32".to_owned()))?;
    let aux = u32::try_from(aux_u32).map_err(|_| {
        AdaptiveCodecError::MalformedPayload("header aux field exceeds u32".to_owned())
    })?;
    let mut out = Vec::with_capacity(ADAPTIVE_HEADER_BYTES + body.len());
    out.extend_from_slice(&ADAPTIVE_MAGIC);
    out.push(codec_tag);
    out.extend_from_slice(&dict_id.to_le_bytes());
    out.extend_from_slice(&count_u32.to_le_bytes());
    out.extend_from_slice(&aux.to_le_bytes());
    out.extend_from_slice(body);
    Ok(out)
}

fn zstd_compress_with_optional_dict(
    raw: &[u8],
    level: i32,
    dict: Option<&[u8]>,
) -> Result<Vec<u8>, AdaptiveCodecError> {
    let mut out = Vec::new();
    let mut encoder = match dict {
        Some(d) => zstd::stream::write::Encoder::with_dictionary(&mut out, level, d)?,
        None => zstd::stream::write::Encoder::new(&mut out, level)?,
    };
    std::io::Write::write_all(&mut encoder, raw)?;
    encoder.finish()?;
    Ok(out)
}

fn zstd_decompress_bounded(
    data: &[u8],
    dict: Option<&[u8]>,
    limit: usize,
) -> Result<Vec<u8>, AdaptiveCodecError> {
    match dict {
        Some(d) => {
            let mut decoder = zstd::stream::read::Decoder::with_dictionary(data, d)?;
            read_bounded(&mut decoder, limit)
        }
        None => {
            let mut decoder = zstd::stream::read::Decoder::new(data)?;
            read_bounded(&mut decoder, limit)
        }
    }
}

fn read_bounded<R: Read>(reader: &mut R, limit: usize) -> Result<Vec<u8>, AdaptiveCodecError> {
    const CHUNK: usize = 64 * 1024;
    let mut raw = Vec::new();
    let mut buf = [0_u8; CHUNK];
    while raw.len() < limit {
        let remaining = limit - raw.len();
        let to_read = remaining.min(buf.len());
        let n = reader.read(&mut buf[..to_read])?;
        if n == 0 {
            return Ok(raw);
        }
        raw.extend_from_slice(&buf[..n]);
    }
    let mut probe = [0_u8; 1];
    if reader.read(&mut probe)? == 0 {
        Ok(raw)
    } else {
        Err(AdaptiveCodecError::DecompressedLimitExceeded { limit })
    }
}

fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

fn write_uvarint_u128(out: &mut Vec<u8>, mut v: u128) {
    loop {
        let mut byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if v == 0 {
            break;
        }
    }
}

fn write_svarint_i128(out: &mut Vec<u8>, v: i128) {
    let zigzag: u128 = ((v << 1) ^ (v >> 127)) as u128;
    write_uvarint_u128(out, zigzag);
}

fn read_uvarint_u128(input: &[u8], pos: &mut usize) -> Result<u128, AdaptiveCodecError> {
    let mut result: u128 = 0;
    let mut shift: u32 = 0;
    loop {
        let Some(&byte) = input.get(*pos) else {
            return Err(AdaptiveCodecError::MalformedPayload(
                "truncated varint".to_owned(),
            ));
        };
        *pos += 1;
        if shift >= 128 {
            return Err(AdaptiveCodecError::MalformedPayload(
                "varint overflow".to_owned(),
            ));
        }
        let low = u128::from(byte & 0x7f);
        if shift == 126 && low > 3 {
            return Err(AdaptiveCodecError::MalformedPayload(
                "varint exceeds u128".to_owned(),
            ));
        }
        result |= low << shift;
        if (byte & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

fn read_svarint_i128(input: &[u8], pos: &mut usize) -> Result<i128, AdaptiveCodecError> {
    let zigzag = read_uvarint_u128(input, pos)?;
    Ok(((zigzag >> 1) as i128) ^ (-((zigzag & 1) as i128)))
}

fn read_uvarint_usize(input: &[u8], pos: &mut usize) -> Result<usize, AdaptiveCodecError> {
    let v = read_uvarint_u128(input, pos)?;
    usize::try_from(v)
        .map_err(|_| AdaptiveCodecError::MalformedPayload("varint exceeds usize".to_owned()))
}

fn encode_prefix_delta_payload(files: &[BlobFile], fault: CodecFault) -> Vec<u8> {
    let mut entries: Vec<(usize, &BlobFile)> = files.iter().enumerate().collect();
    entries.sort_by(|(pos_a, a), (pos_b, b)| {
        a.path
            .as_bytes()
            .cmp(b.path.as_bytes())
            .then_with(|| a.index.cmp(&b.index))
            .then_with(|| a.size.cmp(&b.size))
            .then_with(|| a.extension.as_bytes().cmp(b.extension.as_bytes()))
            .then_with(|| pos_a.cmp(pos_b))
    });

    let mut out = Vec::with_capacity(files.len().saturating_mul(24) + 16);
    write_uvarint_u128(&mut out, entries.len() as u128);

    // 1. Front-coded path stream.
    let mut prev_path: &[u8] = &[];
    for (_, f) in &entries {
        let cur = f.path.as_bytes();
        let k = common_prefix_len(prev_path, cur);
        let suffix = &cur[k..];
        write_uvarint_u128(&mut out, k as u128);
        write_uvarint_u128(&mut out, suffix.len() as u128);
        out.extend_from_slice(suffix);
        prev_path = cur;
    }

    // 2. Original-position order table (zigzag deltas).
    let mut prev_pos: i128 = 0;
    for (sorted_idx, (orig_pos, _)) in entries.iter().enumerate() {
        let target_pos = if fault == CodecFault::LossyReorder {
            sorted_idx as i128
        } else {
            *orig_pos as i128
        };
        write_svarint_i128(&mut out, target_pos - prev_pos);
        prev_pos = target_pos;
    }

    // 3. File `index` encoded as zigzag delta from `orig_pos`.
    for (orig_pos, f) in &entries {
        write_svarint_i128(&mut out, i128::from(f.index) - (*orig_pos as i128));
    }

    // 4. File `size` encoded as zigzag delta from previous file's size.
    let mut prev_size: i128 = 0;
    for (_, f) in &entries {
        let cur = i128::from(f.size);
        write_svarint_i128(&mut out, cur - prev_size);
        prev_size = cur;
    }

    // 5. Lossless declared-extension overrides (only entries where declared != derived).
    let overrides: Vec<(usize, &str)> = entries
        .iter()
        .enumerate()
        .filter_map(|(sorted_idx, (_, f))| {
            let derived = f.effective_extension().unwrap_or_default();
            if f.extension != derived {
                Some((sorted_idx, f.extension.as_str()))
            } else {
                None
            }
        })
        .collect();
    write_uvarint_u128(&mut out, overrides.len() as u128);
    for (sorted_idx, ext) in overrides {
        write_uvarint_u128(&mut out, sorted_idx as u128);
        write_uvarint_u128(&mut out, ext.len() as u128);
        out.extend_from_slice(ext.as_bytes());
    }

    out
}

fn decode_prefix_delta_payload(
    raw: &[u8],
    caps: DecodeCaps,
) -> Result<(Vec<BlobFile>, usize), AdaptiveCodecError> {
    let mut pos = 0usize;
    let count = read_uvarint_usize(raw, &mut pos)?;
    if count > caps.max_files {
        return Err(AdaptiveCodecError::FileCountLimitExceeded {
            count,
            limit: caps.max_files,
        });
    }

    let mut owned_string_bytes = 0usize;
    let mut paths: Vec<String> = Vec::with_capacity(count.min(4096));
    let mut prev_bytes: Vec<u8> = Vec::new();
    for _ in 0..count {
        let prefix_len = read_uvarint_usize(raw, &mut pos)?;
        let suffix_len = read_uvarint_usize(raw, &mut pos)?;
        if prefix_len > prev_bytes.len() {
            return Err(AdaptiveCodecError::MalformedPayload(
                "front-code prefix exceeds previous path length".to_owned(),
            ));
        }
        let end = pos.checked_add(suffix_len).ok_or_else(|| {
            AdaptiveCodecError::MalformedPayload("suffix len overflow".to_owned())
        })?;
        if end > raw.len() {
            return Err(AdaptiveCodecError::MalformedPayload(
                "truncated path suffix".to_owned(),
            ));
        }
        let total_len = prefix_len.saturating_add(suffix_len);
        owned_string_bytes = owned_string_bytes.saturating_add(total_len);
        if owned_string_bytes > caps.max_owned_string_bytes {
            return Err(AdaptiveCodecError::OwnedStringLimitExceeded {
                bytes: owned_string_bytes,
                limit: caps.max_owned_string_bytes,
            });
        }
        let mut path_bytes = Vec::with_capacity(total_len);
        path_bytes.extend_from_slice(&prev_bytes[..prefix_len]);
        path_bytes.extend_from_slice(&raw[pos..end]);
        pos = end;
        let path = String::from_utf8(path_bytes).map_err(|_| {
            AdaptiveCodecError::MalformedPayload("decoded path is not valid UTF-8".to_owned())
        })?;
        prev_bytes = path.as_bytes().to_vec();
        paths.push(path);
    }

    let mut orig_positions: Vec<usize> = Vec::with_capacity(count.min(4096));
    let mut prev_pos: i128 = 0;
    for _ in 0..count {
        let delta = read_svarint_i128(raw, &mut pos)?;
        let cur = prev_pos.checked_add(delta).ok_or_else(|| {
            AdaptiveCodecError::MalformedPayload("orig_pos delta overflow".to_owned())
        })?;
        let orig_pos = usize::try_from(cur).map_err(|_| {
            AdaptiveCodecError::MalformedPayload("negative or huge orig_pos".to_owned())
        })?;
        if orig_pos >= count {
            return Err(AdaptiveCodecError::MalformedPayload(
                "orig_pos out of range".to_owned(),
            ));
        }
        orig_positions.push(orig_pos);
        prev_pos = cur;
    }

    let mut indices: Vec<u32> = Vec::with_capacity(count.min(4096));
    for &orig_pos in &orig_positions {
        let delta = read_svarint_i128(raw, &mut pos)?;
        let idx_i128 = (orig_pos as i128).checked_add(delta).ok_or_else(|| {
            AdaptiveCodecError::MalformedPayload("file index delta overflow".to_owned())
        })?;
        let idx = u32::try_from(idx_i128).map_err(|_| {
            AdaptiveCodecError::MalformedPayload("file index out of u32 range".to_owned())
        })?;
        indices.push(idx);
    }

    let mut sizes: Vec<u64> = Vec::with_capacity(count.min(4096));
    let mut prev_size: i128 = 0;
    for _ in 0..count {
        let delta = read_svarint_i128(raw, &mut pos)?;
        let cur = prev_size.checked_add(delta).ok_or_else(|| {
            AdaptiveCodecError::MalformedPayload("file size delta overflow".to_owned())
        })?;
        let size = u64::try_from(cur).map_err(|_| {
            AdaptiveCodecError::MalformedPayload("file size out of u64 range".to_owned())
        })?;
        sizes.push(size);
        prev_size = cur;
    }

    let mut extensions: Vec<String> = Vec::with_capacity(count.min(4096));
    for path in &paths {
        let ext = file_extension_from_path(path).unwrap_or_default();
        owned_string_bytes = owned_string_bytes.saturating_add(ext.len());
        if owned_string_bytes > caps.max_owned_string_bytes {
            return Err(AdaptiveCodecError::OwnedStringLimitExceeded {
                bytes: owned_string_bytes,
                limit: caps.max_owned_string_bytes,
            });
        }
        extensions.push(ext);
    }

    let override_count = read_uvarint_usize(raw, &mut pos)?;
    if override_count > count {
        return Err(AdaptiveCodecError::MalformedPayload(
            "extension override count exceeds file count".to_owned(),
        ));
    }
    for _ in 0..override_count {
        let sorted_idx = read_uvarint_usize(raw, &mut pos)?;
        let ext_len = read_uvarint_usize(raw, &mut pos)?;
        if sorted_idx >= count {
            return Err(AdaptiveCodecError::MalformedPayload(
                "extension override index out of range".to_owned(),
            ));
        }
        let end = pos
            .checked_add(ext_len)
            .ok_or_else(|| AdaptiveCodecError::MalformedPayload("ext len overflow".to_owned()))?;
        if end > raw.len() {
            return Err(AdaptiveCodecError::MalformedPayload(
                "truncated extension override".to_owned(),
            ));
        }
        let ext = std::str::from_utf8(&raw[pos..end])
            .map_err(|_| {
                AdaptiveCodecError::MalformedPayload("override ext is not valid UTF-8".to_owned())
            })?
            .to_owned();
        pos = end;
        let old_len = extensions[sorted_idx].len();
        owned_string_bytes = owned_string_bytes
            .saturating_sub(old_len)
            .saturating_add(ext.len());
        if owned_string_bytes > caps.max_owned_string_bytes {
            return Err(AdaptiveCodecError::OwnedStringLimitExceeded {
                bytes: owned_string_bytes,
                limit: caps.max_owned_string_bytes,
            });
        }
        extensions[sorted_idx] = ext;
    }

    if pos != raw.len() {
        return Err(AdaptiveCodecError::MalformedPayload(
            "trailing bytes at end of prefix-delta payload".to_owned(),
        ));
    }

    let mut restored: Vec<Option<BlobFile>> = vec![None; count];
    for (((orig_pos, path), index), (size, extension)) in orig_positions
        .into_iter()
        .zip(paths)
        .zip(indices)
        .zip(sizes.into_iter().zip(extensions))
    {
        if restored[orig_pos].is_some() {
            return Err(AdaptiveCodecError::MalformedPayload(
                "duplicate orig_pos in order table".to_owned(),
            ));
        }
        restored[orig_pos] = Some(BlobFile {
            index,
            path,
            extension,
            size,
        });
    }

    let files: Vec<BlobFile> = restored
        .into_iter()
        .map(|slot| {
            slot.ok_or_else(|| {
                AdaptiveCodecError::MalformedPayload("missing orig_pos in order table".to_owned())
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok((files, owned_string_bytes))
}

fn decode_block_chunked_range(
    body: &[u8],
    declared_count: usize,
    block_files: usize,
    offset: usize,
    limit: usize,
    caps: DecodeCaps,
) -> Result<AdaptiveDecodedFiles, AdaptiveCodecError> {
    if block_files == 0 {
        return Err(AdaptiveCodecError::MalformedPayload(
            "block_files must be > 0".to_owned(),
        ));
    }
    if body.len() < 4 {
        return Err(AdaptiveCodecError::TruncatedHeader);
    }
    let num_blocks = u32::from_le_bytes([body[0], body[1], body[2], body[3]]) as usize;
    let table_end = 4usize
        .checked_add(num_blocks.checked_mul(8).ok_or_else(|| {
            AdaptiveCodecError::MalformedPayload("block table overflow".to_owned())
        })?)
        .ok_or_else(|| AdaptiveCodecError::MalformedPayload("block table overflow".to_owned()))?;
    if table_end > body.len() {
        return Err(AdaptiveCodecError::TruncatedHeader);
    }

    let mut block_spans: Vec<(usize, usize, usize)> = Vec::with_capacity(num_blocks);
    let mut cursor = table_end;
    for b in 0..num_blocks {
        let base = 4 + b * 8;
        let comp_len =
            u32::from_le_bytes([body[base], body[base + 1], body[base + 2], body[base + 3]])
                as usize;
        let raw_len = u32::from_le_bytes([
            body[base + 4],
            body[base + 5],
            body[base + 6],
            body[base + 7],
        ]) as usize;
        let end = cursor.checked_add(comp_len).ok_or_else(|| {
            AdaptiveCodecError::MalformedPayload("block span overflow".to_owned())
        })?;
        if end > body.len() {
            return Err(AdaptiveCodecError::MalformedPayload(
                "truncated block payload".to_owned(),
            ));
        }
        block_spans.push((cursor, end, raw_len));
        cursor = end;
    }
    if cursor != body.len() {
        return Err(AdaptiveCodecError::MalformedPayload(
            "trailing bytes after last block".to_owned(),
        ));
    }

    if declared_count == 0 || limit == 0 || offset >= declared_count {
        return Ok(AdaptiveDecodedFiles {
            files: Vec::new(),
            decompressed_bytes: 0,
            owned_string_bytes: 0,
            blocks_decoded: 0,
            total_blocks: num_blocks,
        });
    }

    let end_exclusive = offset.saturating_add(limit).min(declared_count);
    let first_block = offset / block_files;
    let last_block = (end_exclusive - 1) / block_files;
    if last_block >= num_blocks {
        return Err(AdaptiveCodecError::MalformedPayload(
            "declared file count exceeds block table coverage".to_owned(),
        ));
    }

    let mut out_files = Vec::new();
    let mut total_decomp = 0usize;
    let mut total_owned = 0usize;
    let mut blocks_decoded = 0usize;

    for (b_idx, &(start_byte, end_byte, expected_raw)) in block_spans
        .iter()
        .enumerate()
        .take(last_block + 1)
        .skip(first_block)
    {
        let remaining_decomp = caps.max_decompressed_bytes.saturating_sub(total_decomp);
        if expected_raw > remaining_decomp {
            return Err(AdaptiveCodecError::DecompressedLimitExceeded {
                limit: caps.max_decompressed_bytes,
            });
        }
        let raw = zstd_decompress_bounded(&body[start_byte..end_byte], None, remaining_decomp)?;
        if raw.len() != expected_raw {
            return Err(AdaptiveCodecError::DeclaredLengthMismatch {
                declared: expected_raw,
                actual: raw.len(),
            });
        }
        total_decomp = total_decomp.saturating_add(raw.len());
        blocks_decoded += 1;

        let block_caps = DecodeCaps {
            max_compressed_bytes: caps.max_compressed_bytes,
            max_decompressed_bytes: caps.max_decompressed_bytes,
            max_files: caps.max_files.saturating_sub(out_files.len()),
            max_owned_string_bytes: caps.max_owned_string_bytes.saturating_sub(total_owned),
        };
        let (block_entries, _) = decode_prefix_delta_payload(&raw, block_caps)?;
        let block_base_index = b_idx * block_files;
        for (i, file) in block_entries.into_iter().enumerate() {
            let global_i = block_base_index + i;
            if global_i >= offset && global_i < end_exclusive {
                total_owned = total_owned.saturating_add(file.owned_string_bytes());
                if total_owned > caps.max_owned_string_bytes {
                    return Err(AdaptiveCodecError::OwnedStringLimitExceeded {
                        bytes: total_owned,
                        limit: caps.max_owned_string_bytes,
                    });
                }
                out_files.push(file);
            }
        }
    }

    Ok(AdaptiveDecodedFiles {
        files: out_files,
        decompressed_bytes: total_decomp,
        owned_string_bytes: total_owned,
        blocks_decoded,
        total_blocks: num_blocks,
    })
}
