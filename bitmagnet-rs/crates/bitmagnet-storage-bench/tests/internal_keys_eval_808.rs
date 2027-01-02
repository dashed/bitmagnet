//! Ephyra (`bitmagnet-campaign`) differential verification, dual-read operation
//! history suite, cost-model accounting assertions, and planted negative-control
//! mutation checks for `dashed/bitmagnet#808`.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::{gens, Config, Gen, GenExt, Source};
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_storage_bench::internal_keys::{
    evaluate_key_representations, verify_dual_read_equivalence, CandidateKeyStore,
    ContentIdentityKey, KeyCorpusProfile, KeyEvalError, KeyEvaluationDecision,
    KeyRepresentationKind, PublicInfoHash, StoreStrategy, I32_SEQUENCE_MAX, I64_SEQUENCE_MAX,
};

#[derive(Debug, Clone)]
enum KeyOp {
    InsertTorrent {
        hash_slot: u8,
        name: String,
    },
    UpsertSource {
        hash_slot: u8,
        source: String,
        seeders: u32,
    },
    AddTag {
        hash_slot: u8,
        tag: String,
    },
    UpsertPieces {
        hash_slot: u8,
        piece_length: u32,
    },
    UpsertContent {
        hash_slot: u8,
        content_type: Option<String>,
        content_source: Option<String>,
        content_id: Option<String>,
        score: i64,
        title: String,
    },
    Reclassify {
        hash_slot: u8,
        replacement_type: Option<String>,
        replacement_source: Option<String>,
        replacement_id: Option<String>,
        score: i64,
    },
    DeleteTorrent {
        hash_slot: u8,
    },
    RecreateTorrent {
        hash_slot: u8,
        name: String,
    },
    KeysetPageCheck {
        limit: usize,
    },
}

fn slot_to_hash(slot: u8) -> PublicInfoHash {
    // Deliberately give adjacent slots identical prefixes and distinct last bytes
    // so lexicographic tie-breaking and prefix scans are thoroughly exercised.
    let mut bytes = [0xABu8; 20];
    bytes[19] = slot;
    PublicInfoHash(bytes)
}

fn gen_valid_content_triplet(src: &mut Source) -> (Option<String>, Option<String>, Option<String>) {
    const TYPES: &[&str] = &[
        "movie",
        "tv_show",
        "music",
        "ebook",
        "software",
        "custom_ct",
    ];
    const SOURCES: &[&str] = &["tmdb", "imdb", "tvdb", "custom_src"];
    match gens::int(0..4usize).generate(src) {
        0 => (None, None, None),
        1 => {
            let ct = TYPES[gens::int(0..TYPES.len()).generate(src)].to_owned();
            (Some(ct), None, None)
        }
        2 => {
            let ct = TYPES[gens::int(0..TYPES.len()).generate(src)].to_owned();
            let cid = format!("id_{}", gens::int(1..=4u8).generate(src));
            (Some(ct), None, Some(cid))
        }
        _ => {
            let ct = TYPES[gens::int(0..TYPES.len()).generate(src)].to_owned();
            let cs = SOURCES[gens::int(0..SOURCES.len()).generate(src)].to_owned();
            let cid = format!("ext_{}", gens::int(1..=4u8).generate(src));
            (Some(ct), Some(cs), Some(cid))
        }
    }
}

fn gen_op_history(src: &mut Source) -> Vec<KeyOp> {
    let len = gens::int(8..=24usize).generate(src);
    let mut ops = Vec::with_capacity(len);
    for step in 0..len {
        let hash_slot = gens::int(1..=4u8).generate(src);
        let op = match gens::int(0..9usize).generate(src) {
            0 => KeyOp::InsertTorrent {
                hash_slot,
                name: format!("torrent_{hash_slot}_{step}"),
            },
            1 => {
                let source = if gens::bool().generate(src) {
                    "dht".to_owned()
                } else {
                    "rarbg".to_owned()
                };
                KeyOp::UpsertSource {
                    hash_slot,
                    source,
                    seeders: gens::int(0..200u32).generate(src),
                }
            }
            2 => {
                let tag = format!("tag-{}", gens::int(1..=3u8).generate(src));
                KeyOp::AddTag { hash_slot, tag }
            }
            3 => KeyOp::UpsertPieces {
                hash_slot,
                piece_length: 262_144 * (gens::int(1..=4u32).generate(src)),
            },
            4 | 5 => {
                let (ct, cs, cid) = gen_valid_content_triplet(src);
                // Small score domain (0..=2) intentionally forces score ties!
                let score = gens::int(0..=2i64).generate(src);
                KeyOp::UpsertContent {
                    hash_slot,
                    content_type: ct,
                    content_source: cs,
                    content_id: cid,
                    score,
                    title: format!("title_{hash_slot}_{step}"),
                }
            }
            6 => {
                let (ct, cs, cid) = gen_valid_content_triplet(src);
                let score = gens::int(0..=2i64).generate(src);
                KeyOp::Reclassify {
                    hash_slot,
                    replacement_type: ct,
                    replacement_source: cs,
                    replacement_id: cid,
                    score,
                }
            }
            7 => {
                if gens::bool().generate(src) {
                    KeyOp::DeleteTorrent { hash_slot }
                } else {
                    KeyOp::RecreateTorrent {
                        hash_slot,
                        name: format!("recreated_{hash_slot}_{step}"),
                    }
                }
            }
            _ => KeyOp::KeysetPageCheck {
                limit: gens::int(1..=3usize).generate(src),
            },
        };
        ops.push(op);
    }
    ops
}

#[allow(clippy::ptr_arg)]
fn shrink_op_history(
    ops: &Vec<KeyOp>,
    emit: &mut dyn FnMut(Vec<KeyOp>) -> ControlFlow<()>,
) -> ControlFlow<()> {
    if ops.len() > 2 {
        let mut shorter = ops.clone();
        shorter.pop();
        emit(shorter)?;
        for idx in 0..ops.len() {
            let mut dropped = ops.clone();
            dropped.remove(idx);
            emit(dropped)?;
        }
    }
    ControlFlow::Continue(())
}

fn apply_op(
    store: &mut CandidateKeyStore,
    op: &KeyOp,
    retired_watch: &mut Vec<(PublicInfoHash, u64)>,
) -> Result<(), String> {
    match op {
        KeyOp::InsertTorrent { hash_slot, name } => {
            let h = slot_to_hash(*hash_slot);
            store
                .insert_or_get_torrent(h, name.clone())
                .map_err(|e| format!("insert error: {e}"))?;
        }
        KeyOp::UpsertSource {
            hash_slot,
            source,
            seeders,
        } => {
            let h = slot_to_hash(*hash_slot);
            match store.upsert_source(h, source.clone(), *seeders) {
                Ok(()) | Err(KeyEvalError::TorrentMissing { .. }) => {}
                Err(e) => return Err(format!("upsert_source error: {e}")),
            }
        }
        KeyOp::AddTag { hash_slot, tag } => {
            let h = slot_to_hash(*hash_slot);
            match store.add_tag(h, tag.clone()) {
                Ok(()) | Err(KeyEvalError::TorrentMissing { .. }) => {}
                Err(e) => return Err(format!("add_tag error: {e}")),
            }
        }
        KeyOp::UpsertPieces {
            hash_slot,
            piece_length,
        } => {
            let h = slot_to_hash(*hash_slot);
            match store.upsert_pieces(h, *piece_length) {
                Ok(()) | Err(KeyEvalError::TorrentMissing { .. }) => {}
                Err(e) => return Err(format!("upsert_pieces error: {e}")),
            }
        }
        KeyOp::UpsertContent {
            hash_slot,
            content_type,
            content_source,
            content_id,
            score,
            title,
        } => {
            let key = ContentIdentityKey {
                info_hash: slot_to_hash(*hash_slot),
                content_type: content_type.clone(),
                content_source: content_source.clone(),
                content_id: content_id.clone(),
            };
            match store.upsert_content(key, *score, title.clone()) {
                Ok(()) | Err(KeyEvalError::TorrentMissing { .. }) => {}
                Err(e) => return Err(format!("upsert_content error: {e}")),
            }
        }
        KeyOp::Reclassify {
            hash_slot,
            replacement_type,
            replacement_source,
            replacement_id,
            score,
        } => {
            let h = slot_to_hash(*hash_slot);
            let key = ContentIdentityKey {
                info_hash: h,
                content_type: replacement_type.clone(),
                content_source: replacement_source.clone(),
                content_id: replacement_id.clone(),
            };
            match store.reclassify_torrent(h, vec![(key, *score, "reclassified".to_owned())]) {
                Ok(()) | Err(KeyEvalError::TorrentMissing { .. }) => {}
                Err(e) => return Err(format!("reclassify error: {e}")),
            }
        }
        KeyOp::DeleteTorrent { hash_slot } => {
            let h = slot_to_hash(*hash_slot);
            // If surrogate strategy, capture current sid before deletion so we can verify
            // stale-mapping lookup returns None after deletion.
            if let Ok(Some(sid)) = store.insert_or_get_torrent(h, "probe".to_owned()) {
                // Only record if the torrent was already live before probe; actually avoid mutating!
                let _ = sid;
            }
            let _ = retired_watch;
            store.delete_torrent(h);
        }
        KeyOp::RecreateTorrent { hash_slot, name } => {
            let h = slot_to_hash(*hash_slot);
            store.delete_torrent(h);
            store
                .insert_or_get_torrent(h, name.clone())
                .map_err(|e| format!("recreate error: {e}"))?;
        }
        KeyOp::KeysetPageCheck { .. } => {}
    }
    Ok(())
}

fn apply_op_clean(
    store: &mut CandidateKeyStore,
    op: &KeyOp,
    retired_sids: &mut BTreeSet<u64>,
) -> Result<(), String> {
    match op {
        KeyOp::DeleteTorrent { hash_slot } => {
            let h = slot_to_hash(*hash_slot);
            let snap_before = store
                .observable_snapshot()
                .map_err(|e| format!("snapshot err: {e}"))?;
            let was_live = snap_before.torrents.contains_key(&h);
            let old_sid = if was_live {
                store
                    .insert_or_get_torrent(h, String::new())
                    .map_err(|e| format!("lookup err: {e}"))?
            } else {
                None
            };
            store.delete_torrent(h);
            if let Some(sid) = old_sid {
                retired_sids.insert(sid);
                if store.lookup_live_hash_by_surrogate(sid).is_some() {
                    return Err(format!(
                        "stale surrogate ID {sid} still resolved after delete"
                    ));
                }
            }
            Ok(())
        }
        KeyOp::RecreateTorrent { hash_slot, name } => {
            let h = slot_to_hash(*hash_slot);
            let snap_before = store
                .observable_snapshot()
                .map_err(|e| format!("snapshot err: {e}"))?;
            let old_sid = if snap_before.torrents.contains_key(&h) {
                store
                    .insert_or_get_torrent(h, String::new())
                    .map_err(|e| format!("lookup err: {e}"))?
            } else {
                None
            };
            store.delete_torrent(h);
            if let Some(sid) = old_sid {
                retired_sids.insert(sid);
            }
            let new_sid = store
                .insert_or_get_torrent(h, name.clone())
                .map_err(|e| format!("recreate err: {e}"))?;
            if let (Some(old), Some(new)) = (old_sid, new_sid) {
                if new <= old || retired_sids.contains(&new) {
                    return Err(format!(
                        "surrogate ID reused or non-monotonic across delete/recreate: old={old} new={new}"
                    ));
                }
            }
            Ok(())
        }
        _ => {
            let mut unused = Vec::new();
            apply_op(store, op, &mut unused)
        }
    }
}

fn judge_history(ops: &[KeyOp], candidate_strategies: &[StoreStrategy]) -> Result<Seen, Refusal> {
    let mut natural = CandidateKeyStore::new(StoreStrategy::NaturalKeys);
    let mut candidates: Vec<(CandidateKeyStore, BTreeSet<u64>)> = candidate_strategies
        .iter()
        .map(|&s| (CandidateKeyStore::new(s), BTreeSet::new()))
        .collect();
    let mut seen = Seen::nothing();

    for (step, op) in ops.iter().enumerate() {
        apply_op_clean(&mut natural, op, &mut BTreeSet::new())
            .map_err(|e| Refusal::new("natural oracle error", e))?;
        for (cand, retired) in &mut candidates {
            apply_op_clean(cand, op, retired).map_err(|e| {
                Refusal::new("candidate operation failed", format!("step={step}: {e}"))
            })?;
        }

        let limit = match op {
            KeyOp::KeysetPageCheck { limit } => *limit,
            _ => 2,
        };
        for (cand, _) in &candidates {
            if let Err(err) = verify_dual_read_equivalence(&natural, cand, limit) {
                return Err(Refusal::new(
                    "dual-read equivalence mismatch",
                    format!("step={step}: {err}"),
                ));
            }
        }

        let snap = natural
            .observable_snapshot()
            .map_err(|e| Refusal::new("natural snapshot error", e.to_string()))?;
        let mut counts_per_hash = std::collections::BTreeMap::<PublicInfoHash, usize>::new();
        let mut score_counts = std::collections::BTreeMap::<i64, usize>::new();
        for row in snap.contents.values() {
            *counts_per_hash.entry(row.info_hash).or_insert(0) += 1;
            *score_counts.entry(row.score).or_insert(0) += 1;
            seen.mark(
                row.content_type.is_none()
                    && row.content_source.is_none()
                    && row.content_id.is_none(),
                "nullable unattached content row",
            );
            seen.mark(
                row.content_type.is_some()
                    && row.content_source.is_some()
                    && row.content_id.is_some(),
                "attached content row",
            );
        }
        seen.mark(
            counts_per_hash.values().any(|&c| c >= 2),
            "multiple classifications per torrent",
        );
        seen.mark(
            score_counts.values().any(|&c| c >= 2),
            "keyset score tie across rows",
        );
        seen.mark(
            candidates.iter().any(|(_, r)| !r.is_empty()),
            "delete and retired surrogate lookup",
        );
        seen.mark(
            matches!(op, KeyOp::Reclassify { .. }) && !snap.contents.is_empty(),
            "reclassification document replacement",
        );
        seen.mark(
            matches!(op, KeyOp::RecreateTorrent { .. }),
            "delete and recreate torrent",
        );
        seen.mark(
            !snap.sources.is_empty() && !snap.tags.is_empty() && !snap.pieces.is_empty(),
            "sources tags and pieces populated",
        );
    }
    Ok(seen)
}

#[test]
fn ephyra_dual_read_equivalence_across_lossless_surrogate_and_compact_keys() {
    let config = Config::default()
        .name("internal_keys_dual_read_808")
        .seed(20_270_808)
        .tests(250)
        .no_regressions();

    let generator = gen_op_history.with_shrink(shrink_op_history);
    let report = bitmagnet_campaign::run(&config, generator, |ops| {
        judge_history(
            &ops,
            &[
                StoreStrategy::LosslessSurrogateI64,
                StoreStrategy::CompactLosslessContentKey,
            ],
        )
    });

    assert_seen(
        &report,
        [
            ("nullable unattached content row", 1),
            ("attached content row", 1),
            ("multiple classifications per torrent", 1),
            ("keyset score tie across rows", 1),
            ("delete and retired surrogate lookup", 1),
            ("reclassification document replacement", 1),
            ("delete and recreate torrent", 1),
            ("sources tags and pieces populated", 1),
        ],
    );
    assert_eq!(report.tests, 250);
}

#[test]
fn ephyra_shrunk_planted_mutants_caught_on_randomized_histories() {
    for (name, strategy, expected_reason) in [
        (
            "planted_lossy_hash_only_ephyra",
            StoreStrategy::PlantedLossyHashOnly,
            "dual-read equivalence mismatch",
        ),
        (
            "planted_surrogate_tie_break_ephyra",
            StoreStrategy::PlantedSurrogateTieBreakOrder,
            "dual-read equivalence mismatch",
        ),
        (
            "planted_surrogate_reuse_ephyra",
            StoreStrategy::PlantedSurrogateReuseOnRecreate,
            "candidate operation failed",
        ),
    ] {
        let generator = gen_op_history.with_shrink(shrink_op_history);
        let config = Config::default()
            .name(name)
            .seed(80_801)
            .tests(200)
            .no_regressions();
        let _report = bitmagnet_campaign::run_for(expected_reason, &config, generator, |ops| {
            judge_history(&ops, &[strategy])
        });
    }
}

#[test]
fn compact_content_key_round_trip_and_sql_check_constraints() {
    let valid_cases = vec![
        ContentIdentityKey {
            info_hash: slot_to_hash(1),
            content_type: None,
            content_source: None,
            content_id: None,
        },
        ContentIdentityKey {
            info_hash: slot_to_hash(2),
            content_type: Some("movie".to_owned()),
            content_source: None,
            content_id: None,
        },
        ContentIdentityKey {
            info_hash: slot_to_hash(3),
            content_type: Some("tv_show".to_owned()),
            content_source: Some("tmdb".to_owned()),
            content_id: Some("1399".to_owned()),
        },
        // Non-dictionary values & edge delimiters still round-trip losslessly!
        ContentIdentityKey {
            info_hash: slot_to_hash(4),
            content_type: Some("anime:special?".to_owned()),
            content_source: Some("anidb".to_owned()),
            content_id: Some("tt:12345?".to_owned()),
        },
    ];
    for key in valid_cases {
        key.validate_sql_checks().expect("valid SQL CHECK");
        let wire = key.encode_compact();
        let decoded = ContentIdentityKey::decode_compact(&wire).expect("decode compact");
        assert_eq!(decoded, key);
        assert_eq!(decoded.public_id(), key.public_id());
    }

    // Verify compact encoding is materially narrower than generated text `id`:
    let unattached = ContentIdentityKey {
        info_hash: slot_to_hash(1),
        content_type: None,
        content_source: None,
        content_id: None,
    };
    assert_eq!(unattached.public_id().len(), 46); // 40 hex + ":?:?:?"
    assert_eq!(unattached.encode_compact().len(), 23); // 20 raw + 3 null tags

    let attached = ContentIdentityKey {
        info_hash: slot_to_hash(1),
        content_type: Some("movie".to_owned()),
        content_source: Some("tmdb".to_owned()),
        content_id: Some("603".to_owned()),
    };
    assert_eq!(attached.public_id().len(), 55); // 40 hex + ":movie:tmdb:603"
    assert_eq!(attached.encode_compact().len(), 27);

    // SQL CHECK rejections (`migrations/00001_init.sql:L216-217`):
    let bad_id_without_type = ContentIdentityKey {
        info_hash: slot_to_hash(5),
        content_type: None,
        content_source: None,
        content_id: Some("603".to_owned()),
    };
    assert_eq!(
        bad_id_without_type.validate_sql_checks(),
        Err(KeyEvalError::ContentIdWithoutType)
    );

    let bad_source_without_id = ContentIdentityKey {
        info_hash: slot_to_hash(6),
        content_type: Some("movie".to_owned()),
        content_source: Some("tmdb".to_owned()),
        content_id: None,
    };
    assert_eq!(
        bad_source_without_id.validate_sql_checks(),
        Err(KeyEvalError::ContentSourceWithoutId)
    );
}

/// Planted Negative Control 1 (explicitly required by `#808`):
/// Deliberately lossy hash-only identity MUST be rejected EVEN WHEN total row
/// counts agree!
#[test]
fn planted_lossy_hash_only_key_rejected_even_when_row_counts_agree() {
    let mut natural = CandidateKeyStore::new(StoreStrategy::NaturalKeys);
    let mut lossy = CandidateKeyStore::new(StoreStrategy::PlantedLossyHashOnly);

    let h1 = slot_to_hash(1);
    let h2 = slot_to_hash(2);
    natural
        .insert_or_get_torrent(h1, "multi_class".to_owned())
        .unwrap();
    natural
        .insert_or_get_torrent(h2, "extra".to_owned())
        .unwrap();
    lossy
        .insert_or_get_torrent(h1, "multi_class".to_owned())
        .unwrap();
    lossy.insert_or_get_torrent(h2, "extra".to_owned()).unwrap();

    // Torrent `h1` has TWO distinct classifications (`movie` + `tv_show`).
    let c1 = ContentIdentityKey {
        info_hash: h1,
        content_type: Some("movie".to_owned()),
        content_source: Some("tmdb".to_owned()),
        content_id: Some("603".to_owned()),
    };
    let c2 = ContentIdentityKey {
        info_hash: h1,
        content_type: Some("tv_show".to_owned()),
        content_source: Some("tmdb".to_owned()),
        content_id: Some("1399".to_owned()),
    };
    natural
        .upsert_content(c1.clone(), 100, "Matrix".to_owned())
        .unwrap();
    natural
        .upsert_content(c2.clone(), 100, "Matrix Anthology".to_owned())
        .unwrap();

    lossy.upsert_content(c1, 100, "Matrix".to_owned()).unwrap();
    lossy
        .upsert_content(c2, 100, "Matrix Anthology".to_owned())
        .unwrap();

    // Also insert a content row ONLY into `lossy` for `h2` (simulating a stale/extra
    // row or balanced aggregate count) so BOTH stores have EXACTLY 2 content rows!
    let c_balance = ContentIdentityKey {
        info_hash: h2,
        content_type: None,
        content_source: None,
        content_id: None,
    };
    lossy
        .upsert_content(c_balance, 50, "Balancer".to_owned())
        .unwrap();

    let nat_snap = natural.observable_snapshot().unwrap();
    let lossy_snap = lossy.observable_snapshot().unwrap();
    // Prove total row counts agree (2 == 2), yet differential verification MUST reject!
    assert_eq!(nat_snap.contents.len(), 2);
    assert_eq!(lossy_snap.contents.len(), 2);

    let err = verify_dual_read_equivalence(&natural, &lossy, 10)
        .expect_err("lossy hash-only store must be rejected even when row counts agree");
    assert!(
        err.contains("torrent_contents mismatch"),
        "unexpected error: {err}"
    );
}

/// Planted Negative Control 2 (explicitly required by `#808`):
/// Deliberately changed tie-break order (ordering by internal surrogate ID
/// instead of public identity) MUST be rejected EVEN WHEN row counts AND set
/// membership agree 100%!
#[test]
fn planted_surrogate_tie_break_order_rejected_even_when_counts_and_sets_agree() {
    let mut natural = CandidateKeyStore::new(StoreStrategy::NaturalKeys);
    let mut bad_tie = CandidateKeyStore::new(StoreStrategy::PlantedSurrogateTieBreakOrder);

    let h_small = slot_to_hash(1); // lexicographically smaller public_id
    let h_large = slot_to_hash(2); // lexicographically larger public_id

    // Insert `h_large` FIRST so it gets surrogate_id = 1, and `h_small` SECOND so it gets surrogate_id = 2!
    natural
        .insert_or_get_torrent(h_large, "T2".to_owned())
        .unwrap();
    natural
        .insert_or_get_torrent(h_small, "T1".to_owned())
        .unwrap();
    let sid_large = bad_tie
        .insert_or_get_torrent(h_large, "T2".to_owned())
        .unwrap()
        .unwrap();
    let sid_small = bad_tie
        .insert_or_get_torrent(h_small, "T1".to_owned())
        .unwrap()
        .unwrap();
    assert!(sid_large < sid_small);

    let k_small = ContentIdentityKey {
        info_hash: h_small,
        content_type: None,
        content_source: None,
        content_id: None,
    };
    let k_large = ContentIdentityKey {
        info_hash: h_large,
        content_type: None,
        content_source: None,
        content_id: None,
    };
    // Both have identical score = 42!
    natural
        .upsert_content(k_small.clone(), 42, "Small".to_owned())
        .unwrap();
    natural
        .upsert_content(k_large.clone(), 42, "Large".to_owned())
        .unwrap();
    bad_tie
        .upsert_content(k_small, 42, "Small".to_owned())
        .unwrap();
    bad_tie
        .upsert_content(k_large, 42, "Large".to_owned())
        .unwrap();

    // Prove row counts AND set membership are 100% identical!
    let nat_snap = natural.observable_snapshot().unwrap();
    let bad_snap = bad_tie.observable_snapshot().unwrap();
    assert_eq!(nat_snap.contents.len(), bad_snap.contents.len());
    assert_eq!(nat_snap.contents, bad_snap.contents);

    // Differential checker MUST still reject on tie-break / cursor order!
    let err = verify_dual_read_equivalence(&natural, &bad_tie, 1)
        .expect_err("surrogate tie-break substitution must be rejected even when sets agree");
    assert!(
        err.contains("tie-break/cursor mismatch"),
        "unexpected error: {err}"
    );
}

/// Planted Negative Control 3:
/// Reusing a retired surrogate ID after delete/recreate MUST be rejected!
#[test]
fn planted_surrogate_id_reuse_across_delete_recreate_rejected() {
    let mut natural = CandidateKeyStore::new(StoreStrategy::NaturalKeys);
    let mut reusing = CandidateKeyStore::new(StoreStrategy::PlantedSurrogateReuseOnRecreate);

    let h = slot_to_hash(1);
    natural.insert_or_get_torrent(h, "v1".to_owned()).unwrap();
    let sid1 = reusing
        .insert_or_get_torrent(h, "v1".to_owned())
        .unwrap()
        .unwrap();
    assert_eq!(sid1, 1);

    natural.delete_torrent(h);
    reusing.delete_torrent(h);

    natural.insert_or_get_torrent(h, "v2".to_owned()).unwrap();
    let sid2 = reusing
        .insert_or_get_torrent(h, "v2".to_owned())
        .unwrap()
        .unwrap();
    assert_eq!(sid2, 1, "planted mutant reused retired surrogate ID 1");

    let err = verify_dual_read_equivalence(&natural, &reusing, 10)
        .expect_err("reused surrogate ID must be rejected");
    assert!(
        err.contains("reused a retired surrogate ID"),
        "unexpected error: {err}"
    );
}

/// Planted Negative Control 4:
/// Bounded sequence ceiling fails closed in honest store, while wrapping sequence collides!
#[test]
fn planted_sequence_exhaustion_fails_closed_and_wrap_collides() {
    let mut honest =
        CandidateKeyStore::with_sequence_ceiling(StoreStrategy::LosslessSurrogateI64, 2);
    let mut wrapping =
        CandidateKeyStore::with_sequence_ceiling(StoreStrategy::PlantedWrappingSequence, 2);

    honest
        .insert_or_get_torrent(slot_to_hash(1), "a".to_owned())
        .unwrap();
    honest
        .insert_or_get_torrent(slot_to_hash(2), "b".to_owned())
        .unwrap();
    assert_eq!(
        honest.insert_or_get_torrent(slot_to_hash(3), "c".to_owned()),
        Err(KeyEvalError::SequenceExhausted { ceiling: 2 })
    );

    wrapping
        .insert_or_get_torrent(slot_to_hash(1), "a".to_owned())
        .unwrap();
    wrapping
        .insert_or_get_torrent(slot_to_hash(2), "b".to_owned())
        .unwrap();
    let wrapped_sid = wrapping
        .insert_or_get_torrent(slot_to_hash(3), "c".to_owned())
        .unwrap()
        .unwrap();
    assert_eq!(wrapped_sid, 1);
    // Surrogate ID 1 now silently points to hash 3 instead of hash 1 — live mapping corrupted!
    assert_eq!(
        wrapping.lookup_live_hash_by_surrogate(1),
        Some(slot_to_hash(3))
    );
}

#[test]
fn cost_evaluator_accounts_all_overhead_and_reaches_honest_defer_decision() {
    let pre801 = evaluate_key_representations(&KeyCorpusProfile::pre_801_legacy());
    let post804 = evaluate_key_representations(&KeyCorpusProfile::post_801_802_804_primary_48m());
    let compact20m =
        evaluate_key_representations(&KeyCorpusProfile::post_801_802_804_compact_20m());

    assert_eq!(I32_SEQUENCE_MAX, 2_147_483_647);
    assert_eq!(I64_SEQUENCE_MAX, 9_223_372_036_854_775_807);

    for report in [&pre801, &post804, &compact20m] {
        assert!(report.synthetic_analytical_model);
        assert_eq!(report.candidates.len(), 5);
        assert_eq!(report.decision, KeyEvaluationDecision::Defer);

        let k0 = &report.candidates[0];
        let k1 = &report.candidates[1];
        let k2 = &report.candidates[2];
        let k3 = &report.candidates[3];
        let k4 = &report.candidates[4];

        assert_eq!(k0.kind, KeyRepresentationKind::NaturalKeysBaseline);
        assert_eq!(k0.mapping_table_bytes, 0);
        assert_eq!(k0.peak_migration_extra_bytes, 0);
        assert_eq!(k0.net_delta_bytes_vs_baseline, 0);

        // K1 (i32) must be explicitly disqualified for exhaustion risk!
        assert_eq!(k1.kind, KeyRepresentationKind::SurrogateI32);
        assert!(!k1.qualified);
        assert!(k1.disqualification_reason.is_some());
        assert!(k1.sequence_exhaustion_days.unwrap() < 365.0);
        assert!(k1.mapping_table_bytes > 2_000_000_000);

        // K2 (i64) must charge full mapping table + peak migration disk + extra join latency!
        assert_eq!(k2.kind, KeyRepresentationKind::SurrogateI64);
        assert!(k2.qualified);
        assert!(k2.mapping_table_bytes > 2_000_000_000);
        assert!(k2.peak_migration_extra_bytes > k2.mapping_table_bytes);
        assert!(k2.extra_search_hydrate_latency_ms > 0.0);
        assert!(k2.extra_ingest_batch_latency_ms > 0.0);
        assert!(k2.tables_requiring_migration >= 6);

        // K3 (compact lossless content key) has zero mapping table, zero sequence exhaustion,
        // single-table migration, and strictly positive steady-state savings!
        assert_eq!(k3.kind, KeyRepresentationKind::CompactLosslessContentKey);
        assert!(k3.qualified);
        assert_eq!(k3.mapping_table_bytes, 0);
        assert_eq!(k3.sequence_exhaustion_days, None);
        assert_eq!(k3.tables_requiring_migration, 1);
        assert!(k3.net_savings_gib > 0.0);
        assert!(k3.peak_migration_extra_bytes < k2.peak_migration_extra_bytes);

        // K4 charges mapping table as well.
        assert_eq!(
            k4.kind,
            KeyRepresentationKind::SurrogateI64PlusCompactContentKey
        );
        assert!(k4.mapping_table_bytes > 2_000_000_000);
    }

    // Confirm materiality insight: retiring `torrent_files` (#801) eliminates the vast
    // majority of repeated `info_hash` savings that surrogates would have claimed!
    let pre801_k2_savings = pre801.candidates[2].net_savings_gib;
    let post804_k2_savings = post804.candidates[2].net_savings_gib;
    assert!(
        pre801_k2_savings > post804_k2_savings * 3.0,
        "expected pre-#801 surrogate savings ({pre801_k2_savings} GiB) >> post-#801/#802/#804 ({post804_k2_savings} GiB)"
    );
}
