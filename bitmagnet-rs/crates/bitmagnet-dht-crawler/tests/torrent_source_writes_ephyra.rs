//! Ephyra randomized operation-history verification and negative-control mutant suite
//! for simultaneous `torrents_torrent_sources` writes (#804).
//!
//! Compares:
//! - Canonical un-suppressed single-table semantics (`CanonicalStore`),
//! - Verified safe write-suppression + volatile-split HOT-update semantics (`OptimizedStore`),
//! - Five deliberately broken mutants (verified caught and shrunk by Ephyra!).
//!
//! Independently verifies after every step:
//! 1. Source uniqueness and deterministic `(info_hash, source)` ordering,
//! 2. Exact `seen_count` conservation across first-save, scrape, import, and delete,
//! 3. `published_at` preservation and processor fallback (`min(torrent.created_at, effective source pub_date)`),
//! 4. Rescrape clock semantics (`info_hash_triage` staleness threshold — proving timestamp-only rescrapes advance `updated_at`),
//! 5. Required `process_torrent` job scheduling on first-save / import changes AND the scoped scrape exception,
//! 6. Heap-update, index-update, and HOT-update write-amplification deltas.

use std::collections::BTreeMap;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};

const RESCRAPE_THRESHOLD_SECS: i64 = 30 * 24 * 60 * 60;
const PUBLISHED_AT_CUTOFF_SECS: i64 = 946_684_800; // 2000-01-01T00:00:00Z
const LEGACY_ZERO_TIME_SECS: i64 = -62_135_596_800; // 0001-01-01T00:00:00Z

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum SourceKey {
    Dht,
    Rarbg,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Tick(i64),
    FirstSave {
        legacy_zero: bool,
    },
    Scrape {
        seeders: u32,
        leechers: u32,
    },
    Import {
        source: SourceKey,
        published_at: Option<i64>,
        import_id: u8,
    },
    Delete,
    RunClassifyJob,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SourceRow {
    import_id: Option<u8>,
    seeders: Option<u32>,
    leechers: Option<u32>,
    published_at: Option<i64>,
    seen_count: u32,
    created_at: i64,
    updated_at: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WriteMetrics {
    heap_writes: u64,
    index_writes: u64,
    hot_updates: u64,
    suppressed_noops: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variant {
    Canonical,
    /// Suppresses no-op metadata writes (first-save conflict + unchanged import) and models
    /// P3/P4 HOT-eligible volatile scrape updates (zero volatile secondary index writes).
    SafeSuppressedHot,
    /// Mutant 1: skips scrape write when `(seeders, leechers)` are unchanged (breaks timestamp-only rescrape clock + seen_count).
    MutantDropTimestampOnlyRescrape,
    /// Mutant 2: overwrites non-DHT source rows under concurrent scrape/import contention.
    MutantDropSourceUnderContention,
    /// Mutant 3: overwrites valid imported `published_at` with NULL on scrape.
    MutantOverwritePublishedAtWithNull,
    /// Mutant 4: skips scheduling required `process_torrent` job when import changes `published_at`.
    MutantSkipRequiredClassificationOnImport,
    /// Mutant 5: enqueues a `process_torrent` job on every DHT scrape (breaks scoped scrape exception).
    MutantScrapeEnqueuesClassificationJob,
}

#[derive(Clone, Debug)]
struct StoreState {
    variant: Variant,
    now: i64,
    torrent_created_at: Option<i64>,
    sources: BTreeMap<SourceKey, SourceRow>,
    classify_version: u64,
    classified_version: u64,
    job_pending: bool,
    jobs_enqueued_by_scrape: u64,
    metrics: WriteMetrics,
}

impl StoreState {
    fn new(variant: Variant) -> Self {
        Self {
            variant,
            now: 1_700_000_000,
            torrent_created_at: None,
            sources: BTreeMap::new(),
            classify_version: 0,
            classified_version: 0,
            job_pending: false,
            jobs_enqueued_by_scrape: 0,
            metrics: WriteMetrics::default(),
        }
    }

    fn torrent_exists(&self) -> bool {
        self.torrent_created_at.is_some()
    }

    /// Authoritative `info_hash_triage.rs::DhtInfoHashTriageConfig::lacks` rescrape clock decision.
    fn dht_needs_rescrape(&self) -> bool {
        if !self.torrent_exists() {
            return false;
        }
        let Some(row) = self.sources.get(&SourceKey::Dht) else {
            return true;
        };
        if row.seeders.is_none() || row.leechers.is_none() {
            return true;
        }
        row.updated_at < self.now - RESCRAPE_THRESHOLD_SECS
    }

    /// Authoritative `writer_projection.rs::project_torrent_persistence` projection.
    fn projected_content(&self) -> Option<(Option<u32>, Option<u32>, i64)> {
        let torrent_created_at = self.torrent_created_at?;
        let seeders = self.sources.values().filter_map(|s| s.seeders).max();
        let leechers = self.sources.values().filter_map(|s| s.leechers).max();
        let published_at = self
            .sources
            .values()
            .fold(torrent_created_at, |acc, source| {
                let effective = source
                    .published_at
                    .filter(|ts| *ts > PUBLISHED_AT_CUTOFF_SECS)
                    .unwrap_or(source.created_at);
                acc.min(effective)
            });
        Some((seeders, leechers, published_at))
    }

    fn apply(&mut self, op: Op) {
        match op {
            Op::Tick(delta) => {
                self.now += delta;
            }
            Op::FirstSave { legacy_zero } => {
                let now = self.now;
                self.torrent_created_at.get_or_insert(now);
                if let std::collections::btree_map::Entry::Vacant(entry) =
                    self.sources.entry(SourceKey::Dht)
                {
                    entry.insert(SourceRow {
                        import_id: None,
                        seeders: None,
                        leechers: None,
                        published_at: legacy_zero.then_some(LEGACY_ZERO_TIME_SECS),
                        seen_count: 1,
                        created_at: now,
                        updated_at: now,
                    });
                    self.metrics.heap_writes += 1;
                    self.metrics.index_writes += if self.variant == Variant::Canonical {
                        7
                    } else {
                        1
                    };
                } else {
                    // ON CONFLICT DO NOTHING on torrents_torrent_sources.
                    self.metrics.suppressed_noops += 1;
                }
                self.classify_version += 1;
                self.job_pending = true;
            }
            Op::Scrape { seeders, leechers } => {
                if !self.torrent_exists() {
                    // `WHERE EXISTS (SELECT FROM torrents WHERE info_hash = ... FOR KEY SHARE)`
                    return;
                }
                let now = self.now;
                let existing = self.sources.get(&SourceKey::Dht).copied();
                let same_counts = existing.is_some_and(|row| {
                    row.seeders == Some(seeders) && row.leechers == Some(leechers)
                });
                if self.variant == Variant::MutantDropTimestampOnlyRescrape && same_counts {
                    self.metrics.suppressed_noops += 1;
                    return;
                }
                if self.variant == Variant::MutantDropSourceUnderContention
                    && self.sources.contains_key(&SourceKey::Rarbg)
                {
                    self.sources.remove(&SourceKey::Rarbg);
                }

                match existing {
                    Some(mut row) => {
                        row.seeders = Some(seeders);
                        row.leechers = Some(leechers);
                        row.published_at = if self.variant
                            == Variant::MutantOverwritePublishedAtWithNull
                            || row.published_at == Some(LEGACY_ZERO_TIME_SECS)
                        {
                            None
                        } else {
                            row.published_at
                        };
                        row.updated_at = now;
                        row.seen_count += 1;
                        self.sources.insert(SourceKey::Dht, row);
                        self.metrics.heap_writes += 1;
                        if self.variant == Variant::SafeSuppressedHot {
                            // P3/P4: zero volatile secondary indexes -> HOT update!
                            self.metrics.hot_updates += 1;
                        } else {
                            // P0 baseline: 3 volatile columns indexed -> non-HOT, rewrites all 7 indexes.
                            self.metrics.index_writes += 7;
                        }
                    }
                    None => {
                        self.sources.insert(
                            SourceKey::Dht,
                            SourceRow {
                                import_id: None,
                                seeders: Some(seeders),
                                leechers: Some(leechers),
                                published_at: None,
                                seen_count: 1,
                                created_at: now,
                                updated_at: now,
                            },
                        );
                        self.metrics.heap_writes += 1;
                        self.metrics.index_writes += if self.variant == Variant::Canonical {
                            7
                        } else {
                            1
                        };
                    }
                }

                if self.variant == Variant::MutantScrapeEnqueuesClassificationJob {
                    self.job_pending = true;
                    self.jobs_enqueued_by_scrape += 1;
                }
            }
            Op::Import {
                source,
                published_at,
                import_id,
            } => {
                let now = self.now;
                let torrent_new = self.torrent_created_at.is_none();
                self.torrent_created_at.get_or_insert(now);

                let existing = self.sources.get(&source).copied();
                let (changed, row) = match existing {
                    None => (
                        true,
                        SourceRow {
                            import_id: Some(import_id),
                            seeders: None,
                            leechers: None,
                            published_at,
                            seen_count: 1,
                            created_at: now,
                            updated_at: now,
                        },
                    ),
                    Some(mut old) => {
                        // Preserve valid existing published_at when incoming is None.
                        let next_pub = published_at.or(old.published_at);
                        let pub_changed = old.published_at != next_pub;
                        if !pub_changed && !torrent_new {
                            if self.variant == Variant::Canonical {
                                // Unsuppressed legacy/baseline rewrite touches heap + all 7 indexes
                                // while preserving the DHT rescrape clock semantics.
                                self.metrics.heap_writes += 1;
                                self.metrics.index_writes += 7;
                            } else {
                                self.metrics.suppressed_noops += 1;
                            }
                            return;
                        }
                        if pub_changed {
                            old.import_id = Some(import_id);
                            old.published_at = next_pub;
                            old.updated_at = now;
                        }
                        (pub_changed || torrent_new, old)
                    }
                };
                self.sources.insert(source, row);
                self.metrics.heap_writes += 1;
                self.metrics.index_writes += if self.variant == Variant::Canonical {
                    7
                } else {
                    2
                };

                if changed {
                    self.classify_version += 1;
                    if self.variant != Variant::MutantSkipRequiredClassificationOnImport {
                        self.job_pending = true;
                    }
                }
            }
            Op::Delete => {
                self.torrent_created_at = None;
                self.sources.clear();
                self.classified_version = self.classify_version;
                self.job_pending = false;
            }
            Op::RunClassifyJob => {
                if self.job_pending {
                    self.classified_version = self.classify_version;
                    self.job_pending = false;
                }
            }
        }
    }
}

fn op_gen() -> BoxGen<Op> {
    let pub_date = gens::one_of(vec![
        BoxGen::new(gens::constant(None)),
        BoxGen::new(gens::constant(Some(1_600_000_000_i64))),
        BoxGen::new(gens::constant(Some(1_650_000_000_i64))),
    ]);
    BoxGen::new(gens::frequency(vec![
        (2, BoxGen::new(gens::constant(Op::Tick(10)))),
        (
            3,
            BoxGen::new(gens::constant(Op::Tick(RESCRAPE_THRESHOLD_SECS + 1))),
        ),
        (
            4,
            BoxGen::new(gens::bool().map(|legacy_zero| Op::FirstSave { legacy_zero })),
        ),
        (
            6,
            BoxGen::new(
                (gens::int(0..=2_u32), gens::int(0..=2_u32))
                    .map(|(seeders, leechers)| Op::Scrape { seeders, leechers }),
            ),
        ),
        (
            6,
            BoxGen::new((gens::bool(), pub_date, gens::int(1..=3_u8)).map(
                |(is_dht, published_at, import_id)| Op::Import {
                    source: if is_dht {
                        SourceKey::Dht
                    } else {
                        SourceKey::Rarbg
                    },
                    published_at,
                    import_id,
                },
            )),
        ),
        (2, BoxGen::new(gens::constant(Op::Delete))),
        (3, BoxGen::new(gens::constant(Op::RunClassifyJob))),
    ]))
}

fn verify_history(candidate_variant: Variant, ops: &[Op]) -> Result<Seen, Refusal> {
    let mut canonical = StoreState::new(Variant::Canonical);
    let mut candidate = StoreState::new(candidate_variant);
    let mut seen = Seen::nothing();

    for (step, &op) in ops.iter().enumerate() {
        let was_due_same_count_scrape = matches!(op, Op::Scrape { seeders, leechers }
        if canonical.torrent_exists()
        && canonical.dht_needs_rescrape()
        && canonical.sources.get(&SourceKey::Dht).is_some_and(|r| {
            r.seeders == Some(seeders) && r.leechers == Some(leechers)
        }));
        let had_rarbg_before_scrape =
            matches!(op, Op::Scrape { .. }) && canonical.sources.contains_key(&SourceKey::Rarbg);
        let was_repeat_import = matches!(op, Op::Import { source, published_at, .. }
        if canonical.torrent_exists()
        && canonical.sources.get(&source).is_some_and(|r| {
            published_at.or(r.published_at) == r.published_at
        }));

        canonical.apply(op);
        candidate.apply(op);

        // 1. Source key set & ordering must match identically (no lost source under contention).
        let canon_keys: Vec<_> = canonical.sources.keys().copied().collect();
        let cand_keys: Vec<_> = candidate.sources.keys().copied().collect();
        if canon_keys != cand_keys {
            return Err(Refusal::new(
                "lost or extra source under contention",
                format!("step {step} ({op:?}): canonical={canon_keys:?}, candidate={cand_keys:?}"),
            ));
        }

        // 2. Per-source semantic fields (`seeders`, `leechers`, `seen_count`, `published_at`).
        for (&src, canon_row) in &canonical.sources {
            let cand_row = &candidate.sources[&src];
            if cand_row.seen_count != canon_row.seen_count {
                return Err(Refusal::new(
                    "seen_count diverged",
                    format!(
                        "step {step} ({op:?}) source {src:?}: canonical={}, candidate={}",
                        canon_row.seen_count, cand_row.seen_count
                    ),
                ));
            }
            if (cand_row.seeders, cand_row.leechers) != (canon_row.seeders, canon_row.leechers) {
                return Err(Refusal::new(
                    "peer counts diverged",
                    format!("step {step} ({op:?}) source {src:?}"),
                ));
            }
            if cand_row.published_at != canon_row.published_at {
                return Err(Refusal::new(
                    "published_at diverged",
                    format!(
                        "step {step} ({op:?}) source {src:?}: canonical={:?}, candidate={:?}",
                        canon_row.published_at, cand_row.published_at
                    ),
                ));
            }
        }

        // 3. Independent rescrape clock decision MUST agree (catches dropped timestamp-only rescrape!).
        if candidate.dht_needs_rescrape() != canonical.dht_needs_rescrape() {
            return Err(Refusal::new(
                "rescrape clock decision diverged",
                format!(
                    "step {step} ({op:?}): canonical_needs_rescrape={}, candidate_needs_rescrape={}",
                    canonical.dht_needs_rescrape(),
                    candidate.dht_needs_rescrape()
                ),
            ));
        }

        // 4. Independent processor projection (`max(seeders/leechers)` & `published_at` fallback).
        if candidate.projected_content() != canonical.projected_content() {
            return Err(Refusal::new(
                "processor projection diverged",
                format!(
                    "step {step} ({op:?}): canonical={:?}, candidate={:?}",
                    canonical.projected_content(),
                    candidate.projected_content()
                ),
            ));
        }

        // 5. Required classification work & scoped scrape exception.
        if candidate.torrent_exists()
            && candidate.classified_version != candidate.classify_version
            && !candidate.job_pending
        {
            return Err(Refusal::new(
                "missing required classification job",
                format!(
                    "step {step} ({op:?}): classify_version={}, classified_version={}, job_pending=false",
                    candidate.classify_version, candidate.classified_version
                ),
            ));
        }
        if candidate.jobs_enqueued_by_scrape > 0 {
            return Err(Refusal::new(
                "scoped scrape exception violated",
                format!("step {step} ({op:?}): scrape enqueued classification job"),
            ));
        }

        // 6. Write amplification bound on safe candidate.
        if candidate_variant == Variant::SafeSuppressedHot
            && (candidate.metrics.heap_writes > canonical.metrics.heap_writes
                || candidate.metrics.index_writes > canonical.metrics.index_writes)
        {
            return Err(Refusal::new(
                "candidate increased write amplification",
                format!(
                    "step {step}: canonical={:?}, candidate={:?}",
                    canonical.metrics, candidate.metrics
                ),
            ));
        }

        seen.mark(was_due_same_count_scrape, "timestamp-only due rescrape");
        seen.mark(had_rarbg_before_scrape, "concurrent rarbg + dht scrape");
        seen.mark(was_repeat_import, "suppressed no-op repeat import");
        seen.mark(matches!(op, Op::Delete), "torrent delete cascade");
        seen.mark(candidate.metrics.hot_updates > 0, "hot update on scrape");
    }

    Ok(seen)
}

#[test]
fn ephyra_safe_suppressed_hot_refines_canonical_and_cuts_write_amp() {
    let config = Config {
        tests: 600,
        seed: Some(20_270_804),
        ..Config::default()
    };
    let ops_gen = gens::vec(op_gen()).len(1..=25);
    let report = run(&config, ops_gen, |ops| {
        verify_history(Variant::SafeSuppressedHot, &ops)
    });
    assert_seen(
        &report,
        [
            ("timestamp-only due rescrape", 5),
            ("concurrent rarbg + dht scrape", 20),
            ("suppressed no-op repeat import", 20),
            ("torrent delete cascade", 20),
            ("hot update on scrape", 20),
        ],
    );

    // Deterministic measurement scenario: 1 first save + 10 repeats of identical import + 20 rescrapes.
    let mut scenario = vec![
        Op::FirstSave { legacy_zero: true },
        Op::Import {
            source: SourceKey::Dht,
            published_at: Some(1_600_000_000),
            import_id: 1,
        },
        Op::Import {
            source: SourceKey::Rarbg,
            published_at: Some(1_590_000_000),
            import_id: 1,
        },
    ];
    for i in 0..10 {
        scenario.push(Op::Import {
            source: SourceKey::Rarbg,
            published_at: Some(1_590_000_000),
            import_id: 2 + (i % 2),
        });
    }
    for _ in 0..20 {
        scenario.push(Op::Tick(RESCRAPE_THRESHOLD_SECS + 1));
        scenario.push(Op::Scrape {
            seeders: 42,
            leechers: 7,
        });
    }
    let mut canonical = StoreState::new(Variant::Canonical);
    let mut optimized = StoreState::new(Variant::SafeSuppressedHot);
    for &op in &scenario {
        canonical.apply(op);
        optimized.apply(op);
    }
    assert_eq!(canonical.sources[&SourceKey::Dht].seen_count, 21);
    assert_eq!(optimized.sources[&SourceKey::Dht].seen_count, 21);
    assert_eq!(canonical.projected_content(), optimized.projected_content());
    assert!(!optimized.dht_needs_rescrape());
    // Repeat imports suppressed (10 heap writes avoided) and all 20 scrapes are HOT updates (0 index writes vs 140).
    assert_eq!(optimized.metrics.suppressed_noops, 10);
    assert_eq!(optimized.metrics.hot_updates, 20);
    assert!(optimized.metrics.heap_writes < canonical.metrics.heap_writes);
    assert!(optimized.metrics.index_writes < canonical.metrics.index_writes / 10);
}

#[test]
fn ephyra_catches_all_five_negative_control_mutants() {
    let mutants = [
        (
            Variant::MutantDropTimestampOnlyRescrape,
            "seen_count diverged",
            "rescrape clock decision diverged",
        ),
        (
            Variant::MutantDropSourceUnderContention,
            "lost or extra source under contention",
            "lost or extra source under contention",
        ),
        (
            Variant::MutantOverwritePublishedAtWithNull,
            "published_at diverged",
            "published_at diverged",
        ),
        (
            Variant::MutantSkipRequiredClassificationOnImport,
            "missing required classification job",
            "missing required classification job",
        ),
        (
            Variant::MutantScrapeEnqueuesClassificationJob,
            "scoped scrape exception violated",
            "scoped scrape exception violated",
        ),
    ];

    for (variant, expected_a, expected_b) in mutants {
        let config = Config {
            tests: 300,
            seed: Some(20_270_804),
            ..Config::default()
        };
        let ops_gen = gens::vec(op_gen()).len(1..=20);
        let report = run(&config, ops_gen, |ops| verify_history(variant, &ops));
        let failure = report
            .failure
            .as_ref()
            .unwrap_or_else(|| panic!("mutant {variant:?} unexpectedly passed Ephyra!"));
        let msg = failure.message.as_deref().unwrap_or_default();
        assert!(
            msg.contains(expected_a) || msg.contains(expected_b),
            "mutant {variant:?} failed with unexpected reason: `{msg}` (expected `{expected_a}` or `{expected_b}`)"
        );
    }
}
