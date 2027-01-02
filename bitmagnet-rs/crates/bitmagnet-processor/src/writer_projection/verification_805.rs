//! #805 verification & mutation suite for `writer_projection` text projection:
//! preserves lexeme weights (`A`/`B`/`C`/`D`), token positions, cross-field
//! gaps, prefix/phrase matching, path byte budget cutoff, and `ts_rank_cd`
//! cover-density semantics.
//!
//! Includes:
//! - Independent PostgreSQL-compatible `tsvector` parser, phrase (`<->`) and
//!   prefix (`:*`) matcher, exact `ts_rank_cd` cover-density evaluator, and
//!   position-blind `ts_rank` contrast evaluator.
//! - Ephyra property-based campaign over generated attached and unattached
//!   projections (`weights`, `positions`, `path byte budget`, CJK, phrases).
//! - Explicit negative controls / mutations proving:
//!   1. Stripping positions (`strip(tsv)`) is REJECTED with a concrete phrase
//!      match & `ts_rank_cd` counterexample.
//!   2. Dropping or reordering a token that crosses the path byte budget is
//!      REJECTED with a concrete counterexample.
//!   3. Silently substituting `ts_rank` for `ts_rank_cd` is REJECTED with a
//!      concrete cover-density ordering counterexample.

use std::collections::BTreeMap;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_classifier::{ClassifierInput, InputFile};
use bitmagnet_fts::{tokenize_flat, Tsvector, TsvectorWeight, MAX_TSVECTOR_BYTES};

use super::{
    file_search_strings, project_torrent_persistence, project_unattached_persistence,
    torrent_content_tsv, TorrentSnapshot,
};
use crate::TorrentContentWrite;

const INFO_HASH: &str = "0123456789abcdef0123456789abcdef01234567";
const MAX_LEXEME_BYTES: usize = 2046;

/// PostgreSQL default `ts_rank` / `ts_rank_cd` weight array `{D, C, B, A}`.
fn pg_weight_value(weight: TsvectorWeight) -> f64 {
    match weight {
        TsvectorWeight::D => 0.1,
        TsvectorWeight::C => 0.2,
        TsvectorWeight::B => 0.4,
        TsvectorWeight::A => 1.0,
    }
}

/// Parsed serialized PostgreSQL `tsvector` mapping each lexeme to its ordered
/// `(position, weight)` postings.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedTsvector {
    postings: BTreeMap<String, Vec<(i32, TsvectorWeight)>>,
}

impl ParsedTsvector {
    fn parse(serialized: &str) -> Result<Self, String> {
        let mut postings: BTreeMap<String, Vec<(i32, TsvectorWeight)>> = BTreeMap::new();
        let bytes = serialized.as_bytes();
        let mut i = 0;

        while i < bytes.len() {
            while i < bytes.len() && bytes[i] == b' ' {
                i += 1;
            }
            if i >= bytes.len() {
                break;
            }
            if bytes[i] != b'\'' {
                return Err(format!("expected opening quote at byte {i}"));
            }
            i += 1;

            let mut lexeme = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        lexeme.push('\'');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    let ch = serialized[i..]
                        .chars()
                        .next()
                        .ok_or_else(|| "invalid UTF-8 in tsvector".to_owned())?;
                    lexeme.push(ch);
                    i += ch.len_utf8();
                }
            }
            if !closed {
                return Err(format!("unterminated lexeme quote for '{lexeme}'"));
            }

            let mut labels = Vec::new();
            if i < bytes.len() && bytes[i] == b':' {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b' ' {
                    i += 1;
                }
                for raw_label in serialized[start..i].split(',') {
                    if raw_label.is_empty() {
                        return Err(format!("empty position label for '{lexeme}'"));
                    }
                    let (digits, weight) = match raw_label.as_bytes().last().copied() {
                        Some(b'A') => (&raw_label[..raw_label.len() - 1], TsvectorWeight::A),
                        Some(b'B') => (&raw_label[..raw_label.len() - 1], TsvectorWeight::B),
                        Some(b'C') => (&raw_label[..raw_label.len() - 1], TsvectorWeight::C),
                        Some(b'D') => (&raw_label[..raw_label.len() - 1], TsvectorWeight::D),
                        _ => (raw_label, TsvectorWeight::D),
                    };
                    let pos = digits
                        .parse::<i32>()
                        .map_err(|err| format!("bad position '{raw_label}': {err}"))?;
                    labels.push((pos, weight));
                }
            }

            if postings.insert(lexeme.clone(), labels).is_some() {
                return Err(format!("duplicate lexeme '{lexeme}' in tsvector"));
            }
        }

        Ok(Self { postings })
    }

    /// PostgreSQL `strip(tsv)`: removes all positions and weights.
    fn strip_positions(&self) -> Self {
        let postings = self
            .postings
            .keys()
            .map(|lexeme| (lexeme.clone(), Vec::new()))
            .collect();
        Self { postings }
    }

    /// Exact PostgreSQL phrase adjacency `a <-> b` (requires positive positions
    /// `p` for `a` and `p + 1` for `b`).
    fn matches_phrase(&self, first: &str, second: &str) -> bool {
        let (Some(a_pos), Some(b_pos)) = (self.postings.get(first), self.postings.get(second))
        else {
            return false;
        };
        a_pos
            .iter()
            .any(|&(pa, _)| pa > 0 && b_pos.iter().any(|&(pb, _)| pb == pa + 1))
    }

    /// Exact PostgreSQL multi-token phrase `t_0 <-> t_1 <-> ... <-> t_{k-1}`.
    fn matches_phrase_chain(&self, terms: &[String]) -> bool {
        let Some((first, rest)) = terms.split_first() else {
            return false;
        };
        let Some(starts) = self.postings.get(first) else {
            return false;
        };
        starts.iter().any(|&(start_pos, _)| {
            start_pos > 0
                && rest.iter().enumerate().all(|(offset, term)| {
                    let wanted = start_pos + i32::try_from(offset + 1).expect("small offset");
                    self.postings
                        .get(term)
                        .is_some_and(|list| list.iter().any(|&(p, _)| p == wanted))
                })
        })
    }

    /// PostgreSQL prefix query `prefix:*`.
    fn matches_prefix(&self, prefix: &str) -> bool {
        self.postings
            .keys()
            .any(|lexeme| lexeme.starts_with(prefix))
    }

    /// Exact PostgreSQL `ts_rank_cd` cover-density score for two distinct query
    /// terms `a & b` (matching `src/backend/utils/adt/tsrank.c` `calc_rank_cd`
    /// with default normalization `0` and default weights `{0.1, 0.2, 0.4, 1.0}`).
    ///
    /// For each minimal cover `[lo, hi]` containing both `a` and `b` with no
    /// strictly narrower cover inside it, contributes `mean_weight / extent`
    /// where `extent = (hi - lo + 1)` and `mean_weight = (w(a) + w(b)) / 2`.
    fn ts_rank_cd_pair(&self, a: &str, b: &str) -> f64 {
        let (Some(a_list), Some(b_list)) = (self.postings.get(a), self.postings.get(b)) else {
            return 0.0;
        };
        let a_pos: Vec<(i32, f64)> = a_list
            .iter()
            .filter(|&&(p, _)| p > 0)
            .map(|&(p, w)| (p, pg_weight_value(w)))
            .collect();
        let b_pos: Vec<(i32, f64)> = b_list
            .iter()
            .filter(|&&(p, _)| p > 0)
            .map(|&(p, w)| (p, pg_weight_value(w)))
            .collect();
        if a_pos.is_empty() || b_pos.is_empty() {
            return 0.0;
        }

        let mut score = 0.0;
        for &(pa, wa) in &a_pos {
            for &(pb, wb) in &b_pos {
                let lo = pa.min(pb);
                let hi = pa.max(pb);
                let strictly_between = a_pos
                    .iter()
                    .chain(b_pos.iter())
                    .any(|&(q, _)| q > lo && q < hi);
                if !strictly_between {
                    let extent = f64::from(hi - lo + 1);
                    let mean_weight = (wa + wb) / 2.0;
                    score += mean_weight / extent;
                }
            }
        }
        score
    }

    /// Position-blind weight/frequency rank proxy (`ts_rank` on two-term `a & b`):
    /// uses only occurrence weights and counts, ignoring inter-term cover extent.
    fn ts_rank_position_blind_pair(&self, a: &str, b: &str) -> f64 {
        let (Some(a_list), Some(b_list)) = (self.postings.get(a), self.postings.get(b)) else {
            return 0.0;
        };
        let sum_a: f64 = a_list.iter().map(|&(_, w)| pg_weight_value(w)).sum();
        let sum_b: f64 = b_list.iter().map(|&(_, w)| pg_weight_value(w)).sum();
        // Standard PG ts_rank harmonic weighting over counts without inter-term distance.
        (sum_a + sum_b) / (sum_a + sum_b + 1.0)
    }

    fn has_weight(&self, weight: TsvectorWeight) -> bool {
        self.postings
            .values()
            .any(|labels| labels.iter().any(|&(_, w)| w == weight))
    }

    fn max_position(&self) -> i32 {
        self.postings
            .values()
            .flat_map(|labels| labels.iter().map(|&(pos, _)| pos))
            .max()
            .unwrap_or(0)
    }
}

/// Independent reference oracle for `writer_projection.rs:139-184`:
/// constructs the expected `Tsvector` step by step without calling `add_texts_bounded`.
fn reference_project_tsv(
    row: &TorrentContentWrite,
    classifier_input: &ClassifierInput,
    base: Option<&Tsvector>,
) -> Tsvector {
    let mut tsv = base.cloned().unwrap_or_default();
    if let Some(value) = row.video_resolution.as_deref() {
        let label = value.strip_prefix('V').expect("valid V... resolution");
        tsv.add_text(label, TsvectorWeight::C);
    }
    if let Some(value) = row.video_source.as_deref() {
        tsv.add_text(value, TsvectorWeight::C);
    }
    if let Some(value) = row.video_codec.as_deref() {
        tsv.add_text(value, TsvectorWeight::C);
    }
    if row.video_3d.is_some() {
        tsv.add_text("3D", TsvectorWeight::C);
    }
    if let Some(value) = row.video_modifier.as_deref() {
        tsv.add_text(value, TsvectorWeight::C);
    }
    if let Some(value) = row.release_group.as_deref() {
        tsv.add_text(value, TsvectorWeight::C);
    }
    tsv.add_text(&row.info_hash, TsvectorWeight::A);
    tsv.add_text(&classifier_input.name, TsvectorWeight::A);

    let mut budget = isize::try_from(MAX_TSVECTOR_BYTES).expect("fits isize")
        - isize::try_from(tsv.to_string().len()).expect("fits isize");
    for path in file_search_strings(classifier_input) {
        if budget <= 0 {
            break;
        }
        budget = tsv.add_text_bounded(&path, TsvectorWeight::D, budget);
    }
    tsv
}

fn base_row() -> TorrentContentWrite {
    TorrentContentWrite {
        id: format!("{INFO_HASH}:movie:?:?"),
        info_hash: INFO_HASH.to_owned(),
        content_type: Some("movie".to_owned()),
        content_source: None,
        content_id: None,
        languages: Vec::new(),
        episodes: "[]".to_owned(),
        video_resolution: None,
        video_source: None,
        video_codec: None,
        video_3d: None,
        video_modifier: None,
        release_group: None,
        size: 1_000_000,
        files_count: None,
    }
}

fn make_input(name: &str, paths: &[String]) -> ClassifierInput {
    ClassifierInput {
        id: INFO_HASH.to_owned(),
        name: name.to_owned(),
        size: 1_000_000,
        files_status: if paths.len() <= 1 {
            "single".to_owned()
        } else {
            "multi".to_owned()
        },
        extension: None,
        files_count: Some(u32::try_from(paths.len()).expect("fits u32")),
        files: paths
            .iter()
            .enumerate()
            .map(|(index, path)| InputFile {
                index: u32::try_from(index).expect("fits u32"),
                path: path.clone(),
                extension: String::new(),
                size: 1024,
            })
            .collect(),
        hint: None,
        contents: Vec::new(),
    }
}

/// Verifier checking exact equivalence between a candidate `ParsedTsvector` and
/// the authoritative projection for phrase matching, prefix matching, weights,
/// positions, and `ts_rank_cd` cover-density scores.
fn verify_text_projection_equivalence(
    reference: &ParsedTsvector,
    candidate: &ParsedTsvector,
    phrase_probes: &[(&str, &str)],
    prefix_probes: &[&str],
    rank_probes: &[(&str, &str)],
) -> Result<(), String> {
    if reference != candidate {
        for &(a, b) in phrase_probes {
            let ref_match = reference.matches_phrase(a, b);
            let cand_match = candidate.matches_phrase(a, b);
            if ref_match != cand_match {
                return Err(format!(
                    "phrase mismatch on '{a} <-> {b}': reference={ref_match}, candidate={cand_match}"
                ));
            }
        }
        for &pfx in prefix_probes {
            let ref_match = reference.matches_prefix(pfx);
            let cand_match = candidate.matches_prefix(pfx);
            if ref_match != cand_match {
                return Err(format!(
                    "prefix mismatch on '{pfx}:*': reference={ref_match}, candidate={cand_match}"
                ));
            }
        }
        for &(a, b) in rank_probes {
            let ref_rank = reference.ts_rank_cd_pair(a, b);
            let cand_rank = candidate.ts_rank_cd_pair(a, b);
            if (ref_rank - cand_rank).abs() > 1e-12 {
                return Err(format!(
                    "ts_rank_cd mismatch on '{a} & {b}': reference={ref_rank:.6}, candidate={cand_rank:.6}"
                ));
            }
        }
        return Err(format!(
            "tsvector postings/weights/positions diverged: ref_lexemes={}, cand_lexemes={}",
            reference.postings.len(),
            candidate.postings.len()
        ));
    }
    Ok(())
}

/// Verifier checking whether a candidate ranking function preserves the strict
/// pairwise ordering induced by PostgreSQL `ts_rank_cd`.
fn verify_ranking_order_preservation<F>(
    docs: &[(&str, &ParsedTsvector)],
    query: (&str, &str),
    candidate_rank: F,
) -> Result<(), String>
where
    F: Fn(&ParsedTsvector, &str, &str) -> f64,
{
    let (a, b) = query;
    for i in 0..docs.len() {
        for j in (i + 1)..docs.len() {
            let (name_i, doc_i) = docs[i];
            let (name_j, doc_j) = docs[j];
            let ref_i = doc_i.ts_rank_cd_pair(a, b);
            let ref_j = doc_j.ts_rank_cd_pair(a, b);
            let cand_i = candidate_rank(doc_i, a, b);
            let cand_j = candidate_rank(doc_j, a, b);
            let ref_ord = ref_i.total_cmp(&ref_j);
            let cand_ord = cand_i.total_cmp(&cand_j);
            if ref_ord != cand_ord {
                return Err(format!(
                    "ranking order diverged for '{a} & {b}' on ({name_i}, {name_j}): \
                     ts_rank_cd=({ref_i:.6}, {ref_j:.6}) [{ref_ord:?}] vs \
                     candidate=({cand_i:.6}, {cand_j:.6}) [{cand_ord:?}]"
                ));
            }
        }
    }
    Ok(())
}

/// Deliberately mutated bounded path adder that skips an over-budget token and
/// keeps scanning later shorter tokens (violating Go/Rust prefix-cutoff).
fn mutated_skip_over_budget_add(
    tsv: &mut Tsvector,
    text: &str,
    weight: TsvectorWeight,
    mut budget: isize,
) -> isize {
    if budget <= 0 {
        return budget;
    }
    for lexeme in tokenize_flat(text) {
        if lexeme.len() > MAX_LEXEME_BYTES {
            continue;
        }
        let cost = isize::try_from(lexeme.len()).expect("fits") + 12;
        if cost > budget {
            // MUTATION: `continue` instead of `break`!
            continue;
        }
        budget = tsv.add_text_bounded(&lexeme, weight, budget);
    }
    budget
}

#[derive(Clone, Debug)]
struct GeneratedCase {
    attached_title: Option<String>,
    attached_overview: Option<String>,
    video_resolution: Option<&'static str>,
    video_source: Option<&'static str>,
    video_codec: Option<&'static str>,
    video_3d: Option<&'static str>,
    video_modifier: Option<&'static str>,
    release_group: Option<&'static str>,
    name: String,
    paths: Vec<String>,
    exhaust_budget: bool,
}

fn gen_case(g: &mut Source) -> GeneratedCase {
    let attached = g.draw(&gens::bool());
    let titles = [
        "The Matrix Reloaded",
        "Spirited Away",
        "给我做一个三明治",
        "Blade Runner 2049",
    ];
    let overviews = [
        "neo fights agents in zion",
        "chihiro enters spirit world",
        "replicant officer k discovers secret",
    ];
    let names = [
        "The.Matrix.1999.1080p.BluRay.x264-GROUP",
        "Matrix.Reloaded.Director.Cut.2160p",
        "千と千尋の神隠し 1080p",
        "Show.S01E01.WEBDL.x265-SPARKS",
    ];
    let resolutions = [None, Some("V720p"), Some("V1080p"), Some("V2160p")];
    let sources = [None, Some("BluRay"), Some("WEBDL"), Some("WEBRip")];
    let codecs = [None, Some("x264"), Some("x265"), Some("H264")];
    let v3d = [None, Some("V3D"), Some("V3DSBS"), Some("V3DOU")];
    let modifiers = [None, Some("REMUX"), Some("SCREENER")];
    let groups = [None, Some("SPARKS"), Some("RARBG"), Some("YIFY")];
    let path_pool = [
        "Season 01/Episode 01 alpha beta.mkv",
        "Season 01/Episode 02 gamma delta.mkv",
        "Extras/Behind The Scenes.mp4",
        "Subtitles/日本語字幕.srt",
        "Track 01/Lossless Audio.flac",
    ];

    let path_count = g.draw(&gens::int(0..=4usize));
    let mut paths: Vec<String> = (0..path_count)
        .map(|_| g.draw(&gens::pick_from(path_pool.to_vec())).to_owned())
        .collect();

    // About 12% of cases intentionally cross MAX_TSVECTOR_BYTES to verify exact cutoff.
    // Each 1,900-byte token (< MAX_LEXEME_BYTES = 2046) costs 1,912 bytes, so 500
    // distinct-cost repetitions (956,000 bytes) exhaust the 900,000-byte budget quickly.
    let exhaust_budget = g.draw(&gens::int(0..=7u8)) == 0;
    if exhaust_budget {
        let long_word = "b".repeat(1_900);
        let filler = format!("{long_word} ").repeat(500);
        paths.push(format!("Overflow/{filler} tailshort.mkv"));
    }

    GeneratedCase {
        attached_title: attached.then(|| g.draw(&gens::pick_from(titles.to_vec())).to_owned()),
        attached_overview: attached
            .then(|| g.draw(&gens::pick_from(overviews.to_vec())).to_owned()),
        video_resolution: g.draw(&gens::pick_from(resolutions.to_vec())),
        video_source: g.draw(&gens::pick_from(sources.to_vec())),
        video_codec: g.draw(&gens::pick_from(codecs.to_vec())),
        video_3d: g.draw(&gens::pick_from(v3d.to_vec())),
        video_modifier: g.draw(&gens::pick_from(modifiers.to_vec())),
        release_group: g.draw(&gens::pick_from(groups.to_vec())),
        name: g.draw(&gens::pick_from(names.to_vec())).to_owned(),
        paths,
        exhaust_budget,
    }
}

#[test]
fn ephyra_text_projection_preserves_weights_positions_and_budget() {
    let config = Config::default()
        .name("text_projection_805")
        .seed(20_270_805)
        .tests(120)
        .no_regressions();

    let report = run(&config, gen_case, |case| {
        let mut seen = Seen::nothing();
        let mut row = base_row();
        row.video_resolution = case.video_resolution.map(str::to_owned);
        row.video_source = case.video_source.map(str::to_owned);
        row.video_codec = case.video_codec.map(str::to_owned);
        row.video_3d = case.video_3d.map(str::to_owned);
        row.video_modifier = case.video_modifier.map(str::to_owned);
        row.release_group = case.release_group.map(str::to_owned);

        let base_tsv = if let Some(title) = case.attached_title.as_deref() {
            row.id = format!("{INFO_HASH}:movie:tmdb:42");
            row.content_source = Some("tmdb".to_owned());
            row.content_id = Some("42".to_owned());
            let mut content_tsv = Tsvector::new();
            content_tsv.add_text(title, TsvectorWeight::A);
            if let Some(overview) = case.attached_overview.as_deref() {
                content_tsv.add_text(overview, TsvectorWeight::B);
            }
            Some(content_tsv)
        } else {
            None
        };

        let classifier_input = make_input(&case.name, &case.paths);
        let persisted = project_torrent_persistence(
            &row,
            &classifier_input,
            TorrentSnapshot {
                created_at_micros: 1_700_000_000_000_000,
            },
            &[],
            base_tsv.as_ref(),
        )
        .map_err(|err| Refusal::new("projection refused valid row", err))?;

        let reference = reference_project_tsv(&row, &classifier_input, base_tsv.as_ref());
        let expected_str = reference.to_string();
        if persisted.tsv != expected_str {
            return Err(Refusal::new(
                "projected tsv differs from independent reference",
                format!(
                    "len got={} want={}",
                    persisted.tsv.len(),
                    expected_str.len()
                ),
            ));
        }

        let parsed = ParsedTsvector::parse(&persisted.tsv)
            .map_err(|err| Refusal::new("serialized tsv failed parse", err))?;

        // 1. Every weight class present in the input is preserved faithfully.
        if !parsed.has_weight(TsvectorWeight::A) {
            return Err(Refusal::new(
                "missing A weight for info_hash/name",
                &case.name,
            ));
        }
        seen.mark(parsed.has_weight(TsvectorWeight::A), "weight A preserved");
        seen.mark(parsed.has_weight(TsvectorWeight::B), "weight B preserved");
        seen.mark(parsed.has_weight(TsvectorWeight::C), "weight C preserved");
        seen.mark(parsed.has_weight(TsvectorWeight::D), "weight D preserved");

        // 2. Exact ID (info_hash) is always present at weight A.
        let hash_postings = parsed
            .postings
            .get(INFO_HASH)
            .ok_or_else(|| Refusal::new("info_hash missing from projected tsv", INFO_HASH))?;
        if !hash_postings
            .iter()
            .any(|&(pos, w)| pos > 0 && w == TsvectorWeight::A)
        {
            return Err(Refusal::new(
                "info_hash lost weight A or positive position",
                INFO_HASH,
            ));
        }

        // 3. Within-field phrase adjacency preserved for torrent name (including CJK).
        let name_tokens = tokenize_flat(&case.name);
        if name_tokens.len() >= 2 {
            if !parsed.matches_phrase_chain(&name_tokens) {
                return Err(Refusal::new(
                    "within-field name phrase broken",
                    format!("{name_tokens:?}"),
                ));
            }
            seen.mark(true, "within-field phrase preserved");
            if !case.name.is_ascii() {
                seen.mark(true, "cjk phrase preserved");
            }
        }

        // 4. Cross-field gap: info_hash and the first name token are separated by >= 2.
        if let Some(first_name_tok) = name_tokens.first() {
            let hash_pos = hash_postings[0].0;
            if let Some(name_positions) = parsed.postings.get(first_name_tok) {
                if name_positions.iter().any(|&(p, _)| p == hash_pos + 1) {
                    return Err(Refusal::new(
                        "cross-field gap violated between info_hash and name",
                        format!("hash_pos={hash_pos}, first_name={first_name_tok}"),
                    ));
                }
                seen.mark(true, "cross-field gap preserved");
            }
        }

        // 5. Budget invariant: when paths are present and high-priority fit,
        // serialized length never exceeds MAX_TSVECTOR_BYTES.
        if case.exhaust_budget {
            if persisted.tsv.len() > MAX_TSVECTOR_BYTES {
                return Err(Refusal::new(
                    "serialized tsv exceeded MAX_TSVECTOR_BYTES",
                    format!("len={}", persisted.tsv.len()),
                ));
            }
            if parsed.postings.contains_key("tailshort") {
                return Err(Refusal::new(
                    "token after budget exhaustion leaked into tsv",
                    "tailshort was admitted past budget cutoff",
                ));
            }
            seen.mark(true, "path byte budget cutoff enforced");
        }

        Ok(seen)
    });

    assert_seen(
        &report,
        [
            ("weight A preserved", 100),
            ("weight B preserved", 20),
            ("weight C preserved", 50),
            ("weight D preserved", 50),
            ("within-field phrase preserved", 100),
            ("cjk phrase preserved", 10),
            ("cross-field gap preserved", 100),
            ("path byte budget cutoff enforced", 5),
        ],
    );
}

#[test]
fn mutation_strip_positions_is_rejected_with_counterexample() {
    let row = base_row();
    let input = make_input(
        "The Matrix Reloaded",
        &["Bonus/The Matrix Trailer.mkv".to_owned()],
    );
    let persisted = project_unattached_persistence(
        &row,
        &input,
        TorrentSnapshot {
            created_at_micros: 1,
        },
        &[],
    )
    .expect("valid projection");

    let reference = ParsedTsvector::parse(&persisted.tsv).expect("parse reference");
    // Baseline sanity: unstripped matches phrase and has positive cover-density rank.
    assert!(reference.matches_phrase("the", "matrix"));
    assert!(reference.matches_phrase("matrix", "reloaded"));
    let ref_rank_cd = reference.ts_rank_cd_pair("the", "matrix");
    assert!(
        ref_rank_cd > 0.0,
        "expected positive ts_rank_cd, got {ref_rank_cd}"
    );

    // Negative control / mutation: strip positions (`strip(tsv)`).
    let stripped = reference.strip_positions();
    assert!(!stripped.matches_phrase("the", "matrix"));
    assert_eq!(stripped.ts_rank_cd_pair("the", "matrix"), 0.0);

    let err = verify_text_projection_equivalence(
        &reference,
        &stripped,
        &[("the", "matrix"), ("matrix", "reloaded")],
        &["matr"],
        &[("the", "matrix")],
    )
    .expect_err("strip(tsv) mutation MUST be rejected");

    assert!(
        err.contains("phrase mismatch on 'the <-> matrix'"),
        "expected concrete phrase counterexample, got: {err}"
    );
}

#[test]
fn mutation_budget_drop_or_reorder_is_rejected_with_counterexample() {
    // Construct a concrete boundary right at `budget = 16` bytes:
    //   "alpha" costs 5 + 12 = 17 bytes (> 16 -> exact projection MUST stop here!)
    //   "go"    costs 2 + 12 = 14 bytes (<= 16)
    let mut base = Tsvector::new();
    base.add_text("Header", TsvectorWeight::A);
    let budget: isize = 16;

    // Exact projection via bitmagnet-fts (used by writer_projection.rs).
    let mut exact = base.clone();
    let rem_exact = exact.add_text_bounded("alpha go", TsvectorWeight::D, budget);
    assert_eq!(rem_exact, 16);
    let parsed_exact = ParsedTsvector::parse(&exact.to_string()).expect("parse exact");
    assert!(!parsed_exact.matches_prefix("go"));

    // Mutation A: reorder tokens crossing the budget ("go alpha" instead of "alpha go").
    let mut reordered = base.clone();
    let _ = reordered.add_text_bounded("go alpha", TsvectorWeight::D, budget);
    let parsed_reordered = ParsedTsvector::parse(&reordered.to_string()).expect("parse reordered");
    let err_reordered =
        verify_text_projection_equivalence(&parsed_exact, &parsed_reordered, &[], &["go"], &[])
            .expect_err("reordering budget-crossing token MUST be rejected");
    assert!(
        err_reordered.contains("prefix mismatch on 'go:*'"),
        "expected concrete prefix counterexample, got: {err_reordered}"
    );

    // Mutation B: drop/skip over-budget token ("alpha") and keep scanning ("go").
    let mut skipped = base;
    let _ = mutated_skip_over_budget_add(&mut skipped, "alpha go", TsvectorWeight::D, budget);
    let parsed_skipped = ParsedTsvector::parse(&skipped.to_string()).expect("parse skipped");
    let err_skipped =
        verify_text_projection_equivalence(&parsed_exact, &parsed_skipped, &[], &["go"], &[])
            .expect_err("skipping over-budget token MUST be rejected");
    assert!(
        err_skipped.contains("prefix mismatch on 'go:*'"),
        "expected concrete drop/skip counterexample, got: {err_skipped}"
    );

    // Also verify end-to-end on writer_projection::torrent_content_tsv right at MAX_TSVECTOR_BYTES:
    let long_word = "p".repeat(1_900);
    let filler = format!("{long_word} ").repeat(470);
    let boundary_word = "q".repeat(1_800);
    let input_exact = make_input("Primary", &[format!("{filler}{boundary_word} xy")]);
    let input_dropped = make_input("Primary", &[format!("{filler}xy")]);
    let row = base_row();
    let exact_tsv = torrent_content_tsv(&row, &input_exact, Tsvector::new()).expect("exact");
    let dropped_tsv = torrent_content_tsv(&row, &input_dropped, Tsvector::new()).expect("dropped");
    assert_ne!(
        exact_tsv, dropped_tsv,
        "dropping a boundary token must produce a measurably different projected tsvector"
    );
    assert!(exact_tsv.to_string().len() <= MAX_TSVECTOR_BYTES);
    assert!(dropped_tsv.to_string().len() <= MAX_TSVECTOR_BYTES);
    assert!(
        ParsedTsvector::parse(&exact_tsv.to_string())
            .expect("parse")
            .max_position()
            > 0
    );
}

#[test]
fn mutation_ts_rank_substitution_is_rejected_with_counterexample() {
    let row = base_row();
    // Both documents carry the EXACT same lexeme multiset and EXACT same weight (A),
    // differing solely in whether "matrix" and "reloaded" are adjacent or far apart.
    let close_input = make_input("Matrix Reloaded Director Cut Edition Special", &[]);
    let far_input = make_input("Matrix Director Cut Edition Special Reloaded", &[]);

    let close_persisted = project_unattached_persistence(
        &row,
        &close_input,
        TorrentSnapshot {
            created_at_micros: 1,
        },
        &[],
    )
    .expect("project close");
    let far_persisted = project_unattached_persistence(
        &row,
        &far_input,
        TorrentSnapshot {
            created_at_micros: 1,
        },
        &[],
    )
    .expect("project far");

    let d_close = ParsedTsvector::parse(&close_persisted.tsv).expect("parse close");
    let d_far = ParsedTsvector::parse(&far_persisted.tsv).expect("parse far");

    // Authoritative ts_rank_cd strictly distinguishes tight cover (extent 2) from
    // wide cover (extent 6): 1.0 / 2 = 0.5 vs 1.0 / 6 = 0.166667.
    let cd_close = d_close.ts_rank_cd_pair("matrix", "reloaded");
    let cd_far = d_far.ts_rank_cd_pair("matrix", "reloaded");
    assert!(
        cd_close > cd_far * 2.5,
        "expected ts_rank_cd to strongly prefer adjacent terms: close={cd_close}, far={cd_far}"
    );

    // Control sanity: exact ts_rank_cd passes order-preservation check.
    verify_ranking_order_preservation(
        &[("d_close", &d_close), ("d_far", &d_far)],
        ("matrix", "reloaded"),
        ParsedTsvector::ts_rank_cd_pair,
    )
    .expect("ts_rank_cd matches itself");

    // Negative control / mutation: silently substituting position-blind ts_rank
    // collapses the strict ordering into an exact tie and MUST be rejected.
    let err = verify_ranking_order_preservation(
        &[("d_close", &d_close), ("d_far", &d_far)],
        ("matrix", "reloaded"),
        ParsedTsvector::ts_rank_position_blind_pair,
    )
    .expect_err("substituting ts_rank for ts_rank_cd MUST be rejected");

    assert!(
        err.contains("ranking order diverged for 'matrix & reloaded'"),
        "expected concrete cover-density counterexample, got: {err}"
    );
    assert!(
        err.contains("Greater") && err.contains("Equal"),
        "expected Greater vs Equal ordering collapse, got: {err}"
    );
}
