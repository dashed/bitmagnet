//! Executable conformance between Rust's [`bitmagnet_search_query`] exact top-k
//! early-termination module and the Lean 4 reference oracle in
//! `bitmagnet-lean/Bitmagnet/StorageOpt/ExactTopK.lean` (#806).
//!
//! ```sh
//! eval "$(python3 -B bitmagnet-lean/toolchain.py print-env)"
//! (cd bitmagnet-lean && "$LAKE" build --wfail exact-top-k)
//! BITMAGNET_LEAN_EXACT_TOP_K=$PWD/bitmagnet-lean/.lake/build/bin/exact-top-k \
//!   cargo test -p bitmagnet-search-query --test lean_exact_top_k -- --ignored --nocapture
//! ```

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_search_query::{
    exact_top_k_scan, full_scan_reference, torznab_newest_reference, ExactPage, PageWindow,
    RankedHit, UnseenBound,
};
use serde_json::{json, Value};

struct LeanOracle {
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl LeanOracle {
    fn start() -> Self {
        let program = std::env::var("BITMAGNET_LEAN_EXACT_TOP_K").expect(
            "BITMAGNET_LEAN_EXACT_TOP_K names the `exact-top-k` binary built by `lake build`",
        );
        let mut child = Command::new(&program)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap_or_else(|error| panic!("start {program}: {error}"));
        Self {
            stdin: child.stdin.take().expect("piped stdin"),
            stdout: BufReader::new(child.stdout.take().expect("piped stdout")),
            _child: child,
        }
    }

    fn query(&mut self, request: &Value) -> Value {
        writeln!(self.stdin, "{request}").expect("write JSON to Lean oracle");
        self.stdin.flush().expect("flush Lean oracle stdin");
        let mut line = String::new();
        self.stdout
            .read_line(&mut line)
            .expect("read JSON from Lean oracle");
        serde_json::from_str(&line)
            .unwrap_or_else(|error| panic!("parse Lean oracle reply {line:?}: {error}"))
    }
}

fn hit_to_json(hit: &RankedHit) -> Value {
    json!({
        "score": hit.score,
        "tie_secondary": hit.tie_secondary,
        "row_id": hit.row_id,
        "published_at": hit.published_at.max(0) as u64,
        "eligible": hit.eligible,
    })
}

fn bound_to_json(bound: &UnseenBound) -> Value {
    match *bound {
        UnseenBound::Unestablished => Value::Null,
        UnseenBound::ScoreOnly { max_score } => json!({
            "kind": "score_only",
            "max_score": max_score,
        }),
        UnseenBound::WithTie {
            max_score,
            max_secondary,
            max_row_id,
        } => json!({
            "kind": "with_tie",
            "max_score": max_score,
            "max_secondary": max_secondary,
            "max_row_id": max_row_id,
        }),
    }
}

fn page_to_json(page: &ExactPage) -> Value {
    json!({
        "items": page.items.iter().map(hit_to_json).collect::<Vec<_>>(),
        "has_next_page": page.has_next_page,
    })
}

fn annotate_valid_bounds(rows: &[RankedHit], bound_mode: u8) -> Vec<(RankedHit, UnseenBound)> {
    let n = rows.len();
    let mut suffix_max_key: Vec<Option<(u32, u64, u64)>> = vec![None; n + 1];
    for i in (0..n).rev() {
        let cur = rows[i].eligible.then(|| rows[i].order_key());
        suffix_max_key[i] = match (cur, suffix_max_key[i + 1]) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
    }
    rows.iter()
        .enumerate()
        .map(|(i, &hit)| {
            let bound = match (bound_mode, suffix_max_key[i + 1]) {
                (0, _) => UnseenBound::Unestablished,
                (1, Some((s, _, _))) => UnseenBound::ScoreOnly { max_score: s },
                (1, None) => UnseenBound::ScoreOnly { max_score: 0 },
                (2, Some((s, sec, id))) => UnseenBound::WithTie {
                    max_score: s,
                    max_secondary: sec,
                    max_row_id: id,
                },
                (2, None) => UnseenBound::WithTie {
                    max_score: 0,
                    max_secondary: 0,
                    max_row_id: 0,
                },
                (_, Some((s, _, _))) => {
                    if i % 2 == 0 {
                        UnseenBound::Unestablished
                    } else {
                        UnseenBound::ScoreOnly {
                            max_score: s.saturating_add(1),
                        }
                    }
                }
                (_, None) => UnseenBound::Unestablished,
            };
            (hit, bound)
        })
        .collect()
}

#[derive(Debug, Clone)]
struct Case {
    rows: Vec<RankedHit>,
    bound_mode: u8,
    window: PageWindow,
    ranked_cap: usize,
}

fn gen_case(g: &mut Source) -> Case {
    let len = g.draw(&gens::int(0..=28usize));
    let score_shape = g.draw(&gens::int(0..=3u32));
    let all_ineligible = g.draw(&gens::int(0..=15u32)) == 0;
    let mut rows = Vec::with_capacity(len);
    for i in 0..len {
        let score = match score_shape {
            0 => 7,
            1 => g.draw(&gens::int(0..=2u32)),
            2 => (len - i) as u32 / 3,
            _ => g.draw(&gens::int(0..=16u32)),
        };
        let tie_secondary = g.draw(&gens::int(0..=3u64));
        let published_at = g.draw(&gens::int(0..=4i64));
        let eligible = !all_ineligible && g.draw(&gens::int(0..=3u32)) > 0;
        let row_id = ((i as u64) * 19 + 5) % 10_000 + 1;
        rows.push(RankedHit {
            score,
            tie_secondary,
            row_id,
            published_at,
            eligible,
        });
    }
    let bound_mode = g.draw(&gens::int(0..=3u8));
    let offset = g.draw(&gens::int(0..=8usize));
    let limit = g.draw(&gens::int(0..=5usize));
    let want_next_page = g.draw(&gens::bool());
    let ranked_cap = g.draw(&gens::int(1..=6usize));
    Case {
        rows,
        bound_mode,
        window: PageWindow {
            offset,
            limit,
            want_next_page,
        },
        ranked_cap,
    }
}

#[test]
#[ignore = "requires compiled Lean oracle (set BITMAGNET_LEAN_EXACT_TOP_K)"]
fn exact_top_k_conforms_to_lean() {
    let mut oracle = LeanOracle::start();

    let config = Config::default()
        .name("exact_top_k_conformance")
        .seed(20_260_806)
        .tests(1_000)
        .no_regressions();

    let report = run(&config, gen_case, |case: Case| -> Result<Seen, Refusal> {
        let steps = annotate_valid_bounds(&case.rows, case.bound_mode);
        let rust_full = full_scan_reference(&case.rows, case.window);
        let rust_early = exact_top_k_scan(&steps, case.window);
        let rust_torznab = torznab_newest_reference(&case.rows, case.ranked_cap, case.window);

        let scan_req = json!({
            "op": "scan",
            "offset": case.window.offset,
            "limit": case.window.limit,
            "want_next_page": case.window.want_next_page,
            "steps": steps.iter().map(|(h, b)| json!({
                "hit": hit_to_json(h),
                "bound_after": bound_to_json(b),
            })).collect::<Vec<_>>(),
        });
        let scan_reply = oracle.query(&scan_req);

        if scan_reply["exact_match"] != Value::Bool(true) {
            return Err(Refusal::new(
                "Lean exact_match was false",
                scan_reply.to_string(),
            ));
        }
        if scan_reply["full"] != page_to_json(&rust_full) {
            return Err(Refusal::new(
                "Rust full_scan_reference disagreed with Lean",
                format!(
                    "lean={} rust={}",
                    scan_reply["full"],
                    page_to_json(&rust_full)
                ),
            ));
        }
        if scan_reply["early"] != page_to_json(&rust_early.page) {
            return Err(Refusal::new(
                "Rust exact_top_k_scan page disagreed with Lean",
                format!(
                    "lean={} rust={}",
                    scan_reply["early"],
                    page_to_json(&rust_early.page)
                ),
            ));
        }
        if scan_reply["stopped_early"] != json!(rust_early.stopped_early)
            || scan_reply["scanned"] != json!(rust_early.scanned)
            || scan_reply["skipped"] != json!(rust_early.skipped)
        {
            return Err(Refusal::new(
                "Rust early-stop counters disagreed with Lean",
                format!("lean={scan_reply} rust={rust_early:?}"),
            ));
        }

        let torznab_req = json!({
            "op": "torznab_newest",
            "ranked": case.ranked_cap,
            "offset": case.window.offset,
            "limit": case.window.limit,
            "want_next_page": case.window.want_next_page,
            "rows": case.rows.iter().map(hit_to_json).collect::<Vec<_>>(),
        });
        let torznab_reply = oracle.query(&torznab_req);
        if torznab_reply["exact"] != page_to_json(&rust_full) {
            return Err(Refusal::new(
                "Lean torznab exact disagreed with Rust full_scan_reference",
                torznab_reply.to_string(),
            ));
        }
        if torznab_reply["torznab_newest"] != page_to_json(&rust_torznab) {
            return Err(Refusal::new(
                "Rust torznab_newest_reference disagreed with Lean",
                format!(
                    "lean={} rust={}",
                    torznab_reply["torznab_newest"],
                    page_to_json(&rust_torznab)
                ),
            ));
        }

        let mut seen = Seen::nothing();
        seen.mark(
            case.bound_mode == 1 && rust_early.stopped_early,
            "stopped early with score_only",
        );
        seen.mark(
            case.bound_mode == 2 && rust_early.stopped_early,
            "stopped early with with_tie",
        );
        seen.mark(
            case.bound_mode == 0 && case.window.needed() > 0 && !rust_early.stopped_early,
            "unestablished bound scanned all",
        );
        seen.mark(
            case.window.offset > 0 && !rust_full.items.is_empty(),
            "deep offset",
        );
        seen.mark(rust_full.has_next_page, "has_next_page true");
        seen.mark(
            case.window.want_next_page && !rust_full.has_next_page,
            "has_next_page false",
        );
        seen.mark(
            !case.rows.is_empty() && case.rows.iter().all(|h| !h.eligible),
            "zero filtered results",
        );
        seen.mark(
            rust_torznab != rust_full,
            "winning older hit outside newest-N",
        );
        seen.mark(
            torznab_reply["buggy_filter_after_cutoff"] != torznab_reply["torznab_newest"],
            "filter after cutoff diverges from torznab newest",
        );

        let mut all_elig: Vec<RankedHit> =
            case.rows.iter().copied().filter(|h| h.eligible).collect();
        all_elig.sort_by(RankedHit::cmp_rank);
        if case.window.limit > 0 {
            let last_idx = case.window.offset + case.window.limit - 1;
            if let (Some(last), Some(next)) = (all_elig.get(last_idx), all_elig.get(last_idx + 1)) {
                seen.mark(last.score == next.score, "tie on last row of page");
            }
        }
        Ok(seen)
    });

    assert_seen(
        &report,
        [
            ("stopped early with score_only", 30),
            ("stopped early with with_tie", 30),
            ("unestablished bound scanned all", 50),
            ("deep offset", 50),
            ("has_next_page true", 50),
            ("has_next_page false", 50),
            ("zero filtered results", 10),
            ("winning older hit outside newest-N", 30),
            ("filter after cutoff diverges from torznab newest", 20),
            ("tie on last row of page", 50),
        ],
    );
}
