//! Half-close an upload with at most one group. Hold Rust in its save. Go can drain
//! on close. The open connection may lose the reply. A separate observer must still
//! see all and only the complete records.

use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal};

use super::{compare_cut, Access, Sides};

#[derive(Clone, Copy, Debug)]
struct Cut {
    lines: usize,
    missing: usize,
    next_bytes: usize,
}

fn cut(g: &mut Source) -> Cut {
    Cut {
        lines: *g.pick(&[1, 2, 99, 100]),
        missing: g.int(1..=4_u32) as usize,
        next_bytes: if g.bool() {
            g.int(1..=32_u32) as usize
        } else {
            0
        },
    }
}

fn shrink(it: &Cut, visit: &mut dyn FnMut(Cut) -> ControlFlow<()>) -> ControlFlow<()> {
    if it.lines > 1 {
        visit(Cut { lines: 1, ..*it })?;
    }
    if it.missing > 1 {
        visit(Cut { missing: 1, ..*it })?;
    }
    for n in [0, 1] {
        if n < it.next_bytes {
            visit(Cut {
                next_bytes: n,
                ..*it
            })?;
        }
    }
    ControlFlow::Continue(())
}

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_endpoints_keep_only_complete_lines_on_a_cut() {
    let sides = Sides::start_with("import_cuts", Access::Import, |_| Ok(Vec::new()))
        .expect("start both servers");
    let config = Config::default()
        .name("import_cut_parity")
        .seed(20_261_226)
        .tests(24)
        .no_regressions();
    let report = run(&config, cut.with_shrink(shrink), |it| {
        compare_cut(&sides, it.lines, it.missing, it.next_bytes).map_err(Refusal::from_message)
    });
    assert_seen(
        &report,
        [
            ("Go committed prefix", 24),
            ("Rust committed prefix", 24),
            ("Rust writer available again", 24),
            ("100 complete records", 2),
            ("99 complete records", 2),
            ("one record", 2),
            ("unexpected EOF", 4),
            ("unexpected end of JSON input", 4),
        ],
    );
}
