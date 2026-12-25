//! Generated requests, as a client would write them, or almost.

use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::prelude::{gens, BoxGen};
use bitmagnet_live_parity::names::{free_text, search_query, Pieces};

use crate::store::{ODD_CODEC_WORD, TITLES, WORDS};

/// A path, a function, and what else is between the `&` of the query string.
pub(crate) type Request = (String, String, Vec<String>);

pub(crate) fn target((path, function, rest): &Request) -> String {
    let mut target = format!("{path}?t={function}");
    for parameter in rest {
        target.push('&');
        target.push_str(parameter);
    }
    target
}

/// Whether an IMDb or TMDB id has bytes that are no UTF-8. [`OTHERS`] has the only ones.
pub(crate) fn has_an_id_that_is_no_text(target: &str) -> bool {
    target.contains("&imdbid=%ff")
}

/// Whether the path has a `%` that begins no byte. [`PATHS`] has the only one.
pub(crate) fn has_a_broken_path(target: &str) -> bool {
    target.starts_with("/torznab/%zz")
}

const PATHS: &[(u32, &str)] = &[
    (12, "/torznab/api"),
    (2, "/torznab/"),
    (1, "/torznab"),
    (1, "/torznab/api/"),
    (1, "/torznab/API"),
    (1, "/torznab/default/api"),
    (1, "/torznab/Default"),
    (3, "/torznab/small/api"),
    (2, "/torznab/SMALL"),
    (2, "/torznab/dated"),
    (2, "/torznab/tagged/api"),
    (1, "/torznab/none/api"),
    (1, "/torznab/none%2Fapi"),
    (1, "/torznab/%3Cb%3E%26/api"),
    (1, "/torznab/%ff"),
    (1, "/torznab/%C5%BFmall"),
    (1, "/torznab//small"),
    (1, "/torznab/sm%61ll"),
    (1, "/torznab/%zz/api"),
];

const CATEGORIES: &[&str] = &[
    "1000",
    "2000",
    "2010",
    "2020",
    "2030",
    "2040",
    "2045",
    "2050",
    "2060",
    "2070",
    "2080",
    "3000",
    "3010",
    "3030",
    "3040",
    "4000",
    "4050",
    "5000",
    "5030",
    "5040",
    "5045",
    "5070",
    "5999",
    "6000",
    "6070",
    "7000",
    "7020",
    "7030",
    "8000",
    "100000",
    "0",
    "-2000",
    "%2B2000",
    "+2000",
    "2000+",
    "02000",
    "2e3",
    "0x7d0",
    "2_000",
    "2000.0",
    "x",
    "",
    "4294969296",
    "9223372036854775808",
];

const NUMBERS: &[&str] = &[
    "0",
    "1",
    "1",
    "2",
    "3",
    "10",
    "01",
    "%2B1",
    "-1",
    "-0",
    "+1",
    "1+",
    "1.0",
    "1e1",
    "s1",
    "1x",
    "0x1",
    "1_0",
    "%D9%A1",
    "",
    "2024",
    "366",
    "2147483647",
    "2147483648",
    "4294967295",
    "4294967296",
    "4294967297",
    "9223372036854775807",
    "9223372036854775808",
    "-9223372036854775808",
];

const SIZES: &[&str] = &[
    "1", "2", "3", "5", "7", "10", "50", "99", "100", "101", "1000",
];

const FUNCTIONS: &[(u32, &str)] = &[
    (8, "search"),
    (6, "movie"),
    (6, "tvsearch"),
    (3, "music"),
    (3, "book"),
    (1, "caps"),
    (1, "Search"),
    (1, "audio"),
    (1, "%3C%26%22%01%ff%3E"),
    (1, ""),
];

/// What a query string can have that is no parameter of the feed, or none at all.
const OTHERS: &[&str] = &[
    "apikey=secret",
    "extended=1",
    "attrs=size",
    "o=json",
    "T=caps",
    "Q=nebula",
    "cat[]=2000",
    "t",
    "=",
    "",
    "&",
    "q=a;b",
    ";t=caps",
    "limit=1;offset=2",
    "q=%zz",
    "%zz=1",
    "q=100%",
    "%71=nebula",
    "q=nebula=aurora",
    "q=nebula*",
    "q=nebula+%22",
    "q=*",
    "q=%22",
    "q=%22%22",
    "q=+",
    "q=-",
    "q=!",
    "q=()",
    "q=%7C",
    "q=.",
    "sea%73on=1",
    "q=%00",
    "q=%ff",
    "imdbid=%ff",
    "tmdbid=%00",
    "cat=%ff,2000",
    "season=%ff",
];

/// Percent-encodes all but letters and digits. A space can be a `+` too.
fn encode(text: &str, plus: bool) -> String {
    let mut encoded = String::new();
    for byte in text.bytes() {
        match byte {
            b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' => encoded.push(char::from(byte)),
            b' ' if plus => encoded.push('+'),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

fn parameter(g: &mut Source) -> String {
    let number = |g: &mut Source| *g.pick(NUMBERS);
    match g.int(0..=11) {
        0 => format!("t={}", g.weighted(FUNCTIONS)),
        1 | 2 => {
            let count = g.int(1..=3_usize);
            let list: Vec<&str> = (0..count).map(|_| *g.pick(CATEGORIES)).collect();
            format!(
                "cat={}",
                list.join(g.pick(&[",", ",", ",", "%2C", ",%20", "+"]))
            )
        }
        3 => format!("season={}", number(g)),
        4 => format!("ep={}", number(g)),
        5 => {
            let known = TITLES.iter().filter_map(|title| title.2);
            let mut ids: Vec<&str> = known.collect();
            ids.extend(["", "t", "0", "TT0000101", "tt0000101%20", "%74t0000101"]);
            let id = *g.pick(&ids);
            // With and without its prefix.
            let id = if g.bool() {
                id.trim_start_matches("tt")
            } else {
                id
            };
            format!("imdbid={id}")
        }
        6 => {
            let mut ids: Vec<&str> = TITLES.iter().map(|title| title.1).collect();
            ids.extend(["", "0101", "999", "%2B101"]);
            format!("tmdbid={}", g.pick(&ids))
        }
        7 => format!(
            "limit={}",
            if g.bool() { *g.pick(SIZES) } else { number(g) }
        ),
        8 => format!(
            "offset={}",
            if g.bool() { *g.pick(SIZES) } else { number(g) }
        ),
        9 => (*g.pick(OTHERS)).to_owned(),
        10 if g.bool_with(0.1) => format!("q={ODD_CODEC_WORD}"),
        _ => {
            let pieces: Pieces = match g.int(0..=5) {
                0 => g.draw(&search_query()),
                1 => g.draw(&free_text()),
                2 => vec![
                    (*g.pick(WORDS)).to_owned(),
                    " ".into(),
                    (*g.pick(WORDS)).to_owned(),
                ],
                _ => vec![(*g.pick(WORDS)).to_owned()],
            };
            format!("q={}", encode(&pieces.concat(), g.bool()))
        }
    }
}

/// Shorter lists, and shorter values.
fn shrink_parameter(
    parameter: &str,
    visit: &mut dyn FnMut(String) -> ControlFlow<()>,
) -> ControlFlow<()> {
    let Some((key, value)) = parameter.split_once('=') else {
        return ControlFlow::Continue(());
    };
    let items: Vec<&str> = value.split(',').collect();
    if items.len() > 1 {
        for item in items {
            visit(format!("{key}={item}"))?;
        }
    }
    for (at, _) in value.char_indices().skip(1).step_by(1.max(value.len() / 8)) {
        visit(format!("{key}={}", &value[..at]))?;
        visit(format!("{key}={}", &value[at..]))?;
    }
    ControlFlow::Continue(())
}

/// Most requests name a function that exists. Any parameter can be there twice.
pub(crate) fn request() -> BoxGen<Request> {
    let one_of = |choices: &'static [(u32, &'static str)], simplest: &'static str| {
        let choose = move |g: &mut Source| (*g.weighted(choices)).to_owned();
        choose.with_shrink(move |chosen: &String, visit| {
            if chosen == simplest {
                return ControlFlow::Continue(());
            }
            visit(simplest.to_owned())
        })
    };
    let rest =
        gens::vec(parameter.with_shrink(|whole: &String, visit| shrink_parameter(whole, visit)))
            .len(0..=5);
    (
        one_of(PATHS, "/torznab/api"),
        one_of(FUNCTIONS, "search"),
        rest,
    )
        .boxed()
}
