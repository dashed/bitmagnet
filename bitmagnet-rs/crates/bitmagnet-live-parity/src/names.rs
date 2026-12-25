//! Generators for the text the parsers read.
//!
//! A name is a list of [`Pieces`], so a failure shrinks to the few pieces, and
//! then the few characters, that matter. The vocabulary covers every keyword
//! table of the parsers; [`any_char`] adds the characters on which the two
//! languages' Unicode rules are most likely to part.

use std::ops::ControlFlow;
use std::sync::LazyLock;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::prelude::{gens, BoxGen};

/// The parts of one generated name, joined without a separator.
pub type Pieces = Vec<String>;

#[rustfmt::skip]
const VIDEO: &[&str] = &[
    "360p", "480p", "540p", "576p", "720p", "1080p", "1080i", "1440p", "2160p", "4320p", "2k",
    "4k", "8k", "sd", "hd", "fhd", "uhd", "1920x1080", "3840x2160", "bluray", "blu-ray",
    "bdremux", "bdrip", "brrip", "dvd", "dvd5", "dvd9", "dvdrip", "hdtv", "iptvrip", "satrip",
    "tv", "web", "webdl", "web-dl", "webrip", "web-rip", "cam", "telesync", "telecine",
    "workprint", "h264", "h.264", "x264", "x265", "h265", "hevc", "avc", "xvid", "divx", "mpeg2",
    "mpeg4", "regional", "screener", "rawhd", "brdisk", "remux", "3d", "3dsbs", "3dou", "hsbs",
    "h-ou", "multi", "dual", "10bit", "aac", "dts",
];

#[rustfmt::skip]
const WORDS: &[&str] = &[
    "The", "Matrix", "a", "I", "S.W.A.T.", "U.S.", "it's", "'70s", "Spider-Man", "x", "s", "e",
    "season", "episode", "ep", "Сезон", "серия", "第", "季", "話", "映画", "Amélie", "été", "Straße",
    "İstanbul", "ıstanbul", "ΣΊΣΥΦΟΣ", "ﬁn", "Dž", "ǅ", "한국", "العربية", "हिन्दी", "GROUP",
    "RARBG", "mkv", "mp4", "www", "com", "complete", "part", "vol", "dub", "sub",
];

#[rustfmt::skip]
const SEPARATORS: &[&str] = &[
    ".", " ", "_", "-", " - ", "", "[", "]", "(", ")", "【", "】", "{", "}", "/", "\\", "|", ",",
    ";", ":", "!", "?", "&", "+", "*", "~", "#", "'", "\"", "’", "–", "—", "…", "\t", "\n",
    "\u{b}", "\u{85}", "\u{a0}", "\u{200b}", "\u{3000}", "\u{feff}", "..", "--",
];

/// Characters that lower-case, decompose, fold or classify unusually, or that
/// newer Unicode versions reclassified.
#[rustfmt::skip]
const HARD_CHARS: &[char] = &[
    '\u{0}', '\u{7f}', 'ª', 'º', 'µ', 'ß', 'ẞ', 'İ', 'ı', 'ſ', 'K', 'Å', 'Ω', 'Σ', 'ς', 'ǅ', 'ŉ',
    '\u{300}', '\u{301}', '\u{327}', '\u{345}', '\u{5b0}', '\u{93f}', '\u{e31}', '²', '½', '٣',
    '३', '３', 'Ⅳ', 'ⅳ', '①', '〇', 'Ａ', 'ａ', 'ﬀ', 'ﬅ', '\u{1100}', '\u{1161}', '가', '\u{fffd}',
    '\u{1c89}', '\u{1c8a}', '\u{a7cb}', '\u{a7da}', '\u{10d50}', '𝐀', '𐐀', '🎬', '\u{e000}',
    '\u{2f800}', '\u{10ffff}',
];

/// Every spelling in the languages table the Rust parser embeds.
static LANGUAGES: LazyLock<Vec<String>> = LazyLock::new(|| {
    include_str!("../../bitmagnet-release/src/languages.csv")
        .lines()
        .skip(1)
        .flat_map(|line| line.split([',', '|']))
        .filter(|name| !name.is_empty())
        .flat_map(|name| [name.to_string(), format!("{name}dub")])
        .collect()
});

fn number(g: &mut Source) -> String {
    let n = *g.weighted(&[(8, 40u32), (3, 2_100), (1, 40_000), (1, 99_999)]);
    let n = g.int(0..=n);
    match g.int(0..=3) {
        0 => format!("{n:02}"),
        1 => format!("{n:03}"),
        _ => n.to_string(),
    }
}

fn year(g: &mut Source) -> String {
    let year = g.int(1790u32..=2110);
    match g.int(0..=3) {
        0 => format!("({year})"),
        1 => format!("[{year}]"),
        _ => year.to_string(),
    }
}

/// A full date, sometimes impossible or with mixed separators.
fn date(g: &mut Source) -> String {
    const MONTHS: &[&str] = &[
        "Jan", "feb", "MAR", "April", "may", "June", "july", "Aug", "Sept", "sep", "October",
        "nov", "December",
    ];
    let year = match g.int(0..=3) {
        0 => g.int(0u32..=99).to_string(),
        _ => g.int(1890u32..=2110).to_string(),
    };
    let month = match g.int(0..=2) {
        0 => (*g.pick(MONTHS)).to_string(),
        1 => g.int(0u32..=13).to_string(),
        _ => format!("{:02}", g.int(0u32..=13)),
    };
    let day = match g.int(0..=2) {
        0 => g.int(0u32..=32).to_string(),
        _ => format!("{:02}", g.int(0u32..=32)),
    };
    let first = *g.pick(&[".", "-", "/", " ", "", "_"]);
    let second = if g.bool_with(0.85) {
        first
    } else {
        *g.pick(&[".", "-", " "])
    };
    match g.int(0..=2) {
        0 => format!("{year}{first}{month}{second}{day}"),
        1 => format!("{day}{first}{month}{second}{year}"),
        _ => format!("{month}{first}{day}{second}{year}"),
    }
}

/// Season and episode notation, valid and nearly valid.
fn episodes(g: &mut Source) -> String {
    const LINKS: &[&str] = &["-", "", ",", ", ", " - ", " ", ".", "-E", "E", "-S", "&"];
    let season = *g.pick(&["S", "s", "Season ", "season.", "Seasons ", "", "S.", "S "]);
    let episode = *g.pick(&["E", "e", "x", "X", "Episode ", ".E", " E", " Ep ", "", "EP"]);
    let mut out = format!("{season}{}", number(g));
    for _ in 0..g.int(0..=2usize) {
        out.push_str(g.pick(LINKS));
        out.push_str(&number(g));
    }
    if g.bool_with(0.7) {
        out.push_str(episode);
        out.push_str(&number(g));
        for _ in 0..g.int(0..=3usize) {
            out.push_str(g.pick(LINKS));
            out.push_str(&number(g));
        }
    }
    out
}

/// A character with the hard cases over-represented.
fn any_char(g: &mut Source) -> char {
    let code = match g.int(0..=5) {
        0 | 1 => return *g.pick(HARD_CHARS),
        2 => g.int(0x20u32..=0x7e),
        3 => g.int(0xa0u32..=0x24f),
        4 => g.int(0x250u32..=0xffff),
        _ => g.int(0u32..=0x10_ffff),
    };
    char::from_u32(code).unwrap_or('\u{fffd}')
}

fn recase(g: &mut Source, word: &str) -> String {
    match g.int(0..=5) {
        // These lower-case to the ASCII letters they replace.
        5 => word
            .replace(['k', 'K'], "\u{212a}")
            .replace(['i', 'I'], "İ"),
        0 => word.to_uppercase(),
        1 => word.to_lowercase(),
        2 => word
            .chars()
            .map(|c| {
                if g.bool() {
                    c.to_ascii_uppercase()
                } else {
                    c.to_ascii_lowercase()
                }
            })
            .collect(),
        _ => word.to_string(),
    }
}

fn piece(g: &mut Source) -> String {
    match g.int(0..=20) {
        0..=3 => {
            let word = *g.pick(WORDS);
            recase(g, word)
        }
        4..=7 => {
            let word = *g.pick(VIDEO);
            recase(g, word)
        }
        8 | 9 => {
            let word = g.pick(&LANGUAGES).clone();
            recase(g, &word)
        }
        10 | 11 => episodes(g),
        12 => year(g),
        13 => number(g),
        20 => date(g),
        14 => (0..g.int(1..=4usize)).map(|_| any_char(g)).collect(),
        _ => (*g.pick(SEPARATORS)).to_string(),
    }
}

/// A file extension from `extensions`, or now and then any word.
pub(crate) fn extension(extensions: &'static [&'static str]) -> BoxGen<String> {
    (move |g: &mut Source| {
        let word = if g.bool_with(0.9) {
            *g.pick(extensions)
        } else {
            *g.pick(WORDS)
        };
        recase(g, word)
    })
    .with_shrink(|piece: &String, visit| shrink_piece(piece, visit))
    .boxed()
}

/// Every string one character shorter: any text is a valid name.
fn shrink_piece(piece: &str, visit: &mut dyn FnMut(String) -> ControlFlow<()>) -> ControlFlow<()> {
    for (at, c) in piece.char_indices() {
        visit(format!("{}{}", &piece[..at], &piece[at + c.len_utf8()..]))?;
    }
    ControlFlow::Continue(())
}

/// The usual order: title, year or episodes, attributes, codec and group.
fn typical(g: &mut Source) -> Pieces {
    let dot = *g.pick(&[".", " ", "_"]);
    let mut out = Pieces::new();
    let mut push = |piece: String| out.extend([piece, dot.to_string()]);
    for _ in 0..g.int(1..=3usize) {
        push((*g.pick(WORDS)).to_string());
    }
    push(if g.bool() { year(g) } else { episodes(g) });
    for _ in 0..g.int(0..=3usize) {
        push(piece(g));
    }
    let codec = *g.pick(&["x264", "H.264", "h265", "HEVC", "XviD", "avc"]);
    out.extend([codec.to_string(), "-".to_string(), piece(g)]);
    out
}

/// Every list one piece shorter, then every list with one piece shrunk.
fn shrink_pieces(
    pieces: &Pieces,
    visit: &mut dyn FnMut(Pieces) -> ControlFlow<()>,
) -> ControlFlow<()> {
    for at in 0..pieces.len() {
        let mut shorter = pieces.clone();
        shorter.remove(at);
        visit(shorter)?;
    }
    for at in 0..pieces.len() {
        shrink_piece(&pieces[at], &mut |piece| {
            let mut smaller = pieces.clone();
            smaller[at] = piece;
            visit(smaller)
        })?;
    }
    ControlFlow::Continue(())
}

/// A release name: vocabulary, numbers and odd characters between separators,
/// in any order or in the usual one.
pub fn release_name() -> BoxGen<Pieces> {
    release_name_with(&[])
}

/// [`release_name`], with `keywords` among its words.
pub fn release_name_with(keywords: &[&str]) -> BoxGen<Pieces> {
    let owned = |words: &[&str]| words.iter().map(|w| (*w).to_string()).collect();
    let word = piece
        .with_shrink(|piece: &String, visit| shrink_piece(piece, visit))
        .boxed();
    let separator = gens::pick_from(owned(SEPARATORS)).boxed();
    let mut parts = vec![(6, word), (4, separator)];
    if !keywords.is_empty() {
        parts.push((1, gens::pick_from(owned(keywords)).boxed()));
    }
    let any_order = gens::vec(gens::frequency(parts)).len(1..=14);
    let typical = typical.with_shrink(shrink_pieces);
    gens::frequency(vec![(3, any_order.boxed()), (1, typical.boxed())]).boxed()
}

/// A search query: operators, quotes and parentheses between words.
pub fn search_query() -> BoxGen<Pieces> {
    const SYNTAX: &[&str] = &[
        "\"", "\"", "(", ")", "|", "&", ".", "!", "*", " ", " ", "+", "-",
    ];
    let syntax = gens::pick_from(SYNTAX.iter().map(|s| (*s).to_string()).collect());
    let word = piece.with_shrink(|piece: &String, visit| shrink_piece(piece, visit));
    gens::vec(gens::frequency(vec![
        (2, syntax.boxed()),
        (1, word.boxed()),
    ]))
    .len(0..=12)
    .boxed()
}

/// Free text: runs of unusual characters between words.
pub fn free_text() -> BoxGen<Pieces> {
    let odd = |g: &mut Source| -> String { (0..g.int(1..=6usize)).map(|_| any_char(g)).collect() };
    gens::vec(gens::frequency(vec![
        (
            3,
            odd.with_shrink(|piece: &String, visit| shrink_piece(piece, visit))
                .boxed(),
        ),
        (
            2,
            piece
                .with_shrink(|piece: &String, visit| shrink_piece(piece, visit))
                .boxed(),
        ),
    ]))
    .len(0..=8)
    .boxed()
}
