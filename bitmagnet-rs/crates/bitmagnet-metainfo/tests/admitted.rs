//! Which metadata may be saved, asked with the bytes that a peer would send.

use bitmagnet_metainfo::{
    parse_info_bytes, then, Admitted, Odd, ParseInfoError, Reason, Then, Unreadable, Unwanted,
};
use sha1::{Digest as _, Sha1};
use sha2::Sha256;

const FITS: Odd = Odd {
    hash: false,
    sizes: false,
    count: false,
    piece_length: false,
    roots: false,
};

fn sha1(raw: &[u8]) -> [u8; 20] {
    Sha1::digest(raw).into()
}

fn short_sha256(raw: &[u8]) -> [u8; 20] {
    Sha256::digest(raw)[..20].try_into().unwrap()
}

fn text(value: &[u8]) -> Vec<u8> {
    [format!("{}:", value.len()).as_bytes(), value].concat()
}

fn number(value: i64) -> Vec<u8> {
    format!("i{value}e").into_bytes()
}

/// The keys have to be in order.
fn dict(entries: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let entries = entries
        .iter()
        .map(|(key, value)| [text(key.as_bytes()), value.clone()].concat());
    [
        b"d".to_vec(),
        entries.collect::<Vec<_>>().concat(),
        b"e".to_vec(),
    ]
    .concat()
}

fn in_a_list(sizes: &[i64], name: &[u8]) -> Vec<u8> {
    let path = [b"l".to_vec(), text(name), b"e".to_vec()].concat();
    let files = sizes
        .iter()
        .map(|size| dict(&[("length", number(*size)), ("path", path.clone())]));
    [
        b"l".to_vec(),
        files.collect::<Vec<_>>().concat(),
        b"e".to_vec(),
    ]
    .concat()
}

/// A tree with one directory, and one file in it.
fn in_a_tree(dir: &[u8], name: &[u8], size: i64, root: &[u8]) -> Vec<u8> {
    let file = dict(&[(
        "",
        dict(&[("length", number(size)), ("pieces root", text(root))]),
    )]);
    let dir_of_it = [b"d".to_vec(), text(name), file, b"e".to_vec()].concat();
    [b"d".to_vec(), text(dir), dir_of_it, b"e".to_vec()].concat()
}

fn v2(tree: Vec<u8>, piece_length: i64) -> Vec<u8> {
    dict(&[
        ("file tree", tree),
        ("meta version", number(2)),
        ("name", text(b"some name")),
        ("piece length", number(piece_length)),
    ])
}

fn admit(hash: [u8; 20], raw: &[u8]) -> Result<i64, Reason> {
    let parsed = parse_info_bytes(hash, raw).map_err(|error| Reason::from(&error))?;
    let admitted = Admitted::new(hash, parsed)?;
    assert_eq!(admitted.info_hash(), hash);
    Ok(admitted.size())
}

/// It isn't saved, and nobody else is asked for it. But it isn't blocked either.
fn rests(odd: Odd) -> Result<i64, Reason> {
    let reason = Reason::Odd(odd);
    assert_eq!(then(reason), Then::Rest);
    Err(reason)
}

#[test]
fn a_torrent_of_each_version_is_taken_under_its_own_hash() {
    let raw = dict(&[("length", number(1_024)), ("name", text(b"12345678"))]);
    assert_eq!(admit(sha1(&raw), &raw), Ok(1_024));

    let raw = v2(in_a_tree(b"dir", b"file", 1_024, &[1; 32]), 16_384);
    assert_eq!(admit(short_sha256(&raw), &raw), Ok(1_024));
    // Its SHA-1 is not its hash, whoever announces it so.
    let hash = Odd { hash: true, ..FITS };
    assert_eq!(admit(sha1(&raw), &raw), rests(hash));
}

#[test]
fn names_in_a_tree_are_checked_as_those_in_a_list() {
    let no_text = Reason::Unwanted(Unwanted {
        name: false,
        small: false,
        text: true,
    });
    assert_eq!(then(no_text), Then::Block);
    for name in [&b"\xff"[..], b"a\0b"] {
        for tree in [
            in_a_tree(name, b"file", 2_000, &[1; 32]),
            in_a_tree(b"dir", name, 2_000, &[1; 32]),
        ] {
            let raw = v2(tree, 16_384);
            assert_eq!(admit(short_sha256(&raw), &raw), Err(no_text));
        }
        let raw = dict(&[
            ("files", in_a_list(&[2_000], name)),
            ("name", text(b"some name")),
        ]);
        assert_eq!(admit(sha1(&raw), &raw), Err(no_text));
    }
}

#[test]
fn a_wrong_size_is_refused_wherever_it_is() {
    let sizes = Odd {
        sizes: true,
        ..FITS
    };
    let name = || ("name", text(b"some name"));
    for raw in [
        dict(&[("files", in_a_list(&[2_000, -1], b"file")), name()]),
        dict(&[("files", in_a_list(&[i64::MAX, 1], b"file")), name()]),
        dict(&[
            ("files", in_a_list(&[2_000], b"file")),
            ("length", number(-1)),
            name(),
        ]),
    ] {
        assert_eq!(admit(sha1(&raw), &raw), rests(sizes));
    }
}

#[test]
fn only_a_tree_needs_a_piece_length_and_whole_roots() {
    let raw = v2(in_a_tree(b"dir", b"file", 2_000, &[1; 32]), 0);
    let piece_length = Odd {
        piece_length: true,
        ..FITS
    };
    assert_eq!(admit(short_sha256(&raw), &raw), rests(piece_length));

    let raw = v2(in_a_tree(b"dir", b"file", 2_000, &[1; 31]), 16_384);
    let roots = Odd {
        roots: true,
        ..FITS
    };
    assert_eq!(admit(short_sha256(&raw), &raw), rests(roots));

    let raw = dict(&[
        ("length", number(2_000)),
        ("name", text(b"some name")),
        ("piece length", number(-1)),
    ]);
    assert_eq!(admit(sha1(&raw), &raw), Ok(2_000));
}

#[test]
fn what_we_cannot_read_rests() {
    for (raw, why) in [
        (&b""[..], Unreadable::Empty),
        (b"d4:name", Unreadable::Bencode),
        (b"dede", Unreadable::Trailing),
        (b"d4:namei1ee", Unreadable::Field),
        (b"d12:meta versioni3ee", Unreadable::Version),
    ] {
        assert_eq!(
            admit(sha1(raw), raw),
            Err(Reason::Unreadable(why)),
            "{raw:?}"
        );
    }
    assert_eq!(
        Reason::from(&ParseInfoError::PathsTooLong),
        Reason::Unreadable(Unreadable::Paths)
    );
}

#[test]
fn bytes_with_another_hash_say_nothing_about_the_torrent() {
    assert_eq!(admit([0; 20], b"d4:name"), Err(Reason::Peer));
}
