use bitmagnet_metadata_rules::{Odd, Reason, Unreadable, Unwanted};
use bitmagnet_metainfo::{
    parse_info_bytes, CheckedInfo, Info, MetaVersion, ParseInfoError, MAX_INFO_NESTING_DEPTH,
};
use sha1::{Digest as _, Sha1};
use sha2::Sha256;

const PURE_V2_TORRENT: &[u8] =
    include_bytes!("../../../../internal/protocol/metainfo/testdata/bittorrent-v2-test.torrent");
const HYBRID_TORRENT: &[u8] = include_bytes!(
    "../../../../internal/protocol/metainfo/testdata/bittorrent-v2-hybrid-test.torrent"
);

/// The bytes that the files of a torrent have at least together.
const MIN_LENGTH: i64 = 1_024;

fn decode_hex<const N: usize>(value: &str) -> [u8; N] {
    assert_eq!(value.len(), N * 2);
    let mut decoded = [0; N];
    for (index, byte) in decoded.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[index * 2..index * 2 + 2], 16).unwrap();
    }
    decoded
}

fn sha1(raw: &[u8]) -> [u8; 20] {
    Sha1::digest(raw).into()
}

fn sha256(raw: &[u8]) -> [u8; 32] {
    Sha256::digest(raw).into()
}

fn synthetic_v1() -> Vec<u8> {
    let mut raw =
        b"d6:lengthi4096e4:name20:synthetic-single.bin12:piece lengthi32768e6:pieces20:".to_vec();
    raw.extend_from_slice(&[0; 20]);
    raw.push(b'e');
    raw
}

/// The files of an info, with each path as one text.
fn files(info: &Info) -> Vec<(String, u64)> {
    info.files()
        .map(|file| {
            let path = file.path.join(&b"/"[..]);
            (String::from_utf8_lossy(&path).into_owned(), file.length)
        })
        .collect()
}

fn encoded_bytes(value: &[u8]) -> Vec<u8> {
    let mut encoded = value.len().to_string().into_bytes();
    encoded.push(b':');
    encoded.extend_from_slice(value);
    encoded
}

fn encoded_integer(value: i64) -> Vec<u8> {
    format!("i{value}e").into_bytes()
}

fn encoded_list(values: Vec<Vec<u8>>) -> Vec<u8> {
    let mut encoded = vec![b'l'];
    for value in values {
        encoded.extend(value);
    }
    encoded.push(b'e');
    encoded
}

fn encoded_dict(mut entries: Vec<(Vec<u8>, Vec<u8>)>) -> Vec<u8> {
    entries.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    let mut encoded = vec![b'd'];
    for (key, value) in entries {
        encoded.extend(encoded_bytes(&key));
        encoded.extend(value);
    }
    encoded.push(b'e');
    encoded
}

fn entry(key: &[u8], value: Vec<u8>) -> (Vec<u8>, Vec<u8>) {
    (key.to_vec(), value)
}

fn v1_file(length: i64, path: &[&[u8]], path_utf8: &[&[u8]]) -> Vec<u8> {
    let mut entries = vec![
        entry(b"length", encoded_integer(length)),
        entry(
            b"path",
            encoded_list(path.iter().map(|part| encoded_bytes(part)).collect()),
        ),
    ];
    if !path_utf8.is_empty() {
        entries.push(entry(
            b"path.utf-8",
            encoded_list(path_utf8.iter().map(|part| encoded_bytes(part)).collect()),
        ));
    }
    encoded_dict(entries)
}

fn v2_leaf(length: i64, pieces_root: &[u8]) -> Vec<u8> {
    let mut properties = vec![entry(b"length", encoded_integer(length))];
    if !pieces_root.is_empty() {
        properties.push(entry(b"pieces root", encoded_bytes(pieces_root)));
    }
    encoded_dict(vec![entry(b"", encoded_dict(properties))])
}

fn v2_info(piece_length: i64, children: Vec<(&[u8], Vec<u8>)>) -> Vec<u8> {
    encoded_dict(vec![
        entry(
            b"file tree",
            encoded_dict(
                children
                    .into_iter()
                    .map(|(name, tree)| entry(name, tree))
                    .collect(),
            ),
        ),
        entry(b"meta version", encoded_integer(2)),
        entry(b"piece length", encoded_integer(piece_length)),
    ])
}

fn named_v2_info(name: &[u8], piece_length: i64, children: Vec<(&[u8], Vec<u8>)>) -> Vec<u8> {
    encoded_dict(vec![
        entry(
            b"file tree",
            encoded_dict(
                children
                    .into_iter()
                    .map(|(name, tree)| entry(name, tree))
                    .collect(),
            ),
        ),
        entry(b"meta version", encoded_integer(2)),
        entry(b"name", encoded_bytes(name)),
        entry(b"piece length", encoded_integer(piece_length)),
    ])
}

fn extract_info_dictionary(torrent: &[u8]) -> &[u8] {
    assert_eq!(torrent.first(), Some(&b'd'));
    let mut cursor = 1;
    while torrent[cursor] != b'e' {
        let (key, value_start) = byte_string(torrent, cursor);
        let value_end = skip_value(torrent, value_start, 0);
        if key == b"info" {
            return &torrent[value_start..value_end];
        }
        cursor = value_end;
    }
    panic!("torrent fixture has no info dictionary")
}

fn byte_string(input: &[u8], start: usize) -> (&[u8], usize) {
    let colon = input[start..]
        .iter()
        .position(|byte| *byte == b':')
        .map(|offset| start + offset)
        .unwrap();
    let length = std::str::from_utf8(&input[start..colon])
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let value_start = colon + 1;
    let value_end = value_start + length;
    (&input[value_start..value_end], value_end)
}

fn skip_value(input: &[u8], start: usize, depth: usize) -> usize {
    assert!(depth < 256);
    match input[start] {
        b'i' => input[start + 1..]
            .iter()
            .position(|byte| *byte == b'e')
            .map(|offset| start + offset + 2)
            .unwrap(),
        b'l' => {
            let mut cursor = start + 1;
            while input[cursor] != b'e' {
                cursor = skip_value(input, cursor, depth + 1);
            }
            cursor + 1
        }
        b'd' => {
            let mut cursor = start + 1;
            while input[cursor] != b'e' {
                let (_, value_start) = byte_string(input, cursor);
                cursor = skip_value(input, value_start, depth + 1);
            }
            cursor + 1
        }
        b'0'..=b'9' => byte_string(input, start).1,
        byte => panic!("invalid fixture bencode byte {byte:#x}"),
    }
}

#[test]
fn parses_synthetic_v1_identity_and_raw_fields() {
    let raw = synthetic_v1();
    let expected = decode_hex("345b04b60b9afeb8d1e1209c19b0f625b3e7a8f8");
    assert_eq!(raw.len(), 98);
    assert_eq!(sha1(&raw), expected);

    let parsed = parse_info_bytes(expected, &raw).unwrap();
    assert_eq!(parsed.meta_version(), MetaVersion::V1);
    assert_eq!(parsed.info_hash_v1(), Some(expected));
    assert_eq!(parsed.info_hash_v2(), None);
    assert_eq!(parsed.info().name(), b"synthetic-single.bin");
    assert_eq!(parsed.info().piece_length(), 32_768);
    assert_eq!(parsed.info().pieces(), &[0; 20]);
    assert!(!parsed.info().is_dir());
    assert_eq!(files(parsed.info()), [(String::new(), 4_096)]);
    assert_eq!(parsed.info().total_length(), 4_096);
}

#[test]
fn parses_pure_v2_fixture_with_full_identity_and_file_tree() {
    assert_eq!(
        sha256(PURE_V2_TORRENT),
        decode_hex("e729044e5bb92be09963c9584f129bc2af1a830363a50e2bd01ff988b948fdeb")
    );
    let raw = extract_info_dictionary(PURE_V2_TORRENT);
    let requested = decode_hex("caf1e1c30e81cb361b9ee167c4aa64228a7fa4fa");
    let full = decode_hex("caf1e1c30e81cb361b9ee167c4aa64228a7fa4fa9f6105232b28ad099f3a302e");
    assert_eq!(raw.len(), 1_278);

    let parsed = parse_info_bytes(requested, raw).unwrap();
    assert_eq!(parsed.meta_version(), MetaVersion::V2);
    assert_eq!(parsed.info_hash_v1(), None);
    assert_eq!(parsed.info_hash_v2(), Some(full));
    assert_eq!(parsed.info().name(), b"bittorrent-v2-test");
    assert_eq!(parsed.info().piece_length(), 4_194_304);
    assert!(parsed.info().pieces().is_empty());
    assert!(parsed.info().is_dir());
    assert_eq!(parsed.info().files().count(), 11);
    assert_eq!(parsed.info().total_length(), 1_534_222_888);
}

#[test]
fn parses_hybrid_fixture_through_either_discovery_identity() {
    assert_eq!(
        sha256(HYBRID_TORRENT),
        decode_hex("8ba7575e64e9046cac74ca6523bff6445ff5c3e369d5d132607a793a1834e93f")
    );
    let raw = extract_info_dictionary(HYBRID_TORRENT);
    let v1 = decode_hex("631a31dd0a46257d5078c0dee4e66e26f73e42ac");
    let v2 = decode_hex("d8dd32ac93357c368556af3ac1d95c9d76bd0dff6fa9833ecdac3d53134efabb");
    let v2_short = decode_hex("d8dd32ac93357c368556af3ac1d95c9d76bd0dff");
    assert_eq!(raw.len(), 36_333);

    let from_v1 = parse_info_bytes(v1, raw).unwrap();
    let from_v2 = parse_info_bytes(v2_short, raw).unwrap();
    assert_eq!(from_v1, from_v2);
    assert_eq!(from_v1.meta_version(), MetaVersion::V2);
    assert_eq!(from_v1.info_hash_v1(), Some(v1));
    assert_eq!(from_v1.info_hash_v2(), Some(v2));
    assert_eq!(from_v1.info().name(), b"bittorrent-v1-v2-hybrid-test");
    assert_eq!(from_v1.info().piece_length(), 524_288);
    assert_eq!(from_v1.info().pieces().len(), 34_300);
    assert!(from_v1.info().is_dir());
    // In version 1 there are 17, with those that only fill up a piece.
    assert_eq!(from_v1.info().files().count(), 9);
    assert!(from_v1
        .info()
        .files()
        .all(|file| file.path.iter().all(|part| *part != b".pad")));
    assert_eq!(from_v1.info().total_length(), 895_544_883);
}

#[test]
fn the_files_of_version_1_stay_in_their_order() {
    let raw = encoded_dict(vec![
        entry(
            b"files",
            encoded_list(vec![
                v1_file(3, &[b"raw", &[0xff, b'x']], &["ümlaut.bin".as_bytes()]),
                v1_file(5, &[b"z.bin"], &[]),
                v1_file(4, &[b"a", b"", b"b.bin"], &[]),
            ]),
        ),
        entry(b"name", encoded_bytes(b"raw-root")),
        entry(b"name.utf-8", encoded_bytes("utf8-root".as_bytes())),
        entry(b"piece length", encoded_integer(4)),
    ]);
    let parsed = parse_info_bytes(sha1(&raw), &raw).unwrap();

    assert!(parsed.info().is_dir());
    assert_eq!(parsed.info().name(), b"utf8-root");
    assert_eq!(
        files(parsed.info()),
        [
            ("ümlaut.bin".to_owned(), 3),
            ("z.bin".to_owned(), 5),
            ("a//b.bin".to_owned(), 4)
        ]
    );
    assert_eq!(parsed.info().total_length(), 12);
}

/// The size of a directory is not that of a file, so it doesn't count.
#[test]
fn the_files_of_version_2_are_in_the_order_of_their_names() {
    let properties = encoded_dict(vec![entry(b"length", encoded_integer(99))]);
    let directory = encoded_dict(vec![
        entry(b"", properties),
        entry(b"leaf", v2_leaf(0, &[])),
        entry(b"below", encoded_dict(vec![entry(b"x", v2_leaf(7, &[]))])),
    ]);
    let raw = v2_info(
        4,
        vec![
            (b"z", v2_leaf(5, &[0x22; 32])),
            (b"m", directory),
            (b"a", v2_leaf(3, &[0x11; 32])),
        ],
    );
    let parsed = parse_info_bytes(sha1(&raw), &raw).unwrap();

    let want = [("a", 3), ("m/below/x", 7), ("m/leaf", 0), ("z", 5)];
    assert_eq!(
        files(parsed.info()),
        want.map(|(path, length)| (path.to_owned(), length))
    );
    assert_eq!(parsed.info().total_length(), 15);
}

#[test]
fn refuses_files_that_nobody_could_save() {
    use ParseInfoError::{InvalidLength, InvalidPiecesRoot, NoPieceLength};
    const MAX: i64 = i64::MAX;
    let v1 = |lengths: &[i64]| {
        let files = lengths.iter().map(|length| v1_file(*length, &[b"a"], &[]));
        encoded_dict(vec![entry(b"files", encoded_list(files.collect()))])
    };
    let v2 = |lengths: &[i64]| {
        let names: [&[u8]; 2] = [b"a", b"b"];
        let files = names.into_iter().zip(lengths);
        v2_info(
            1,
            files
                .map(|(name, length)| (name, v2_leaf(*length, &[])))
                .collect(),
        )
    };
    let root = |size: usize| v2_info(1, vec![(b"a", v2_leaf(1, &vec![0x11; size]))]);
    let of_a_directory = |length: i64| {
        let properties = encoded_dict(vec![entry(b"length", encoded_integer(length))]);
        let directory = encoded_dict(vec![entry(b"", properties), entry(b"x", v2_leaf(1, &[]))]);
        v2_info(1, vec![(b"a", directory)])
    };

    for (raw, expected) in [
        (v1(&[0, MAX]), None),
        (v1(&[1, MAX]), Some(InvalidLength)),
        (v1(&[1, -1]), Some(InvalidLength)),
        (v2(&[0, MAX]), None),
        (v2(&[1, MAX]), Some(InvalidLength)),
        (v2(&[1, -1]), Some(InvalidLength)),
        (of_a_directory(5), None),
        (of_a_directory(-5), Some(InvalidLength)),
        (b"d6:lengthi-1ee".to_vec(), Some(InvalidLength)),
        (root(0), None),
        (root(32), None),
        (root(1), Some(InvalidPiecesRoot)),
        (root(33), Some(InvalidPiecesRoot)),
        (
            v2_info(0, vec![(b"a", v2_leaf(1, &[]))]),
            Some(NoPieceLength),
        ),
        (
            v2_info(-1, vec![(b"a", v2_leaf(1, &[]))]),
            Some(NoPieceLength),
        ),
        // Version 1 can do without it.
        (b"d12:piece lengthi0ee".to_vec(), None),
    ] {
        let parsed = parse_info_bytes(sha1(&raw), &raw);
        assert_eq!(parsed.err(), expected, "{}", String::from_utf8_lossy(&raw));
    }
}

#[test]
fn refuses_a_file_without_a_length_or_a_path() {
    use ParseInfoError::{FileWithoutLength, FileWithoutPath};
    for (files, expected) in [
        ("d6:lengthi1e4:pathl1:aee", None),
        ("d6:lengthi1e10:path.utf-8l1:aee", None),
        // BEP 47: a link has no length of its own, and padding needs no path.
        ("d4:attr1:l4:pathl1:aee", None),
        ("d4:attr1:p6:lengthi1ee", None),
        ("de", Some(FileWithoutLength)),
        ("d4:pathl1:aee", Some(FileWithoutLength)),
        ("d4:attr1:x4:pathl1:aee", Some(FileWithoutLength)),
        ("d6:lengthi1ee", Some(FileWithoutPath)),
        ("d6:lengthi1e4:pathlee", Some(FileWithoutPath)),
        // One is enough.
        ("d6:lengthi1e4:pathl1:aeede", Some(FileWithoutLength)),
    ] {
        let raw = format!("d5:filesl{files}ee");
        let parsed = parse_info_bytes(sha1(raw.as_bytes()), raw.as_bytes());
        assert_eq!(parsed.err(), expected, "{files}");
    }

    for (tree, expected) in [
        ("d1:ad0:d6:lengthi1eeee", None),
        ("d0:d6:lengthi9ee1:ad0:d6:lengthi1eeee", None),
        ("de", Some(FileWithoutLength)),
        ("d1:adee", Some(FileWithoutLength)),
        ("d1:ad0:deee", Some(FileWithoutLength)),
        ("d1:ad0:d11:pieces root0:eee", Some(FileWithoutLength)),
        ("d0:de1:ad0:d6:lengthi1eeee", Some(FileWithoutLength)),
    ] {
        let raw = format!("d9:file tree{tree}12:meta versioni2e12:piece lengthi16384ee");
        let parsed = parse_info_bytes(sha1(raw.as_bytes()), raw.as_bytes());
        assert_eq!(parsed.err(), expected, "{tree}");
    }
}

#[test]
fn checks_what_it_does_not_read() {
    for (value, valid) in [
        ("li1el1:aed1:ai-1eee", true),
        ("li9223372036854775807ee", true),
        ("li9223372036854775808ee", false),
        ("li01ee", false),
        ("d1:bi1e1:ai1ee", false),
    ] {
        let raw = format!("d7:unknown{value}e");
        let parsed = parse_info_bytes(sha1(raw.as_bytes()), raw.as_bytes());
        assert_eq!(parsed.is_ok(), valid, "{value}");
    }
}

#[test]
fn raw_hash_verification_precedes_decode() {
    for original in [
        synthetic_v1(),
        extract_info_dictionary(PURE_V2_TORRENT).to_vec(),
        extract_info_dictionary(HYBRID_TORRENT).to_vec(),
    ] {
        let requested = if original.len() == 1_278 {
            sha256(&original)[..20].try_into().unwrap()
        } else {
            sha1(&original)
        };
        let mut tampered = original;
        *tampered.last_mut().unwrap() ^= 0xff;
        assert_eq!(
            parse_info_bytes(requested, &tampered),
            Err(ParseInfoError::WrongHash)
        );
    }

    let malformed = b"d4:name3:abc";
    assert!(matches!(
        parse_info_bytes(sha1(malformed), malformed),
        Err(ParseInfoError::Bencode(_))
    ));
}

#[test]
fn rejects_wrong_hash_trailing_object_and_noncanonical_dictionary() {
    let raw = synthetic_v1();
    assert_eq!(
        parse_info_bytes([0; 20], &raw),
        Err(ParseInfoError::WrongHash)
    );

    let mut trailing = raw;
    trailing.extend_from_slice(b"i0e");
    assert_eq!(
        parse_info_bytes(sha1(&trailing), &trailing),
        Err(ParseInfoError::TrailingObject)
    );

    let unsorted = b"d1:bi1e1:ai2ee";
    assert!(matches!(
        parse_info_bytes(sha1(unsorted), unsorted),
        Err(ParseInfoError::Bencode(_))
    ));
}

#[test]
fn bounds_depth_and_rejects_known_fields_with_wrong_types() {
    let wrong_type = b"d4:namei1ee";
    assert!(matches!(
        parse_info_bytes(sha1(wrong_type), wrong_type),
        Err(ParseInfoError::InvalidField { field, expected })
            if field.as_str() == "info.name" && expected == "a byte string"
    ));

    let mut deep = b"d1:x".to_vec();
    deep.extend(std::iter::repeat_n(b'l', MAX_INFO_NESTING_DEPTH + 1));
    deep.extend(std::iter::repeat_n(b'e', MAX_INFO_NESTING_DEPTH + 1));
    deep.push(b'e');
    assert!(matches!(
        parse_info_bytes(sha1(&deep), &deep),
        Err(ParseInfoError::Bencode(_))
    ));
}

#[test]
fn retains_raw_names_and_files_presence_while_ignoring_unknown_fields() {
    let raw_name = b"d4:name2:\xff\x0010:name.utf-82:\xfe\x001:x4:keepe";
    let parsed = parse_info_bytes(sha1(raw_name), raw_name).unwrap();
    assert_eq!(parsed.info().name(), &[0xfe, 0]);

    // A list of files counts for version 1, also if there are none in it.
    for (raw, versions) in [
        ("d12:meta versioni2e12:piece lengthi1ee", [false, true]),
        (
            "d5:filesle12:meta versioni2e12:piece lengthi1ee",
            [true, true],
        ),
        ("d5:fileslee", [true, false]),
    ] {
        let parsed = parse_info_bytes(sha1(raw.as_bytes()), raw.as_bytes()).unwrap();
        let info = parsed.info();
        assert_eq!([info.has_v1(), info.has_v2()], versions, "{raw}");
        assert!(!info.is_dir());
        assert_eq!(files(info), [(String::new(), 0)]);
        assert_eq!(info.total_length(), 0);
    }
}

/// The size of what may be saved under this hash, or why nothing may be.
fn admit(hash: [u8; 20], raw: &[u8]) -> Result<u64, Reason> {
    let admitted = CheckedInfo::new(hash, raw)
        .and_then(CheckedInfo::admit)
        .map_err(|error| error.reason())?;
    assert_eq!(admitted.info_hash(), hash);
    assert_eq!(admitted.size(), admitted.info().total_length());
    Ok(admitted.size())
}

const fn unwanted(name: bool, small: bool, text: bool) -> Result<u64, Reason> {
    Err(Reason::Unwanted(Unwanted { name, small, text }))
}

#[test]
fn a_torrent_is_saved_under_the_hash_of_its_own_version() {
    let v1 = synthetic_v1();
    assert_eq!(admit(sha1(&v1), &v1), Ok(4_096));

    let other_hash = Err(Reason::Odd(Odd {
        hash: true,
        size: false,
        files: false,
    }));
    let short = |raw: &[u8]| -> [u8; 20] { sha256(raw)[..20].try_into().unwrap() };
    assert_eq!(admit(short(&v1), &v1), other_hash);

    let v2 = extract_info_dictionary(PURE_V2_TORRENT);
    let size = admit(short(v2), v2).unwrap();
    assert!(size > 0);
    // Its SHA-1 is not its hash, whoever announces it so.
    assert_eq!(admit(sha1(v2), v2), other_hash);

    let hybrid = extract_info_dictionary(HYBRID_TORRENT);
    let size = admit(short(hybrid), hybrid);
    assert!(size.is_ok());
    assert_eq!(admit(sha1(hybrid), hybrid), size);
}

/// The Go app names the same three for this one, see `request_meta_info_parity.rs` of the crawler.
#[test]
fn every_rule_that_a_torrent_breaks_is_said() {
    let raw = encoded_dict(vec![
        entry(b"length", encoded_integer(0)),
        entry(b"name", encoded_bytes(&[0xff])),
    ]);
    assert_eq!(admit(sha1(&raw), &raw), unwanted(true, true, true));
}

#[test]
fn a_name_has_at_least_8_bytes_and_a_torrent_1024() {
    for (length, name, expected) in [
        // Four letters are eight bytes.
        (MIN_LENGTH, "éééé", Ok(1_024)),
        (MIN_LENGTH, "1234567", unwanted(true, false, false)),
        (MIN_LENGTH - 1, "12345678", unwanted(false, true, false)),
    ] {
        let raw = encoded_dict(vec![
            entry(b"length", encoded_integer(length)),
            entry(b"name", encoded_bytes(name.as_bytes())),
        ]);
        assert_eq!(admit(sha1(&raw), &raw), expected, "{name}");
    }
}

#[test]
fn only_the_name_that_is_shown_has_to_be_text() {
    let no_text = &[0xff; 8][..];
    for (name, name_utf8, expected) in [
        (no_text, &b"valid-utf8-name"[..], Ok(1_024)),
        (b"valid-raw-name", no_text, unwanted(false, false, true)),
        (
            b"valid-raw-name",
            b"nul\0name",
            unwanted(false, false, true),
        ),
    ] {
        let raw = encoded_dict(vec![
            entry(b"length", encoded_integer(MIN_LENGTH)),
            entry(b"name", encoded_bytes(name)),
            entry(b"name.utf-8", encoded_bytes(name_utf8)),
        ]);
        assert_eq!(admit(sha1(&raw), &raw), expected);
    }
}

#[test]
fn only_the_paths_that_are_shown_have_to_be_text() {
    for (path, path_utf8, expected) in [
        (&[0xff][..], &b"valid.bin"[..], Ok(1_024)),
        (b"ignored-raw.bin", &[0xff], unwanted(false, false, true)),
        (
            b"ignored-raw.bin",
            b"nul\0path",
            unwanted(false, false, true),
        ),
    ] {
        let raw = encoded_dict(vec![
            entry(
                b"files",
                encoded_list(vec![v1_file(MIN_LENGTH, &[path], &[path_utf8])]),
            ),
            entry(b"name", encoded_bytes(b"valid-root")),
        ]);
        assert_eq!(admit(sha1(&raw), &raw), expected);
    }
}

#[test]
fn every_name_in_a_file_tree_has_to_be_text() {
    let leaf = || v2_leaf(MIN_LENGTH, &[0x11; 32]);
    let below = |name: &[u8]| encoded_dict(vec![entry(name, leaf())]);
    let no_text = unwanted(false, false, true);
    for (tree, expected) in [
        (vec![(&b"valid"[..], leaf())], Ok(1_024)),
        (vec![(b"valid", leaf()), (&[0xff], leaf())], no_text),
        (vec![(&[0xff], below(b"valid"))], no_text),
        (vec![(b"valid", below(b"nul\0"))], no_text),
    ] {
        let raw = named_v2_info(b"valid-v2-name", 16, tree);
        let hash = sha256(&raw)[..20].try_into().unwrap();
        assert_eq!(
            admit(hash, &raw),
            expected,
            "{}",
            String::from_utf8_lossy(&raw)
        );
    }
}

/// Whoever sends them has what everybody else has too. So these are not the fault of a peer.
#[test]
fn it_is_said_why_bytes_with_the_right_hash_cannot_be_read() {
    let deep = [
        vec![b'l'; MAX_INFO_NESTING_DEPTH + 1],
        vec![b'e'; MAX_INFO_NESTING_DEPTH + 1],
    ]
    .concat();
    for (raw, why) in [
        (&b""[..], Unreadable::Empty),
        (b"d4:name", Unreadable::Bencode),
        (&deep, Unreadable::Bencode),
        (b"dede", Unreadable::Trailing),
        (b"d4:namei1ee", Unreadable::Field),
        (b"d6:lengthi-1ee", Unreadable::Field),
        (b"d5:filesldeee", Unreadable::Field),
        (b"d12:meta versioni2ee", Unreadable::Field),
        (b"d12:meta versioni3ee", Unreadable::Version),
    ] {
        let expected = Err(Reason::Unreadable(why));
        assert_eq!(
            admit(sha1(raw), raw),
            expected,
            "{}",
            String::from_utf8_lossy(raw)
        );
    }
    let too_large = ParseInfoError::TooLarge.reason();
    assert_eq!(too_large, Reason::Unreadable(Unreadable::TooLarge));
}

#[test]
fn bytes_with_another_hash_say_nothing_about_the_torrent() {
    assert_eq!(admit([0; 20], b"d4:name"), Err(Reason::Peer));
}

/// The info of files that are all in the same directory, inside of others.
fn shared_dirs(dirs: &[&str], files: usize) -> Vec<u8> {
    let mut raw = b"d9:file treed".to_vec();
    for dir in dirs {
        raw.extend(format!("{}:{dir}d", dir.len()).into_bytes());
    }
    for file in 0..files {
        raw.extend(format!("10:{file:06}.jpgd0:d6:lengthi123456eee").into_bytes());
    }
    raw.extend(vec![b'e'; dirs.len() + 1]);
    raw.extend_from_slice(b"12:meta versioni2e4:name9:some name12:piece lengthi16384ee");
    raw
}

/// The Go app has the same cases in `parse_test.go`, and the same length is the first refused one there.
#[test]
fn the_cost_of_a_file_tree_is_limited_by_the_size_of_the_info() {
    const FILES: usize = 10_000;
    const FIRST_REFUSED: usize = 411;

    let raw = shared_dirs(&[&"x".repeat(FIRST_REFUSED - 1)], FILES);
    let checked = CheckedInfo::new(sha1(&raw), &raw).expect("just below the limit");
    let path = FIRST_REFUSED - 1 + 1 + "000000.jpg".len() + 1;
    let files = FILES * (700 + 2 * 32 + 3 * path);
    assert_eq!(checked.cost(), 2 * raw.len() + 2 * 1024 + files);
    let parsed = checked.decode().expect("just below the limit");
    assert_eq!(parsed.info().files().count(), FILES);

    // That it is refused at once doesn't take the memory for it.
    for (dir, files) in [(FIRST_REFUSED, FILES), (5_000_000, 20_000)] {
        let raw = shared_dirs(&[&"x".repeat(dir)], files);
        let refused = CheckedInfo::new(sha1(&raw), &raw);
        assert_eq!(refused.err(), Some(ParseInfoError::TooLarge));
    }
}

/// The Go app has the same cases in `decode_test.go`.
#[test]
fn infos_that_only_look_small_are_refused() {
    const SIZE: usize = 2_000_000;
    let repeat = |text: &str| text.repeat(SIZE / text.len());
    let numbered = |value: &str, count: usize| -> String {
        (0..count).map(|i| format!("7:{i:07}{value}")).collect()
    };
    let v1 = "4:name9:some name12:piece lengthi16384e6:pieces0:e";
    let v2 = "12:meta versioni2e4:name9:some name12:piece lengthi16384ee";
    let one_each = format!("{}d0:d6:lengthi5eee{}", "d1:a".repeat(30), "e".repeat(30));
    for raw in [
        format!("d5:filesl{}e{v1}", repeat("de")),
        format!("d5:filesl{}e{v1}", repeat("d6:lengthi5ee")),
        format!("d5:filesl{}e{v1}", repeat("d6:lengthi5e4:pathlee")),
        format!("d5:filesl{}e{v1}", repeat("d4:pathl1:aee")),
        format!("d9:file treed{}e{v2}", numbered("de", SIZE / 12)),
        format!("d9:file treed{}e{v2}", numbered("d0:dee", SIZE / 15)),
        format!("d9:file treed{}e{v2}", numbered(&one_each, SIZE / 180)),
    ] {
        let raw = raw.as_bytes();
        assert!(parse_info_bytes(sha1(raw), raw).is_err());
    }

    // What nobody reads costs nothing but its bytes.
    for value in ["le", "de", "0:", "i1e", "d0:0:e", "9:123456789"] {
        let raw = format!("d1:al{}e6:lengthi5000e{v1}", repeat(value));
        let checked = CheckedInfo::new(sha1(raw.as_bytes()), raw.as_bytes()).unwrap();
        assert_eq!(checked.cost(), 2 * raw.len());
    }
}

#[test]
fn a_file_tree_with_very_many_files_is_accepted() {
    let raw = shared_dirs(
        &[
            "A collection of many small pictures from several years (complete, 2001-2024)",
            "Pictures that somebody has sorted by the place where they were taken",
            "2014 - some city with a long name, second visit",
        ],
        200_000,
    );
    let parsed = parse_info_bytes(sha1(&raw), &raw).expect("a large info");
    assert_eq!(parsed.info().files().count(), 200_000);
}

/// The files of a v1 info share nothing: each has its whole path, however long the name of the info is.
#[test]
fn a_long_name_does_not_count_for_the_files_of_a_v1_info() {
    let mut raw = b"d5:filesl".to_vec();
    raw.extend(b"d6:lengthi123456e4:pathl8:some dir8:some.jpgee".repeat(10_000));
    raw.extend(b"e4:name1000000:");
    raw.extend(vec![b'x'; 1_000_000]);
    raw.extend(b"12:piece lengthi16384e6:pieces0:e");
    let parsed = parse_info_bytes(sha1(&raw), &raw).expect("a v1 info");
    assert_eq!(parsed.info().files().count(), 10_000);
}

#[test]
fn an_invalid_field_in_a_file_tree_is_named_with_its_path() {
    let raw = b"d9:file treed1:ad1:bd0:d6:length1:xeeee12:meta versioni2ee";
    match parse_info_bytes(sha1(raw), raw) {
        Err(ParseInfoError::InvalidField { field, .. }) => {
            assert_eq!(field.as_str(), "info.file tree.a.b.<properties>.length");
        }
        other => panic!("{other:?}"),
    }
}

/// Whoever keeps the error, or logs it, gets no more than a line of what a peer has sent.
#[test]
fn an_error_is_short_whatever_the_names_are() {
    for name in ["x", "\n", "\u{1b}[2J", "é", "🖖"] {
        let name = name.repeat(1_000_000 / name.len());
        let raw = format!(
            "d9:file treed{}:{name}d0:d6:length1:xeee12:meta versioni2ee",
            name.len()
        );
        let error = parse_info_bytes(sha1(raw.as_bytes()), raw.as_bytes()).unwrap_err();
        assert!(
            matches!(
                error,
                ParseInfoError::InvalidField {
                    expected: "an integer",
                    ..
                }
            ),
            "{error}"
        );
        for text in [error.to_string(), format!("{error:?}")] {
            assert!(text.len() < 200, "{text}");
            assert!(!text.contains(char::is_control), "{text}");
        }
    }
}
