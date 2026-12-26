//! What a line of an import becomes.

use bitmagnet_import_lines::Line;
use bitmagnet_importer::{Item, Record, LONGEST_TEXT};
use bitmagnet_model::ContentType;
use bitmagnet_release::{Video3D, VideoCodec, VideoModifier, VideoResolution, VideoSource};

const HASH: &str = "0123456789abcdef0123456789abcdef01234567";

fn read(line: impl AsRef<[u8]>) -> Result<Option<Record>, String> {
    Record::read(&Line::Whole(line.as_ref().to_vec())).map_err(|refusal| refusal.to_string())
}

/// The item of a line with a hash and these fields, and whether it has lost its hints.
fn with(fields: &str) -> (Item, bool) {
    let line = format!(r#"{{"infoHash":"{HASH}",{fields}}}"#);
    match read(&line) {
        Ok(Some(record)) => (record.item, record.lost_hints),
        other => panic!("{line}: {other:?}"),
    }
}

/// Why a line with a hash and these fields is refused.
fn refused(fields: &str) -> String {
    let line = format!(r#"{{"infoHash":"{HASH}",{fields}}}"#);
    let refusal = read(&line).expect_err(&line);
    assert!(!refusal.contains(char::is_control), "{refusal:?}");
    refusal
}

/// The example of the guide, with every field that there is.
#[test]
fn a_whole_line() {
    let (item, lost_hints) = with(
        r#""source":"rarbg","name":"Some.Film.1999","size":123,"private":true,
           "contentType":"movie","contentSource":"imdb","contentId":"tt0123456","title":"Some Film",
           "releaseDate":"1999-01-02","releaseYear":1999,"episodes":{"1":{"2":{},"10":{}},"3":{}},
           "videoResolution":"V1080p","videoSource":"BluRay","videoCodec":"x264","video3D":"V3D",
           "videoModifier":"REMUX","releaseGroup":"GROUP","publishedAt":"2020-01-02T03:04:05+01:00",
           "somethingElse":[1,{"a":null}]"#,
    );
    assert!(!lost_hints);
    assert_eq!(hex::encode(item.info_hash), HASH);
    assert_eq!((item.name.as_str(), item.size), ("Some.Film.1999", 123));
    assert_eq!((item.source.as_str(), item.private), ("rarbg", true));
    let published = item.published_at.expect("a time").to_rfc3339();
    assert_eq!(published, "2020-01-02T02:04:05+00:00");
    let hint = item.hint.expect("a hint");
    assert_eq!(hint.content_type, ContentType::Movie);
    assert_eq!(hint.content_source.as_deref(), Some("imdb"));
    assert_eq!(hint.content_id.as_deref(), Some("tt0123456"));
    assert_eq!(hint.title.as_deref(), Some("Some Film"));
    assert_eq!(hint.release_year, Some(1999));
    let episodes = r#"{"1":{"2":{},"10":{}},"3":{}}"#;
    assert_eq!(hint.episodes.as_deref(), Some(episodes));
    assert_eq!(hint.video_resolution, Some(VideoResolution::V1080p));
    assert_eq!(hint.video_source, Some(VideoSource::Bluray));
    assert_eq!(hint.video_codec, Some(VideoCodec::X264));
    assert_eq!(hint.video_3d, Some(Video3D::V3D));
    assert_eq!(hint.video_modifier, Some(VideoModifier::Remux));
    assert_eq!(hint.release_group.as_deref(), Some("GROUP"));
}

/// Only the hash is needed. What else can be missing can be `null` too.
#[test]
fn a_line_with_nothing_but_a_hash() {
    let nulls = r#""name":null,"size":null,"private":null,"source":null,"publishedAt":null,
        "contentType":null,"contentSource":null,"contentId":null,"title":null,"releaseYear":null,
        "episodes":null,"videoResolution":null,"videoSource":null,"videoCodec":null,"video3D":null,
        "videoModifier":null,"releaseGroup":null"#;
    for fields in [r#""other":1"#, nulls] {
        let (item, lost_hints) = with(fields);
        assert_eq!((item.name.as_str(), item.source.as_str()), ("", ""));
        assert_eq!((item.size, item.private), (0, false));
        assert_eq!((item.published_at, item.hint), (None, None));
        assert!(!lost_hints);
    }
}

#[test]
fn a_line_without_anything_is_blank() {
    for line in ["", " ", "\r", "\t \r"] {
        assert_eq!(read(line), Ok(None), "{line:?}");
    }
}

#[test]
fn names_count_in_any_case_and_the_last_value_counts() {
    let (item, _) = with(r#""NAME":"a","Name":"b","SiZe":1,"size":2"#);
    assert_eq!((item.name.as_str(), item.size), ("b", 2));
    // A null leaves a field as it is only if it can't be empty.
    let (item, _) = with(r#""name":"a","name":null,"contentType":"xxx","contentType":null"#);
    assert_eq!((item.name.as_str(), item.hint), ("a", None));
}

#[test]
fn a_hash_can_be_written_in_three_ways() {
    let upper = HASH.to_uppercase();
    for hash in [HASH.to_owned(), format!("0x{HASH}"), upper] {
        let Ok(Some(Record { item, .. })) = read(format!(r#"{{"infohash":"{hash}"}}"#)) else {
            panic!("{hash} is refused");
        };
        assert_eq!(hex::encode(item.info_hash), HASH);
    }
}

#[test]
fn enums_count_in_any_case() {
    let (item, _) = with(r#""contentType":"TV_Show","videoResolution":"v2160P""#);
    let hint = item.hint.expect("a hint");
    assert_eq!(hint.content_type, ContentType::TvShow);
    assert_eq!(hint.video_resolution, Some(VideoResolution::V2160p));
}

#[test]
fn text_that_is_not_quite_text() {
    // One mark for each byte that is not UTF-8, and one for half a surrogate pair.
    let mut line = format!(r#"{{"infoHash":"{HASH}","name":"a"#).into_bytes();
    line.extend(b"\xFF\xE2\x82z\\ud83d-\\ud83c\\udfac\"}");
    let Ok(Some(Record { item, .. })) = read(&line) else {
        panic!("{:?} is refused", String::from_utf8_lossy(&line));
    };
    assert_eq!(item.name, "a\u{fffd}\u{fffd}\u{fffd}z\u{fffd}-🎬");
}

#[test]
fn a_whole_number_can_stand_for_a_text() {
    let (item, _) =
        with(r#""contentType":"movie","contentSource":"tmdb","contentId":12,"title":1917"#);
    let hint = item.hint.expect("a hint");
    assert_eq!(hint.content_id.as_deref(), Some("12"));
    assert_eq!(hint.title.as_deref(), Some("1917"));
}

#[test]
fn episodes_are_written_in_one_way() {
    for (given, written) in [
        (r#"{}"#, "{}"),
        (r#"{"01":null}"#, r#"{"1":{}}"#),
        (
            r#"{"10":{},"9":{"3":null,"02":{}}}"#,
            r#"{"9":{"2":{},"3":{}},"10":{}}"#,
        ),
    ] {
        let (item, _) = with(&format!(r#""contentType":"tv_show","episodes":{given}"#));
        assert_eq!(
            item.hint.expect("a hint").episodes.as_deref(),
            Some(written)
        );
    }
}

#[test]
fn hints_without_a_content_type_are_lost_and_that_is_said() {
    let (item, lost_hints) = with(r#""title":"a""#);
    assert_eq!((item.hint, lost_hints), (None, true));
    let (_, lost_hints) = with(r#""title":"a","contentType":"movie""#);
    assert!(!lost_hints);
}

#[test]
fn a_text_has_a_limit() {
    let text = |bytes| "é".repeat(bytes / 2) + &"x".repeat(bytes % 2);
    let (item, _) = with(&format!(r#""name":"{}""#, text(LONGEST_TEXT)));
    assert_eq!(item.name.len(), LONGEST_TEXT);
    for field in [
        "name",
        "source",
        "contentSource",
        "contentId",
        "title",
        "releaseGroup",
    ] {
        let refusal = refused(&format!(r#""{field}":"{}""#, text(LONGEST_TEXT + 1)));
        let expected = format!("`{field}` has 1001 bytes, and at most 1000 are allowed");
        assert_eq!(refusal, expected);
    }
}

/// Every reason names its field, and is one short line whatever stands there.
#[test]
fn what_is_refused_and_why() {
    for (fields, reason) in [
        (
            r#""size":-1"#,
            r#"`size` has to be a whole number from 0 to 9223372036854775807, not "-1""#,
        ),
        (r#""size":9223372036854775808"#, "`size` has to be"),
        (r#""size":1.5"#, r#"not "1.5""#),
        (r#""size":"12""#, r#"not "12""#),
        (r#""private":1"#, "`private` has to be true or false"),
        (r#""name":[1]"#, r#"`name` has to be a text, not "[1]""#),
        (r#""name":1.5"#, "`name` has to be a text"),
        (r#""name":"a\u0000b""#, "`name` has a null character"),
        (
            r#""publishedAt":"2020-01-02""#,
            "`publishedAt` has to be a time such as",
        ),
        (
            r#""contentType":"film""#,
            r#"`contentType` has to be one of movie, tv_show, "#,
        ),
        (r#""contentType":"""#, r#"not """#),
        (r#""contentType":7"#, "`contentType` has to be one of"),
        (r#""videoCodec":"a\nb""#, r#"not "a\nb""#),
        (r#""releaseYear":70000"#, "`releaseYear` has to be"),
        (
            r#""episodes":[1]"#,
            "`episodes` has to be seasons with their episodes",
        ),
        (r#""episodes":{"a":{}}"#, "`episodes`"),
        (r#""episodes":{"1":{"2":3}}"#, "`episodes`"),
        (
            r#""contentType":"tv_show","episodes":{"70000":{}}"#,
            "`episodes`",
        ),
        (
            r#""contentType":"movie","contentSource":"imdb""#,
            "it has a `contentSource` and no `contentId`",
        ),
        (
            r#""contentType":"movie","contentSource":"IMDB","contentId":"tt1""#,
            r#"`contentSource` has to be one of imdb, tmdb, tvdb, not "IMDB""#,
        ),
        (
            r#""contentType":"movie","contentSource":"imdb","contentId":"../tt1""#,
            "`contentId` has to be letters and digits",
        ),
    ] {
        let refusal = refused(fields);
        assert!(refusal.contains(reason), "{fields}: {refusal}");
    }
}

#[test]
fn a_line_without_a_torrent_is_refused() {
    let zeros = format!(r#"{{"infoHash":"{}"}}"#, "0".repeat(40));
    for line in [r#"{"name":"a"}"#, r#"{"infoHash":null}"#, zeros.as_str()] {
        assert_eq!(read(line), Err("it has no `infoHash`".to_owned()));
    }
    let hash = r#"{"infoHash":"0123"}"#;
    let expected = r#"`infoHash` has to be 40 hexadecimal digits, not "0123""#;
    assert_eq!(read(hash), Err(expected.to_owned()));
    let half = format!(r#"{{"infoHash":"{HASH}""#);
    for line in [
        half.as_str(),
        "x",
        "[]",
        "12",
        r#"{"a":1}{"b":2}"#,
        r#"{"a":1,}"#,
    ] {
        let refusal = read(line).expect_err(line);
        assert!(
            refusal.starts_with("not a JSON object: "),
            "{line}: {refusal}"
        );
        assert!(!refusal.contains("at line"), "{line}: {refusal}");
    }
    let long = format!(r#""{}""#, "a\\n".repeat(20_000));
    let refusal = read(long).expect_err("a text is no object");
    assert!(
        refusal.chars().count() < 200 && !refusal.contains('\n'),
        "{refusal}"
    );
    let refusal = Record::read(&Line::TooLong)
        .expect_err("too long")
        .to_string();
    assert_eq!(refusal, "it has more than 65536 bytes");
}
