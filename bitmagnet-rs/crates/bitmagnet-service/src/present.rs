//! How values are shown: labels, their order, and links. The same for every transport.

use std::cmp::Ordering;

use bitmagnet_model::{file_extension_from_path, FilesStatus, InfoHash, Torrent, UnixMicros};
use chrono::{DateTime, SecondsFormat, Utc};

use bitmagnet_search_query::{
    AggregationItem, Aggregations, Episodes, SearchResultItem, TorrentContentFacet,
};

/// The extensions of a torrent's files, each once. A torrent that is a file has no list of files,
/// so its name says which one it is.
#[must_use]
pub fn file_extensions(torrent: &Torrent) -> Vec<String> {
    match torrent.files_status {
        FilesStatus::Single => file_extension_from_path(&torrent.name)
            .into_iter()
            .collect(),
        _ => torrent.file_extensions.clone(),
    }
}

/// Compares labels as Go's `natsort` does: runs of digits by their value.
#[must_use]
pub fn natural_cmp(left: &str, right: &str) -> Ordering {
    let mut left = left.chars().peekable();
    let mut right = right.chars().peekable();
    loop {
        match (left.peek(), right.peek()) {
            (None, None) => return Ordering::Equal,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (Some(a), Some(b)) if a.is_ascii_digit() && b.is_ascii_digit() => {
                let a = take_digit_run(&mut left);
                let b = take_digit_run(&mut right);
                let a_trimmed = a.trim_start_matches('0');
                let b_trimmed = b.trim_start_matches('0');
                let order = a_trimmed
                    .len()
                    .cmp(&b_trimmed.len())
                    .then_with(|| a_trimmed.cmp(b_trimmed))
                    .then_with(|| a.len().cmp(&b.len()));
                if order != Ordering::Equal {
                    return order;
                }
            }
            (Some(_), Some(_)) => {
                let a = left.next().expect("peeked character");
                let b = right.next().expect("peeked character");
                let order = a.cmp(&b);
                if order != Ordering::Equal {
                    return order;
                }
            }
        }
    }
}

/// The values of a facet in the order of their labels, with "unknown" as `None` at the end. Nothing
/// if the facet was not counted.
#[must_use]
pub fn by_label(
    counts: &Aggregations,
    facet: TorrentContentFacet,
) -> Option<Vec<(Option<&str>, &AggregationItem)>> {
    let values = counts.get(facet.key())?.items.iter();
    let mut values: Vec<_> = values
        .map(|(value, item)| {
            let unknown = value == "null" && !facet.has_names();
            ((!unknown).then_some(value.as_str()), item)
        })
        .collect();
    values.sort_by(|(left, left_item), (right, right_item)| {
        left.is_none()
            .cmp(&right.is_none())
            .then_with(|| natural_cmp(&left_item.label, &right_item.label))
    });
    Some(values)
}

fn take_digit_run(iter: &mut std::iter::Peekable<std::str::Chars<'_>>) -> String {
    let mut out = String::new();
    while iter.peek().is_some_and(char::is_ascii_digit) {
        out.push(iter.next().expect("peeked digit"));
    }
    out
}

/// The magnet link of a torrent, with its v1 and v2 identities.
#[must_use]
pub fn magnet_uri(item: &SearchResultItem) -> String {
    let Torrent { name, size, .. } = &item.torrent;
    magnet(
        item.info_hash,
        item.info_hash_v1,
        item.info_hash_v2,
        name,
        *size,
    )
}

/// As [`magnet_uri`], for a torrent that no search has found.
pub(crate) fn magnet(
    info_hash: InfoHash,
    v1: Option<[u8; 20]>,
    v2: Option<[u8; 32]>,
    name: &str,
    size: u64,
) -> String {
    let mut topics = Vec::with_capacity(2);
    if let Some(v1) = v1 {
        topics.push(format!("xt=urn:btih:{}", bytes_hex(&v1)));
    } else if v2.is_none() {
        topics.push(format!("xt=urn:btih:{info_hash}"));
    }
    if let Some(v2) = v2 {
        topics.push(format!("xt=urn:btmh:1220{}", bytes_hex(&v2)));
    }
    format!(
        "magnet:?{}&dn={}&xl={size}",
        topics.join("&"),
        query_escape(name)
    )
}

/// The name of a language in English, by its code.
#[must_use]
pub fn language_name(code: &str) -> Option<&'static str> {
    let names = TorrentContentFacet::Language.fixed_values()?;
    names
        .iter()
        .find_map(|(known, name)| (*known == code).then_some(*name))
}

/// Escapes as Go's `url.QueryEscape` does.
#[must_use]
pub fn query_escape(value: &str) -> String {
    use std::fmt::Write;
    value
        .as_bytes()
        .iter()
        .fold(String::new(), |mut out, byte| {
            match byte {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    out.push(char::from(*byte));
                }
                b' ' => out.push('+'),
                _ => write!(out, "%{byte:02X}").expect("writing to String cannot fail"),
            }
            out
        })
}

/// Lowercase hex.
#[must_use]
pub fn bytes_hex<const N: usize>(value: &[u8; N]) -> String {
    use std::fmt::Write;
    value
        .iter()
        .fold(String::with_capacity(N * 2), |mut out, byte| {
            write!(out, "{byte:02x}").expect("writing to String cannot fail");
            out
        })
}

/// For example `S01-03, S05E01-02,E07`.
#[must_use]
pub fn episodes_label(episodes: &Episodes) -> String {
    let whole = episodes
        .0
        .iter()
        .filter_map(|(season, values)| values.is_empty().then_some(*season))
        .collect::<Vec<_>>();
    let mut whole_labels = std::collections::BTreeMap::new();
    for (start, end) in contiguous_ranges(&whole) {
        whole_labels.insert(start, format!("S{}", format_range(start, end)));
    }
    episodes
        .0
        .iter()
        .filter_map(|(season, values)| {
            if values.is_empty() {
                whole_labels.get(season).cloned()
            } else {
                let mut values = values.clone();
                values.sort_unstable();
                values.dedup();
                let parts = contiguous_ranges(&values)
                    .into_iter()
                    .map(|(start, end)| format!("E{}", format_range(start, end)))
                    .collect::<Vec<_>>()
                    .join(",");
                Some(format!("S{season:02}{parts}"))
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Writes a moment as Go does (`time.RFC3339Nano`): only the digits of a second that matter.
#[must_use]
pub fn rfc3339(moment: DateTime<Utc>) -> String {
    let text = moment.to_rfc3339_opts(SecondsFormat::Nanos, true);
    let digits = text.trim_end_matches('Z').trim_end_matches('0');
    format!("{}Z", digits.trim_end_matches('.'))
}

/// Writes a moment from the database. `None` is a year that chrono does not have.
#[must_use]
pub fn rfc3339_micros(moment: UnixMicros) -> Option<String> {
    DateTime::from_timestamp_micros(moment.0).map(rfc3339)
}

fn contiguous_ranges(values: &[i32]) -> Vec<(i32, i32)> {
    let Some(&first) = values.first() else {
        return Vec::new();
    };
    let mut ranges = Vec::new();
    let (mut start, mut end) = (first, first);
    for &value in &values[1..] {
        if value == end + 1 {
            end = value;
        } else {
            ranges.push((start, end));
            (start, end) = (value, value);
        }
    }
    ranges.push((start, end));
    ranges
}

fn format_range(start: i32, end: i32) -> String {
    if start == end {
        format!("{start:02}")
    } else {
        format!("{start:02}-{end:02}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_moment_keeps_only_the_digits_that_matter() {
        for (input, expected) in [
            ("2024-06-01T00:00:00Z", "2024-06-01T00:00:00Z"),
            ("2024-06-01T10:20:30Z", "2024-06-01T10:20:30Z"),
            ("2024-06-01T00:00:00.123Z", "2024-06-01T00:00:00.123Z"),
            ("2024-06-01T00:00:00.123400Z", "2024-06-01T00:00:00.1234Z"),
            (
                "2024-06-01T00:00:00.123456789Z",
                "2024-06-01T00:00:00.123456789Z",
            ),
        ] {
            assert_eq!(rfc3339(input.parse().expect("a moment")), expected);
        }
        // Before 1970 the fraction still counts forward.
        assert_eq!(
            rfc3339_micros(UnixMicros(-250_000)).as_deref(),
            Some("1969-12-31T23:59:59.75Z")
        );
        assert_eq!(rfc3339_micros(UnixMicros(i64::MAX)), None);
    }
}
