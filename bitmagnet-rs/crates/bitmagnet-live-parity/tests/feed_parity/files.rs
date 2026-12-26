//! How many files a torrent has: the one number of an item that may differ from Go's.
//!
//! Go shows the length of the list. Rust shows the number that is saved with the torrent, and the length
//! of the list if there is none. So each item is compared with what the database has, and the number is
//! taken out only where it differs for exactly that reason.

use std::collections::HashMap;

use bitmagnet_campaign::{Refusal, Seen};

/// What the database says about the files of a torrent.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Files {
    pub(crate) saved: Option<u32>,
    pub(crate) in_list: u32,
}

impl Files {
    fn go(self) -> Option<String> {
        (self.in_list > 0).then(|| self.in_list.to_string())
    }

    fn rust(self) -> Option<String> {
        match self.saved {
            None | Some(0) => self.go(),
            Some(saved) => Some(saved.to_string()),
        }
    }
}

/// By info hash, as the feed writes it.
pub(crate) type FilesOf = HashMap<String, Files>;

/// Both feeds without the numbers that differ, if both say what they have to say.
pub(crate) fn without_differences(
    go: &str,
    rust: &str,
    files_of: &FilesOf,
    seen: &mut Seen,
) -> Result<(String, String), Refusal> {
    // The feeds may have different items or put them in a different order. Check each number
    // against the torrent that the item itself names, including any items the other side lacks.
    let mut checked = |text, whose, number: fn(Files) -> Option<String>| {
        let mut feed = items(text);
        for item in feed.iter_mut().skip(1) {
            let Some(files) = value(item, "infohash").and_then(|hash| files_of.get(hash)) else {
                return Err(Refusal::new("an item is about no torrent", item));
            };
            if value(item, FILES) != number(*files).as_deref() {
                let reason = format!("{whose} says another number of files");
                return Err(Refusal::new(reason, format!("{files:?}: {item}")));
            }
            if files.go() != files.rust() {
                seen.mark(true, "another number of files than the list has");
                if let Some((from, to)) = place(item, FILES) {
                    item.replace_range(from..to, "");
                }
            }
        }
        Ok(feed.concat())
    };
    Ok((
        checked(go, "Go", Files::go)?,
        checked(rust, "Rust", Files::rust)?,
    ))
}

/// A torrent can have a row for each of two categories. Keep both, in the order received.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Row<'a> {
    hash: &'a str,
    pub(crate) date: &'a str,
    pub(crate) category: &'a str,
}

pub(crate) fn page(text: &str) -> Option<Vec<Row<'_>>> {
    if !text.contains("<channel>") || !text.contains("</channel>") {
        return None;
    }
    text.split(ITEM)
        .skip(1)
        .map(|item| {
            Some(Row {
                hash: value(item, "infohash")?,
                date: value(item, "publishdate")?,
                category: value(item, "category")?,
            })
        })
        .collect()
}

const FILES: &str = "files";
const ITEM: &str = "<item>";

/// What comes before the first item, and the items. No text of a torrent has a tag, as it is escaped.
fn items(feed: &str) -> Vec<String> {
    let mut parts = feed.split(ITEM);
    let first = parts.next().unwrap_or_default().to_owned();
    let items = parts.map(|item| format!("{ITEM}{item}"));
    [first].into_iter().chain(items).collect()
}

const ATTRIBUTE: &str = "<torznab:attr name=\"";

/// Where an attribute of an item begins, and where the next tag of the item does.
fn place(item: &str, name: &str) -> Option<(usize, usize)> {
    let from = item.find(&format!("{ATTRIBUTE}{name}\""))?;
    let after = from + ATTRIBUTE.len();
    let next = [ATTRIBUTE, "</item>"].map(|tag| item[after..].find(tag));
    Some((from, after + next.into_iter().flatten().min()?))
}

fn value<'a>(item: &'a str, name: &str) -> Option<&'a str> {
    let (from, to) = place(item, name)?;
    let (_, value) = item[from..to].split_once(" value=\"")?;
    value.split_once('"').map(|(value, _)| value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A feed of one torrent for each number, with one more attribute behind it.
    fn feed(numbers: &[Option<u32>], year: u32) -> String {
        let attribute = |name, value| {
            format!("      <torznab:attr name=\"{name}\" value=\"{value}\"></torznab:attr>\n")
        };
        let item = |(torrent, number): (usize, &Option<u32>)| {
            let hash = format!("      <torznab:attr name=\"infohash\" value=\"{torrent}\"/>\n");
            let files = number
                .map(|number| attribute(FILES, number))
                .unwrap_or_default();
            format!(
                "    <item>\n{hash}{files}{}    </item>\n",
                attribute("year", year)
            )
        };
        let items: String = numbers.iter().enumerate().map(item).collect();
        format!("<channel>\n{items}</channel>")
    }

    /// Whether both feeds count as the same.
    fn compared(go: &str, rust: &str) -> Result<bool, String> {
        let files = [
            // As it should be, a list that lost a file, a list that is too long, and no number.
            (Some(35), 30),
            (Some(12_000), 0),
            (None, 4),
            (Some(0), 4),
            (None, 0),
            (Some(3), 3),
        ];
        let files = files.map(|(saved, in_list)| Files { saved, in_list });
        let numbered = files.into_iter().enumerate();
        let files_of = numbered
            .map(|(at, files)| (at.to_string(), files))
            .collect();
        let compared = without_differences(go, rust, &files_of, &mut Seen::nothing());
        let same = compared.map(|(go, rust)| go == rust);
        same.map_err(|refusal| refusal.reason().to_owned())
    }

    const GO: [Option<u32>; 6] = [Some(30), None, Some(4), Some(4), None, Some(3)];
    const RUST: [Option<u32>; 6] = [Some(35), Some(12_000), Some(4), Some(4), None, Some(3)];

    #[test]
    fn only_a_saved_number_may_differ_from_go() {
        assert_eq!(compared(&feed(&GO, 1), &feed(&RUST, 1)), Ok(true));
        // Everything else still has to be the same.
        assert_eq!(compared(&feed(&GO, 1), &feed(&RUST, 2)), Ok(false));
        // Swapping valid items still changes the page, without making either file count wrong.
        let mut other = items(&feed(&RUST, 1));
        other.swap(1, 2);
        assert_eq!(compared(&feed(&GO, 1), &other.concat()), Ok(false));
        // A wrong number on an extra item is still wrong.
        assert_eq!(
            compared(&feed(&GO[..1], 1), &feed(&[Some(35), Some(7)], 1)),
            Err("Rust says another number of files".to_owned())
        );
        assert_eq!(
            compared(&feed(&[Some(30), Some(7)], 1), &feed(&RUST[..1], 1)),
            Err("Go says another number of files".to_owned())
        );
        for torrent in 0..RUST.len() {
            // Another number, and none.
            for number in [Some(7), None] {
                let mut wrong = RUST;
                wrong[torrent] = number;
                let refused = "Rust says another number of files".to_owned();
                if wrong != RUST {
                    assert_eq!(compared(&feed(&GO, 1), &feed(&wrong, 1)), Err(refused));
                }
                let mut wrong = GO;
                wrong[torrent] = number;
                let refused = "Go says another number of files".to_owned();
                if wrong != GO {
                    assert_eq!(compared(&feed(&wrong, 1), &feed(&RUST, 1)), Err(refused));
                }
            }
        }
    }
}
