//! About how much memory an info takes at most, from the time when it is decoded until it is saved.
//!
//! A file has its entry in the info, a row to save, and an entry in the list that is saved with the
//! torrent. The numbers are those of the Go app, so both refuse the same infos. That they are
//! enough here too is checked by `persist_torrent_cost.rs` of the crawler.

use bendy::decoding::Object;

use crate::{bencode_error, skip, ParseInfoError};

const FILE_COST: usize = 700;
const PATH_PART_COST: usize = 32;
const PATH_TEXT_COST: usize = 3;
const DIR_COST: usize = 1024;

/// The cost is limited by the size of the info. The files of real torrents have over 40 bytes each,
/// which is 20 for each byte. In a file tree the names of the directories are there once and count
/// for each of their files, but the entry of a file that is not empty has over 80 bytes.
const MAX_COST_PER_BYTE: usize = 48;
const FREE_COST: usize = 4 * 1024 * 1024;

/// Ends as soon as the cost is too high for the size. It says nothing about a value of the wrong
/// type: that is found when the info is decoded.
pub(crate) fn of_info(info: Object<'_, '_>, size: usize) -> Result<usize, ParseInfoError> {
    let mut meter = Meter {
        cost: 0,
        limit: FREE_COST + MAX_COST_PER_BYTE * size,
    };
    meter.add(2 * size)?;
    each_pair(info, |key, value| match key {
        b"files" => each_item(value, |file| meter.add_file(file)),
        b"file tree" => meter.add_tree(value, 0, 0),
        _ => skip(value),
    })?;
    Ok(meter.cost)
}

struct Meter {
    cost: usize,
    limit: usize,
}

impl Meter {
    fn add(&mut self, cost: usize) -> Result<(), ParseInfoError> {
        self.cost += cost;
        if self.cost > self.limit {
            return Err(ParseInfoError::TooLarge);
        }
        Ok(())
    }

    fn add_file(&mut self, file: Object<'_, '_>) -> Result<(), ParseInfoError> {
        each_pair(file, |key, value| match key {
            b"path" | b"path.utf-8" => each_item(value, |part| {
                let Object::Bytes(text) = part else {
                    return skip(part);
                };
                self.add(PATH_PART_COST + PATH_TEXT_COST * encoded_size(text))
            }),
            _ => skip(value),
        })?;
        self.add(FILE_COST)
    }

    /// Calls itself for each directory. The decoder has a limit for the nesting. All files are below
    /// `parts` names, which have `text` bytes together.
    fn add_tree(
        &mut self,
        tree: Object<'_, '_>,
        parts: usize,
        text: usize,
    ) -> Result<(), ParseInfoError> {
        let mut is_dir = false;
        each_pair(tree, |name, value| {
            if name.is_empty() {
                skip(value)?;
                return self.add(FILE_COST + PATH_PART_COST * parts + PATH_TEXT_COST * text);
            }
            if !is_dir {
                is_dir = true;
                self.add(DIR_COST)?;
            }
            self.add_tree(value, parts + 1, text + name.len() + 1)
        })
    }
}

/// How many bytes a text has in bencode.
fn encoded_size(text: &[u8]) -> usize {
    let digits = text.len().checked_ilog10().unwrap_or(0) as usize + 1;
    digits + 1 + text.len()
}

fn each_pair(
    value: Object<'_, '_>,
    mut read: impl FnMut(&[u8], Object<'_, '_>) -> Result<(), ParseInfoError>,
) -> Result<(), ParseInfoError> {
    let Object::Dict(mut dict) = value else {
        return skip(value);
    };
    while let Some((key, value)) = dict.next_pair().map_err(bencode_error)? {
        read(key, value)?;
    }
    Ok(())
}

fn each_item(
    value: Object<'_, '_>,
    mut read: impl FnMut(Object<'_, '_>) -> Result<(), ParseInfoError>,
) -> Result<(), ParseInfoError> {
    let Object::List(mut list) = value else {
        return skip(value);
    };
    while let Some(item) = list.next_object().map_err(bencode_error)? {
        read(item)?;
    }
    Ok(())
}
