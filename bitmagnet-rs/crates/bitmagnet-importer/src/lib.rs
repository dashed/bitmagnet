//! What an import takes: lines of JSON with one torrent each.
//!
//! [`Record::read`] is the only way from a line to an [`Item`]. So whatever has an item knows that its
//! texts are short enough, that the database knows its content source and that the worker can read its
//! hint. The names of the fields and their values are those of Go's `importer.Item`.

mod json;
mod record;

pub use record::{Hint, Item, Record, Refusal, LONGEST_LINE, LONGEST_TEXT};
