//! The JSON of a line, as Go's `encoding/json` reads it.

use std::borrow::Cow;
use std::fmt;

use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

/// The fields of an object in their order, each with the text of its value.
pub(crate) struct Fields<'a>(pub(crate) Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> Deserialize<'de> for Fields<'a> {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        struct Object;

        impl<'de> Visitor<'de> for Object {
            type Value = Fields<'de>;

            fn expecting(&self, message: &mut fmt::Formatter<'_>) -> fmt::Result {
                message.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut object: A) -> Result<Fields<'de>, A::Error> {
                let mut fields = Vec::new();
                while let Some(field) = object.next_entry()? {
                    fields.push(field);
                }
                Ok(Fields(fields))
            }
        }

        json.deserialize_map(Object)
    }
}

/// The bytes as text. Go puts a U+FFFD in the place of each byte that is not UTF-8.
pub(crate) fn as_text(bytes: &[u8]) -> Cow<'_, str> {
    match std::str::from_utf8(bytes) {
        Ok(text) => text.into(),
        Err(_) => with_replacements(bytes, |_| true).into(),
    }
}

/// The text of a JSON string. Half a surrogate pair becomes a U+FFFD, as in Go.
pub(crate) fn string(json: &str) -> serde_json::Result<String> {
    struct Text(String);

    impl<'de> Deserialize<'de> for Text {
        fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
            struct Bytes;

            impl Visitor<'_> for Bytes {
                type Value = Text;

                fn expecting(&self, message: &mut fmt::Formatter<'_>) -> fmt::Result {
                    message.write_str("a text")
                }

                fn visit_bytes<E>(self, bytes: &[u8]) -> Result<Text, E> {
                    // Such a half comes as three bytes, and 0xED is the first of them.
                    Ok(Text(with_replacements(bytes, |byte| byte == 0xED)))
                }
            }

            // As a string, serde_json would refuse a half.
            json.deserialize_bytes(Bytes)
        }
    }

    serde_json::from_str(json).map(|Text(text)| text)
}

/// A U+FFFD for each byte that is not UTF-8 and `counts`.
fn with_replacements(bytes: &[u8], counts: fn(u8) -> bool) -> String {
    let mut text = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        text.push_str(chunk.valid());
        for byte in chunk.invalid() {
            if counts(*byte) {
                text.push(char::REPLACEMENT_CHARACTER);
            }
        }
    }
    text
}
