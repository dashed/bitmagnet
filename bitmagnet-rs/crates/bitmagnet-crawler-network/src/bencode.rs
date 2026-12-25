//! Just enough bencode to talk to a crawler.

use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Number(i64),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Dictionary(BTreeMap<Vec<u8>, Value>),
}

/// More levels than any message of a crawler has.
const LEVELS: usize = 16;

impl Value {
    #[must_use]
    pub fn bytes(bytes: impl AsRef<[u8]>) -> Self {
        Self::Bytes(bytes.as_ref().to_vec())
    }

    #[must_use]
    pub fn dictionary<const N: usize>(entries: [(&str, Self); N]) -> Self {
        let entries = entries.into_iter();
        Self::Dictionary(
            entries
                .map(|(key, value)| (key.as_bytes().to_vec(), value))
                .collect(),
        )
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Self> {
        match self {
            Self::Dictionary(entries) => entries.get(key.as_bytes()),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_number(&self) -> Option<i64> {
        match self {
            Self::Number(number) => Some(*number),
            _ => None,
        }
    }

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write(&mut out);
        out
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Number(number) => out.extend(format!("i{number}e").bytes()),
            Self::Bytes(bytes) => write_bytes(bytes, out),
            Self::List(items) => {
                out.push(b'l');
                items.iter().for_each(|item| item.write(out));
                out.push(b'e');
            }
            Self::Dictionary(entries) => {
                out.push(b'd');
                for (key, value) in entries {
                    write_bytes(key, out);
                    value.write(out);
                }
                out.push(b'e');
            }
        }
    }

    /// The value at the start of the text, and what comes after it. Nothing if it isn't bencode as
    /// BEP 3 has it, with sorted keys and without leading zeros.
    #[must_use]
    pub fn read(text: &[u8]) -> Option<(Self, &[u8])> {
        read(text, LEVELS)
    }
}

fn write_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend(format!("{}:", bytes.len()).bytes());
    out.extend(bytes);
}

fn read(text: &[u8], levels: usize) -> Option<(Value, &[u8])> {
    let levels = levels.checked_sub(1)?;
    match text.first()? {
        b'i' => {
            let end = text.iter().position(|byte| *byte == b'e')?;
            let number = std::str::from_utf8(&text[1..end]).ok()?;
            let read: i64 = number.parse().ok()?;
            (read.to_string() == number).then_some((Value::Number(read), &text[end + 1..]))
        }
        b'l' => {
            let (mut items, mut rest) = (Vec::new(), &text[1..]);
            while *rest.first()? != b'e' {
                let (item, after) = read(rest, levels)?;
                items.push(item);
                rest = after;
            }
            Some((Value::List(items), &rest[1..]))
        }
        b'd' => {
            let (mut entries, mut rest) = (BTreeMap::new(), &text[1..]);
            while *rest.first()? != b'e' {
                let (key, after) = read_bytes(rest)?;
                let is_next = (entries.last_key_value()).is_none_or(|(last, _)| *last < key);
                let (value, after) = read(after, levels)?;
                if !is_next {
                    return None;
                }
                entries.insert(key, value);
                rest = after;
            }
            Some((Value::Dictionary(entries), &rest[1..]))
        }
        _ => read_bytes(text).map(|(bytes, rest)| (Value::Bytes(bytes), rest)),
    }
}

fn read_bytes(text: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let colon = text.iter().position(|byte| *byte == b':')?;
    let digits = std::str::from_utf8(&text[..colon]).ok()?;
    let length: usize = digits.parse().ok()?;
    let rest = &text[colon + 1..];
    (length.to_string() == digits && length <= rest.len())
        .then(|| (rest[..length].to_vec(), &rest[length..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_written_is_read() {
        let value = Value::dictionary([
            (
                "list",
                Value::List(vec![Value::Number(-3), Value::bytes(b"")]),
            ),
            ("a", Value::dictionary([("b", Value::bytes([0, 255]))])),
        ]);
        let mut text = value.encode();
        assert_eq!(text, b"d1:ad1:b2:\x00\xffe4:listli-3e0:ee");
        text.extend(b"rest");
        assert_eq!(Value::read(&text), Some((value, &b"rest"[..])));
    }

    #[test]
    fn what_is_no_bencode_is_refused() {
        for text in [
            &b""[..],
            b"i03e",
            b"i-0e",
            b"i1",
            b"3:ab",
            b"03:abc",
            b"l",
            b"d1:b0:1:a0:e",
            b"d1:a0:1:a0:e",
            b"di1e0:e",
            &[b'l'; 100],
        ] {
            assert_eq!(Value::read(text), None, "{text:?}");
        }
    }
}
