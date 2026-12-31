use std::borrow::Cow;
use std::collections::BTreeMap;

use bendy::encoding::Encoder;
use bendy::value::Value;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::compact::{
    encode_nodes, encode_samples, CompactAddr, CompactCodecError, CompactNode, InfoHash, NodeId,
};
use crate::scrape::ScrapeBloomFilter;

type OwnedValue = Value<'static>;
type OwnedDict = BTreeMap<Cow<'static, [u8]>, OwnedValue>;

/// An opaque KRPC byte string rendered as lowercase hex in JSON fixtures.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ByteString(Vec<u8>);

impl ByteString {
    #[must_use]
    pub fn new(value: impl Into<Vec<u8>>) -> Self {
        Self(value.into())
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Serialize for ByteString {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&hex::encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for ByteString {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        if value.bytes().any(|byte| byte.is_ascii_uppercase()) {
            return Err(serde::de::Error::custom(
                "byte string hex must be lowercase",
            ));
        }
        hex::decode(value)
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageArgs {
    pub id: NodeId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub info_hash: Option<InfoHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<NodeId>,
    /// Go's non-pointer string cannot distinguish omission from empty.
    #[serde(default, skip_serializing_if = "ByteString::is_empty")]
    pub token: ByteString,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub implied_port: bool,
    /// Go's slice `omitempty` distinguishes nil from non-nil empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub want: Option<Vec<ByteString>>,
    /// Go's non-pointer `int` cannot distinguish omission from an explicit zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub no_seed: i64,
    /// Go's non-pointer `int` cannot distinguish omission from an explicit zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub scrape: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageReturn {
    pub id: NodeId,
    /// Go's slice `omitempty` distinguishes nil from non-nil empty when encoding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nodes: Option<Vec<CompactNode>>,
    /// Go's slice `omitempty` distinguishes nil from non-nil empty when encoding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nodes6: Option<Vec<CompactNode>>,
    /// Pointer in Go: explicit empty and omission remain distinct.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<ByteString>,
    /// Go's slice `omitempty` distinguishes nil from non-nil empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<Vec<CompactAddr>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub num: Option<i64>,
    /// Pointer in Go: `Some(empty)` advertises BEP-51 support.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub samples: Option<Vec<InfoHash>>,
    /// BEP-33 seeder filter (`BFsd` on the wire); pointer presence is retained.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seeders_bloom: Option<ScrapeBloomFilter>,
    /// BEP-33 peer filter (`BFpe` on the wire); pointer presence is retained.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peers_bloom: Option<ScrapeBloomFilter>,
}

/// Go accepts both the canonical `[code,message]` list and a legacy bare
/// message string; both decode to this projection and encode canonically as a
/// two-element list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KrpcError {
    pub code: i64,
    pub message: ByteString,
}

/// The Go `dht.Msg` wire projection. `message_type`, `query`, transaction IDs,
/// tokens, client IDs, and error messages are bytes, never assumed UTF-8.
///
/// This codec deliberately does not validate protocol semantics. Go's bencode
/// decoder accepts empty/unknown `y` and `q`, mixed envelope fields, and unknown
/// dictionary keys; later server logic owns those decisions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KrpcMessage {
    pub transaction_id: ByteString,
    pub message_type: ByteString,
    /// Go's non-pointer string cannot distinguish omission from empty.
    #[serde(default, skip_serializing_if = "ByteString::is_empty")]
    pub query: ByteString,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<MessageArgs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<MessageReturn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<KrpcError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_addr: Option<CompactAddr>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,
    /// Go's non-pointer string cannot distinguish omission from empty.
    #[serde(default, skip_serializing_if = "ByteString::is_empty")]
    pub client_id: ByteString,
}

impl KrpcMessage {
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        let mut message = OwnedDict::new();
        insert_bytes(&mut message, b"t", self.transaction_id.as_bytes());
        insert_bytes(&mut message, b"y", self.message_type.as_bytes());
        if !self.query.is_empty() {
            insert_bytes(&mut message, b"q", self.query.as_bytes());
        }
        if let Some(args) = &self.args {
            message.insert(key(b"a"), encode_args(args));
        }
        if let Some(response) = &self.response {
            message.insert(key(b"r"), encode_return(response)?);
        }
        if let Some(error) = &self.error {
            message.insert(key(b"e"), encode_error(error));
        }
        if let Some(addr) = self.observed_addr {
            insert_bytes(&mut message, b"ip", &addr.encode());
        }
        if self.read_only {
            message.insert(key(b"ro"), Value::Integer(1));
        }
        if !self.client_id.is_empty() {
            insert_bytes(&mut message, b"v", self.client_id.as_bytes());
        }
        let value = Value::Dict(message);
        let mut encoder = Encoder::new().with_max_depth(3);
        encoder
            .emit(&value)
            .and_then(|()| encoder.get_output())
            .map_err(|error| WireError::Bencode(error.to_string()))
    }
}

fn encode_args(args: &MessageArgs) -> OwnedValue {
    let mut dict = OwnedDict::new();
    insert_bytes(&mut dict, b"id", args.id.as_bytes());
    if let Some(value) = args.info_hash.filter(|value| *value != InfoHash::ZERO) {
        insert_bytes(&mut dict, b"info_hash", value.as_bytes());
    }
    if let Some(value) = args.target.filter(|value| *value != NodeId::ZERO) {
        insert_bytes(&mut dict, b"target", value.as_bytes());
    }
    if !args.token.is_empty() {
        insert_bytes(&mut dict, b"token", args.token.as_bytes());
    }
    if let Some(value) = args.port {
        dict.insert(key(b"port"), Value::Integer(value));
    }
    if args.implied_port {
        dict.insert(key(b"implied_port"), Value::Integer(1));
    }
    if let Some(want) = &args.want {
        dict.insert(
            key(b"want"),
            Value::List(want.iter().map(|want| bytes(want.as_bytes())).collect()),
        );
    }
    if args.no_seed != 0 {
        dict.insert(key(b"noseed"), Value::Integer(args.no_seed));
    }
    if args.scrape != 0 {
        dict.insert(key(b"scrape"), Value::Integer(args.scrape));
    }
    Value::Dict(dict)
}

fn encode_return(value: &MessageReturn) -> Result<OwnedValue, WireError> {
    let mut dict = OwnedDict::new();
    insert_bytes(&mut dict, b"id", value.id.as_bytes());
    if let Some(filter) = value.seeders_bloom {
        insert_bytes(&mut dict, b"BFsd", filter.as_bytes());
    }
    if let Some(filter) = value.peers_bloom {
        insert_bytes(&mut dict, b"BFpe", filter.as_bytes());
    }
    if let Some(nodes) = &value.nodes {
        insert_bytes(&mut dict, b"nodes", &encode_nodes(nodes, false)?);
    }
    if let Some(nodes6) = &value.nodes6 {
        insert_bytes(&mut dict, b"nodes6", &encode_nodes(nodes6, true)?);
    }
    if let Some(token) = &value.token {
        insert_bytes(&mut dict, b"token", token.as_bytes());
    }
    if let Some(values) = &value.values {
        dict.insert(
            key(b"values"),
            Value::List(values.iter().map(|addr| bytes(&addr.encode())).collect()),
        );
    }
    if let Some(interval) = value.interval {
        dict.insert(key(b"interval"), Value::Integer(interval));
    }
    if let Some(num) = value.num {
        dict.insert(key(b"num"), Value::Integer(num));
    }
    if let Some(samples) = &value.samples {
        insert_bytes(&mut dict, b"samples", &encode_samples(samples));
    }
    Ok(Value::Dict(dict))
}

fn encode_error(error: &KrpcError) -> OwnedValue {
    Value::List(vec![
        Value::Integer(error.code),
        bytes(error.message.as_bytes()),
    ])
}

const fn is_zero(value: &i64) -> bool {
    *value == 0
}

fn key(value: &[u8]) -> Cow<'static, [u8]> {
    Cow::Owned(value.to_vec())
}

fn bytes(value: &[u8]) -> OwnedValue {
    Value::Bytes(Cow::Owned(value.to_vec()))
}

fn insert_bytes(dict: &mut OwnedDict, name: &[u8], value: &[u8]) {
    dict.insert(key(name), bytes(value));
}

#[derive(Debug, thiserror::Error)]
pub enum WireError {
    #[error("invalid bencode: {0}")]
    Bencode(String),
    #[error(transparent)]
    Compact(#[from] CompactCodecError),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(value: OwnedValue) -> Vec<u8> {
        let mut encoder = Encoder::new().with_max_depth(5);
        encoder.emit(&value).unwrap();
        encoder.get_output().unwrap()
    }

    fn envelope_field(name: &[u8], value: OwnedValue) -> Vec<u8> {
        let mut dict = OwnedDict::new();
        dict.insert(key(name), value);
        if name != b"t" {
            insert_bytes(&mut dict, b"t", b"");
        }
        if name != b"y" {
            insert_bytes(&mut dict, b"y", b"");
        }
        wire(Value::Dict(dict))
    }

    fn nested_field(envelope: &[u8], name: &[u8], value: OwnedValue) -> Vec<u8> {
        let mut nested = OwnedDict::new();
        insert_bytes(&mut nested, b"id", &[0; 20]);
        nested.insert(key(name), value);
        envelope_field(envelope, Value::Dict(nested))
    }

    fn empty() -> KrpcMessage {
        KrpcMessage {
            transaction_id: ByteString::default(),
            message_type: ByteString::default(),
            query: ByteString::default(),
            args: None,
            response: None,
            error: None,
            observed_addr: None,
            read_only: false,
            client_id: ByteString::default(),
        }
    }

    #[test]
    fn go_empty_message_and_raw_fields_round_trip() {
        assert_eq!(empty().encode().unwrap(), b"d1:t0:1:y0:e");
        assert_eq!(
            KrpcMessage::decode_inbound(b"d1:t0:1:y0:e").unwrap(),
            empty()
        );
        let raw = KrpcMessage {
            transaction_id: ByteString::new([0xff, 0]),
            message_type: ByteString::new([0x80]),
            query: ByteString::new([0, 0xfe]),
            ..empty()
        };
        assert_eq!(
            KrpcMessage::decode_inbound(&raw.encode().unwrap()).unwrap(),
            raw
        );
    }

    #[test]
    fn go_compatibility_ro_unknown_and_legacy_error() {
        assert!(
            !KrpcMessage::decode_inbound(b"d2:roi0e1:t0:1:y0:e")
                .unwrap()
                .read_only
        );
        assert_eq!(
            KrpcMessage::decode_inbound(b"d1:t0:1:y0:1:z1:xe")
                .unwrap()
                .encode()
                .unwrap(),
            b"d1:t0:1:y0:e"
        );
        let legacy = KrpcMessage::decode_inbound(b"d1:e4:oops1:t0:1:y1:ee").unwrap();
        assert_eq!(legacy.error.unwrap().message.as_bytes(), b"oops");
    }

    #[test]
    fn malformed_wire_shapes_return_errors_without_panics() {
        let cases = [
            ("top list", wire(Value::List(vec![]))),
            ("top integer", wire(Value::Integer(1))),
            ("t integer", envelope_field(b"t", Value::Integer(1))),
            ("y integer", envelope_field(b"y", Value::Integer(1))),
            ("q integer", envelope_field(b"q", Value::Integer(1))),
            ("ip integer", envelope_field(b"ip", Value::Integer(1))),
            ("a not dict", envelope_field(b"a", bytes(b"x"))),
            ("r not dict", envelope_field(b"r", bytes(b"x"))),
            ("args id", nested_field(b"a", b"id", Value::Integer(1))),
            (
                "args info_hash",
                nested_field(b"a", b"info_hash", Value::Integer(1)),
            ),
            (
                "args target",
                nested_field(b"a", b"target", Value::Integer(1)),
            ),
            (
                "args token",
                nested_field(b"a", b"token", Value::Integer(1)),
            ),
            ("args port", nested_field(b"a", b"port", bytes(b"1"))),
            (
                "args implied_port",
                nested_field(b"a", b"implied_port", Value::Dict(OwnedDict::new())),
            ),
            ("args want", nested_field(b"a", b"want", bytes(b"n4"))),
            (
                "args want item",
                nested_field(b"a", b"want", Value::List(vec![Value::Integer(1)])),
            ),
            ("args noseed", nested_field(b"a", b"noseed", bytes(b"1"))),
            ("args scrape", nested_field(b"a", b"scrape", bytes(b"1"))),
            ("return id", nested_field(b"r", b"id", Value::Integer(1))),
            (
                "return nodes",
                nested_field(b"r", b"nodes", Value::Integer(1)),
            ),
            (
                "return nodes6",
                nested_field(b"r", b"nodes6", Value::List(vec![])),
            ),
            (
                "return token",
                nested_field(b"r", b"token", Value::Integer(1)),
            ),
            ("return values", nested_field(b"r", b"values", bytes(b"x"))),
            (
                "return values item",
                nested_field(b"r", b"values", Value::List(vec![Value::Integer(1)])),
            ),
            (
                "return interval",
                nested_field(b"r", b"interval", bytes(b"1")),
            ),
            ("return num", nested_field(b"r", b"num", bytes(b"1"))),
            (
                "return samples",
                nested_field(b"r", b"samples", Value::Integer(1)),
            ),
            (
                "return BFsd type",
                nested_field(b"r", b"BFsd", Value::Integer(1)),
            ),
            (
                "return BFpe type",
                nested_field(b"r", b"BFpe", Value::List(vec![])),
            ),
            (
                "return BFsd short",
                nested_field(b"r", b"BFsd", bytes(&vec![0; 255])),
            ),
            (
                "return BFpe long",
                nested_field(b"r", b"BFpe", bytes(&vec![0; 257])),
            ),
            ("error empty", envelope_field(b"e", Value::List(vec![]))),
            (
                "error one",
                envelope_field(b"e", Value::List(vec![Value::Integer(1)])),
            ),
            (
                "error code",
                envelope_field(b"e", Value::List(vec![bytes(b"1"), bytes(b"x")])),
            ),
            (
                "error message",
                envelope_field(
                    b"e",
                    Value::List(vec![Value::Integer(1), Value::Integer(2)]),
                ),
            ),
            ("truncated", b"d1:t1:x1:y1:q".to_vec()),
        ];
        for (name, input) in cases {
            assert!(
                KrpcMessage::decode_inbound(&input).is_err(),
                "accepted {name}"
            );
        }
    }

    #[test]
    fn nested_unknown_dictionary_keys_are_ignored() {
        let mut unknown = OwnedDict::new();
        insert_bytes(&mut unknown, b"nested", b"value");
        for envelope in [b"a".as_slice(), b"r".as_slice()] {
            let input = nested_field(envelope, b"future", Value::Dict(unknown.clone()));
            assert!(KrpcMessage::decode_inbound(&input).is_ok());
        }
    }
}
