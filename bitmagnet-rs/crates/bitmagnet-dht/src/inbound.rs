use std::cmp::Ordering;

use crate::compact::{decode_nodes, decode_samples, parse_info_hash, parse_node_id};
use crate::{
    ByteString, CompactAddr, CompactCodecError, InfoHash, KrpcError, KrpcMessage, MessageArgs,
    MessageReturn, NodeId, ScrapeBloomError, ScrapeBloomFilter,
};

/// The exact maximum payload accepted by the production Go UDP receive loop.
pub const MAX_INBOUND_DATAGRAM_BYTES: usize = 65_507;
/// A conservative, non-configurable nesting ceiling for untrusted bencode.
pub const MAX_INBOUND_NESTING_DEPTH: usize = 8;
/// A non-configurable ceiling on values visited by one decode.
pub const MAX_INBOUND_VALUES: usize = 32_768;

impl KrpcMessage {
    /// Decode the permissive-but-bounded production inbound KRPC projection.
    ///
    /// Typed dictionaries accept unsorted and duplicate fields like Go's struct
    /// decoder. Every occurrence is decoded and the last successful one wins.
    /// Unknown values are validated and discarded without constructing a
    /// generic value tree.
    pub fn decode_inbound(input: &[u8]) -> Result<Self, InboundError> {
        Cursor::new(input)?.parse_message()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboundLimitKind {
    DatagramBytes,
    NestingDepth,
    ValueCount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboundSyntaxKind {
    UnexpectedEnd,
    UnexpectedValueType,
    InvalidByteStringLength,
    InvalidInteger,
    MissingDictionaryValue,
    NonCanonicalUnknownDictionary,
    TrailingData,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboundShapeKind {
    Dictionary,
    ByteString,
    Integer,
    List,
    Boolean,
    ErrorValue,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum InboundError {
    #[error("inbound KRPC {kind:?} limit exceeded at byte {offset}: {actual} > {limit}")]
    Limit {
        kind: InboundLimitKind,
        offset: usize,
        actual: usize,
        limit: usize,
    },
    #[error("inbound KRPC syntax error {kind:?} at byte {offset}")]
    Syntax {
        kind: InboundSyntaxKind,
        offset: usize,
    },
    #[error("inbound KRPC field {field} must have shape {expected:?} at byte {offset}")]
    Shape {
        field: &'static str,
        expected: InboundShapeKind,
        offset: usize,
    },
    #[error("invalid compact KRPC field at byte {offset}: {source}")]
    Compact {
        offset: usize,
        #[source]
        source: CompactCodecError,
    },
    #[error("invalid BEP-33 KRPC field at byte {offset}: {source}")]
    ScrapeBloom {
        offset: usize,
        #[source]
        source: ScrapeBloomError,
    },
}

struct Cursor<'a> {
    input: &'a [u8],
    offset: usize,
    values: usize,
}

impl<'a> Cursor<'a> {
    fn new(input: &'a [u8]) -> Result<Self, InboundError> {
        if input.len() > MAX_INBOUND_DATAGRAM_BYTES {
            return Err(InboundError::Limit {
                kind: InboundLimitKind::DatagramBytes,
                offset: 0,
                actual: input.len(),
                limit: MAX_INBOUND_DATAGRAM_BYTES,
            });
        }
        Ok(Self {
            input,
            offset: 0,
            values: 0,
        })
    }

    fn parse_message(mut self) -> Result<KrpcMessage, InboundError> {
        let mut message = KrpcMessage {
            transaction_id: ByteString::default(),
            message_type: ByteString::default(),
            query: ByteString::default(),
            args: None,
            response: None,
            error: None,
            observed_addr: None,
            read_only: false,
            client_id: ByteString::default(),
        };
        self.each_field("KRPC message", "KRPC dictionary key", 1, |cursor, key| {
            cursor.parse_message_field(key, &mut message)
        })?;
        if self.offset != self.input.len() {
            return Err(InboundError::Syntax {
                kind: InboundSyntaxKind::TrailingData,
                offset: self.offset,
            });
        }
        Ok(message)
    }

    fn parse_message_field(
        &mut self,
        key: &[u8],
        message: &mut KrpcMessage,
    ) -> Result<(), InboundError> {
        match key {
            b"t" => message.transaction_id = ByteString::new(self.parse_scalar_bytes("t", 2)?.1),
            b"y" => message.message_type = ByteString::new(self.parse_scalar_bytes("y", 2)?.1),
            b"q" => message.query = ByteString::new(self.parse_scalar_bytes("q", 2)?.1),
            b"a" => message.args = Some(self.parse_args(2)?),
            b"r" => message.response = Some(self.parse_return(2)?),
            b"e" => message.error = Some(self.parse_error(2)?),
            b"ip" => {
                // Some nodes leave out the port. We don't need it, so that doesn't cost the answer.
                message.observed_addr = CompactAddr::decode(self.parse_bytes("ip")?.1).ok();
            }
            b"ro" => message.read_only = self.parse_bool("ro", 2)?,
            b"v" => message.client_id = ByteString::new(self.parse_scalar_bytes("v", 2)?.1),
            _ => self.skip_generic(2)?,
        }
        Ok(())
    }

    fn parse_args(&mut self, depth: usize) -> Result<MessageArgs, InboundError> {
        let mut args = MessageArgs {
            id: NodeId::ZERO,
            info_hash: None,
            target: None,
            token: ByteString::default(),
            port: None,
            implied_port: false,
            want: None,
            no_seed: 0,
            scrape: 0,
        };
        self.each_field("a", "a dictionary key", depth, |cursor, key| {
            cursor.parse_argument(key, depth + 1, &mut args)
        })?;
        Ok(args)
    }

    fn parse_argument(
        &mut self,
        key: &[u8],
        depth: usize,
        args: &mut MessageArgs,
    ) -> Result<(), InboundError> {
        match key {
            b"id" => args.id = self.parse_node_id("a.id", depth)?,
            b"info_hash" => {
                args.info_hash = Some(self.parse_info_hash("a.info_hash", depth)?)
                    .filter(|value| *value != InfoHash::ZERO);
            }
            b"target" => {
                args.target = Some(self.parse_node_id("a.target", depth)?)
                    .filter(|value| *value != NodeId::ZERO);
            }
            b"token" => args.token = ByteString::new(self.parse_scalar_bytes("a.token", depth)?.1),
            b"port" => args.port = Some(self.parse_scalar_integer("a.port", depth)?.1),
            b"implied_port" => args.implied_port = self.parse_bool("a.implied_port", depth)?,
            b"want" => args.want = Some(self.parse_byte_list("a.want", depth)?),
            b"noseed" => args.no_seed = self.parse_scalar_integer("a.noseed", depth)?.1,
            b"scrape" => args.scrape = self.parse_scalar_integer("a.scrape", depth)?.1,
            // BEP-44 fields are outside this projection but are typed by
            // Go. Validate their wire shape before discarding them.
            b"seq" | b"cas" => {
                self.parse_scalar_integer("BEP-44 integer", depth)?;
            }
            b"k" | b"salt" | b"sig" => {
                self.parse_bytes("BEP-44 byte string")?;
            }
            _ => self.skip_generic(depth)?,
        }
        Ok(())
    }

    fn parse_return(&mut self, depth: usize) -> Result<MessageReturn, InboundError> {
        let mut response = MessageReturn {
            id: NodeId::ZERO,
            nodes: None,
            nodes6: None,
            token: None,
            values: None,
            interval: None,
            num: None,
            samples: None,
            seeders_bloom: None,
            peers_bloom: None,
        };
        self.each_field("r", "r dictionary key", depth, |cursor, key| {
            cursor.parse_return_field(key, depth + 1, &mut response)
        })?;
        Ok(response)
    }

    fn parse_return_field(
        &mut self,
        key: &[u8],
        depth: usize,
        response: &mut MessageReturn,
    ) -> Result<(), InboundError> {
        match key {
            b"id" => response.id = self.parse_node_id("r.id", depth)?,
            b"nodes" => {
                let (offset, value) = self.parse_scalar_bytes("r.nodes", depth)?;
                response.nodes = if value.is_empty() {
                    None
                } else {
                    Some(
                        decode_nodes(value, false)
                            .map_err(|source| InboundError::Compact { offset, source })?,
                    )
                };
            }
            b"nodes6" => {
                let (offset, value) = self.parse_scalar_bytes("r.nodes6", depth)?;
                response.nodes6 = if value.is_empty() {
                    None
                } else {
                    Some(
                        decode_nodes(value, true)
                            .map_err(|source| InboundError::Compact { offset, source })?,
                    )
                };
            }
            b"token" => {
                response.token = Some(ByteString::new(
                    self.parse_scalar_bytes("r.token", depth)?.1,
                ))
            }
            b"values" => response.values = Some(self.parse_addresses(depth)?),
            b"interval" => {
                response.interval = Some(self.parse_scalar_integer("r.interval", depth)?.1)
            }
            b"num" => response.num = Some(self.parse_scalar_integer("r.num", depth)?.1),
            b"samples" => {
                let (offset, value) = self.parse_scalar_bytes("r.samples", depth)?;
                response.samples = Some(
                    decode_samples(value)
                        .map_err(|source| InboundError::Compact { offset, source })?,
                );
            }
            b"BFsd" => {
                let (offset, value) = self.parse_bytes("r.BFsd")?;
                response.seeders_bloom = Some(
                    ScrapeBloomFilter::from_slice(value)
                        .map_err(|source| InboundError::ScrapeBloom { offset, source })?,
                );
            }
            b"BFpe" => {
                let (offset, value) = self.parse_bytes("r.BFpe")?;
                response.peers_bloom = Some(
                    ScrapeBloomFilter::from_slice(value)
                        .map_err(|source| InboundError::ScrapeBloom { offset, source })?,
                );
            }
            b"seq" => {
                self.parse_scalar_integer("BEP-44 seq", depth)?;
            }
            b"k" | b"sig" => {
                self.parse_bytes("BEP-44 byte string")?;
            }
            b"v" => self.skip_raw(depth)?,
            _ => self.skip_generic(depth)?,
        }
        Ok(())
    }

    fn parse_error(&mut self, depth: usize) -> Result<KrpcError, InboundError> {
        match self.peek()? {
            b'0'..=b'9' => Ok(KrpcError {
                code: 0,
                message: ByteString::new(self.parse_bytes("e")?.1),
            }),
            b'l' => {
                self.start_list("e", depth)?;
                if self.end_container()? {
                    return Err(self.shape("e", InboundShapeKind::ErrorValue, self.offset - 1));
                }
                let code = self.parse_integer("e.code")?.1;
                if self.end_container()? {
                    return Err(self.shape("e", InboundShapeKind::ErrorValue, self.offset - 1));
                }
                let message = ByteString::new(self.parse_bytes("e.message")?.1);
                self.each_entry(|cursor| cursor.skip_generic(depth + 1))?;
                Ok(KrpcError { code, message })
            }
            _ => Err(self.shape("e", InboundShapeKind::ErrorValue, self.offset)),
        }
    }

    fn parse_node_id(&mut self, field: &'static str, depth: usize) -> Result<NodeId, InboundError> {
        let (offset, value) = self.parse_scalar_bytes(field, depth)?;
        parse_node_id(value).map_err(|source| InboundError::Compact { offset, source })
    }

    fn parse_info_hash(
        &mut self,
        field: &'static str,
        depth: usize,
    ) -> Result<InfoHash, InboundError> {
        let (offset, value) = self.parse_scalar_bytes(field, depth)?;
        parse_info_hash(value).map_err(|source| InboundError::Compact { offset, source })
    }

    fn parse_scalar_bytes(
        &mut self,
        field: &'static str,
        depth: usize,
    ) -> Result<(usize, &'a [u8]), InboundError> {
        if self.peek()? != b'l' {
            return self.parse_bytes(field);
        }
        let offset = self.offset;
        self.only_entry(field, depth, Self::parse_scalar_bytes)?
            .ok_or_else(|| self.shape(field, InboundShapeKind::ByteString, offset))
    }

    fn parse_scalar_integer(
        &mut self,
        field: &'static str,
        depth: usize,
    ) -> Result<(usize, i64), InboundError> {
        if self.peek()? != b'l' {
            return self.parse_integer(field);
        }
        let offset = self.offset;
        self.only_entry(field, depth, Self::parse_scalar_integer)?
            .ok_or_else(|| self.shape(field, InboundShapeKind::Integer, offset))
    }

    fn parse_byte_list(
        &mut self,
        field: &'static str,
        depth: usize,
    ) -> Result<Vec<ByteString>, InboundError> {
        self.start_list(field, depth)?;
        let mut values = Vec::new();
        self.each_entry(|cursor| {
            let (_, value) = cursor.parse_scalar_bytes(field, depth + 1)?;
            values.push(ByteString::new(value));
            Ok(())
        })?;
        Ok(values)
    }

    fn parse_addresses(&mut self, depth: usize) -> Result<Vec<CompactAddr>, InboundError> {
        self.start_list("r.values", depth)?;
        let mut values = Vec::new();
        self.each_entry(|cursor| {
            // An odd entry doesn't cost the others.
            values.extend(CompactAddr::decode(cursor.parse_bytes("r.values entry")?.1));
            Ok(())
        })?;
        Ok(values)
    }

    fn parse_bool(&mut self, field: &'static str, depth: usize) -> Result<bool, InboundError> {
        match self.peek()? {
            b'i' => {
                let (_, raw) = self.parse_integer_raw()?;
                Ok(raw != b"0")
            }
            b'0'..=b'9' => {
                let (_, raw) = self.parse_bytes(field)?;
                Ok(match raw {
                    b"1" | b"t" | b"T" | b"true" | b"TRUE" | b"True" => true,
                    b"0" | b"f" | b"F" | b"false" | b"FALSE" | b"False" => false,
                    other => !other.is_empty(),
                })
            }
            b'l' => self
                .only_entry(field, depth, Self::parse_bool)?
                .ok_or_else(|| self.shape(field, InboundShapeKind::Boolean, self.offset - 1)),
            _ => Err(self.shape(field, InboundShapeKind::Boolean, self.offset)),
        }
    }

    /// Validate and discard one generic interface value. Generic dictionaries
    /// intentionally require strictly increasing byte-string keys, matching
    /// anacrolix's interface decoder rather than its typed struct decoder.
    fn skip_generic(&mut self, depth: usize) -> Result<(), InboundError> {
        match self.peek()? {
            b'0'..=b'9' => {
                self.parse_bytes("unknown value")?;
            }
            b'i' => {
                let (offset, raw) = self.parse_integer_raw()?;
                if !valid_generic_integer(raw) {
                    return Err(InboundError::Syntax {
                        kind: InboundSyntaxKind::InvalidInteger,
                        offset,
                    });
                }
            }
            b'l' => self.skip_generic_list(depth)?,
            b'd' => self.skip_generic_dictionary(depth)?,
            _ => {
                return Err(InboundError::Syntax {
                    kind: InboundSyntaxKind::UnexpectedValueType,
                    offset: self.offset,
                });
            }
        }
        Ok(())
    }

    fn skip_generic_list(&mut self, depth: usize) -> Result<(), InboundError> {
        self.start_list("unknown value", depth)?;
        self.each_entry(|cursor| cursor.skip_generic(depth + 1))
    }

    fn skip_generic_dictionary(&mut self, depth: usize) -> Result<(), InboundError> {
        self.start_dictionary("unknown value", depth)?;
        let mut previous: Option<&[u8]> = None;
        self.each_entry(|cursor| {
            let (offset, key) = cursor.parse_bytes("unknown dictionary key")?;
            if previous.is_some_and(|last| compare_keys(last, key) != Ordering::Less) {
                return Err(InboundError::Syntax {
                    kind: InboundSyntaxKind::NonCanonicalUnknownDictionary,
                    offset,
                });
            }
            previous = Some(key);
            cursor.require_dictionary_value()?;
            cursor.skip_generic(depth + 1)
        })
    }

    /// Validate and discard one raw bencoded value with the same structural
    /// rules as anacrolix `bencode.Bytes`. In particular, raw dictionaries do
    /// not interpret key/value pairs or impose key ordering, and raw integers
    /// are only required to have a terminating `e`.
    fn skip_raw(&mut self, depth: usize) -> Result<(), InboundError> {
        match self.peek()? {
            b'0'..=b'9' => {
                self.parse_raw_bytes()?;
            }
            b'i' => {
                self.begin_value()?;
                self.offset += 1;
                self.pass_over(|byte| *byte != b'e');
                if self.input.get(self.offset) != Some(&b'e') {
                    return Err(self.unexpected_end());
                }
                self.offset += 1;
            }
            token @ (b'l' | b'd') => self.skip_raw_container(token, depth)?,
            _ => {
                return Err(InboundError::Syntax {
                    kind: InboundSyntaxKind::UnexpectedValueType,
                    offset: self.offset,
                });
            }
        }
        Ok(())
    }

    fn skip_raw_container(&mut self, token: u8, depth: usize) -> Result<(), InboundError> {
        self.start_container(
            "raw BEP-44 value",
            if token == b'l' {
                InboundShapeKind::List
            } else {
                InboundShapeKind::Dictionary
            },
            token,
            depth,
        )?;
        self.each_entry(|cursor| cursor.skip_raw(depth + 1))
    }

    /// A dictionary with fields that this program knows. They may come in any order, and more than once.
    fn each_field(
        &mut self,
        field: &'static str,
        key_field: &'static str,
        depth: usize,
        mut read: impl FnMut(&mut Self, &'a [u8]) -> Result<(), InboundError>,
    ) -> Result<(), InboundError> {
        self.start_dictionary(field, depth)?;
        self.each_entry(|cursor| {
            let (_, key) = cursor.parse_scalar_bytes(key_field, depth + 1)?;
            cursor.require_dictionary_value()?;
            read(cursor, key)
        })
    }

    /// Go's decoder recursively unwraps a singleton list when decoding a list into a scalar target. It
    /// validates every list entry before rejecting a non-singleton list, so this cursor does the same.
    fn only_entry<T>(
        &mut self,
        field: &'static str,
        depth: usize,
        read: impl Fn(&mut Self, &'static str, usize) -> Result<T, InboundError>,
    ) -> Result<Option<T>, InboundError> {
        self.start_list(field, depth)?;
        let mut first = None;
        let mut is_alone = true;
        self.each_entry(|cursor| {
            let entry = read(cursor, field, depth + 1)?;
            is_alone = first.is_none();
            first.get_or_insert(entry);
            Ok(())
        })?;
        Ok(first.filter(|_| is_alone))
    }

    /// The entries of a list or a dictionary that has begun, up to its end. This is the only loop over
    /// them, so what is said about one entry holds for all.
    fn each_entry(
        &mut self,
        mut read: impl FnMut(&mut Self) -> Result<(), InboundError>,
    ) -> Result<(), InboundError> {
        while self.reads_entry(&mut read)? {}
        Ok(())
    }

    /// Reads one entry, or says that there is no more.
    fn reads_entry(
        &mut self,
        read: &mut impl FnMut(&mut Self) -> Result<(), InboundError>,
    ) -> Result<bool, InboundError> {
        if self.end_container()? {
            return Ok(false);
        }
        read(self)?;
        Ok(true)
    }

    /// The bytes from here on that belong together, up to the first one that does not.
    fn pass_over(&mut self, belongs: impl Fn(&u8) -> bool) -> &'a [u8] {
        let start = self.offset;
        while self.input.get(self.offset).is_some_and(&belongs) {
            self.offset += 1;
        }
        &self.input[start..self.offset]
    }

    fn parse_raw_bytes(&mut self) -> Result<&'a [u8], InboundError> {
        let offset = self.begin_value()?;
        let length_start = self.offset;
        let digits = self.pass_over(u8::is_ascii_digit);
        if self.input.get(self.offset) != Some(&b':') {
            return Err(InboundError::Syntax {
                kind: InboundSyntaxKind::InvalidByteStringLength,
                offset: length_start,
            });
        }
        let length = parse_decimal_usize(digits).ok_or(InboundError::Syntax {
            kind: InboundSyntaxKind::InvalidByteStringLength,
            offset,
        })?;
        self.offset += 1;
        let end = self
            .offset
            .checked_add(length)
            .ok_or(InboundError::Syntax {
                kind: InboundSyntaxKind::InvalidByteStringLength,
                offset,
            })?;
        let value = self
            .input
            .get(self.offset..end)
            .ok_or_else(|| self.unexpected_end())?;
        self.offset = end;
        Ok(value)
    }

    fn parse_bytes(&mut self, field: &'static str) -> Result<(usize, &'a [u8]), InboundError> {
        let offset = self.begin_value()?;
        let Some(first) = self.input.get(self.offset).copied() else {
            return Err(self.unexpected_end());
        };
        if !first.is_ascii_digit() {
            return Err(self.shape(field, InboundShapeKind::ByteString, offset));
        }
        let length_start = self.offset;
        let length_bytes = self.pass_over(u8::is_ascii_digit);
        if self.input.get(self.offset) != Some(&b':') {
            return Err(InboundError::Syntax {
                kind: InboundSyntaxKind::InvalidByteStringLength,
                offset: length_start,
            });
        }
        if length_bytes.len() > 1 && length_bytes[0] == b'0' {
            return Err(InboundError::Syntax {
                kind: InboundSyntaxKind::InvalidByteStringLength,
                offset: length_start,
            });
        }
        let length = parse_decimal_usize(length_bytes).ok_or(InboundError::Syntax {
            kind: InboundSyntaxKind::InvalidByteStringLength,
            offset: length_start,
        })?;
        self.offset += 1;
        let end = self
            .offset
            .checked_add(length)
            .ok_or(InboundError::Syntax {
                kind: InboundSyntaxKind::InvalidByteStringLength,
                offset: length_start,
            })?;
        let value = self
            .input
            .get(self.offset..end)
            .ok_or_else(|| self.unexpected_end())?;
        self.offset = end;
        Ok((offset, value))
    }

    fn parse_integer(&mut self, field: &'static str) -> Result<(usize, i64), InboundError> {
        let (offset, raw) = self.parse_integer_raw()?;
        if !valid_generic_integer(raw) {
            return Err(InboundError::Syntax {
                kind: InboundSyntaxKind::InvalidInteger,
                offset,
            });
        }
        let value = parse_decimal_i64(raw)
            .ok_or_else(|| self.shape(field, InboundShapeKind::Integer, offset))?;
        Ok((offset, value))
    }

    fn parse_integer_raw(&mut self) -> Result<(usize, &'a [u8]), InboundError> {
        let offset = self.begin_value()?;
        if self.input.get(self.offset) != Some(&b'i') {
            return Err(self.shape("integer", InboundShapeKind::Integer, offset));
        }
        self.offset += 1;
        let raw = self.pass_over(|byte| *byte != b'e');
        if self.input.get(self.offset) != Some(&b'e') {
            return Err(self.unexpected_end());
        }
        self.offset += 1;
        if raw.len() > 1 {
            let digits = raw.strip_prefix(b"-").unwrap_or(raw);
            if digits
                .first()
                .is_none_or(|first| !matches!(first, b'1'..=b'9'))
            {
                return Err(InboundError::Syntax {
                    kind: InboundSyntaxKind::InvalidInteger,
                    offset,
                });
            }
        }
        Ok((offset, raw))
    }

    fn start_dictionary(&mut self, field: &'static str, depth: usize) -> Result<(), InboundError> {
        self.start_container(field, InboundShapeKind::Dictionary, b'd', depth)
    }

    fn start_list(&mut self, field: &'static str, depth: usize) -> Result<(), InboundError> {
        self.start_container(field, InboundShapeKind::List, b'l', depth)
    }

    fn start_container(
        &mut self,
        field: &'static str,
        expected: InboundShapeKind,
        token: u8,
        depth: usize,
    ) -> Result<(), InboundError> {
        let offset = self.begin_value()?;
        if depth > MAX_INBOUND_NESTING_DEPTH {
            return Err(InboundError::Limit {
                kind: InboundLimitKind::NestingDepth,
                offset,
                actual: depth,
                limit: MAX_INBOUND_NESTING_DEPTH,
            });
        }
        if self.input.get(self.offset) != Some(&token) {
            return Err(self.shape(field, expected, offset));
        }
        self.offset += 1;
        Ok(())
    }

    fn end_container(&mut self) -> Result<bool, InboundError> {
        match self.input.get(self.offset) {
            Some(b'e') => {
                self.offset += 1;
                Ok(true)
            }
            Some(_) => Ok(false),
            None => Err(self.unexpected_end()),
        }
    }

    fn require_dictionary_value(&self) -> Result<(), InboundError> {
        match self.input.get(self.offset) {
            Some(b'e') => Err(InboundError::Syntax {
                kind: InboundSyntaxKind::MissingDictionaryValue,
                offset: self.offset,
            }),
            Some(_) => Ok(()),
            None => Err(self.unexpected_end()),
        }
    }

    fn begin_value(&mut self) -> Result<usize, InboundError> {
        let offset = self.offset;
        if self.offset >= self.input.len() {
            return Err(self.unexpected_end());
        }
        self.values += 1;
        if self.values > MAX_INBOUND_VALUES {
            return Err(InboundError::Limit {
                kind: InboundLimitKind::ValueCount,
                offset,
                actual: self.values,
                limit: MAX_INBOUND_VALUES,
            });
        }
        Ok(offset)
    }

    fn peek(&self) -> Result<u8, InboundError> {
        self.input
            .get(self.offset)
            .copied()
            .ok_or_else(|| self.unexpected_end())
    }

    fn shape(
        &self,
        field: &'static str,
        expected: InboundShapeKind,
        offset: usize,
    ) -> InboundError {
        InboundError::Shape {
            field,
            expected,
            offset,
        }
    }

    fn unexpected_end(&self) -> InboundError {
        InboundError::Syntax {
            kind: InboundSyntaxKind::UnexpectedEnd,
            offset: self.offset,
        }
    }
}

fn compare_keys(one: &[u8], other: &[u8]) -> Ordering {
    one.cmp(other)
}

fn parse_decimal_usize(raw: &[u8]) -> Option<usize> {
    raw.iter().try_fold(0, append_digit)
}

fn append_digit(value: usize, digit: &u8) -> Option<usize> {
    value
        .checked_mul(10)?
        .checked_add(usize::from(digit.checked_sub(b'0')?))
}

fn parse_decimal_i64(raw: &[u8]) -> Option<i64> {
    let (negative, digits) = match raw {
        [b'-', digits @ ..] => (true, digits),
        digits => (false, digits),
    };
    if digits.is_empty() {
        return None;
    }
    let magnitude = digits.iter().try_fold(0_u64, append_u64_digit)?;
    if negative {
        if magnitude == i64::MIN.unsigned_abs() {
            Some(i64::MIN)
        } else {
            i64::try_from(magnitude).ok().map(|value| -value)
        }
    } else {
        i64::try_from(magnitude).ok()
    }
}

fn append_u64_digit(value: u64, digit: &u8) -> Option<u64> {
    let digit = (*digit).checked_sub(b'0').filter(|&digit| digit <= 9)?;
    u64::checked_mul(value, 10)?.checked_add(u64::from(digit))
}

fn all_digits(raw: &[u8]) -> bool {
    raw.iter().all(u8::is_ascii_digit)
}

fn valid_generic_integer(raw: &[u8]) -> bool {
    let digits = raw.strip_prefix(b"-").unwrap_or(raw);
    !digits.is_empty()
        && all_digits(digits)
        && (digits.len() == 1 || digits[0] != b'0')
        && !(raw.starts_with(b"-") && digits == b"0")
}

#[cfg(kani)]
mod answer_proofs;
#[cfg(kani)]
mod any_message_proofs;
#[cfg(kani)]
mod message_proofs;
#[cfg(kani)]
mod proofs;
#[cfg(kani)]
mod skip_proofs;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_dictionaries_are_unsorted_last_wins() {
        let wire = b"d1:y1:r1:t2:aa1:rd2:id20:000000000000000000002:id20:11111111111111111100e1:t2:bb1:y1:re";
        let decoded = KrpcMessage::decode_inbound(wire).unwrap();
        assert_eq!(decoded.transaction_id.as_bytes(), b"bb");
        assert_eq!(
            decoded.response.unwrap().id.as_bytes(),
            b"11111111111111111100"
        );
    }

    #[test]
    fn unknown_dictionaries_are_strict_and_do_not_allocate_a_tree() {
        assert!(KrpcMessage::decode_inbound(b"d1:t0:1:y0:1:zd1:a0:1:b0:ee").is_ok());
        assert!(matches!(
            KrpcMessage::decode_inbound(b"d1:t0:1:y0:1:zd1:b0:1:a0:ee"),
            Err(InboundError::Syntax {
                kind: InboundSyntaxKind::NonCanonicalUnknownDictionary,
                ..
            })
        ));
    }

    #[test]
    fn fixed_limits_and_trailing_data_fail_closed() {
        assert!(matches!(
            KrpcMessage::decode_inbound(&vec![b'x'; MAX_INBOUND_DATAGRAM_BYTES + 1]),
            Err(InboundError::Limit {
                kind: InboundLimitKind::DatagramBytes,
                ..
            })
        ));
        assert!(matches!(
            KrpcMessage::decode_inbound(b"d1:t0:1:y0:e0:"),
            Err(InboundError::Syntax {
                kind: InboundSyntaxKind::TrailingData,
                ..
            })
        ));
        assert!(KrpcMessage::decode_inbound(b"d1:t0:1:y0:1:zlllllll0:eeeeeeee").is_ok());
        assert!(matches!(
            KrpcMessage::decode_inbound(b"d1:t0:1:y0:1:zllllllll0:eeeeeeeee"),
            Err(InboundError::Limit {
                kind: InboundLimitKind::NestingDepth,
                ..
            })
        ));
    }

    #[test]
    fn go_boolean_edges_and_error_extras_match() {
        assert!(
            KrpcMessage::decode_inbound(b"d2:roie1:t0:1:y0:e")
                .unwrap()
                .read_only
        );
        assert!(
            KrpcMessage::decode_inbound(b"d2:roi-e1:t0:1:y0:e")
                .unwrap()
                .read_only
        );
        let error = KrpcMessage::decode_inbound(b"d1:eli201e4:oopsd1:a0:ee1:t0:1:y1:ee")
            .unwrap()
            .error
            .unwrap();
        assert_eq!(error.code, 201);
        assert_eq!(error.message.as_bytes(), b"oops");
    }

    #[test]
    fn decimal_i64_edges_match_signed_64_bit_bounds() {
        assert_eq!(parse_decimal_i64(b"0"), Some(0));
        assert_eq!(parse_decimal_i64(b"-0"), Some(0));
        assert_eq!(parse_decimal_i64(b"6881"), Some(6881));
        assert_eq!(parse_decimal_i64(b"-1"), Some(-1));
        assert_eq!(parse_decimal_i64(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_decimal_i64(b"9223372036854775808"), None);
        assert_eq!(parse_decimal_i64(b"-9223372036854775808"), Some(i64::MIN));
        assert_eq!(parse_decimal_i64(b"-9223372036854775809"), None);
        assert_eq!(parse_decimal_i64(b"18446744073709551616"), None);
        assert_eq!(parse_decimal_i64(b""), None);
        assert_eq!(parse_decimal_i64(b"-"), None);
        assert_eq!(parse_decimal_i64(b"+1"), None);
        assert_eq!(parse_decimal_i64(b"12a"), None);
    }
}
