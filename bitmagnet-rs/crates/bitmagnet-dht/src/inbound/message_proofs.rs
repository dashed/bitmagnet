//! Proofs about what a message brings. Its keys, their order and the length of each string are fixed,
//! and what the strings hold can be anything.
//!
//! The expected values come from the text of the BEPs. BEP 5: "Contact information for peers is encoded
//! as a 6-byte string. Also known as "Compact IP-address/port info" the 4-byte IP address is in network
//! byte order with the 2 byte port in network byte order concatenated onto the end." BEP 32 has the same
//! with 16 bytes of an IPv6 address.

use super::*;
use std::net::IpAddr;
use std::ops::Range;

/// Arbitrary `i64` values returned by `any_parsed_i64` for the concrete BEP 3 integer tokens in
/// these message harnesses (`"6881"`, `"300"`, `"1234"`, `"203"`).
///
/// The decimal parsing of every 1..=20-digit signed integer is proven separately without stubs in
/// `proofs::a_positive_number_is_what_its_digits_write_or_nothing`,
/// `proofs::a_negative_number_is_what_its_digits_write_or_nothing`, and
/// `proofs::a_number_between_i_and_e_comes_out_as_it_is_written`. Keeping the wire token concrete
/// lets CBMC keep `cursor.offset` concrete across the full message while proving the message for
/// every 64-bit integer value.
static mut FIRST_NUMBER: i64 = 0;
static mut SECOND_NUMBER: i64 = 0;

pub(super) fn set_numbers(first: i64, second: i64) {
    // SAFETY: each Kani harness runs single-threaded.
    unsafe {
        FIRST_NUMBER = first;
        SECOND_NUMBER = second;
    }
}

pub(super) fn any_parsed_i64(raw: &[u8]) -> Option<i64> {
    // SAFETY: each Kani harness runs single-threaded and calls `set_numbers` before decoding.
    unsafe {
        match raw {
            b"6881" | b"300" | b"203" => Some(FIRST_NUMBER),
            b"1234" => Some(SECOND_NUMBER),
            _ => panic!("unexpected integer token"),
        }
    }
}

/// A datagram that is written piece by piece. What nobody writes can be any byte.
pub(super) struct Datagram<const SIZE: usize> {
    pub(super) bytes: [u8; SIZE],
    pub(super) end: usize,
}

impl<const SIZE: usize> Datagram<SIZE> {
    pub(super) fn new() -> Self {
        Self {
            bytes: kani::any(),
            end: 0,
        }
    }

    pub(super) fn write(&mut self, text: &[u8]) {
        for &byte in text {
            self.bytes[self.end] = byte;
            self.end += 1;
        }
    }

    /// Writes the length of a string and the colon behind it.
    fn write_length(&mut self, length: usize) {
        let digit = |value| b'0' + u8::try_from(value).unwrap();
        if length >= 10 {
            self.write(&[digit(length / 10)]);
        }
        self.write(&[digit(length % 10), b':']);
    }

    fn write_string(&mut self, text: &[u8]) {
        self.write_length(text.len());
        self.write(text);
    }

    /// Writes a string that can hold anything, and gives back where that is.
    pub(super) fn write_any(&mut self, length: usize) -> Range<usize> {
        self.write_length(length);
        let start = self.end;
        self.end += length;
        start..self.end
    }
}

/// The address that a string holds, if it holds one.
pub(super) fn address(bytes: &[u8]) -> Option<CompactAddr> {
    let (ip, port) = match bytes.len() {
        6 => (
            <[u8; 4]>::try_from(&bytes[..4]).unwrap().into(),
            &bytes[4..],
        ),
        18 => (
            <[u8; 16]>::try_from(&bytes[..16]).unwrap().into(),
            &bytes[16..],
        ),
        _ => return None,
    };
    let ip: IpAddr = ip;
    Some(CompactAddr {
        ip,
        port: 256 * u16::from(port[0]) + u16::from(port[1]),
    })
}

/// Reads a list of strings with these lengths, and gives back how many addresses came out.
fn each_address_of_a_list_comes_out_in_order(lengths: &[usize]) -> usize {
    let mut datagram = Datagram::<64>::new();
    let mut places = [0..0, 0..0, 0..0];
    datagram.write(b"l");
    for (place, &length) in places.iter_mut().zip(lengths) {
        *place = datagram.write_any(length);
    }
    datagram.write(b"e");
    let mut cursor = Cursor {
        input: &datagram.bytes,
        offset: 0,
        values: 0,
    };

    let Ok(read) = cursor.parse_addresses(3) else {
        panic!("a list of strings is refused");
    };

    let mut next = read.iter();
    for place in places {
        if let Some(address) = address(&datagram.bytes[place]) {
            assert_eq!(next.next(), Some(&address));
        }
    }
    assert!(next.next().is_none(), "nothing else comes out");
    assert_eq!(cursor.offset, datagram.end);
    read.len()
}

#[kani::proof]
#[kani::unwind(20)]
fn a_list_of_one_address_brings_it() {
    for length in [6, 18] {
        let count = each_address_of_a_list_comes_out_in_order(&[length]);
        kani::cover!(count == 1 && length == 6, "IPv4");
        kani::cover!(count == 1 && length == 18, "IPv6");
    }
}

#[kani::proof]
#[kani::unwind(20)]
fn three_addresses_of_a_list_come_out_in_order() {
    let count = each_address_of_a_list_comes_out_in_order(&[6, 18, 6]);
    kani::cover!(count == 3, "three addresses");
}

/// Some nodes put other things into their list, such as an address without a port.
#[kani::proof]
#[kani::unwind(20)]
fn an_odd_entry_costs_no_other_address() {
    for odd in [1, 4, 5, 7, 16, 17, 19] {
        let count = each_address_of_a_list_comes_out_in_order(&[6, odd, 18]);
        kani::cover!(count == 2 && odd == 4, "both others come out");
    }
}

/// `ip` is the address that the other side has seen, and BEP 42 gives it a port.
#[kani::proof]
#[kani::unwind(20)]
fn an_ip_without_a_port_costs_nothing() {
    for length in [4, 6, 16, 18] {
        let mut datagram = Datagram::<64>::new();
        datagram.write(b"d2:ip");
        let ip = datagram.write_any(length);
        datagram.write(b"1:t");
        let transaction = datagram.write_any(2);
        datagram.write(b"1:y1:re");

        let read = KrpcMessage::decode_inbound(&datagram.bytes[..datagram.end]);

        let expected = KrpcMessage {
            transaction_id: ByteString::new(&datagram.bytes[transaction]),
            message_type: ByteString::new(b"r"),
            query: ByteString::default(),
            args: None,
            response: None,
            error: None,
            observed_addr: address(&datagram.bytes[ip]),
            read_only: false,
            client_id: ByteString::default(),
        };
        kani::cover!(expected.observed_addr.is_none(), "without a port");
        kani::cover!(expected.observed_addr.is_some(), "with a port");
        assert_eq!(read, Ok(expected));
    }
}

/// The node ID that a string of 20 bytes holds.
pub(super) fn id(bytes: &[u8]) -> NodeId {
    let mut id = [0; 20];
    id.copy_from_slice(bytes);
    NodeId::from(id)
}

/// The info hash that a string of 20 bytes holds.
pub(super) fn info_hash(bytes: &[u8]) -> InfoHash {
    let mut hash = [0; 20];
    hash.copy_from_slice(bytes);
    InfoHash::from(hash)
}

/// A query of BEP 5 with this name, whatever `t` and the ID of who asks are. `write_rest` writes the
/// arguments behind that ID, and says what they are. The answer is whether the query is accepted.
fn a_query_comes_out<const SIZE: usize>(
    name: &[u8],
    write_rest: impl FnOnce(&mut Datagram<SIZE>, &mut MessageArgs),
) -> bool {
    let mut datagram = Datagram::<SIZE>::new();
    datagram.write(b"d1:ad2:id");
    let who = datagram.write_any(20);
    let mut args = MessageArgs {
        id: id(&datagram.bytes[who]),
        info_hash: None,
        target: None,
        token: ByteString::default(),
        port: None,
        implied_port: false,
        want: None,
        no_seed: 0,
        scrape: 0,
    };
    write_rest(&mut datagram, &mut args);
    datagram.write(b"e1:q");
    datagram.write_string(name);
    datagram.write(b"1:t");
    let transaction = datagram.write_any(2);
    datagram.write(b"1:y1:qe");

    let read = KrpcMessage::decode_inbound(&datagram.bytes[..datagram.end]);

    let expected = KrpcMessage {
        transaction_id: ByteString::new(&datagram.bytes[transaction]),
        message_type: ByteString::new(b"q"),
        query: ByteString::new(name),
        args: Some(args),
        response: None,
        error: None,
        observed_addr: None,
        read_only: false,
        client_id: ByteString::default(),
    };
    assert_eq!(read, Ok(expected));
    read.is_ok()
}

/// An ID of only zeros counts as none, as in Go.
fn unless_zero_node(id: NodeId) -> Option<NodeId> {
    (id != NodeId::ZERO).then_some(id)
}

/// A hash of only zeros counts as none, as in Go.
fn unless_zero_hash(hash: InfoHash) -> Option<InfoHash> {
    (hash != InfoHash::ZERO).then_some(hash)
}

fn write_target<const SIZE: usize>(datagram: &mut Datagram<SIZE>, args: &mut MessageArgs) {
    datagram.write(b"6:target");
    let target = datagram.write_any(20);
    args.target = unless_zero_node(id(&datagram.bytes[target]));
}

fn write_info_hash<const SIZE: usize>(datagram: &mut Datagram<SIZE>, args: &mut MessageArgs) {
    datagram.write(b"9:info_hash");
    let hash = datagram.write_any(20);
    args.info_hash = unless_zero_hash(info_hash(&datagram.bytes[hash]));
}

fn write_token<const SIZE: usize>(datagram: &mut Datagram<SIZE>, args: &mut MessageArgs) {
    datagram.write(b"5:token");
    let token = datagram.write_any(8);
    args.token = ByteString::new(&datagram.bytes[token]);
}

#[kani::proof]
#[kani::unwind(24)]
fn a_ping_comes_out() {
    let accepted = a_query_comes_out::<64>(b"ping", |_, _| {});
    kani::cover!(accepted, "it is accepted");
}

#[kani::proof]
#[kani::unwind(24)]
fn a_find_node_comes_out() {
    let accepted = a_query_comes_out::<96>(b"find_node", write_target);
    kani::cover!(accepted, "it is accepted");
}

#[kani::proof]
#[kani::unwind(24)]
fn a_get_peers_comes_out() {
    let accepted = a_query_comes_out::<112>(b"get_peers", write_info_hash);
    kani::cover!(accepted, "it is accepted");
}

#[kani::proof]
#[kani::unwind(24)]
fn a_sample_infohashes_comes_out() {
    let accepted = a_query_comes_out::<112>(b"sample_infohashes", write_target);
    kani::cover!(accepted, "it is accepted");
}

/// With any 64-bit integer port.
#[kani::proof]
#[kani::unwind(24)]
#[kani::stub(parse_decimal_i64, any_parsed_i64)]
fn an_announce_peer_comes_out() {
    let port: i64 = kani::any();
    set_numbers(port, 0);
    let accepted = a_query_comes_out::<160>(b"announce_peer", |datagram, args| {
        write_info_hash(datagram, args);
        datagram.write(b"4:porti6881e");
        args.port = Some(port);
        write_token(datagram, args);
    });
    kani::cover!(accepted && port == 6881, "it is accepted");
}

/// Then the port of the datagram counts, and not the one in the message.
#[kani::proof]
#[kani::unwind(24)]
#[kani::stub(parse_decimal_i64, any_parsed_i64)]
fn an_announce_peer_with_an_implied_port_comes_out() {
    let port: i64 = kani::any();
    set_numbers(port, 0);
    let accepted = a_query_comes_out::<160>(b"announce_peer", |datagram, args| {
        datagram.write(b"12:implied_porti1e");
        args.implied_port = true;
        write_info_hash(datagram, args);
        datagram.write(b"4:porti6881e");
        args.port = Some(port);
        write_token(datagram, args);
    });
    kani::cover!(accepted && port == 6881, "it is accepted");
}
