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

/// A datagram that is written piece by piece. What nobody writes can be any byte.
struct Datagram {
    bytes: [u8; 64],
    end: usize,
}

impl Datagram {
    fn new() -> Self {
        Self {
            bytes: kani::any(),
            end: 0,
        }
    }

    fn write(&mut self, text: &[u8]) {
        for &byte in text {
            self.bytes[self.end] = byte;
            self.end += 1;
        }
    }

    /// Writes a string that can hold anything, and gives back where that is.
    fn write_any(&mut self, length: u8) -> Range<usize> {
        if length >= 10 {
            self.write(&[b'0' + length / 10]);
        }
        self.write(&[b'0' + length % 10, b':']);
        let start = self.end;
        self.end += usize::from(length);
        start..self.end
    }
}

/// The address that a string holds, if it holds one.
fn address(bytes: &[u8]) -> Option<CompactAddr> {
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
fn each_address_of_a_list_comes_out_in_order(lengths: &[u8]) -> usize {
    let mut datagram = Datagram::new();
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
        let mut datagram = Datagram::new();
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
