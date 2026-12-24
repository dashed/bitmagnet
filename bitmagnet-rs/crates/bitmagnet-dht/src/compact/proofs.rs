//! Proofs about compact addresses, nodes and IDs, run by Kani. Each holds for every value.
//!
//! The expected bytes are those of the specifications. BEP 5: "the 4-byte IP address is in network
//! byte order with the 2 byte port in network byte order concatenated onto the end", and for a node
//! "the 20-byte Node ID in network byte order has the compact IP-address/port info concatenated to
//! the end". BEP 32 does the same with the 16 bytes of an IPv6 address.

use super::*;

fn any_ipv4() -> CompactAddr {
    CompactAddr {
        ip: IpAddr::V4(Ipv4Addr::from(kani::any::<[u8; 4]>())),
        port: kani::any(),
    }
}

fn any_ipv6() -> CompactAddr {
    CompactAddr {
        ip: IpAddr::V6(Ipv6Addr::from(kani::any::<[u8; 16]>())),
        port: kani::any(),
    }
}

/// The byte that the specifications put at `place` of an address.
fn specified(address: CompactAddr, place: usize) -> u8 {
    let port = |place: usize| (address.port >> (8 * (1 - place))) as u8;
    match address.ip {
        IpAddr::V4(ip) if place < 4 => ip.octets()[place],
        IpAddr::V4(_) => port(place - 4),
        IpAddr::V6(ip) if place < 16 => ip.octets()[place],
        IpAddr::V6(_) => port(place - 16),
    }
}

fn length(address: CompactAddr) -> usize {
    if address.ip.is_ipv4() {
        6
    } else {
        18
    }
}

fn is_written_as_specified_and_read_back(address: CompactAddr) {
    let written = address.encode();

    assert_eq!(written.len(), length(address));
    let place = kani::any_where(|&place: &usize| place < written.len());
    assert_eq!(written[place], specified(address, place));
    assert_eq!(CompactAddr::decode(&written), Ok(address));
    kani::cover!(
        address.port == 6881 && place == written.len() - 1,
        "the last byte"
    );
}

#[kani::proof]
#[kani::unwind(20)]
fn an_ipv4_address_is_written_as_specified_and_read_back() {
    is_written_as_specified_and_read_back(any_ipv4());
}

#[kani::proof]
#[kani::unwind(20)]
fn an_ipv6_address_is_written_as_specified_and_read_back() {
    is_written_as_specified_and_read_back(any_ipv6());
}

/// For a string of any length: it is an address, or an error that names the length.
#[kani::proof]
#[kani::unwind(20)]
fn only_strings_of_6_or_18_bytes_are_addresses() {
    let value: &[u8] = kani::arbitrary::any_slice_ref_unbounded();

    let read = CompactAddr::decode(value);

    match read {
        Ok(address) => {
            assert_eq!(value.len(), length(address));
            let place = kani::any_where(|&place: &usize| place < value.len());
            assert_eq!(value[place], specified(address, place));
        }
        Err(error) => {
            assert!(value.len() != 6 && value.len() != 18);
            assert_eq!(error, CompactCodecError::InvalidAddressLength(value.len()));
        }
    }
    kani::cover!(value.is_empty(), "nothing");
    kani::cover!(value.len() == 6, "IPv4");
    kani::cover!(value.len() == 18, "IPv6");
    kani::cover!(value.len() == 65_507, "a whole datagram");
}

/// For a string of any length.
#[kani::proof]
#[kani::unwind(22)]
fn only_strings_of_20_bytes_are_ids() {
    let value: &[u8] = kani::arbitrary::any_slice_ref_unbounded();

    let read = Id20::from_slice(value);

    assert_eq!(read.is_ok(), value.len() == 20);
    if let Ok(id) = read {
        let place = kani::any_where(|&place: &usize| place < 20);
        assert_eq!(id.as_bytes()[place], value[place]);
    }
    kani::cover!(read.is_ok(), "an ID");
    kani::cover!(value.len() == 19, "a byte short");
    kani::cover!(value.len() == 21, "a byte long");
}

/// The reference for a hexadecimal digit: its place among the sixteen.
fn digit(value: u8) -> u8 {
    b"0123456789abcdef"[usize::from(value)]
}

/// The digits before `to_hex` makes a `String` of them, which takes Kani too long.
#[kani::proof]
#[kani::unwind(42)]
fn an_id_is_40_lowercase_hexadecimal_digits_and_read_back() {
    let id = Id20(kani::any());

    let digits = id.digits();

    let place = kani::any_where(|&place: &usize| place < 40);
    let half = id.0[place / 2] >> (4 * (1 - place % 2)) & 15;
    assert_eq!(digits[place], digit(half));
    assert_eq!(Id20::from_digits(&digits), Ok(id));
    kani::cover!(half == 15 && place == 39, "the last digit");
}

/// For a string of any length: it is an ID only if it is what [`Id20::digits`] writes for that ID.
#[kani::proof]
#[kani::unwind(42)]
fn only_40_lowercase_hexadecimal_digits_are_an_id() {
    let text: &[u8] = kani::arbitrary::any_slice_ref_unbounded();

    let read = Id20::from_digits(text);

    if let Ok(id) = read {
        assert_eq!(text.len(), 40);
        let place = kani::any_where(|&place: &usize| place < 40);
        let half = id.0[place / 2] >> (4 * (1 - place % 2)) & 15;
        assert_eq!(text[place], digit(half));
    }
    kani::cover!(read.is_ok(), "an ID");
    kani::cover!(
        read.is_err() && text.len() == 40,
        "a text of the right length"
    );
    kani::cover!(text.len() == 41, "a digit too many");
}

/// The byte that the specifications put at `place` of a node.
fn specified_for(node: CompactNode, place: usize) -> u8 {
    if place < 20 {
        node.id.0[place]
    } else {
        specified(node.addr, place - 20)
    }
}

fn a_node_is_written_as_specified_and_read_back(addr: CompactAddr) {
    let node = CompactNode {
        id: Id20(kani::any()),
        addr,
    };

    let written = node.encode();

    assert_eq!(written.len(), 20 + length(addr));
    let place = kani::any_where(|&place: &usize| place < written.len());
    assert_eq!(written[place], specified_for(node, place));
    assert_eq!(CompactNode::decode(&written), Ok(node));
    kani::cover!(
        addr.port == 6881 && place == written.len() - 1,
        "the last byte"
    );
}

#[kani::proof]
#[kani::unwind(40)]
fn a_node_with_ipv4_is_written_as_specified_and_read_back() {
    a_node_is_written_as_specified_and_read_back(any_ipv4());
}

#[kani::proof]
#[kani::unwind(40)]
fn a_node_with_ipv6_is_written_as_specified_and_read_back() {
    a_node_is_written_as_specified_and_read_back(any_ipv6());
}

/// For a string of any length: it is a node, or an error that names the length.
#[kani::proof]
#[kani::unwind(22)]
fn only_strings_of_26_or_38_bytes_are_nodes() {
    let value: &[u8] = kani::arbitrary::any_slice_ref_unbounded();

    match CompactNode::decode(value) {
        Ok(node) => {
            assert_eq!(value.len(), 20 + length(node.addr));
            let place = kani::any_where(|&place: &usize| place < value.len());
            assert_eq!(value[place], specified_for(node, place));
        }
        Err(error) => {
            assert!(value.len() != 26 && value.len() != 38);
            assert_eq!(error, CompactCodecError::InvalidNodeLength(value.len()));
        }
    }
    kani::cover!(value.len() == 26, "IPv4");
    kani::cover!(value.len() == 38, "IPv6");
    kani::cover!(value.len() == 6, "an address without an ID");
}
