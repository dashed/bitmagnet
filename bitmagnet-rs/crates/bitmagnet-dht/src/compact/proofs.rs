//! Proofs about compact addresses, nodes and IDs, alone and in lists, run by Kani. Each holds for every
//! value, and those with a length in their name for lists up to that length.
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

/// For a list of any length: entry `number` is what stands `number` widths from its start. With the
/// proofs about one node and one ID, that says what `decode` makes of it.
fn each_entry_is_read_from_its_place<const WIDTH: usize>() {
    let value: &[u8] = kani::arbitrary::any_slice_ref_unbounded();

    let entries = entries(value, WIDTH);

    assert_eq!(entries.is_some(), value.len() % WIDTH == 0);
    if let Some(mut entries) = entries {
        assert_eq!(entries.len(), value.len() / WIDTH);
        let number = kani::any();
        let entry = entries.nth(number);
        assert_eq!(entry.is_some(), number < value.len() / WIDTH);
        if let Some(entry) = entry {
            assert_eq!(entry.len(), WIDTH);
            let place = kani::any_where(|&place: &usize| place < WIDTH);
            assert_eq!(entry[place], value[number * WIDTH + place]);
            kani::cover!(number == 0 && value.len() == WIDTH, "the only one");
            kani::cover!(
                number == 7 && value.len() == 8 * WIDTH,
                "the last one of eight"
            );
        }
    }
    kani::cover!(value.len() == WIDTH + 1, "a byte too many");
}

#[kani::proof]
fn each_id_of_a_list_is_read_from_its_place() {
    each_entry_is_read_from_its_place::<20>();
}

#[kani::proof]
fn each_ipv4_node_of_a_list_is_read_from_its_place() {
    each_entry_is_read_from_its_place::<26>();
}

#[kani::proof]
fn each_ipv6_node_of_a_list_is_read_from_its_place() {
    each_entry_is_read_from_its_place::<38>();
}

/// For a list of any length that has a part of an entry.
#[kani::proof]
#[kani::unwind(2)]
fn a_list_with_a_part_of_an_entry_is_an_error() {
    let value: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    let length = value.len();
    kani::assume(length % 20 != 0 && length % 26 != 0 && length % 38 != 0);

    let nodes = |width| Err(CompactCodecError::MisalignedNodeList { length, width });
    assert_eq!(decode_nodes(value, false), nodes(26));
    assert_eq!(decode_nodes(value, true), nodes(38));
    assert_eq!(
        decode_samples(value),
        Err(CompactCodecError::MisalignedInfoHashes(length))
    );
    kani::cover!(length == 27, "a byte too many");
    kani::cover!(length == 37, "a byte too few");
}

fn up_to_8() -> usize {
    kani::any_where(|&count| count <= 8)
}

fn up_to_8_nodes_are_read_as_specified<const BYTES: usize>(ipv6: bool) {
    let (bytes, count): ([u8; BYTES], _) = (kani::any(), up_to_8());
    let width = BYTES / 8;

    let Ok(nodes) = decode_nodes(&bytes[..count * width], ipv6) else {
        panic!("a list of whole nodes is refused");
    };

    assert_eq!(nodes.len(), count);
    let number = kani::any_where(|&number: &usize| number < count);
    let place = kani::any_where(|&place: &usize| place < width);
    assert_eq!(nodes[number].addr.ip.is_ipv6(), ipv6);
    assert_eq!(
        bytes[number * width + place],
        specified_for(nodes[number], place)
    );
    kani::cover!(count == 1, "one");
    kani::cover!(count == 8 && number == 7 && place == width - 1, "eight");
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ipv4_nodes_are_read_as_specified() {
    up_to_8_nodes_are_read_as_specified::<{ 8 * 26 }>(false);
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ipv6_nodes_are_read_as_specified() {
    up_to_8_nodes_are_read_as_specified::<{ 8 * 38 }>(true);
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ids_are_read_as_specified() {
    let (bytes, count): ([u8; 8 * 20], _) = (kani::any(), up_to_8());

    let Ok(ids) = decode_samples(&bytes[..count * 20]) else {
        panic!("a list of whole IDs is refused");
    };

    assert_eq!(ids.len(), count);
    let number = kani::any_where(|&number: &usize| number < count);
    let place = kani::any_where(|&place: &usize| place < 20);
    assert_eq!(bytes[number * 20 + place], ids[number].0[place]);
    kani::cover!(count == 1, "one");
    kani::cover!(count == 8 && number == 7 && place == 19, "eight");
}

fn any_node(addr: CompactAddr) -> CompactNode {
    CompactNode {
        id: Id20(kani::any()),
        addr,
    }
}

fn up_to_8_nodes_are_written_as_specified(any_address: fn() -> CompactAddr, ipv6: bool) {
    let nodes = [(); 8].map(|()| any_node(any_address()));
    let (count, width) = (up_to_8(), if ipv6 { 38 } else { 26 });

    let Ok(written) = encode_nodes(&nodes[..count], ipv6) else {
        panic!("nodes of the right family are refused");
    };

    assert_eq!(written.len(), count * width);
    let number = kani::any_where(|&number: &usize| number < count);
    let place = kani::any_where(|&place: &usize| place < width);
    assert_eq!(
        written[number * width + place],
        specified_for(nodes[number], place)
    );
    kani::cover!(count == 1, "one");
    kani::cover!(count == 8 && number == 7 && place == width - 1, "eight");
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ipv4_nodes_are_written_as_specified() {
    up_to_8_nodes_are_written_as_specified(any_ipv4, false);
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ipv6_nodes_are_written_as_specified() {
    up_to_8_nodes_are_written_as_specified(any_ipv6, true);
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ids_are_written_as_specified() {
    let ids: [Id20; 8] = [(); 8].map(|()| Id20(kani::any()));
    let count = up_to_8();

    let written = encode_samples(&ids[..count]);

    assert_eq!(written.len(), count * 20);
    let number = kani::any_where(|&number: &usize| number < count);
    let place = kani::any_where(|&place: &usize| place < 20);
    assert_eq!(written[number * 20 + place], ids[number].0[place]);
    kani::cover!(count == 1, "one");
    kani::cover!(count == 8 && number == 7 && place == 19, "eight");
}

#[kani::proof]
#[kani::unwind(6)]
fn a_list_with_a_node_of_the_other_family_is_an_error() {
    let any_address = || if kani::any() { any_ipv4() } else { any_ipv6() };
    let nodes = [(); 3].map(|()| any_node(any_address()));
    let ipv6 = kani::any();

    let written = encode_nodes(&nodes, ipv6);

    let wrong = nodes.map(|node| node.addr.ip.is_ipv6() != ipv6);
    assert_eq!(written.is_err(), wrong != [false; 3]);
    if let Err(error) = written {
        let expected = if ipv6 { "IPv6" } else { "IPv4" };
        assert_eq!(error, CompactCodecError::WrongAddressFamily { expected });
    }
    kani::cover!(wrong == [false, false, true] && ipv6, "IPv4 at the end");
    kani::cover!(wrong == [false; 3] && !ipv6, "three of IPv4");
}
