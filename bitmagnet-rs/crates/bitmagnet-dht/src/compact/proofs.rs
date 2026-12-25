//! Proofs about compact addresses, nodes and IDs, alone and in lists, run by Kani. Each holds for every
//! value, and those with a length in their name for lists up to that length.
//!
//! The expected bytes are those of the specifications. BEP 5: "the 4-byte IP address is in network
//! byte order with the 2 byte port in network byte order concatenated onto the end", and for a node
//! "the 20-byte Node ID in network byte order has the compact IP-address/port info concatenated to
//! the end". BEP 32 does the same with the 16 bytes of an IPv6 address.

use std::alloc::Layout;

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

/// More than the network can carry: the length of a UDP datagram has 16 bits.
const LONGEST_DATAGRAM: usize = 65_535;

/// For every list that fits in a datagram: entry `number` is what stands `number` widths from its
/// start. With the proofs about one node and one ID, that says what `decode` makes of it.
fn each_entry_is_read_from_its_place<const WIDTH: usize>() {
    let value: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    kani::assume(value.len() <= LONGEST_DATAGRAM);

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
            kani::cover!(number == 1_000, "far behind the first");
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

/// For a byte too few, a byte too many and a single byte. That every other length has no entries is a
/// part of the proofs above.
#[kani::proof]
#[kani::unwind(4)]
fn a_list_with_a_part_of_an_entry_is_an_error() {
    let bytes: [u8; 39] = kani::any();

    for length in [1, 25, 27] {
        let error = CompactCodecError::MisalignedNodeList { length, width: 26 };
        assert_eq!(decode_nodes(&bytes[..length], false), Err(error));
        kani::cover!(length == 27, "a byte after a node of IPv4");
    }
    for length in [1, 37, 39] {
        let error = CompactCodecError::MisalignedNodeList { length, width: 38 };
        assert_eq!(decode_nodes(&bytes[..length], true), Err(error));
        kani::cover!(length == 39, "a byte after a node of IPv6");
    }
    for length in [1, 19, 21] {
        let error = CompactCodecError::MisalignedInfoHashes(length);
        assert_eq!(decode_samples(&bytes[..length]), Err(error));
        kani::cover!(length == 21, "a byte after an ID");
    }
}

// Lists as a whole, for every content. Each number of entries is taken by itself, and in each list one entry
// after the other. Open is the `place` in an entry.

fn nodes_are_read_as_specified(bytes: &[u8], ipv6: bool, place: usize) {
    let width = if ipv6 { 38 } else { 26 };
    let count = bytes.len() / width;

    let Ok(nodes) = decode_nodes(bytes, ipv6) else {
        panic!("a list of whole nodes is refused");
    };

    assert_eq!(nodes.len(), count);
    for number in 0..count {
        assert_eq!(nodes[number].addr.ip.is_ipv6(), ipv6);
        assert_eq!(
            bytes[number * width + place],
            specified_for(nodes[number], place)
        );
        kani::cover!(
            number == count - 1 && place == width - 1,
            "the last byte of the last node"
        );
    }
}

fn ids_are_read_as_specified(bytes: &[u8], place: usize) {
    let count = bytes.len() / 20;

    let Ok(ids) = decode_samples(bytes) else {
        panic!("a list of whole IDs is refused");
    };

    assert_eq!(ids.len(), count);
    for number in 0..count {
        assert_eq!(bytes[number * 20 + place], ids[number].0[place]);
        kani::cover!(
            number == count - 1 && place == 19,
            "the last byte of the last ID"
        );
    }
}

fn nodes_are_written_as_specified(nodes: &[CompactNode], ipv6: bool, place: usize) {
    let width = if ipv6 { 38 } else { 26 };

    let Ok(written) = encode_nodes(nodes, ipv6) else {
        panic!("nodes of the right family are refused");
    };

    assert_eq!(written.len(), nodes.len() * width);
    for (number, node) in nodes.iter().enumerate() {
        assert_eq!(written[number * width + place], specified_for(*node, place));
        kani::cover!(
            number == nodes.len() - 1 && place == width - 1,
            "the last byte of the last node"
        );
    }
}

fn ids_are_written_as_specified(ids: &[Id20], place: usize) {
    let written = encode_samples(ids);

    assert_eq!(written.len(), ids.len() * 20);
    for (number, id) in ids.iter().enumerate() {
        assert_eq!(written[number * 20 + place], id.0[place]);
        kani::cover!(
            number == ids.len() - 1 && place == 19,
            "the last byte of the last ID"
        );
    }
}

fn any_node(addr: CompactAddr) -> CompactNode {
    CompactNode {
        id: Id20(kani::any()),
        addr,
    }
}

fn any_nodes<const COUNT: usize>(any_address: fn() -> CompactAddr) -> [CompactNode; COUNT] {
    [(); COUNT].map(|()| any_node(any_address()))
}

fn any_place(width: usize) -> usize {
    kani::any_where(|&place: &usize| place < width)
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ipv4_nodes_are_read_as_specified() {
    let (bytes, place): ([u8; 8 * 26], _) = (kani::any(), any_place(26));
    for count in 0..=8 {
        nodes_are_read_as_specified(&bytes[..count * 26], false, place);
    }
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ipv6_nodes_are_read_as_specified() {
    let (bytes, place): ([u8; 8 * 38], _) = (kani::any(), any_place(38));
    for count in 0..=8 {
        nodes_are_read_as_specified(&bytes[..count * 38], true, place);
    }
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ids_are_read_as_specified() {
    let (bytes, place): ([u8; 8 * 20], _) = (kani::any(), any_place(20));
    for count in 0..=8 {
        ids_are_read_as_specified(&bytes[..count * 20], place);
    }
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ipv4_nodes_are_written_as_specified() {
    let (nodes, place) = (any_nodes::<8>(any_ipv4), any_place(26));
    for count in 0..=8 {
        nodes_are_written_as_specified(&nodes[..count], false, place);
    }
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ipv6_nodes_are_written_as_specified() {
    let (nodes, place) = (any_nodes::<8>(any_ipv6), any_place(38));
    for count in 0..=8 {
        nodes_are_written_as_specified(&nodes[..count], true, place);
    }
}

#[kani::proof]
#[kani::unwind(10)]
fn up_to_8_ids_are_written_as_specified() {
    let ids = [(); 8].map(|()| Id20(kani::any()));
    let place = any_place(20);
    for count in 0..=8 {
        ids_are_written_as_specified(&ids[..count], place);
    }
}

// The most that a responder writes into one answer: 40 nodes, or 20 IDs.

#[kani::proof]
#[kani::unwind(42)]
fn forty_ipv4_nodes_are_read_as_specified() {
    nodes_are_read_as_specified(&kani::any::<[u8; 40 * 26]>(), false, any_place(26));
}

#[kani::proof]
#[kani::unwind(42)]
fn forty_ipv6_nodes_are_read_as_specified() {
    nodes_are_read_as_specified(&kani::any::<[u8; 40 * 38]>(), true, any_place(38));
}

#[kani::proof]
#[kani::unwind(22)]
fn twenty_ids_are_read_as_specified() {
    ids_are_read_as_specified(&kani::any::<[u8; 20 * 20]>(), any_place(20));
}

#[kani::proof]
#[kani::unwind(42)]
fn forty_ipv4_nodes_are_written_as_specified() {
    nodes_are_written_as_specified(&any_nodes::<40>(any_ipv4), false, any_place(26));
}

#[kani::proof]
#[kani::unwind(42)]
fn forty_ipv6_nodes_are_written_as_specified() {
    nodes_are_written_as_specified(&any_nodes::<40>(any_ipv6), true, any_place(38));
}

#[kani::proof]
#[kani::unwind(22)]
fn twenty_ids_are_written_as_specified() {
    let ids = [(); 20].map(|()| Id20(kani::any()));
    ids_are_written_as_specified(&ids, any_place(20));
}

// Lists of any length that fits in a datagram, one step at a time. The loops of `read_each`, `encode_nodes`
// and `encode_samples` do nothing but take the next step. Each proof starts from what any number of steps
// has left behind, and shows that one more leaves behind the same with one entry more.

/// A list with `length` entries that can have any content, and room for `room`.
fn any_list<T: Copy>(length: usize, room: usize) -> Vec<T> {
    assert!(length <= room);
    let mut list = Vec::with_capacity(room);
    // SAFETY: there is room for them. To Kani, new memory has any content. The proofs look at these entries
    // only as bytes, so none of them has to be a value of `T`.
    unsafe { list.set_len(length) };
    list
}

fn byte_of<T>(list: &Vec<T>, place: usize) -> Option<u8> {
    let bytes = list.len() * size_of::<T>();
    // SAFETY: the byte is one of the entries of the list.
    (place < bytes).then(|| unsafe { list.as_ptr().cast::<u8>().add(place).read() })
}

/// Stands in for the function that moves a list to where it has more room.
unsafe fn no_more_room(_: *mut u8, _: Layout, _: usize) -> *mut u8 {
    panic!("a list needs more room than was taken for it");
}

fn the_next_is_read_behind_the_others<const WIDTH: usize, T: Copy>(
    read: impl Fn(&[u8]) -> Result<T, CompactCodecError>,
    specified: impl Fn(T, usize) -> u8,
) {
    let value: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    kani::assume(value.len() <= LONGEST_DATAGRAM && value.len() % WIDTH == 0);
    let count = value.len() / WIDTH;
    let done = kani::any_where(|&done: &usize| done <= count);
    let mut left = entries(value, WIDTH).expect("a list of whole entries");
    if done > 0 {
        left.nth(done - 1);
    }
    let mut each = any_list(done, count);
    let earlier = kani::any();
    let before = byte_of(&each, earlier);

    let found = read_next(&mut left, read, &mut each);

    assert_eq!(found, Ok(done < count));
    if done < count {
        assert_eq!(each.len(), done + 1);
        let place = any_place(WIDTH);
        assert_eq!(value[done * WIDTH + place], specified(each[done], place));
        assert_eq!(left.len(), count - (done + 1));
        let further = kani::any();
        if let Some(entry) = left.nth(further) {
            let start = &value[(done + 1 + further) * WIDTH];
            assert!(std::ptr::eq(entry.as_ptr(), start), "an entry is skipped");
            kani::cover!(further == 1_000, "far behind this one");
        }
    } else {
        assert_eq!(each.len(), count);
    }
    if before.is_some() {
        assert_eq!(byte_of(&each, earlier), before);
    }
    kani::cover!(done == 0 && count == 0, "an empty list");
    kani::cover!(done == 0 && count == 1, "the only one");
    kani::cover!(done == 39 && count == 40, "the fortieth and last");
    kani::cover!(done == 40 && count == 40, "none after the fortieth");
    kani::cover!(before.is_some() && done < count, "one behind others");
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(std::alloc::realloc, no_more_room)]
fn the_next_id_is_read_behind_the_others() {
    the_next_is_read_behind_the_others::<20, _>(Id20::from_slice, |id: Id20, place| id.0[place]);
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(std::alloc::realloc, no_more_room)]
fn the_next_ipv4_node_is_read_behind_the_others() {
    the_next_is_read_behind_the_others::<26, _>(CompactNode::decode, |node, place| {
        assert!(node.addr.ip.is_ipv4());
        specified_for(node, place)
    });
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(std::alloc::realloc, no_more_room)]
fn the_next_ipv6_node_is_read_behind_the_others() {
    the_next_is_read_behind_the_others::<38, _>(CompactNode::decode, |node, place| {
        assert!(node.addr.ip.is_ipv6());
        specified_for(node, place)
    });
}

fn the_next_is_written_behind_the_others<const WIDTH: usize>(
    write: impl FnOnce(&mut Vec<u8>),
    specified: impl Fn(usize) -> u8,
) {
    let count = kani::any_where(|&count: &usize| count <= LONGEST_DATAGRAM / WIDTH);
    let done = kani::any_where(|&done: &usize| done < count);
    let mut output = any_list(done * WIDTH, count * WIDTH);
    let earlier = kani::any();
    let before = byte_of(&output, earlier);

    write(&mut output);

    assert_eq!(output.len(), (done + 1) * WIDTH);
    let place = any_place(WIDTH);
    assert_eq!(output[done * WIDTH + place], specified(place));
    if before.is_some() {
        assert_eq!(byte_of(&output, earlier), before);
    }
    kani::cover!(count == 1, "the only one");
    kani::cover!(done == 39 && count == 40, "the fortieth and last");
    kani::cover!(before.is_some(), "one behind others");
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(std::alloc::realloc, no_more_room)]
fn the_next_id_is_written_behind_the_others() {
    let id = Id20(kani::any());
    the_next_is_written_behind_the_others::<20>(|output| id.write_to(output), |place| id.0[place]);
}

fn the_next_node_is_written_behind_the_others<const WIDTH: usize>(addr: CompactAddr, ipv6: bool) {
    let node = any_node(addr);
    the_next_is_written_behind_the_others::<WIDTH>(
        |output| {
            assert!(
                write_next(&node, ipv6, output).is_ok(),
                "a node of the right family is refused"
            )
        },
        |place| specified_for(node, place),
    );
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(std::alloc::realloc, no_more_room)]
fn the_next_ipv4_node_is_written_behind_the_others() {
    the_next_node_is_written_behind_the_others::<26>(any_ipv4(), false);
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(std::alloc::realloc, no_more_room)]
fn the_next_ipv6_node_is_written_behind_the_others() {
    the_next_node_is_written_behind_the_others::<38>(any_ipv6(), true);
}

/// For lists of three, wherever the one of the other family stands.
fn a_node_of_the_other_family_is_an_error(
    any_address: fn() -> CompactAddr,
    any_other: fn() -> CompactAddr,
    ipv6: bool,
) {
    for place in 0..3 {
        let mut nodes = [(); 3].map(|()| any_node(any_address()));
        nodes[place] = any_node(any_other());

        let Err(error) = encode_nodes(&nodes, ipv6) else {
            panic!("a node of the other family is written");
        };

        let expected = if ipv6 { "IPv6" } else { "IPv4" };
        assert_eq!(error, CompactCodecError::WrongAddressFamily { expected });
        kani::cover!(place == 0, "the first");
        kani::cover!(place == 2, "the last");
    }
}

#[kani::proof]
#[kani::unwind(6)]
fn a_node_of_ipv6_in_a_list_of_ipv4_is_an_error() {
    a_node_of_the_other_family_is_an_error(any_ipv4, any_ipv6, false);
}

#[kani::proof]
#[kani::unwind(6)]
fn a_node_of_ipv4_in_a_list_of_ipv6_is_an_error() {
    a_node_of_the_other_family_is_an_error(any_ipv6, any_ipv4, true);
}
