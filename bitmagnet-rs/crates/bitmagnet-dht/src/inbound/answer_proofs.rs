//! Proofs that an answer brings what was in it. Its keys, their order and the length of each string are
//! fixed, and what the strings hold can be anything.
//!
//! The keys come from BEP 5, BEP 32 (`nodes6`), BEP 33 (`BFsd` and `BFpe`) and BEP 51 (`samples`,
//! `interval` and `num`).

use super::message_proofs::{address, id, info_hash, Datagram};
use super::*;
use crate::CompactNode;

/// The node that a string holds: 20 bytes of its ID, and its address behind that.
fn node(bytes: &[u8]) -> CompactNode {
    CompactNode {
        id: id(&bytes[..20]),
        addr: address(&bytes[20..]).unwrap(),
    }
}

/// An answer of BEP 5, whatever `t` and the ID of who answers are. `write_rest` writes what is behind
/// that ID, and says what it is. The answer is whether the message is accepted.
fn an_answer_comes_out<const SIZE: usize>(
    write_rest: impl FnOnce(&mut Datagram<SIZE>, &mut MessageReturn),
) -> bool {
    let mut datagram = Datagram::<SIZE>::new();
    datagram.write(b"d1:rd2:id");
    let who = datagram.write_any(20);
    let mut response = MessageReturn {
        id: id(&datagram.bytes[who]),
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
    write_rest(&mut datagram, &mut response);
    datagram.write(b"e1:t");
    let transaction = datagram.write_any(2);
    datagram.write(b"1:y1:re");

    let read = KrpcMessage::decode_inbound(&datagram.bytes[..datagram.end]);

    let expected = KrpcMessage {
        transaction_id: ByteString::new(&datagram.bytes[transaction]),
        message_type: ByteString::new(b"r"),
        query: ByteString::default(),
        args: None,
        response: Some(response),
        error: None,
        observed_addr: None,
        read_only: false,
        client_id: ByteString::default(),
    };
    assert_eq!(read, Ok(expected));
    read.is_ok()
}

fn write_nodes<const SIZE: usize>(
    datagram: &mut Datagram<SIZE>,
    width: usize,
    count: usize,
) -> Vec<CompactNode> {
    let place = datagram.write_any(width * count);
    let mut nodes = Vec::with_capacity(count);
    for number in 0..count {
        let start = place.start + width * number;
        nodes.push(node(&datagram.bytes[start..start + width]));
    }
    nodes
}

fn write_token_of_an_answer<const SIZE: usize>(
    datagram: &mut Datagram<SIZE>,
    response: &mut MessageReturn,
) {
    datagram.write(b"5:token");
    let token = datagram.write_any(8);
    response.token = Some(ByteString::new(&datagram.bytes[token]));
}

/// To a `ping` and to an `announce_peer`.
#[kani::proof]
#[kani::unwind(24)]
fn an_answer_with_only_an_id_comes_out() {
    let accepted = an_answer_comes_out::<64>(|_, _| {});
    kani::cover!(accepted, "it is accepted");
}

/// To a `find_node`.
#[kani::proof]
#[kani::unwind(24)]
fn an_answer_with_nodes_comes_out() {
    let accepted = an_answer_comes_out::<96>(|datagram, response| {
        datagram.write(b"5:nodes");
        response.nodes = Some(write_nodes(datagram, 26, 1));
    });
    kani::cover!(accepted, "one node");
    let accepted = an_answer_comes_out::<128>(|datagram, response| {
        datagram.write(b"5:nodes");
        response.nodes = Some(write_nodes(datagram, 26, 2));
    });
    kani::cover!(accepted, "two nodes");
}

/// BEP 32.
#[kani::proof]
#[kani::unwind(24)]
fn an_answer_with_ipv6_nodes_comes_out() {
    let accepted = an_answer_comes_out::<160>(|datagram, response| {
        datagram.write(b"6:nodes6");
        response.nodes6 = Some(write_nodes(datagram, 38, 2));
    });
    kani::cover!(accepted, "two nodes");
}

/// To a `get_peers`, with an address of either family.
#[kani::proof]
#[kani::unwind(24)]
fn an_answer_with_peers_comes_out() {
    let accepted = an_answer_comes_out::<128>(|datagram, response| {
        write_token_of_an_answer(datagram, response);
        datagram.write(b"6:valuesl");
        let mut values = Vec::with_capacity(2);
        for length in [6, 18] {
            let place = datagram.write_any(length);
            values.push(address(&datagram.bytes[place]).unwrap());
        }
        datagram.write(b"e");
        response.values = Some(values);
    });
    kani::cover!(accepted, "it is accepted");
}

/// BEP 51, with any 64-bit interval and count.
#[kani::proof]
#[kani::unwind(24)]
#[kani::stub(parse_decimal_i64, super::message_proofs::any_parsed_i64)]
fn an_answer_with_samples_comes_out() {
    let (interval, num): (i64, i64) = (kani::any(), kani::any());
    super::message_proofs::set_numbers(interval, num);
    let accepted = an_answer_comes_out::<160>(|datagram, response| {
        datagram.write(b"8:intervali300e");
        datagram.write(b"3:numi1234e");
        datagram.write(b"7:samples");
        response.interval = Some(interval);
        response.num = Some(num);
        let place = datagram.write_any(40);
        let samples = &datagram.bytes[place];
        response.samples = Some(vec![info_hash(&samples[..20]), info_hash(&samples[20..])]);
    });
    kani::cover!(accepted && interval == 300 && num == 1234, "it is accepted");
}

/// BEP 5: a list of a code and a text. With any 64-bit error code, and a text of 8 bytes.
#[kani::proof]
#[kani::unwind(24)]
#[kani::stub(parse_decimal_i64, super::message_proofs::any_parsed_i64)]
fn an_error_comes_out() {
    let code: i64 = kani::any();
    super::message_proofs::set_numbers(code, 0);
    let mut datagram = Datagram::<64>::new();
    datagram.write(b"d1:eli203e");
    let text = datagram.write_any(8);
    datagram.write(b"e1:t");
    let transaction = datagram.write_any(2);
    datagram.write(b"1:y1:ee");

    let read = KrpcMessage::decode_inbound(&datagram.bytes[..datagram.end]);

    let expected = KrpcMessage {
        transaction_id: ByteString::new(&datagram.bytes[transaction]),
        message_type: ByteString::new(b"e"),
        query: ByteString::default(),
        args: None,
        response: None,
        error: Some(KrpcError {
            code,
            message: ByteString::new(&datagram.bytes[text]),
        }),
        observed_addr: None,
        read_only: false,
        client_id: ByteString::default(),
    };
    assert_eq!(read, Ok(expected));
    kani::cover!(read.is_ok() && code == 203, "it is accepted");
}

/// BEP 33: `BFsd` is about those who have the whole torrent, and `BFpe` about the others.
#[kani::proof]
#[kani::unwind(24)]
fn an_answer_with_both_scrape_filters_comes_out() {
    let mut datagram = Datagram::<600>::new();
    datagram.write(b"d1:rd4:BFpe256:");
    let peers = datagram.end;
    datagram.end += 256;
    datagram.write(b"4:BFsd256:");
    let seeders = datagram.end;
    datagram.end += 256;
    datagram.write(b"2:id");
    let who = datagram.write_any(20);
    datagram.write(b"e1:t2:aa1:y1:re");

    let read = KrpcMessage::decode_inbound(&datagram.bytes[..datagram.end]);

    let Ok(KrpcMessage {
        response: Some(response),
        ..
    }) = read
    else {
        panic!("the answer is refused");
    };
    let place = kani::any_where(|&place: &usize| place < 256);
    let byte = |filter: Option<ScrapeBloomFilter>| filter.map(|filter| filter.as_bytes()[place]);
    assert_eq!(
        byte(response.peers_bloom),
        Some(datagram.bytes[peers + place])
    );
    assert_eq!(
        byte(response.seeders_bloom),
        Some(datagram.bytes[seeders + place])
    );
    assert_eq!(response.id, id(&datagram.bytes[who]));
    kani::cover!(place == 255, "the last byte of each");
}
