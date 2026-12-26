//! Proofs about whom we send something to, run by Kani, for every address and port.

use std::net::{Ipv6Addr, SocketAddrV6};

use super::*;

/// The addresses that IANA's registry of special ones leaves to the public network, by their bytes.
/// `is_public` has ranges with a length in bits.
fn somebody_can_have(ip: [u8; 4]) -> bool {
    match ip {
        [0 | 10 | 127 | 224..=255, ..]
        | [100, 64..=127, ..]
        | [169, 254, ..]
        | [172, 16..=31, ..]
        | [192, 0, 0, _]
        | [192, 168, ..]
        | [198, 18 | 19, ..] => false,
        _ => true,
    }
}

#[kani::proof]
#[kani::unwind(12)]
fn an_ipv4_address_passes_exactly_if_somebody_can_have_it() {
    let (ip, port) = (kani::any::<[u8; 4]>(), kani::any());
    let to = SocketAddrV4::new(ip.into(), port);
    let addr = SocketAddr::V4(to);

    let passes = Reach::Public.pass(addr);

    if somebody_can_have(ip) && port != 0 {
        assert_eq!(passes, Ok(to));
    } else {
        assert_eq!(passes, Err(NotPublic(addr)));
    }
    kani::cover!(
        passes.is_ok() && ip == [9, 255, 255, 255],
        "right before a range"
    );
    kani::cover!(
        passes.is_ok() && ip == [198, 20, 0, 0],
        "right behind a range"
    );
    kani::cover!(passes.is_err() && port != 0, "nobody can have it");
}

/// We only have sockets for IPv4.
#[kani::proof]
#[kani::unwind(17)]
fn an_ipv6_address_passes_exactly_if_it_stands_for_one_of_ipv4() {
    let bytes: [u8; 16] = kani::any();
    let (port, flow, scope) = (kani::any(), kani::any(), kani::any());
    let addr = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::from(bytes), port, flow, scope));

    let passes = Reach::Public.pass(addr);

    // RFC 4291: "80 bits of zeros, 16 bits of ones", and then the address of IPv4.
    let [front @ .., a, b, c, d] = bytes;
    let ip = [a, b, c, d];
    if front == [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff] && somebody_can_have(ip) && port != 0 {
        assert_eq!(passes, Ok(SocketAddrV4::new(ip.into(), port)));
    } else {
        assert_eq!(passes, Err(NotPublic(addr)));
    }
    kani::cover!(passes.is_ok(), "it stands for a public one");
    kani::cover!(
        passes.is_err() && port != 0 && somebody_can_have(ip),
        "it is only like one"
    );
}
